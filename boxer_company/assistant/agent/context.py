"""요청자의 이번 스레드에서만 조회 문맥을 복원한다."""

from __future__ import annotations

import re
from collections import OrderedDict
from dataclasses import dataclass
from hashlib import sha256
from threading import Lock
from time import monotonic

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.natural_language_read import (
    _MAX_CONTEXT_MESSAGES,
    _MAX_QUESTION_CHARS,
    _barcodes,
    _clean_message,
    _mask_barcodes,
)
from boxer_company.assistant.prompt_security import (
    looks_like_prompt_exfiltration_question,
)
from boxer_company.assistant.request_reference import slack_local_datetime
from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_TOKEN_PATTERN,
    _current_local_date,
)
from boxer_company.recordings.query_dates import _date_candidate


def model_text(text: str) -> str:
    """도구 인자로 쓰일 식별자와 링크는 모델이 결정하거나 복사하지 않는다."""
    return _DEVICE_NAME_TOKEN_PATTERN.sub(
        "[장비]", _mask_barcodes(_clean_message(text))
    )


@dataclass(frozen=True, slots=True)
class PriorMessage:
    question: str
    timestamp: str | None


def prior_messages(request: CompanyAssistantRequest) -> list[PriorMessage]:
    """최근순으로 읽는다. 봇 응답, 다른 작성자, 기억 DB 내용은 대상 근거로 쓰지 않는다."""
    if (
        not request.actor_id
        or request.channel != "slack"
        or not request.conversation_id
    ):
        return []
    messages = []
    for entry in reversed(request.context_entries[-_MAX_CONTEXT_MESSAGES:]):
        if (
            entry.get("kind", "message") != "message"
            or entry.get("source") != "slack"
            or entry.get("author_id") != request.actor_id
        ):
            continue
        stamp = entry.get("created_at")
        if stamp and stamp == request.metadata.get("message_id"):
            continue
        text = _clean_message(entry["text"])
        if (
            not text
            or len(text) > _MAX_QUESTION_CHARS
            or looks_like_prompt_exfiltration_question(text)
        ):
            break
        messages.append(PriorMessage(text, stamp))
    return messages


class InvestigationHistory:
    """도구 이름만 짧게 보관한다. 질문이나 조회값을 저장하지 않고 근거는 매번 새로 읽는다."""

    def __init__(self) -> None:
        self._items: OrderedDict[bytes, tuple[float, tuple[str, ...]]] = OrderedDict()
        self._lock = Lock()

    @staticmethod
    def _key(request: CompanyAssistantRequest, question: str) -> bytes | None:
        channel = request.metadata.get("channel_id")
        if not (
            request.channel == "slack"
            and request.actor_id
            and channel
            and request.conversation_id
        ):
            return None
        # 현재 스레드에 같은 원문이 남아 있을 때만 이전 계획을 참고한다.
        parts = (
            request.tenant_id,
            str(channel),
            request.conversation_id,
            request.actor_id,
            question,
        )
        return sha256("\0".join(parts).encode()).digest()

    def previous(
        self, request: CompanyAssistantRequest, message: PriorMessage
    ) -> tuple[str, ...]:
        key = self._key(request, message.question)
        if not key:
            return ()
        with self._lock:
            item = self._items.get(key)
            return item[1] if item and item[0] > monotonic() else ()

    def remember(
        self, request: CompanyAssistantRequest, tools: tuple[str, ...]
    ) -> None:
        key = self._key(request, _clean_message(request.question))
        if key and tools:
            with self._lock:
                self._items[key] = (monotonic() + 900, tools)
                self._items.move_to_end(key)
                while len(self._items) > 512:
                    self._items.popitem(last=False)


@dataclass(frozen=True, slots=True)
class ScanTarget:
    barcode: str
    device: str
    day: str | None


_CASE = re.compile(
    r"바코드|핑크|스캔|녹화|제한\s*목록|유효성|동기화|누락|차단|barcode|sync|recording",
    re.IGNORECASE,
)
_SYNC_FIELD = re.compile(
    r"cfg1_barcode_sync_date[\s'\"“”:=]+(\d{4}-\d{2}-\d{2})", re.IGNORECASE
)


def _incident_date_text(text: str) -> str:
    # 설정의 값과 그 값을 풀어 쓴 '11월 26일까지'는 촬영일 조건이 아니다.
    match = _SYNC_FIELD.search(text)
    if not match:
        return text
    _, month, day = map(int, match[1].split("-"))
    suffix = re.sub(rf"0?{month}\s*월\s*0?{day}\s*일\s*까지", "", text[match.end() :])
    return text[: match.start()] + suffix


def scan_target(request: CompanyAssistantRequest) -> ScanTarget | str:
    """명시한 값이 우선이다. 서로 다른 사건의 식별자나 날짜를 합치지 않는다."""
    barcode = device = day = None
    for i, message in enumerate(
        [PriorMessage(_clean_message(request.question), None), *prior_messages(request)]
    ):
        text = message.question
        numbers = _barcodes(text)
        devices = {m.upper() for m in _DEVICE_NAME_TOKEN_PATTERN.findall(text)}
        if i and not (_CASE.search(text) or numbers or devices):
            break
        if len(numbers) > 1 or len(devices) > 1:
            return "분석할 바코드 하나와 장비 한 대를 지정해줘."
        number, name = next(iter(numbers), None), next(iter(devices), None)
        if (barcode and number and number != barcode) or (
            device and name and name != device
        ):
            break
        # 이번 발화만으로 바코드와 장비가 특정되면 무관한 과거 통계 날짜는 상속하지 않는다.
        if i and barcode and device and not (number == barcode or name == device):
            break
        if not day:
            stamp = slack_local_datetime(message.timestamp)
            candidate = _date_candidate(
                _DEVICE_NAME_TOKEN_PATTERN.sub(" ", _incident_date_text(text)),
                stamp.date() if stamp else _current_local_date(),
            )
            if candidate.ambiguous or (
                i and candidate.depends_on_turn_date and not stamp
            ):
                return "확인할 녹화 날짜를 하루만 알려줘."
            if candidate.target_date:
                day = candidate.target_date.isoformat()
        barcode = barcode or number
        device = device or name
        if barcode and device and day:
            break
    if not barcode or not device:
        missing = "와 ".join(
            key
            for key, value in (("11자리 바코드", barcode), ("장비명", device))
            if not value
        )
        return f"녹화 당시 판정을 확인하려면 {missing} 정보가 필요해."
    if any(
        request.metadata.get(k) and request.metadata[k] != v
        for k, v in (("barcode", barcode), ("device_name", device))
    ):
        return "지정한 조회 대상이 일치하지 않아. 바코드와 장비명을 다시 알려줘."
    return ScanTarget(barcode, device, day)
