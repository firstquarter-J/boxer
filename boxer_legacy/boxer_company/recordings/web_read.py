"""웹 녹화 조회의 범위 확정과 공통 집계 응답."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Literal, TypedDict
from zoneinfo import ZoneInfo

from pymysql import MySQLError

from boxer.core import settings as core_settings
from boxer_company.assistant.agent.loop import ReadAgent
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import SUMMARY_TOOLS
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import (
    NATURAL_LANGUAGE_READ_TIMEOUT_SEC,
    _barcodes,
    _clean_message,
)
from boxer_company.assistant.prompt_security import is_prompt_exfiltration_attempt
from boxer_company.assistant.routing.common import _DEVICE_NAME_TOKEN_PATTERN
from boxer_company.assistant.routing.read import (
    has_recording_status_filter,
    has_structured_location_filter,
)
from boxer_company.recordings.agent_summary import load_barcode_summary, summary_result
from boxer_company.recordings.device_summary import load_recording_summary
from boxer_company.recordings.query_dates import recording_count_dates

KST = ZoneInfo("Asia/Seoul")
_FOLLOW_UP = re.compile(r"(?:그럼\s*|그러면\s*)?(?:은|는|도)?\s*[?!.]*", re.IGNORECASE)
_BARCODE_REFERENCE = re.compile(r"(?:그|같은|해당)\s*바코드")


@dataclass(frozen=True, slots=True)
class WebRecordingScope:
    device_seq: int | None
    barcode: str | None
    start_date: date | None
    end_date: date | None
    tools: tuple[str, ...]


class RecordingEvidence(TypedDict):
    source: Literal["recordings"]
    deviceSeq: int | None
    deviceName: str | None
    startDate: str | None
    endDate: str | None
    queriedAt: str
    count: int
    lastRecordedAt: str | None


@dataclass(frozen=True, slots=True)
class WebRecordingAnswer:
    outcome: Literal["answered", "needs_input", "failed", "denied"]
    body: str
    scope: WebRecordingScope | None = None
    evidence: RecordingEvidence | None = None
    used_llm: bool = False


_TIMEOUT = "질문 처리 시간이 초과됐어요."
_UNAVAILABLE = "녹화 기록을 조회할 수 없어요."
_DATE_REQUIRED = "확인할 녹화 날짜를 알려 주세요. 장비별 조회는 하루 단위로 지원해요."
_UNSUPPORTED = "녹화 건수나 마지막 녹화 시각을 확인할 질문을 입력해 주세요."


@dataclass
class WebRecordingQuery:
    """서버가 확정한 웹 조회 조건과 이번 요청에서만 공유하는 집계 근거."""

    device: tuple[int, str] | None
    barcode: str | None
    start: date | None
    end: date | None
    resume_tools: tuple[str, ...]
    deadline: datetime
    clock: Callable[[], datetime]
    tools: list[str] = field(default_factory=list, init=False)
    evidence: RecordingEvidence | None = field(default=None, init=False)

    def plan_context(self) -> dict[str, bool]:
        """모델에는 선택 여부만 알린다. 실제 대상과 스냅샷은 서버에 남긴다."""
        return {"selected_device": self.device is not None, "barcode_confirmed": self.barcode is not None}

    def expired(self) -> bool:
        return self.clock() >= self.deadline

    def can_call_model(self) -> bool:
        """계획과 답변 모두 현재 웹 요청의 남은 시간 내에 시도할 수 있을 때만 시작한다."""
        return (self.deadline - self.clock()).total_seconds() >= NATURAL_LANGUAGE_READ_TIMEOUT_SEC

    def validate(self, tools: tuple[str, ...]) -> CompanyAssistantResult | None:
        """이어 쓰는 도구도 최초 선택과 같은 장비, 날짜 조건으로 제한한다."""
        if not tools or not set(tools) <= SUMMARY_TOOLS:
            return build_message_result(route="web_recording_read", outcome="denied", body=_UNSUPPORTED)
        if "recorded_on_date" in tools and (self.start is None or self.end is not None):
            return build_message_result(route="web_recording_read", outcome="needs_input", body=_DATE_REQUIRED)
        return None

    def _load_evidence(self) -> RecordingEvidence:
        """장비 하루 또는 바코드 기간 집계를 읽고 웹에 표시할 현지 시각으로 변환한다."""
        device_seq, device_name = self.device or (None, None)
        if device_seq is not None:
            assert self.start is not None
            row = load_recording_summary([device_seq], self.start)
        else:
            assert self.barcode is not None
            row = load_barcode_summary(self.barcode, self.start, self.end)
        return {
            "source": "recordings", "deviceSeq": device_seq, "deviceName": device_name,
            "startDate": self.start.isoformat() if self.start else None,
            "endDate": (self.end or self.start).isoformat() if self.start else None,
            "queriedAt": self.clock().astimezone(KST).isoformat(timespec="seconds"),
            "count": row["recordingCount"], "lastRecordedAt": row["lastRecordedAt"],
        }

    def read(self, name: str) -> SkillResult:
        """건수와 마지막 시각은 같은 행을 공유한다. 조회 실패도 같은 질문에서 재시도하지 않는다."""
        if not self.tools and core_settings.DB_QUERY_ENABLED and not self.expired():
            try:
                self.evidence = self._load_evidence()
            except (MySQLError, OSError, RuntimeError, ValueError, KeyError, TypeError):
                self.evidence = None
        self.tools.append(name)
        if self.evidence is None or self.expired():
            return SkillResult(
                source="recordings", outcome="failed", notice=_UNAVAILABLE, reason="recording_summary_failed",
            )
        # 화면에 표시할 원본 근거와 달리, 모델은 이 질의에 필요한 숫자와 날짜만 본다.
        return summary_result(
            name, start=self.start, end=self.end,
            count=self.evidence["count"], last=self.evidence["lastRecordedAt"],
        )


def answer_web_recording(
    request: CompanyAssistantRequest,
    *,
    agent: ReadAgent,
    device: tuple[int, str] | None,
    previous: WebRecordingScope | None,
    received_at: datetime,
    deadline: datetime,
    clock: Callable[[], datetime],
) -> WebRecordingAnswer:
    question = _clean_message(request.question)
    if is_prompt_exfiltration_attempt(request.question):
        return WebRecordingAnswer("denied", "녹화 기록 조회 질문만 지원해요.")
    if clock() >= deadline:
        return WebRecordingAnswer("failed", _TIMEOUT)
    if has_recording_status_filter(question):
        return WebRecordingAnswer("needs_input", "녹화와 업로드의 성공 여부를 제외하고 조회해 주세요.")
    device_seq, device_name = device or (None, None)
    names = {name.casefold() for name in _DEVICE_NAME_TOKEN_PATTERN.findall(question)}
    if names and (device_name is None or names != {device_name.casefold()}):
        return WebRecordingAnswer("needs_input", "장비 현황에서 확인할 장비를 선택해 주세요.")

    barcodes = _barcodes(question)
    if len(barcodes) > 1:
        return WebRecordingAnswer("needs_input", "바코드 한 개를 입력해 주세요.")
    if device and barcodes:
        return WebRecordingAnswer("needs_input", "바코드별 조회는 장비 선택 없이 새 대화에서 시작해 주세요.")

    date_text = _DEVICE_NAME_TOKEN_PATTERN.sub(" ", question)
    # 웹은 선택한 한 장비 또는 바코드로 한정된다. 위치 조건을 버린 집계로 대신하지 않는다.
    if has_structured_location_filter(date_text, include_device_terms=device is None):
        return WebRecordingAnswer("needs_input", "해당 장비를 장비 현황에서 선택해 주세요.")
    local_day = received_at.astimezone(KST).date()
    selected_dates = recording_count_dates(date_text, local_day)
    date_only = bool(
        selected_dates.text
        and _FOLLOW_UP.fullmatch(date_text.replace(selected_dates.text, " ", 1).strip())
    )
    if date_only and previous is None:
        return WebRecordingAnswer("needs_input", "어느 녹화 기록을 확인할지 알려 주세요.")

    barcode = barcodes[0] if barcodes else None
    if previous and (date_only or selected_dates.references_same_day or _BARCODE_REFERENCE.search(question)):
        barcode = barcode or previous.barcode

    if not (device or barcode):
        return WebRecordingAnswer("needs_input", "장비를 선택하거나 11자리 바코드를 입력해 주세요.")

    start, end = selected_dates.target_date, selected_dates.end_date
    if selected_dates.references_same_day:
        # '그날 마지막은?'은 대상과 날짜만 이어받고 조회 종류는 모델이 다시 고른다.
        if (
            not previous
            or previous.device_seq != device_seq
            or previous.barcode != barcode
            or previous.start_date is None
            or previous.end_date is not None
        ):
            return WebRecordingAnswer("needs_input", _DATE_REQUIRED)
        start = previous.start_date
    elif selected_dates.ambiguous:
        return WebRecordingAnswer("needs_input", _DATE_REQUIRED)
    if (
        (device and (start is None or end is not None))
        or (start and start > local_day)
        or (end and end > local_day)
    ):
        return WebRecordingAnswer("needs_input", _DATE_REQUIRED)

    # 직전 성공한 조회에서 날짜만 바뀐 경우에만 선택을 재사용한다. DB 결과는 매번 새로 읽는다.
    resume = previous.tools if date_only and previous else ()
    query = WebRecordingQuery(device, barcode, start, end, resume, deadline, clock)
    result = agent.run(request, query.read, web=query)
    if query.expired() or (result and result.fallback_reason == "timeout"):
        return WebRecordingAnswer("failed", _TIMEOUT, used_llm=bool(result and result.used_llm))
    if result is None or result.outcome == "needs_input":
        text = _DATE_REQUIRED if result and result.route == "web_recording_read" else _UNSUPPORTED
        return WebRecordingAnswer("needs_input", text, used_llm=not resume)
    if result.outcome == "denied":
        return WebRecordingAnswer("denied", _UNSUPPORTED, used_llm=result.used_llm)
    # 후속 선택이 잘못되었거나 시간 제한에 걸리면 부분 결과를 다음 질문의 범위로 저장하지 않는다.
    # 집계는 읽었지만 마지막 시각이 비어 있으면 웹에서도 그 안내를 그대로 표시한다.
    if result.outcome not in {"answered", "no_evidence"} or result.fallback_reason or not query.evidence:
        text = _UNAVAILABLE if query.tools else "질문의 조회 범위를 해석할 수 없어요. 다시 시도해 주세요."
        return WebRecordingAnswer("failed", text, used_llm=result.used_llm)

    period = f"{start} ~ {end}" if end else str(start) if start else "전체 기간"
    return WebRecordingAnswer(
        outcome="answered",
        body=f"{device_name or barcode} / {period} (한국 시간)\n{result.messages[0].body}",
        scope=WebRecordingScope(device_seq, barcode, start, end, tuple(query.tools)),
        evidence=query.evidence,
        used_llm=result.used_llm,
    )
