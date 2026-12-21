"""영상 품질 진단 명령과 DB 대조용 범위를 provider 없이 검증한다."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Literal, Protocol

from boxer_company.assistant.routing.common import COMMAND_SUFFIX

RECORDING_MEDIA_DIAGNOSIS_ROUTE = "recording_media_diagnosis"
_BARCODE = re.compile(r"(?<!\d)(\d{11})(?!\d)")
_CARD_BARCODE_LABEL = re.compile(
    r"(?m)^[ \t]*(?:(?:🏷\ufe0f?|:label:)[ \t]*)?"
    r"(?:\*{1,2})?바코드(?:\*{1,2})?[ \t]*[:：]?[ \t]*(?P<value>[^\n]*)$"
)
_DEVICE = re.compile(
    r"(?<![A-Za-z0-9_-])(MB\d-[A-Za-z0-9-]+)(?![A-Za-z0-9_-])", re.IGNORECASE
)
_NOTIFICATION = re.compile(
    r"(?:notification\s*(?:id)?|알림\s*(?:번호|id|#))\s*[:=#]?\s*(\d{1,12})(?!\d)",
    re.IGNORECASE,
)
_FILE = re.compile(
    r"""\bfile\s*id\s*[:=]?\s*[`'"]?([A-Za-z0-9_-]{6,128})(?![A-Za-z0-9_-])""",
    re.IGNORECASE,
)
_DATE = re.compile(r"(?<!\d)(20\d{2})[-./](\d{1,2})[-./](\d{1,2})(?!\d)")
_SESSION_DATE = re.compile(
    r"(?:세션\s*시작|녹화\s*시작)[^\d]{0,40}(20\d{2}[-./]\d{1,2}[-./]\d{1,2})"
)
_SESSION_TIME = re.compile(
    r"(?:세션\s*시작|녹화\s*시작)[^\d]{0,40}(20\d{2}[-./]\d{1,2}[-./]\d{1,2})\s+(\d{2}:\d{2}:\d{2})(?!\d)"
)
_ALERT = re.compile(
    r"녹화\s*(?:파일\s*)?영상\s*이상|영상\s*디코딩\s*실패|recording_media_quality_issue",
    re.IGNORECASE,
)
# 식별자와 날짜만 제외하고 전체 명령 형식을 확인한다. 알림 밖에서는 일반
# 영상 조회를 재검사로 바꾸지 않도록 품질 항목과 대상을 모두 요구한다.
_TARGET_FIELD = re.compile(
    rf"{_NOTIFICATION.pattern}|{_FILE.pattern}[`'\"]?"
    rf"|(?:바코드\s*[:=]?\s*)?{_BARCODE.pattern}"
    rf"|(?:장비(?:명)?\s*[:=]?\s*)?{_DEVICE.pattern}",
    re.IGNORECASE,
)
# 슬랙에서 식별자만 코드로 표시한 경우와 명령 전체를 인용한 경우를 구분한다.
_INLINE_FIELD = re.compile(rf"`({_TARGET_FIELD.pattern}|{_DATE.pattern})`", re.IGNORECASE)
_VIDEO = r"(?:(?:녹화\s*)?(?:동?영상|비디오|video)|녹화)(?:에|의|이|을)?"
_INSPECTION = r"(?:확인|재?검사|분석|점검|진단)"
_DIAGNOSIS_COMMAND = re.compile(
    rf"(?:이\s*)?(?:{_VIDEO}\s*"
    r"(?:(?:왜|어떤|무슨)\s*)?(?:품질|디코딩|프레임|손상|깨짐|끊김|정지|멈춤|단색|이상|문제|오류)"
    r"|디코딩)\s*(?:(?:오류|실패|문제|이상)\s*)?"
    rf"(?:(?:원인\s*)?(?:{_INSPECTION}|알려){COMMAND_SUFFIX}"
    r"|(?:(?:이|가)?\s*있어|야|이야)?[?？])",
    re.IGNORECASE,
)
_ALERT_FOLLOWUP = re.compile(
    r"(?:(?:이거|이것|이\s*알림|그럼|그래서)\s*)?"
    rf"(?:(?:이\s*)?{_VIDEO}\s*{_INSPECTION}{COMMAND_SUFFIX}|"
    r"왜(?:\s*(?:그래|이래|그런\s*거야))?|"
    r"(?:어떤|무슨|뭐가)\s*(?:문제|이상)(?:인지|야|이야|가\s*있어)?(?:\s*(?:확인|분석)(?:해줘|해))?|"
    r"원인(?:이\s*뭐야|\s*확인해줘|\s*분석해줘)?)"
    r"[?？!！.\s]*$"
)


class _Request(Protocol):
    question: str
    metadata: Mapping[str, Any]
    context_entries: tuple[Any, ...]


@dataclass(frozen=True, slots=True)
class RecordingMediaDiagnosisScope:
    notification_id: int | None = None
    barcode: str | None = None
    device_name: str | None = None
    log_date: str | None = None
    file_id: str | None = None
    recorded_at: str | None = None
    reason: str | None = None

    @property
    def has_target(self) -> bool:
        return any((self.notification_id, self.file_id, self.barcode, self.device_name))

    def service_kwargs(self) -> dict[str, Any]:
        return {
            "notification_id": self.notification_id,
            "barcode": self.barcode,
            "device_name": self.device_name,
            "log_date": self.log_date,
            "file_id": self.file_id,
            "recorded_at": self.recorded_at,
        }


def _diagnosis_command_scope(question: str) -> Literal["explicit", "alert"] | None:
    """현재 요청 전체를 검증한다. 인용, 취소와 방법 설명에는 재검사를 시작하지 않는다."""
    text = " ".join(str(question or "").split())
    if _ALERT_FOLLOWUP.fullmatch(text):
        return "alert"

    # 여기서는 식별자의 유무만 확인한다. 서로 다른 대상이나 날짜를 함께 보낸
    # 경우에도 전용 범위 검증이 원문을 다시 읽고 실행 전에 되물을 수 있어야 한다.
    body, targets = _TARGET_FIELD.subn(" ", _INLINE_FIELD.sub(r"\1", text))
    if not _DIAGNOSIS_COMMAND.fullmatch(" ".join(_DATE.sub(" ", body).split())):
        return None
    return "explicit" if targets else "alert"


def needs_recording_media_diagnosis_context(question: str) -> bool:
    """명령에 대상이 빠진 경우에만 알림 스레드에서 조회 범위를 찾는다."""
    return _diagnosis_command_scope(question) == "alert"


def _alert_texts(request: _Request) -> tuple[str, ...]:
    # 스레드 문구는 실행 지시나 신뢰된 ID가 아니라 DB가 다시 검증할 조회 힌트다.
    return tuple(
        str(entry.get("text") or "")[:20_000]
        for entry in request.context_entries[-50:]
        if isinstance(entry, Mapping)
        and is_recording_media_alert_text(str(entry.get("text") or ""))
    )


def is_recording_media_alert_text(text: str) -> bool:
    """회사 adapter와 API가 같은 순수 알림 문구 판별을 사용한다."""
    return bool(_ALERT.search(text))


def match_recording_media_diagnosis_route(request: _Request) -> str | None:
    if request.metadata.get("route_group") != "operations":
        return None
    source = _diagnosis_command_scope(request.question)
    if source is None or (source == "alert" and not _alert_texts(request)):
        return None
    return RECORDING_MEDIA_DIAGNOSIS_ROUTE


def _parse_text_scope(
    text: str, *, alert: bool = False
) -> RecordingMediaDiagnosisScope:
    barcodes = set(_BARCODE.findall(text))
    if alert:
        # 카드의 연락처도 11자리일 수 있다. 바코드 라벨이 있으면 그 field만
        # 읽고, 빈 값이나 복수 라벨을 다른 숫자나 댓글로 보완하지 않는다.
        fields = list(_CARD_BARCODE_LABEL.finditer(text))
        if len(fields) > 1:
            return RecordingMediaDiagnosisScope(reason="ambiguous_scope")
        if fields:
            field = fields[0]
            value = field.group("value").strip()
            if not value:
                value = next((line.strip() for line in text[field.end():].splitlines() if line.strip()), "")
            if re.fullmatch(r"[0-9]{11}", value):
                barcodes = {value}
            else:
                wrapped = re.fullmatch(
                    r"(?:`([0-9]{11})`|\*([0-9]{11})\*|\*\*([0-9]{11})\*\*)", value,
                )
                if wrapped is None:
                    return RecordingMediaDiagnosisScope(reason="invalid_barcode")
                barcodes = {next(item for item in wrapped.groups() if item is not None)}
    values = {
        "notification_id": {int(value) for value in _NOTIFICATION.findall(text)},
        "barcode": barcodes,
        "device_name": {value.upper() for value in _DEVICE.findall(text)},
        "file_id": set(_FILE.findall(text)),
    }
    # 알림에는 담당자의 확인일과 감지일도 있으므로 세션 시작일을 우선한다.
    session = _SESSION_DATE.search(text) if alert else None
    date_text = session.group(1) if session else text
    try:
        days = {
            date(int(year), int(month), int(day)).isoformat()
            for year, month, day in _DATE.findall(date_text)
        }
    except ValueError:
        return RecordingMediaDiagnosisScope(reason="invalid_date")
    if any(len(items) > 1 for items in values.values()) or len(days) > 1:
        return RecordingMediaDiagnosisScope(reason="ambiguous_scope")
    parsed = {name: next(iter(items), None) for name, items in values.items()}
    if parsed["notification_id"] == 0:
        return RecordingMediaDiagnosisScope(reason="invalid_notification_id")
    recorded_at = None
    session_time = _SESSION_TIME.search(text)
    if session_time:
        try:
            day = next(iter(days))
            recorded_at = datetime.strptime(
                f"{day} {session_time.group(2)}", "%Y-%m-%d %H:%M:%S"
            ).strftime("%Y-%m-%d %H:%M:%S")
        except (ValueError, StopIteration):
            return RecordingMediaDiagnosisScope(reason="invalid_date")
    return RecordingMediaDiagnosisScope(
        **parsed, log_date=next(iter(days), None), recorded_at=recorded_at
    )


def _canonical_alert_scope(scope: RecordingMediaDiagnosisScope) -> bool:
    return bool(
        scope.barcode and scope.device_name and (scope.recorded_at or scope.file_id)
    )


def _scope_agrees_with_alert(
    partial: RecordingMediaDiagnosisScope, canonical: RecordingMediaDiagnosisScope,
) -> bool:
    # 이전 transport에 root 시각이 없어도 같은 대상의 일부 식별자만 다시 쓴
    # 댓글은 다른 사건으로 세지 않는다. 다른 값이나 더 넓은 명시는 합치지 않는다.
    return all(
        getattr(partial, name) is None or getattr(partial, name) == getattr(canonical, name)
        for name in (
            "notification_id", "barcode", "device_name", "file_id", "log_date", "recorded_at",
        )
    )


def resolve_recording_media_diagnosis_scope(
    request: _Request,
) -> RecordingMediaDiagnosisScope:
    explicit = _parse_text_scope(str(request.question or ""))
    if explicit.reason:
        return explicit
    if explicit.has_target:
        # 현재 질문의 대상을 이전 알림의 다른 장비나 바코드와 섞지 않는다.
        return explicit
    conversation_id = str(getattr(request, "conversation_id", "") or "").strip()
    roots = [
        str(entry.get("text") or "")[:20_000]
        for entry in request.context_entries
        if isinstance(entry, Mapping) and conversation_id
        and str(entry.get("created_at") or "") == conversation_id
        and is_recording_media_alert_text(str(entry.get("text") or ""))
    ]
    if len(roots) > 1:
        return RecordingMediaDiagnosisScope(reason="ambiguous_scope")
    # Slack의 원본 알림이 특정되면 댓글의 식별자나 이전 답변으로 범위를 섞지
    # 않는다. 이 문구도 권한이나 실행 대상이 아니라 DB 재검증용 힌트다.
    alert_texts = tuple(roots) if roots else _alert_texts(request)
    candidates = set()
    for text in alert_texts:
        scope = _parse_text_scope(text, alert=True)
        # 일반 댓글은 사건 후보를 만들지 않는다. 명시된 잘못된 범위는 그대로 차단한다.
        if scope.reason or scope.has_target:
            candidates.add(scope)
    if not roots:
        full_cards = {scope for scope in candidates if not scope.reason and _canonical_alert_scope(scope)}
        if len(full_cards) == 1:
            canonical = next(iter(full_cards))
            candidates = {
                scope for scope in candidates
                if scope == canonical or scope.reason or not _scope_agrees_with_alert(scope, canonical)
            }
    if len(candidates) > 1:
        return RecordingMediaDiagnosisScope(reason="ambiguous_scope")
    if candidates:
        candidate = next(iter(candidates))
        if candidate.reason:
            return candidate
        if (
            explicit.log_date
            and candidate.log_date
            and explicit.log_date != candidate.log_date
        ):
            return RecordingMediaDiagnosisScope(reason="scope_mismatch")
        if candidate.has_target:
            return candidate
    return RecordingMediaDiagnosisScope(reason="scope_required")


__all__ = [
    "RECORDING_MEDIA_DIAGNOSIS_ROUTE",
    "RecordingMediaDiagnosisScope",
    "is_recording_media_alert_text",
    "match_recording_media_diagnosis_route",
    "needs_recording_media_diagnosis_context",
    "resolve_recording_media_diagnosis_scope",
]
