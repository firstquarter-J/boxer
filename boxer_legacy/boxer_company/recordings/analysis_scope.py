"""선택한 녹화 조회와 로그 분석에 적용할 수 있는 대상과 기간을 검증한다."""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import date
from typing import Any, Literal

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import _barcodes, _clean_message
from boxer_company.assistant.routing.common import (
    AssistantRequestScope,
    AssistantRequestScopeMismatch,
    _current_local_date,
    _extract_log_date_with_presence,
    has_room_number_list,
    remove_command_location,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.routing.read import (
    _resolve_recording_failure_log_date,
    barcode_scope_error,
    has_structured_location_filter,
)
from boxer_company.assistant.scope_guard import build_scope_mismatch_result
from boxer_company.devices.diagnostics.remote_access_scope import (
    RemoteAccessScopeError,
    split_device_name,
)
from boxer_company.integrations.box_db import (
    _lookup_device_contexts_by_barcode_on_date,
    _lookup_device_contexts_by_hospital_room,
)
from boxer_company.recordings.context import RequestScopedRecordingsContext
from boxer_company.recordings.failure_analysis import SESSION_CHOICE_LIMIT
from boxer_company.recordings.query_dates import (
    _VAGUE_RECENCY,
    _DateCandidate,
    log_date_candidate,
    recording_count_dates,
)


def validate_barcode_read(
    request: CompanyAssistantRequest, *, route: str, expected_barcode: str | None, supports_day: bool = False,
) -> tuple[str, _DateCandidate] | CompanyAssistantResult:
    """영상 상세와 근거 해석은 현재 질문의 바코드 하나만 허용하고 지원하지 않는 조건은 되묻는다."""
    # 이전 스레드의 대상, 링크, 개인정보와 메타데이터만으로는 영상을 열지 않는다.
    question = _clean_message(request.question)
    barcodes = _barcodes(question)
    if len(barcodes) != 1:
        return build_message_result(
            route=route, outcome="needs_input", fallback_reason="ambiguous_request",
            body="조회할 11자리 바코드 하나를 질문에 적어줘.",
        )
    barcode = barcodes[0]
    try:
        scope = resolve_assistant_request_scope(request)
    except AssistantRequestScopeMismatch as mismatch:
        return build_scope_mismatch_result(mismatch)
    # 베이비매직은 recordings를 읽지 않지만 같은 요청의 바코드에만 접근할 수 있다.
    if barcode != scope.barcode or barcode != expected_barcode:
        return build_scope_mismatch_result(AssistantRequestScopeMismatch("barcode"))
    if error := barcode_scope_error(question, scope):
        return build_message_result(
            route=route, outcome="needs_input", fallback_reason="unsupported_recordings_scope", body=error,
        )
    # 영상 길이와 베이비매직만 특정 하루를 지원한다. 기간의 첫날만 취하거나
    # 해석할 수 없는 조건을 버려 전체 기간으로 넓히지 않는다.
    dates = recording_count_dates(question, _current_local_date())
    if dates.ambiguous or dates.end_date or (dates.target_date and not supports_day):
        return build_message_result(
            route=route, outcome="needs_input", fallback_reason="unsupported_recordings_scope",
            body="조회할 날짜를 하루로 지정해줘." if supports_day else "이 조회는 날짜 조건을 빼고 다시 물어봐줘.",
        )
    return barcode, dates


def _has_single_location(question: str, scope: AssistantRequestScope) -> bool:
    """저장 로그는 장비 한 대 또는 병실 한 곳을 지정한다. 두 조건의 일치 여부는 추측하지 않는다."""
    if scope.device_name:
        try:
            device, remaining = split_device_name(question)
        except RemoteAccessScopeError:
            return False
        if device != scope.device_name.upper() or scope.hospital_name or scope.room_name:
            return False
    elif scope.hospital_name and scope.room_name:
        if has_room_number_list(question):
            return False
        # 공통 위치 파서는 첫 병실만 반환한다. '3진료실 말고 4진료실'의 다른 조건도 검사한다.
        remaining = remove_command_location(question, scope.hospital_name, scope.room_name)
    else:
        return False
    return not has_structured_location_filter(remaining)


@dataclass(frozen=True, slots=True)
class DailyLogTargets:
    """하루의 로그 조회 대상이다. 장비 목록이 None이면 기존 바코드 매핑을 사용한다."""

    source: Literal["device", "room", "recordings", "barcode"]
    devices: list[dict[str, Any]] | None = None
    recordings: dict[str, Any] | None = None

    @property
    def is_explicit(self) -> bool:
        return self.source in {"device", "room"}

    @property
    def missing_reason(self) -> str | None:
        if self.devices != []:
            return None
        if self.source == "room":
            return "입력한 병원명/병실명으로 장비를 찾지 못했어. MDA 표시 이름과 정확히 일치하게 입력해줘"
        return "recordings 장비 매핑이 없어 2차 입력이 필요해"


def legacy_analysis_day(
    request: CompanyAssistantRequest, scope: AssistantRequestScope, *, allow_metadata: bool = False,
) -> tuple[str, bool]:
    """구버전 직접 요청과 후속도 위치를 명시하면 전체 장비의 기본 탐색 기간을 쓰지 않는다."""
    if not (scope.device_name or scope.hospital_name or scope.room_name):
        if allow_metadata:
            return _resolve_recording_failure_log_date(request)
        return _extract_log_date_with_presence(request.question)

    # MB2-1218 안의 숫자와 조회 날짜를 구분한다. 녹화 실패 후속의 별도 날짜는
    # 원문에 날짜가 없을 때만 기존 규칙으로 확인한다.
    dates = recording_count_dates(request.question, _current_local_date())
    if not _has_single_location(request.question, scope) or dates.ambiguous or dates.end_date:
        raise ValueError("분석할 장비나 병실 한 곳과 날짜 하루를 지정해줘.")
    if dates.target_date:
        return dates.target_date.isoformat(), True
    if allow_metadata:
        day, present = _resolve_recording_failure_log_date(replace(request, question=""))
        if present:
            return day, True
    raise ValueError("장비나 병실을 지정할 때는 분석할 날짜를 알려줘.")


def resolve_daily_log_targets(
    recordings: RequestScopedRecordingsContext,
    *,
    barcode: str,
    log_date: str,
    device_name: str | None,
    hospital_name: str | None,
    room_name: str | None,
) -> DailyLogTargets:
    """스캔과 오류, 녹화 실패 분석에서 같은 장비만 조회하고 같은 범위의 근거를 쓴다."""
    # 지정한 위치는 녹화 이력보다 우선한다. 다른 병원의 최근 녹화가 조회 대상이나
    # 모델 입력에 섞이지 않도록 이 경로는 장비별 당일 쿼리만 사용한다.
    if device_name:
        return DailyLogTargets("device", [{"deviceName": device_name}])
    if hospital_name and room_name:
        return DailyLogTargets("room", _lookup_device_contexts_by_hospital_room(hospital_name, room_name))

    # 바코드 단독 요청은 최근 녹화의 장비 매핑을 우선하고, 매핑이 없을 때만
    # 해당 날짜의 병원과 병실로 보완한다. 두 경우 모두 기존 병원 확장을 허용한다.
    context = recordings.get(requested_barcode=barcode)
    count = int((context.get("summary") or {}).get("recordingCount") or 0)
    if count > 0 and recordings.has_device_mapping(context):
        return DailyLogTargets("barcode", recordings=context)
    devices = _lookup_device_contexts_by_barcode_on_date(barcode, log_date) if count > 0 else []
    return DailyLogTargets("recordings", devices, context)


# 조회 의도는 이미 스킬로 정해졌다. 여기서는 선택할 세션 번호만 검증한다.
_SESSION_CONDITION = re.compile(
    r"(?:세션|session)\s*[#+-]?\s*\d|(?:\d+\s*번(?:째)?|첫(?:\s*번째)?|마지막|최신)\s*세션", re.IGNORECASE
)
_SESSION_NUMBER = re.compile(
    r"(?:세션|session)\s*#?\s*([1-9]\d*)|(?<!\d)([1-9]\d*)\s*번(?:째)?\s*세션", re.IGNORECASE
)


def _session_number(question: str, scope: AssistantRequestScope, barcode: str, day: date | None) -> int | None:
    """번호 선택에는 현재 원문의 바코드 하나와 조회일 하루가 모두 필요하다."""
    text = _clean_message(question)
    dates = log_date_candidate(text, _current_local_date())
    if (
        not day or dates.target_date != day or dates.ambiguous or dates.end_date or not dates.text
        or _barcodes(text) != (barcode,)
    ):
        return None
    # 날짜, 바코드와 검증한 위치 이외의 숫자가 남으면 '세션 1, 2'처럼 단일 번호가 아니다.
    text = text.replace(barcode, " ", 1).replace(dates.text, " ", 1)
    if scope.device_name:
        text = re.sub(re.escape(scope.device_name), " ", text, count=1, flags=re.IGNORECASE)
    elif scope.hospital_name and scope.room_name:
        text = remove_command_location(text, scope.hospital_name, scope.room_name)
    match = _SESSION_NUMBER.search(text)
    if not match:
        return None
    rest = text[:match.start()] + " " + text[match.end():]
    if re.search(r"\d|세션|session", rest, re.IGNORECASE):
        return None
    index = int(match[1] or match[2])
    return index if index <= SESSION_CHOICE_LIMIT else None


@dataclass(frozen=True, slots=True)
class InterpretedAnalysisScope:
    """서버가 허용한 분석 스킬 이름과 원문에서 검증한 바코드, 선택적인 하루를 전달한다."""

    skill: str
    barcode: str
    target_date: date | None

    def prepare_request(
        self,
        request: CompanyAssistantRequest,
        scope: AssistantRequestScope,
        *,
        route: str,
        live_enrichment_enabled: bool,
    ) -> tuple[CompanyAssistantRequest, int | None] | CompanyAssistantResult:
        """검증한 요청과 현재 발화의 세션 번호만 돌려준다. 범위가 모호하면 조회 전에 중단한다."""
        # 지정 위치 분석도 DB와 저장 로그만 쓴다. 실시간 보강과 중복 대상은 거부한다.
        if live_enrichment_enabled or not self.barcode or self.barcode != scope.barcode:
            return build_message_result(
                route=route,
                outcome="denied",
                body="바코드 기준의 저장된 녹화 기록과 로그만 분석할 수 있어",
                fallback_reason="unsupported_analysis_scope",
            )
        # 날짜를 생략하면 여러 날의 기본 범위를 조회하므로 수동 위치를 적용할 수 없다.
        # 기존 단일 분류기에는 위치 지정 권한을 추가하지 않는다.
        has_location = scope.device_name or scope.hospital_name or scope.room_name
        if (has_location or has_structured_location_filter(request.question)) and (
            request.metadata.get("route_group") != "question"
            or not self.target_date
            or not _has_single_location(request.question, scope)
        ):
            return build_message_result(
                route=route, outcome="needs_input", fallback_reason="unsupported_analysis_filter",
                body="위치를 지정하려면 바코드와 날짜 하루, 장비명 또는 병원명과 병실명을 알려줘.",
            )
        if _VAGUE_RECENCY.search(request.question):
            return build_message_result(
                route=route, outcome="needs_input", fallback_reason="unsupported_analysis_filter",
                body="분석할 바코드 하나와 날짜 하루를 알려줘.",
            )
        index = None
        if _SESSION_CONDITION.search(request.question):
            # 로그 조회는 세션 조건을 지원하지 않는다. 조건을 버리고 전체 로그를 조회하지 않는다.
            if self.skill != "recording_failure_analysis" or route != self.skill:
                return build_message_result(
                    route=route, outcome="needs_input", fallback_reason="unsupported_analysis_filter",
                    body="로그 조회는 세션 번호를 빼고 바코드 하나와 날짜 하루를 알려줘.",
                )
            index = _session_number(request.question, scope, self.barcode, self.target_date)
            if index is None:
                return build_message_result(
                    route=route, outcome="needs_input", fallback_reason="unsupported_analysis_filter",
                    body="이번 질문에 바코드 하나, 날짜 하루와 목록에 표시된 세션 번호 하나를 함께 적어줘.",
                )
        # 다른 발화나 전송 메타데이터로 장비, 일자, 세션 선택을 덮어쓰지 않는다.
        return replace(request, metadata={"barcode": self.barcode}, context_entries=()), index

    def log_date(self) -> tuple[str, bool]:
        # 날짜가 없으면 지정일 조회 대신 기존의 탐색 일수 제한을 적용한다.
        log_date = self.target_date or _current_local_date()
        return log_date.isoformat(), self.target_date is not None
