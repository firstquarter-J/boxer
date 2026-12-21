from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import replace

import pymysql

from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import (
    _ALL_RECORDINGS,
    _RECORDING_CUE,
    _REFERENCE_CUE,
    _clean_message,
)
from boxer_company.assistant.routing.common import same_actor_messages
from boxer_company.assistant.routing.read import (
    _DEVICE_TERM,
    AssistantRequestScopeMismatch,
    _build_structured_query_match,
    _extract_leading_hospital_scope,
    _is_weekly_recordings_report_request,
    _StructuredQueryMatch,
    has_recording_status_filter,
    has_structured_location_filter,
)
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.assistant.structured_read import (
    _MEDIA_FILTER,
    STRUCTURED_SCOPE_PROMPTS,
    build_selected_query_match,
)
from boxer_company.config.settings import BARCODE_PATTERN
from boxer_company.integrations.box_db import (
    _query_devices_by_filters,
    _query_hospital_rooms_by_filters,
    _query_hospitals_by_filters,
    _query_recordings_by_filters,
    _query_recordings_count_by_barcode,
    _query_ultrasound_captures_by_filters,
)


class StructuredAssistantRoute:
    name = "structured"

    def __init__(
        self,
        *,
        is_weekly_report_request: Callable[..., bool] = (
            _is_weekly_recordings_report_request
        ),
        device_filter_enabled: bool = True,
        device_live_enrichment_enabled: bool = True,
        logger: logging.Logger | None = None,
    ) -> None:
        self._is_weekly_report_request = is_weekly_report_request
        self._device_filter_enabled = device_filter_enabled
        self._device_live_enrichment_enabled = (
            device_live_enrichment_enabled
        )
        self._logger = logger or logging.getLogger(__name__)

    def handle(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        try:
            matched = _build_structured_query_match(
                request,
                is_weekly_report_request=self._is_weekly_report_request,
            )
        except AssistantRequestScopeMismatch as mismatch:
            return build_scope_mismatch_result(mismatch)
        if matched is None:
            return None
        # 구버전의 날짜, 병원별 조회도 처리하지 못하는 장비나 성공 여부를 버리지 않는다.
        if matched.route in {"recordings_filter", "ultrasound_captures_filter"} and (
            matched.device_name or matched.device_seq is not None
            or _DEVICE_TERM.search(request.question) or has_recording_status_filter(request.question)
        ):
            return build_message_result(
                route=matched.route, outcome="needs_input", fallback_reason="unsupported_structured_scope",
                body="장비 조건과 녹화, 업로드의 성공 여부를 빼고 다시 물어봐줘.",
            )
        return self._answer_matched(request, matched)

    def answer_selected(
        self, request: CompanyAssistantRequest, skill: str,
    ) -> CompanyAssistantResult | None:
        """모델이 고른 조회 종류와 원문의 조건을 검증하고 해당 DB 조회 한 개만 실행한다."""
        # 링크나 슬랙 식별자는 모델에 전달되지 않으므로 그 안의 값도 조회 조건으로 쓰지 않는다.
        request = replace(request, question=_clean_message(request.question))
        try:
            matched = build_selected_query_match(request, skill)
        except AssistantRequestScopeMismatch as mismatch:
            return build_scope_mismatch_result(mismatch)
        if matched is None or _missing_media_target(request, matched):
            return build_message_result(
                route="natural_language_read",
                outcome="needs_input",
                body=STRUCTURED_SCOPE_PROMPTS.get(skill.partition("_")[0], "조회 조건을 다시 확인해줘."),
                fallback_reason="unsupported_structured_scope",
            )
        return self._answer_matched(request, matched)

    def _answer_matched(
        self,
        request: CompanyAssistantRequest,
        matched: _StructuredQueryMatch,
    ) -> CompanyAssistantResult | None:
        """규칙과 자연어에서 서버가 확정한 조건을 같은 DB 조회와 응답으로 연결한다."""
        if (
            matched.route == "devices_filter"
            and not self._device_filter_enabled
        ):
            # 기존 장비 상세 보강은 MDA SSH open mutation과 실제 SSH 연결로
            # 이어질 수 있어 순수 DB 경로로 분리되기 전에는 API runtime이 막는다.
            return build_message_result(
                route="unsupported_device_enrichment",
                outcome="denied",
                body=(
                    "장비 상세 조회는 읽기 전용 API에서 "
                    "지원하지 않아"
                ),
                fallback_reason="read_only_boundary",
            )

        if matched.route == "hospitals_filter":
            return self._run_query(
                route="hospitals_filter",
                query=lambda: _raise_or_call(
                    matched.date_error,
                    lambda: _query_hospitals_by_filters(
                        hospital_name=matched.hospital_name,
                        hospital_seq=matched.hospital_seq,
                        target_date=matched.target_date,
                        target_year=matched.target_year,
                        count_only=matched.count_only,
                    ),
                ),
                format_error_prefix="병원 조회 요청 형식 오류",
                dependency_error="병원 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="병원 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if matched.route == "hospital_rooms_filter":
            return self._run_query(
                route="hospital_rooms_filter",
                query=lambda: _query_hospital_rooms_by_filters(
                    hospital_name=matched.hospital_name,
                    room_name=matched.room_name,
                    hospital_seq=matched.hospital_seq,
                    hospital_room_seq=matched.hospital_room_seq,
                    count_only=matched.count_only,
                ),
                format_error_prefix="병실 조회 요청 형식 오류",
                dependency_error="병실 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="병실 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if matched.route == "devices_filter":
            return self._run_query(
                route="devices_filter",
                query=lambda: _query_devices_by_filters(
                    device_name=matched.device_name,
                    device_seq=matched.device_seq,
                    hospital_name=matched.hospital_name,
                    room_name=matched.room_name,
                    hospital_seq=matched.hospital_seq,
                    hospital_room_seq=matched.hospital_room_seq,
                    status=matched.device_status,
                    active_flag=matched.active_flag,
                    install_flag=matched.install_flag,
                    count_only=matched.count_only,
                    # 수량/존재는 로컬 런타임에서도 장비 접속 없이 DB 집계만 실행한다.
                    include_live_enrichment=self._device_live_enrichment_enabled and not matched.count_only,
                ),
                format_error_prefix="장비 조회 요청 형식 오류",
                dependency_error="장비 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="장비 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if matched.route == "ultrasound_captures_filter":
            return self._run_query(
                route="ultrasound_captures_filter",
                query=lambda: _raise_or_call(
                    matched.date_error,
                    lambda: _query_ultrasound_captures_by_filters(
                        barcode=matched.barcode,
                        target_date=matched.target_date,
                        target_year=matched.target_year,
                        hospital_name=matched.hospital_name,
                        room_name=matched.room_name,
                        hospital_seq=matched.hospital_seq,
                        hospital_room_seq=matched.hospital_room_seq,
                        count_only=matched.count_only,
                    ),
                ),
                format_error_prefix="캡처 조회 요청 형식 오류",
                dependency_error="캡처 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="캡처 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if matched.route == "recordings_filter":
            return self._run_query(
                route="recordings_filter",
                query=lambda: _query_recordings(request.question, matched),
                format_error_prefix="영상 조회 요청 형식 오류",
                dependency_error="영상 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="영상 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )
        return None

    def _run_query(
        self,
        *,
        route: str,
        query: Callable[[], str],
        format_error_prefix: str,
        dependency_error: str,
        retry_error: str,
        request_id: str,
    ) -> CompanyAssistantResult:
        try:
            return build_message_result(
                route=route,
                outcome="answered",
                body=slack_mrkdwn_to_commonmark(query()),
            )
        except ValueError as exc:
            return build_message_result(
                route=route,
                outcome="needs_input",
                body=f"{format_error_prefix}: {exc}",
                fallback_reason="invalid_request",
            )
        except (pymysql.MySQLError, RuntimeError) as exc:
            self._logger.warning(
                "Structured assistant dependency failed route=%s request_id=%s error_type=%s",
                route,
                request_id,
                type(exc).__name__,
            )
            return build_message_result(
                route=route,
                outcome="failed",
                body=dependency_error,
                fallback_reason="dependency_error",
            )
        except Exception as exc:
            # 예상 밖 query 오류는 사용자 응답과 분리해 내부 traceback을 남긴다.
            self._logger.exception(
                "Structured assistant query failed route=%s request_id=%s error_type=%s",
                route,
                request_id,
                type(exc).__name__,
            )
            return build_message_result(
                route=route,
                outcome="failed",
                body=retry_error,
                fallback_reason="query_error",
            )


def _missing_media_target(request: CompanyAssistantRequest, matched: _StructuredQueryMatch) -> bool:
    """대상이나 날짜만 바꾼 후속 질문에서 이전 조회 조건을 조용히 버리지 않는다."""
    if matched.route not in {"recordings_filter", "ultrasound_captures_filter"}:
        return False
    has_target = bool(
        matched.barcode or matched.hospital_name or matched.room_name
        or matched.hospital_seq is not None or matched.hospital_room_seq is not None
    )
    reference = _REFERENCE_CUE.search(request.question)
    # 대상을 지정한 독립 질문에는 앞선 조건을 적용하지 않는다.
    if has_target and not reference and _MEDIA_FILTER.search(request.question):
        return False
    if not has_target and reference and not _ALL_RECORDINGS.search(request.question):
        return True
    previous = next(same_actor_messages(request), None)
    if not previous:
        return False
    # 이전 발화는 대상 누락을 확인할 때만 쓴다. 과거의 이름이나 번호로 자동 조회하지 않는다.
    text = _clean_message(previous["text"])
    # 로그인 실패처럼 무관한 상태는 건너뛰되 식별자나 위치는 기존대로 보호한다.
    media_context = bool(_RECORDING_CUE.search(text) or _MEDIA_FILTER.search(text))
    if media_context and has_recording_status_filter(text) and not _ALL_RECORDINGS.search(request.question):
        return True
    return not has_target and bool(
        BARCODE_PATTERN.search(text) or has_structured_location_filter(text, include_device_terms=media_context)
        or _extract_leading_hospital_scope(text)
    )


def _query_recordings(question: str, matched: _StructuredQueryMatch) -> str:
    # 슬랙은 날짜가 있는 영상 개수를 이 경로에서 먼저 처리한다. 첫 날짜만
    # 남는 일반 필터 대신 바코드 조회와 같은 기간 검증 및 집계를 적용한다.
    if matched.date_error:
        raise matched.date_error
    if matched.barcode and matched.count_only:
        if len(set(BARCODE_PATTERN.findall(question))) > 1:
            raise ValueError("확인할 11자리 바코드 하나를 알려줘")
        if matched.device_name or matched.device_seq is not None:
            raise ValueError("바코드별 개수는 장비 조건 없이 물어봐줘")
        has_location = (
            matched.hospital_name or matched.room_name
            or matched.hospital_seq is not None or matched.hospital_room_seq is not None
        )
        if matched.target_date and not has_location:
            return _query_recordings_count_by_barcode(
                matched.barcode, target_date=matched.target_date, end_date=matched.end_date,
            )
        if matched.end_date:
            raise ValueError("병원이나 병실까지 지정할 때는 날짜를 하루로 알려줘")
    return _query_recordings_by_filters(
        barcode=matched.barcode,
        target_date=matched.target_date,
        target_year=matched.target_year,
        hospital_name=matched.hospital_name,
        room_name=matched.room_name,
        hospital_seq=matched.hospital_seq,
        hospital_room_seq=matched.hospital_room_seq,
        count_only=matched.count_only,
    )


def _raise_or_call(
    error: ValueError | None,
    query: Callable[[], str],
) -> str:
    if error is not None:
        raise error
    return query()


__all__ = [
    "StructuredAssistantRoute",
]
