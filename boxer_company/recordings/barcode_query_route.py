from __future__ import annotations

# Read matcher와 transport source 검증은 Slack/API가 공유하는 순수 정본을 쓴다.
from boxer_company.assistant.routing.read import (
    AssistantRequestScopeMismatch,
    _BABY_MAGIC_RESULT_LINK_PATTERN,
    _extract_log_date_with_presence,
    _is_baby_ai_list_request_without_barcode,
    _is_barcode_all_recorded_dates_request,
    _is_barcode_baby_ai_list_request,
    _is_barcode_last_recorded_at_request,
    _is_barcode_video_count_request,
    _is_barcode_video_info_request,
    _is_barcode_video_length_request,
    _is_barcode_video_list_request,
    _is_barcode_video_recorded_on_date_request,
    has_structured_location_filter,
    is_safe_baby_magic_source_uri,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.routing.operations import (
    _is_barcode_pink_classification_reason_request,
    _is_barcode_validation_status_request,
    _is_recording_streaming_restore_request,
)
from boxer_company.assistant.routing.common import _current_local_date

import logging
import re
from datetime import date
from typing import Callable

import pymysql

from boxer_company.config import settings as cs
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
)
from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    build_message_result,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    SourceReference,
)
from boxer_company.recordings.context import (
    RecordingsContextBarcodeMismatch,
    RequestScopedRecordingsContext,
)
from boxer_company.recordings.query_dates import _date_candidate, recording_count_dates
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.accounts.barcode_validation import (
    _query_barcode_pink_classification_reason,
    _query_barcode_validation_status,
)
from boxer_company.integrations.box_db import (
    _query_all_recorded_dates_by_barcode,
    _query_baby_ai_list_by_barcode,
    _query_last_recorded_at_by_barcode,
    _query_recordings_count_by_barcode,
    _query_recordings_detail_by_barcode,
    _query_recordings_length_by_barcode,
    _query_recordings_length_on_date_by_barcode,
    _query_recordings_list_by_barcode,
    _query_recordings_on_date_by_barcode,
)
from boxer_company.knowledge.evidence_rules import (
    _build_company_retrieval_rules,
    _transform_company_retrieval_payload,
)
class BarcodeQueryAssistantRoute:
    name = "barcode_query"

    def __init__(
        self,
        recordings: RequestScopedRecordingsContext,
        *,
        answer_composer: CompanyEvidenceAnswerComposer | None = None,
        timeout_message: str = "AI 답변 생성 시간이 초과됐어. 잠시 후 다시 시도해줘",
        logger: logging.Logger | None = None,
    ) -> None:
        self._recordings = recordings
        self._answer_composer = answer_composer
        self._timeout_message = timeout_message
        self._logger = logger or logging.getLogger(__name__)

    def handle(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        question = request.question
        try:
            scope = resolve_assistant_request_scope(request)
            barcode = scope.barcode
        except AssistantRequestScopeMismatch as mismatch:
            return build_scope_mismatch_result(mismatch)
        try:
            self._recordings.validate_barcode(barcode)
        except RecordingsContextBarcodeMismatch:
            return build_scope_mismatch_result(
                AssistantRequestScopeMismatch("barcode")
            )

        if _is_barcode_pink_classification_reason_request(question, barcode):
            return self._run_query(
                route="barcode_pink_classification_reason",
                query=lambda: _query_barcode_pink_classification_reason(barcode or ""),
                format_error_prefix="핑크 바코드 분류 근거 확인 요청 형식 오류",
                dependency_error="핑크 바코드 분류 근거 확인 중 오류가 발생했어. DB/MDA 연결 상태를 확인해줘",
                retry_error="핑크 바코드 분류 근거 확인 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if _is_barcode_validation_status_request(question, barcode):
            return self._run_query(
                route="barcode_validation_status",
                query=lambda: _query_barcode_validation_status(barcode or ""),
                format_error_prefix="바코드 유효성 검사 확인 요청 형식 오류",
                dependency_error="바코드 유효성 검사 확인 중 오류가 발생했어. MDA 연결 상태를 확인해줘",
                retry_error="바코드 유효성 검사 확인 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if _is_recording_streaming_restore_request(question, barcode):
            # 복원은 7단계 action API 대상이므로 기존 정책 가드와 Slack 경로에 남긴다.
            return None

        if barcode and _is_barcode_video_count_request(question, barcode):
            # 한 바코드의 개수만 지원한다. 질문에 들어 있는 조건을 버리고 전체를 조회하지 않는다.
            if len(set(cs.BARCODE_PATTERN.findall(question))) > 1:
                return build_message_result(
                    route="barcode_video_count",
                    outcome="needs_input",
                    body="확인할 11자리 바코드 하나를 알려줘.",
                    fallback_reason="ambiguous_request",
                )
            if scope.hospital_name or scope.room_name or scope.device_name or has_structured_location_filter(question):
                return build_message_result(
                    route="barcode_video_count",
                    outcome="needs_input",
                    body="바코드별 개수를 보려면 병원, 병실이나 장비 조건을 빼고 다시 물어봐줘.",
                    fallback_reason="unsupported_recordings_scope",
                )
            dates = recording_count_dates(question, _current_local_date())
            if dates.ambiguous:
                return build_message_result(
                    route="barcode_video_count",
                    outcome="needs_input",
                    body="조회할 날짜 하루 또는 시작일과 종료일을 알려줘.",
                    fallback_reason="ambiguous_request",
                )
            return self.answer_video_count(request, barcode, dates.target_date, dates.end_date)

        if _is_baby_ai_list_request_without_barcode(question, barcode):
            return build_message_result(
                route="baby_ai_list",
                outcome="needs_input",
                body="베이비매직 조회는 바코드가 필요해. 예: `12345678910 베이비매직 목록`",
                fallback_reason="missing_barcode",
            )

        if _is_barcode_baby_ai_list_request(question, barcode):
            def query_baby_ai() -> str:
                target_date, has_requested_date = _extract_log_date_with_presence(
                    question
                )
                return _query_baby_ai_list_by_barcode(
                    barcode or "",
                    target_date if has_requested_date else None,
                )

            return self._run_query(
                route="barcode_baby_ai_list",
                query=query_baby_ai,
                body_builder=_to_baby_magic_commonmark,
                source_builder=_build_baby_magic_sources,
                format_error_prefix="베이비매직 목록 조회 요청 형식 오류",
                dependency_error="베이비매직 목록 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="베이비매직 목록 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if _is_barcode_video_info_request(question, barcode):
            return self._run_recordings_query(
                route="barcode_video_info",
                query=lambda context: _query_recordings_detail_by_barcode(
                    barcode or "",
                    recordings_context=context,
                ),
                dependency_error="영상 정보 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="영상 정보 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if _is_barcode_video_list_request(question, barcode):
            return self._run_recordings_query(
                route="barcode_video_list",
                query=lambda context: _query_recordings_list_by_barcode(
                    barcode or "",
                    recordings_context=context,
                ),
                dependency_error="영상 목록 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="영상 목록 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if _is_barcode_video_length_request(question, barcode):
            def query_length() -> str:
                context = self._recordings.get()
                target_date, has_requested_date = _extract_log_date_with_presence(
                    question
                )
                if has_requested_date:
                    return _query_recordings_length_on_date_by_barcode(
                        barcode or "",
                        target_date,
                        recordings_context=context,
                    )
                return _query_recordings_length_by_barcode(
                    barcode or "",
                    recordings_context=context,
                )

            return self._run_query(
                route="barcode_video_length",
                query=query_length,
                format_error_prefix="영상 길이 조회 요청 형식 오류",
                dependency_error="영상 길이 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="영상 길이 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        if _is_barcode_all_recorded_dates_request(question, barcode):
            return self._run_recordings_query(
                route="barcode_all_recorded_dates",
                query=lambda context: _query_all_recorded_dates_by_barcode(
                    barcode or "",
                    recordings_context=context,
                ),
                dependency_error="전체 녹화 날짜 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
                retry_error="전체 녹화 날짜 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )

        last_requested = _is_barcode_last_recorded_at_request(question, barcode)
        if barcode and (last_requested or _is_barcode_video_recorded_on_date_request(question, barcode)):
            day = _date_candidate(question, _current_local_date())
            if (
                day.ambiguous
                or (not last_requested and day.target_date is None)
                or len(set(cs.BARCODE_PATTERN.findall(question))) > 1
            ):
                return build_message_result(
                    route="barcode last recordedAt" if last_requested else "barcode recordedAt-on-date",
                    outcome="needs_input",
                    body="바코드 하나를 알려줘. 날짜를 지정할 땐 하루만 알려줘.",
                    fallback_reason="ambiguous_request",
                )
            if last_requested:
                return self.answer_last_recorded_at(request, barcode, day.target_date)
            assert day.target_date is not None
            return self.answer_recorded_on_date(request, barcode, day.target_date)
        return None

    # 규칙 경로와 서버가 승인한 자연어 경로에서 같은 조회 및 응답 계약을 사용한다.
    def answer_video_count(
        self,
        request: CompanyAssistantRequest,
        barcode: str,
        target_date: date | None = None,
        end_date: date | None = None,
    ) -> CompanyAssistantResult:
        def query_count() -> str:
            if target_date is not None or end_date is not None:
                # 기간 집계는 목록 캐시를 읽지 않아도 같은 요청의 바코드 경계를 지킨다.
                self._recordings.validate_barcode(barcode)
                return _query_recordings_count_by_barcode(
                    barcode,
                    target_date=target_date.isoformat() if target_date else None,
                    end_date=end_date.isoformat() if end_date else None,
                )
            return _query_recordings_count_by_barcode(
                barcode,
                recordings_context=self._recordings.get(requested_barcode=barcode),
            )

        return self._run_query(
            route="barcode_video_count",
            query=query_count,
            format_error_prefix="영상 개수 조회 요청 형식 오류",
            dependency_error="영상 개수 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
            retry_error="영상 개수 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
            request_id=request.request_id,
        )

    def answer_last_recorded_at(
        self,
        request: CompanyAssistantRequest,
        barcode: str,
        target_date: date | None = None,
    ) -> CompanyAssistantResult | None:
        if target_date is not None:
            # 지정일 결과에 다른 날의 최근 목록을 섞지 않는다.
            self._recordings.validate_barcode(barcode)
            return self._run_query(
                route="barcode last recordedAt",
                query=lambda: _query_last_recorded_at_by_barcode(
                    barcode, target_date=target_date.isoformat(),
                ),
                format_error_prefix="마지막 녹화 날짜 조회 요청 형식 오류",
                dependency_error="마지막 녹화 날짜 조회 중 DB 연결을 확인할 수 없어",
                retry_error="마지막 녹화 날짜 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                request_id=request.request_id,
            )
        return self._run_composed_recordings_query(
            request,
            barcode=barcode,
            route="barcode last recordedAt",
            evidence_route="barcode_last_recorded_at",
            query=lambda context: _query_last_recorded_at_by_barcode(
                barcode,
                recordings_context=context,
            ),
            request_evidence={
                "barcode": barcode,
                "question": request.question,
            },
            format_error_prefix="마지막 녹화 날짜 조회 요청 형식 오류",
            dependency_error="마지막 녹화 날짜 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
            retry_error="마지막 녹화 날짜 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
        )

    def answer_recorded_on_date(
        self,
        request: CompanyAssistantRequest,
        barcode: str,
        target_date: date,
    ) -> CompanyAssistantResult | None:
        # 날짜 검증은 호출자가 처리하고 기존 DB 조회 및 evidence 형식은 유지한다.
        date_string = target_date.isoformat()
        return self._run_composed_recordings_query(
            request,
            barcode=barcode,
            route="barcode recordedAt-on-date",
            evidence_route="barcode_recorded_on_date",
            query=lambda context: _query_recordings_on_date_by_barcode(
                barcode,
                date_string,
                recordings_context=context,
            ),
            request_evidence={
                "barcode": barcode,
                "question": request.question,
                "targetDate": date_string,
            },
            format_error_prefix="영상 날짜 조회 요청 형식 오류",
            dependency_error="날짜별 녹화 여부 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
            retry_error="날짜별 녹화 여부 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
        )

    def _run_composed_recordings_query(
        self,
        request: CompanyAssistantRequest,
        *,
        barcode: str,
        route: str,
        evidence_route: str,
        query: Callable[[dict], str],
        request_evidence: dict,
        format_error_prefix: str,
        dependency_error: str,
        retry_error: str,
    ) -> CompanyAssistantResult | None:
        if self._answer_composer is None:
            # 전환 중인 adapter는 composer가 없는 경우 기존 handler로 안전하게 내려간다.
            return None
        try:
            recordings_context = self._recordings.get(requested_barcode=barcode)
            fallback_text = slack_mrkdwn_to_commonmark(query(recordings_context))
            evidence_payload = {
                "route": evidence_route,
                "source": "box_db.recordings",
                "request": request_evidence,
                "queryResult": fallback_text,
            }
            self._recordings.attach_to_evidence(
                evidence_payload,
                recordings_context,
            )
            return self._answer_composer.compose(
                request,
                evidence=evidence_payload,
                policy=CompanyEvidenceAnswerPolicy(
                    route=route,
                    fallback_message=fallback_text,
                    fallback_outcome="answered",
                    fallback_on_timeout=False,
                    timeout_message=self._timeout_message,
                    include_context=True,
                    system_prompt=cs.RETRIEVAL_SYSTEM_PROMPT or None,
                    extra_rules=_build_company_retrieval_rules(
                        evidence_payload
                    ),
                    evidence_transform=_transform_company_retrieval_payload,
                    answer_validator=_is_safe_barcode_answer,
                ),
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
                "Barcode assistant dependency failed route=%s request_id=%s error_type=%s",
                route,
                request.request_id,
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
                "Barcode assistant query failed route=%s request_id=%s error_type=%s",
                route,
                request.request_id,
                type(exc).__name__,
            )
            return build_message_result(
                route=route,
                outcome="failed",
                body=retry_error,
                fallback_reason="query_error",
            )

    def _run_recordings_query(
        self,
        *,
        route: str,
        query: Callable[[dict], str],
        dependency_error: str,
        retry_error: str,
        request_id: str,
    ) -> CompanyAssistantResult:
        return self._run_query(
            route=route,
            query=lambda: query(self._recordings.get()),
            format_error_prefix="바코드 조회 요청 형식 오류",
            dependency_error=dependency_error,
            retry_error=retry_error,
            request_id=request_id,
        )

    def _run_query(
        self,
        *,
        route: str,
        query: Callable[[], str],
        format_error_prefix: str,
        dependency_error: str,
        retry_error: str,
        request_id: str,
        body_builder: Callable[[str], str] | None = None,
        source_builder: (
            Callable[[str], tuple[SourceReference, ...]] | None
        ) = None,
    ) -> CompanyAssistantResult:
        try:
            query_result = query()
            return build_message_result(
                route=route,
                outcome="answered",
                body=(body_builder or slack_mrkdwn_to_commonmark)(query_result),
                sources=(
                    source_builder(query_result)
                    if source_builder is not None
                    else ()
                ),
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
                "Barcode assistant dependency failed route=%s request_id=%s error_type=%s",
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
            # fallback query도 원인 추적이 가능하도록 내부 traceback을 보존한다.
            self._logger.exception(
                "Barcode assistant query failed route=%s request_id=%s error_type=%s",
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


def _to_baby_magic_commonmark(text: str) -> str:
    """검증된 CDN 결과만 링크로 남기고 나머지 URL 원문은 제거한다."""

    def replace_link(matched: re.Match[str]) -> str:
        if is_safe_baby_magic_source_uri(matched.group(1)):
            return matched.group(0)
        # label도 DB 결과에 포함된 문자열이므로 재사용하지 않고 고정 문구로
        # 바꿔 Markdown/Slack 자동 링크와 delimiter 주입을 함께 막는다.
        return "열기 [링크 생략]"

    return slack_mrkdwn_to_commonmark(
        _BABY_MAGIC_RESULT_LINK_PATTERN.sub(replace_link, text or "")
    )


def _build_baby_magic_sources(
    query_result: str,
) -> tuple[SourceReference, ...]:
    """고정된 공개 CDN의 credential 없는 결과 링크만 transport source로 만든다."""

    sources: list[SourceReference] = []
    seen: set[str] = set()
    for matched in _BABY_MAGIC_RESULT_LINK_PATTERN.finditer(
        query_result or ""
    ):
        uri = matched.group(1).strip()
        if uri in seen or not is_safe_baby_magic_source_uri(uri):
            continue
        seen.add(uri)
        sources.append(
            SourceReference(
                source_id=uri,
                title=f"베이비매직 결과 {len(sources) + 1}",
                uri=uri,
            )
        )
    return tuple(sources)


def _is_safe_barcode_answer(text: str) -> bool:
    lowered = (text or "").lower()
    return "다른 바코드" not in text and "다른 barcode" not in lowered


__all__ = [
    "BarcodeQueryAssistantRoute",
]
