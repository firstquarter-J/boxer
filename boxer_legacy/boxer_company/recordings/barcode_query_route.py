from __future__ import annotations

import logging
import re
from collections.abc import Callable
from datetime import date

import pymysql

from boxer_company.accounts.barcode_validation import (
    _query_barcode_pink_classification_reason,
    _query_barcode_validation_status,
)
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
)
from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    SourceReference,
    build_message_result,
)
from boxer_company.assistant.routing.common import _current_local_date
from boxer_company.assistant.routing.operations import (
    _is_barcode_pink_classification_reason_request,
    _is_barcode_validation_status_request,
    _is_recording_streaming_restore_request,
)

# Read matcher와 transport source 검증은 Slack/API가 공유하는 순수 정본을 쓴다.
from boxer_company.assistant.routing.read import (
    _BABY_MAGIC_RESULT_LINK_PATTERN,
    AssistantRequestScopeMismatch,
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
    barcode_scope_error,
    is_safe_baby_magic_source_uri,
    match_barcode_query_route,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.assistant.transport_contracts import AGENT_READ_ROUTE
from boxer_company.config import settings as cs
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
from boxer_company.recordings.analysis_scope import validate_barcode_read
from boxer_company.recordings.context import (
    RecordingsContextBarcodeMismatch,
    RequestScopedRecordingsContext,
)
from boxer_company.recordings.query_dates import (
    _date_candidate,
    _DateCandidate,
    recording_count_dates,
)

# 기존 handle의 판정 순서와 응답 이름을 유지한다. 일반 질문은 서버에서 허용한
# 이름만 대조하며 아래의 표현별 판정 함수나 MDA, 복구 실행기로 다시 보내지 않는다.
_DETAIL_QUERIES = {
    "baby_ai_list": (_is_barcode_baby_ai_list_request, "barcode_baby_ai_list", "베이비매직 목록"),
    "video_info": (_is_barcode_video_info_request, "barcode_video_info", "영상 정보"),
    "video_list": (_is_barcode_video_list_request, "barcode_video_list", "영상 목록"),
    "video_length": (_is_barcode_video_length_request, "barcode_video_length", "영상 길이"),
    "recording_dates": (_is_barcode_all_recorded_dates_request, "barcode_all_recorded_dates", "전체 녹화 날짜"),
}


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

        # 구버전의 집계와 상세도 같은 범위를 지킨다. 분석 등 다른 경로의
        # 질문까지 막지 않도록 실제 바코드 조회로 분류된 경우에만 되묻는다.
        if barcode and (error := barcode_scope_error(question, scope)):
            route = match_barcode_query_route(request)
            if not route:
                return None
            return build_message_result(
                route=route, outcome="needs_input", body=error, fallback_reason="unsupported_recordings_scope",
            )

        if barcode and _is_barcode_video_count_request(question, barcode):
            # 한 바코드의 개수만 지원한다. 질문에 들어 있는 조건을 버리고 전체를 조회하지 않는다.
            if len(set(cs.BARCODE_PATTERN.findall(question))) > 1:
                return build_message_result(
                    route="barcode_video_count",
                    outcome="needs_input",
                    body="확인할 11자리 바코드 하나를 알려줘.",
                    fallback_reason="ambiguous_request",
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

        if barcode:
            for tool, (matches, _, _) in _DETAIL_QUERIES.items():
                if matches(question, barcode):
                    return self._run_details(request, tool, barcode)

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

    def answer_selected(
        self, request: CompanyAssistantRequest, skill: str,
    ) -> CompanyAssistantResult:
        """LLM이 선택한 단일 조회의 대상과 조건을 원문에서 검증한 뒤 기존 DB 읽기만 실행한다."""
        if skill not in _DETAIL_QUERIES:
            return build_message_result(
                route=AGENT_READ_ROUTE, outcome="denied", fallback_reason="unsupported_detail_tool",
                body="지원하는 영상 조회 항목을 알려줘.",
            )
        scope = validate_barcode_read(
            request, route=_DETAIL_QUERIES[skill][1], expected_barcode=self._recordings.barcode,
            supports_day=skill in {"video_length", "baby_ai_list"},
        )
        if isinstance(scope, CompanyAssistantResult):
            return scope
        barcode, dates = scope
        return self._run_details(request, skill, barcode, dates)

    def _run_details(
        self, request: CompanyAssistantRequest, tool: str, barcode: str, dates: _DateCandidate | None = None,
    ) -> CompanyAssistantResult:
        """두 경로에서 조회 본문, 응답 이름, 오류 처리와 베이비매직 링크 검증을 공유한다."""
        _, route, title = _DETAIL_QUERIES[tool]

        def target_day() -> str | None:
            # 기존 경로의 날짜 파싱 오류는 _run_query가 기존 안내 문구로 바꾼다.
            if dates is not None:
                return dates.target_date.isoformat() if dates.target_date else None
            day, specified = _extract_log_date_with_presence(request.question)
            return day if specified else None

        def query() -> str:
            if tool == "baby_ai_list":
                return _query_baby_ai_list_by_barcode(barcode, target_day())
            context = self._recordings.get(requested_barcode=barcode)
            if tool == "video_length":
                if day := target_day():
                    return _query_recordings_length_on_date_by_barcode(barcode, day, recordings_context=context)
                return _query_recordings_length_by_barcode(barcode, recordings_context=context)
            read = {
                "video_info": _query_recordings_detail_by_barcode,
                "video_list": _query_recordings_list_by_barcode,
                "recording_dates": _query_all_recorded_dates_by_barcode,
            }[tool]
            return read(barcode, recordings_context=context)

        baby_ai = tool == "baby_ai_list"
        error_title = title if baby_ai or tool == "video_length" else "바코드"
        return self._run_query(
            route=route, query=query, request_id=request.request_id,
            body_builder=_to_baby_magic_commonmark if baby_ai else None,
            source_builder=_build_baby_magic_sources if baby_ai else None,
            format_error_prefix=f"{error_title} 조회 요청 형식 오류",
            dependency_error=f"{title} 조회 중 오류가 발생했어. DB 연결 정보와 네트워크 상태를 확인해줘",
            retry_error=f"{title} 조회 중 오류가 발생했어. 잠시 후 다시 시도해줘",
        )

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
