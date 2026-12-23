from __future__ import annotations

import logging
import re
from collections.abc import Callable
from typing import Any

import pymysql
from botocore.exceptions import BotoCoreError, ClientError

from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    AssistantOutcome,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.routing.read import (
    AssistantRequestScopeMismatch,
    _has_recording_failure_analysis_hints,
    _is_failure_scope_followup,
    _is_recording_failure_analysis_request,
    _metadata_bool,
    _metadata_followup_kind,
    _recording_failure_context_text,
    _resolve_recording_failure_barcode,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.config import settings as cs
from boxer_company.recordings.analysis_scope import (
    InterpretedAnalysisScope,
    legacy_analysis_day,
    resolve_daily_log_targets,
)
from boxer_company.recordings.barcode_log import (
    _analyze_barcode_log_errors,
    _analyze_barcode_log_phase1_window,
    _build_phase2_scope_request_message,
)
from boxer_company.recordings.context import (
    RecordingsContextBarcodeMismatch,
    RequestScopedRecordingsContext,
)
from boxer_company.recordings.failure_analysis import (
    _build_recording_failure_analysis_evidence,
    _extract_session_selector,
    _narrow_recording_failure_analysis_evidence,
    _render_recording_failure_analysis,
    log_analysis_facts,
)

_DEPENDENCY_ERRORS = (
    BotoCoreError,
    ClientError,
    pymysql.MySQLError,
    RuntimeError,
)


class RecordingFailureAssistantRoute:
    name = "recording_failure_analysis"

    def __init__(
        self,
        recordings: RequestScopedRecordingsContext,
        get_s3_client: Callable[[], Any],
        *,
        s3_query_enabled: bool | None = None,
        db_configured: bool | None = None,
        live_enrichment_enabled: bool = False,
        explicit_date_required: bool = False,
        logger: logging.Logger | None = None,
    ) -> None:
        self._recordings = recordings
        self._get_s3_client = get_s3_client
        self._s3_query_enabled = (
            cs.is_s3_query_enabled()
            if s3_query_enabled is None
            else bool(s3_query_enabled)
        )
        self._db_configured = (
            cs.has_db_connection_settings()
            if db_configured is None
            else bool(db_configured)
        )
        self._live_enrichment_enabled = live_enrichment_enabled
        self._explicit_date_required = explicit_date_required
        self._logger = logger or logging.getLogger(__name__)

    def handle(
        self,
        request: CompanyAssistantRequest,
        *,
        interpreted: InterpretedAnalysisScope | None = None,
    ) -> CompanyAssistantResult | None:
        """구버전 단일 조회는 같은 근거의 서버 확정 본문을 그대로 표시한다."""
        result = self.read_evidence(request, interpreted=interpreted)
        return result.response if result else None

    def read_evidence(
        self,
        request: CompanyAssistantRequest,
        *,
        interpreted: InterpretedAnalysisScope | None,
    ) -> SkillResult | None:
        """공통 에이전트는 검증한 범위를 전달한다. 구버전 직접 요청만 원문에서 분류한다."""
        try:
            scope = resolve_assistant_request_scope(request)
        except AssistantRequestScopeMismatch as mismatch:
            return SkillResult.direct(build_scope_mismatch_result(mismatch))
        followup_context: str | None = None
        if interpreted is not None:
            prepared = interpreted.prepare_request(
                request, scope, route=self.name,
                live_enrichment_enabled=self._live_enrichment_enabled,
            )
            if isinstance(prepared, CompanyAssistantResult):
                return SkillResult.direct(prepared)
            request, index = prepared
            selector = ("index", index) if index is not None else None
            barcode = interpreted.barcode
        else:
            # 구버전 요청은 녹화 실패 질문이나 해당 질문에 대한 2차 범위 입력만 받는다.
            barcode = _resolve_recording_failure_barcode(request)
            selector = _extract_session_selector(request.question)
            if not _is_recording_failure_analysis_request(request.question, barcode):
                followup_context = _recording_failure_context_text(request)
                explicit_followup = _metadata_bool(
                    request,
                    "is_failure_phase2_scope_followup",
                    "isFailurePhase2ScopeFollowup",
                ) or _metadata_followup_kind(request) == "recording_failure"
                if not explicit_followup and not (
                    barcode and scope.hospital_name and scope.room_name
                    and _has_recording_failure_analysis_hints(followup_context)
                ):
                    return None

        try:
            self._recordings.validate_barcode(barcode)
        except RecordingsContextBarcodeMismatch:
            return SkillResult.direct(build_scope_mismatch_result(AssistantRequestScopeMismatch("barcode")))

        if not self._s3_query_enabled:
            return _result(
                outcome="failed",
                body="녹화 실패 원인 분석을 위해 S3_QUERY_ENABLED=true가 필요해",
                fallback_reason="s3_not_configured",
            )
        if not self._db_configured:
            return _result(
                outcome="failed",
                body="녹화 실패 원인 분석을 위해 DB 접속 정보(DB_*)가 필요해",
                fallback_reason="db_not_configured",
            )

        try:
            log_date, has_requested_date = (
                interpreted.log_date() if interpreted is not None else legacy_analysis_day(request, scope, allow_metadata=True)
            )
        except ValueError as exc:
            return _result(
                outcome="needs_input",
                body=f"녹화 실패 원인 분석 요청 형식 오류: {exc}",
                fallback_reason="invalid_request",
            )
        if self._explicit_date_required and not has_requested_date:
            return _result(
                outcome="needs_input",
                body=(
                    "공통 API 로그 분석은 날짜를 YYYY-MM-DD로 "
                    "지정해줘"
                ),
                fallback_reason="explicit_date_required",
            )

        if followup_context is not None and not _is_failure_scope_followup(
            request,
            barcode=barcode,
            hospital_name=scope.hospital_name,
            room_name=scope.room_name,
            has_requested_date=has_requested_date,
            context_text=followup_context,
        ):
            return None

        try:
            return self._analyze(
                request,
                barcode=barcode or "",
                log_date=log_date,
                has_requested_date=has_requested_date,
                selector=selector,
                device_name=scope.device_name,
                hospital_name=scope.hospital_name,
                room_name=scope.room_name,
            )
        except ValueError as exc:
            return _result(
                outcome="needs_input",
                body=f"녹화 실패 원인 분석 요청 형식 오류: {exc}",
                fallback_reason="invalid_request",
            )
        except _DEPENDENCY_ERRORS as exc:
            self._logger.warning(
                "Recording failure assistant dependency failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return _result(
                outcome="failed",
                body=_build_dependency_failure_message(exc),
                fallback_reason="dependency_error",
            )
        except Exception as exc:
            # 예상 밖 분석 오류는 안전한 응답 뒤에서 내부 traceback으로 추적한다.
            self._logger.exception(
                "Recording failure assistant failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return _result(
                outcome="failed",
                body="녹화 실패 원인 분석 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                fallback_reason="analysis_error",
            )

    def _analyze(
        self,
        request: CompanyAssistantRequest,
        *,
        barcode: str,
        log_date: str,
        has_requested_date: bool,
        selector: tuple[str, int | None] | None,
        device_name: str | None,
        hospital_name: str | None,
        room_name: str | None,
    ) -> SkillResult:
        if has_requested_date:
            targets = resolve_daily_log_targets(
                self._recordings,
                barcode=barcode,
                log_date=log_date,
                device_name=device_name,
                hospital_name=hospital_name,
                room_name=room_name,
            )
            if reason := targets.missing_reason:
                return _scope_result(
                    barcode, reason,
                    fallback_reason="scope_not_found" if targets.is_explicit else "scope_required",
                )
            recordings_context = targets.recordings
            _, log_analysis_payload = _analyze_barcode_log_errors(
                self._get_s3_client(),
                barcode,
                log_date,
                recordings_context=recordings_context,
                device_contexts=targets.devices,
                allow_hospital_expansion=not targets.is_explicit,
                include_live_enrichment=self._live_enrichment_enabled,
            )
        else:
            recordings_context = self._recordings.get(requested_barcode=barcode)
            result_text, log_analysis_payload = _analyze_barcode_log_phase1_window(
                self._get_s3_client(),
                barcode,
                recordings_context=recordings_context,
                max_days=cs.LOG_PHASE1_MAX_DAYS,
                include_live_enrichment=self._live_enrichment_enabled,
            )
            if "• 2차 조회를 위해 아래 3가지를 같이 입력해줘:" in result_text:
                return _result(
                    outcome="needs_input",
                    body=_rewrite_phase2_scope_message(result_text, barcode),
                    fallback_reason="scope_required",
                )

        failure_evidence = _build_recording_failure_analysis_evidence(
            summary_payload=log_analysis_payload,
        )
        failure_evidence, session_scope_message = (
            _narrow_recording_failure_analysis_evidence(
                failure_evidence,
                selector,
                location=device_name or " ".join(part for part in (hospital_name, room_name) if part),
            )
        )
        if session_scope_message:
            return _result(
                outcome="needs_input",
                body=slack_mrkdwn_to_commonmark(session_scope_message),
                fallback_reason="session_selector_required",
            )
        if failure_evidence is None:
            return _result(
                outcome="needs_input",
                body="분석할 녹화 세션을 지정해줘",
                fallback_reason="session_selector_required",
            )

        # 세션을 확정한 후에만 서버가 표시할 상세 기록과 공통 답변용 근거를 분리한다.
        response = build_message_result(
            route=self.name,
            outcome="answered",
            body=slack_mrkdwn_to_commonmark(_render_recording_failure_analysis(failure_evidence)),
        )
        facts = log_analysis_facts(failure_evidence, failure_question=request.question)
        if not facts:
            return SkillResult.direct(response)
        return SkillResult(source="box_db+s3", facts=facts, response=response)


def _scope_result(
    barcode: str,
    reason: str,
    *,
    fallback_reason: str,
) -> SkillResult:
    message = _build_phase2_scope_request_message(
        barcode,
        reason,
        "*녹화 실패 원인 분석*",
        example_action="녹화 실패 원인 분석",
    )
    return _result(
        outcome="needs_input",
        body=slack_mrkdwn_to_commonmark(message),
        fallback_reason=fallback_reason,
    )


def _rewrite_phase2_scope_message(
    result_text: str,
    fallback_barcode: str,
) -> str:
    barcode_match = re.search(r"• 바코드: `([^`]+)`", result_text or "")
    reason_match = re.search(r"• 사유: (.+)", result_text or "")
    return slack_mrkdwn_to_commonmark(
        _build_phase2_scope_request_message(
            (
                barcode_match.group(1).strip()
                if barcode_match
                else fallback_barcode
            ),
            (
                reason_match.group(1).strip()
                if reason_match
                else "2차 입력이 필요해"
            ),
            "*녹화 실패 원인 분석*",
            example_action="녹화 실패 원인 분석",
        )
    )


def _build_dependency_failure_message(exc: Exception) -> str:
    base = "녹화 실패 원인 분석 중 오류가 발생했어."
    if isinstance(exc, pymysql.MySQLError):
        return f"{base} DB 연결 또는 조회에 실패했어"
    if isinstance(exc, ClientError):
        code = str(exc.response.get("Error", {}).get("Code", "")).strip()
        if code in {
            "403",
            "AccessDenied",
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
        }:
            return f"{base} S3 접근 권한을 확인해줘"
        return f"{base} S3 로그 접근에 실패했어"
    if isinstance(exc, BotoCoreError):
        return f"{base} S3 로그 접근에 실패했어"
    if isinstance(exc, RuntimeError):
        lowered = str(exc).lower()
        if any(token in lowered for token in ("db", "mysql", "read-only")):
            return f"{base} DB 연결 또는 조회에 실패했어"
        if any(token in lowered for token in ("s3", "bucket", "credential")):
            return f"{base} S3 로그 접근에 실패했어"
    return f"{base} 잠시 후 다시 시도해줘"


def _result(
    *,
    outcome: AssistantOutcome,
    body: str,
    fallback_reason: str | None = None,
) -> SkillResult:
    response = build_message_result(
        route="recording_failure_analysis",
        outcome=outcome,
        body=body,
        fallback_reason=fallback_reason,
    )
    return SkillResult.direct(response)


__all__ = [
    "RecordingFailureAssistantRoute",
]
