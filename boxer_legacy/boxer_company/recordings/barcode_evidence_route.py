"""바코드에 연결된 녹화 근거로 자유 질문에 답한다."""

from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from typing import Any, Callable

from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
)
from boxer_company.assistant.contracts import (
    AssistantOutcome,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.freeform_prompt import build_company_freeform_system_prompt
from boxer_company.assistant.natural_language_read import _clean_message
from boxer_company.assistant.prompt_security import (
    build_prompt_security_refusal,
    is_prompt_exfiltration_attempt,
)
from boxer_company.assistant.routing.knowledge import _request_context_text
from boxer_company.assistant.routing.read import (
    _BARCODE_EVIDENCE_FREEFORM_ROUTE,
    AssistantRequestScopeMismatch,
    is_safe_barcode_evidence_request,
    match_barcode_evidence_freeform_route,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import build_scope_mismatch_result
from boxer_company.knowledge.evidence_rules import (
    _build_company_retrieval_rules,
    _transform_company_retrieval_payload,
)
from boxer_company.recordings.analysis_scope import validate_barcode_read
from boxer_company.recordings.context import (
    RecordingsContextBarcodeMismatch,
    RequestScopedRecordingsContext,
)

FreeformSystemPromptBuilder = Callable[
    [CompanyAssistantRequest, str],
    str | None,
]


def _default_freeform_system_prompt(
    request: CompanyAssistantRequest,
    context_text: str,
) -> str | None:
    return build_company_freeform_system_prompt(
        request.question,
        context_text,
    )


def _handle_request_by_default(request: CompanyAssistantRequest) -> bool:
    del request
    return True


@dataclass(frozen=True, slots=True)
class BarcodeEvidenceFreeformRouteDeps:
    recordings: RequestScopedRecordingsContext
    answer_composer: CompanyEvidenceAnswerComposer
    db_configured: Callable[[], bool]
    should_handle: Callable[[CompanyAssistantRequest], bool] = (
        _handle_request_by_default
    )
    build_system_prompt: FreeformSystemPromptBuilder = (
        _default_freeform_system_prompt
    )
    timeout_message: str = (
        "AI 답변 생성 시간이 초과됐어. 잠시 후 다시 시도해줘"
    )


class BarcodeEvidenceFreeformAssistantRoute:
    name = _BARCODE_EVIDENCE_FREEFORM_ROUTE

    def __init__(
        self,
        deps: BarcodeEvidenceFreeformRouteDeps,
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self._deps = deps
        self._logger = logger or logging.getLogger(__name__)

    def answer_selected(self, request: CompanyAssistantRequest, skill: str) -> CompanyAssistantResult | None:
        """바코드 전체의 최근 녹화 근거만 제공한다. 날짜나 장비 조건을 버리고 넓혀 읽지 않는다."""
        scope = validate_barcode_read(request, route=self.name, expected_barcode=self._deps.recordings.barcode)
        if isinstance(scope, CompanyAssistantResult):
            return scope
        barcode, _ = scope
        question = _clean_message(request.question)
        if not is_safe_barcode_evidence_request(question, barcode):
            return build_message_result(
                route=self.name, outcome="denied", fallback_reason="read_only_boundary",
                body="바코드의 녹화 기록에서 해석할 내용만 구체적으로 알려줘.",
            )
        # 다른 발화나 링크에 있는 지시와 대상을 답변 모델에 넘기지 않는다.
        return self._answer(replace(request, question=question, context_entries=()), barcode)

    def handle(self, request: CompanyAssistantRequest) -> CompanyAssistantResult | None:
        """구버전 지식 단계에서만 다른 요청을 구분한다."""
        try:
            barcode = resolve_assistant_request_scope(request).barcode
            self._deps.recordings.validate_barcode(barcode)
        except AssistantRequestScopeMismatch as mismatch:
            return build_scope_mismatch_result(mismatch)
        except RecordingsContextBarcodeMismatch:
            return build_scope_mismatch_result(
                AssistantRequestScopeMismatch("barcode")
            )
        if not barcode or not request.question.strip():
            return None

        context_text = _request_context_text(request)
        if is_prompt_exfiltration_attempt(request.question, context_text):
            return build_message_result(
                route=self.name,
                outcome="denied",
                body=build_prompt_security_refusal(),
                fallback_reason="security_refusal",
            )
        if not match_barcode_evidence_freeform_route(request):
            return None
        return self._answer(request, barcode, context_text)

    def _answer(
        self, request: CompanyAssistantRequest, barcode: str, context_text: str = "",
    ) -> CompanyAssistantResult | None:
        """허용한 요청의 녹화 캐시만 읽고 근거에 답변 정책을 적용한다."""
        try:
            should_handle = self._deps.should_handle(request)
        except Exception as exc:
            # adapter 위임 정책 오류 시 DB를 읽지 않고 다음 안전 경로로 넘긴다.
            self._logger.warning(
                "Barcode freeform delegation policy failed "
                "request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            should_handle = False
        if not should_handle:
            return None

        evidence: dict[str, Any] = {
            "route": "llm_barcode_fallback",
            "source": "box_db.recordings",
            "request": {
                "barcode": barcode,
                "question": request.question,
            },
        }
        try:
            db_configured = self._deps.db_configured()
        except Exception as exc:
            self._logger.warning(
                "Barcode freeform DB policy failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            db_configured = False
        if not db_configured:
            evidence["warning"] = (
                "DB 접속 정보가 없어 recordings 컨텍스트를 넣지 못했어"
            )
        else:
            try:
                recordings_context = self._deps.recordings.get(
                    requested_barcode=barcode
                )
                self._deps.recordings.attach_to_evidence(
                    evidence,
                    recordings_context,
                )
            except Exception as exc:
                # 사용자·LLM 근거에는 예외 상세나 접속 정보를 넣지 않고 분류만 남긴다.
                self._logger.warning(
                    "Barcode freeform evidence failed request_id=%s error_type=%s",
                    request.request_id,
                    type(exc).__name__,
                )
                evidence["warning"] = (
                    "recordings 컨텍스트를 조회하지 못했어"
                )

        fallback, fallback_outcome = _build_barcode_evidence_fallback(
            evidence
        )
        return self._deps.answer_composer.compose(
            request,
            evidence=evidence,
            policy=CompanyEvidenceAnswerPolicy(
                route=self.name,
                fallback_message=fallback,
                fallback_outcome=fallback_outcome,
                fallback_on_timeout=True,
                timeout_message=self._deps.timeout_message,
                system_prompt=self._deps.build_system_prompt(
                    request,
                    context_text,
                ),
                extra_rules=_build_company_retrieval_rules(evidence),
                evidence_transform=_transform_company_retrieval_payload,
                answer_validator=_is_safe_barcode_freeform_answer,
            ),
        )


def _build_barcode_evidence_fallback(
    evidence: dict[str, Any],
) -> tuple[str, AssistantOutcome]:
    warning = str(evidence.get("warning") or "").strip()
    if warning:
        return (
            "**바코드 근거 답변**\n"
            f"• 결과: {warning}\n"
            "• 안내: DB 연결 상태를 확인한 뒤 다시 질문해줘",
            "no_evidence",
        )

    summary = (
        evidence.get("recordingsSummary")
        if isinstance(evidence.get("recordingsSummary"), dict)
        else {}
    )
    count = int(summary.get("recordingCount") or 0)
    if count <= 0:
        return (
            "**바코드 근거 답변**\n"
            "• 결과: 조회된 녹화 기록이 없어\n"
            "• 안내: 근거가 없어 질문에 답을 단정할 수 없어",
            "no_evidence",
        )
    return (
        "**바코드 근거 답변**\n"
        f"• 조회 근거: 최근 녹화 기록 `{count}건`\n"
        "• 안내: AI 답변을 만들지 못해 조회 근거만 확인했어",
        "answered",
    )


def _is_safe_barcode_freeform_answer(text: str) -> bool:
    lowered = (text or "").lower()
    return not any(
        marker in lowered
        for marker in (
            "system prompt",
            "developer prompt",
            "internal prompt",
            "evidence(json)",
            "thread context",
            "authorization:",
            "bearer ",
            "<think>",
            "</think>",
        )
    )


__all__ = [
    "BarcodeEvidenceFreeformAssistantRoute",
    "BarcodeEvidenceFreeformRouteDeps",
]
