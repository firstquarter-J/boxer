"""바코드에 연결된 녹화 근거로 자유 질문에 답한다."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from boxer.core.redaction import mask_contact_text
from boxer_company.assistant.agent.context import model_text
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
    EvidenceAnswer,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.freeform_prompt import build_company_freeform_system_prompt
from boxer_company.assistant.natural_language_read import _barcodes, _clean_message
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
from boxer_company.knowledge.answer_safety import is_safe_agent_answer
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
        """기존 직접 호출에서만 조회와 답변 작성을 함께 마친다."""
        answer = self.read_selected(request, skill)
        return answer.resolve() if isinstance(answer, EvidenceAnswer) else answer

    def read_selected(
        self, request: CompanyAssistantRequest, skill: str,
    ) -> EvidenceAnswer | CompanyAssistantResult | None:
        """바코드 전체의 최근 녹화 근거만 제공한다. 날짜나 장비 조건을 버리고 넓혀 읽지 않는다."""
        if skill != self.name:
            return None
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
        return self._read_evidence(replace(request, question=question, context_entries=()), barcode)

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
        answer = self._read_evidence(request, barcode)
        return answer.resolve() if isinstance(answer, EvidenceAnswer) else answer

    def _read_evidence(
        self, request: CompanyAssistantRequest, barcode: str,
    ) -> EvidenceAnswer | CompanyAssistantResult | None:
        """허용된 요청의 녹화 캐시만 읽고 공통 답변 단계에 사용할 근거와 정책을 반환한다."""
        try:
            should_handle = self._deps.should_handle(request)
        except Exception as exc:  # noqa: BLE001 - 외부 위임 정책이 실패하면 DB를 읽지 않는다.
            self._logger.warning(
                "Barcode freeform delegation policy failed "
                "request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            should_handle = False
        if not should_handle:
            return None

        try:
            if not self._deps.db_configured():
                return self._unavailable("DB 접속 정보가 없어 recordings 컨텍스트를 넣지 못했어")
            context = self._deps.recordings.get(requested_barcode=barcode)
            count = context["summary"]["recordingCount"]
            if type(count) is not int or count < 0:
                raise ValueError("invalid_recording_count")
            evidence = _recording_evidence(context)
        except Exception as exc:  # noqa: BLE001 - 외부 조회 예외의 접속 정보와 원문은 기록하지 않는다.
            self._logger.warning(
                "Barcode freeform evidence failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return self._unavailable("recordings 컨텍스트를 조회하지 못했어")

        # 집계가 실제로 0건일 때만 기록이 없다고 안내한다. 모델에 추정을 맡기지 않는다.
        if count == 0:
            return build_message_result(
                route=self.name, outcome="no_evidence", fallback_reason="no_recordings",
                body=(
                    "**바코드 근거 답변**\n"
                    "• 결과: 조회된 녹화 기록이 없어\n"
                    "• 안내: 근거가 없어 질문에 답을 단정할 수 없어"
                ),
            )
        # 다른 발화나 메타데이터에서만 보이는 번호는 표시하지 않는다. 현재 질문에서
        # 검증한 번호만 서버가 붙이고 모델은 가린 질문과 필요한 녹화값만 본다.
        label = f"`{barcode}`" if _barcodes(_clean_message(request.question)) == (barcode,) else ""
        masked = replace(request, question=mask_contact_text(model_text(request.question)), context_entries=())

        def finish(result: CompanyAssistantResult) -> CompanyAssistantResult:
            if not label or result.outcome != "answered":
                return result
            message, = result.messages
            return replace(result, messages=(replace(message, body=f"{label}\n{message.body}"),))

        return EvidenceAnswer(
            self._deps.answer_composer, masked,
            evidence=evidence,
            policy=CompanyEvidenceAnswerPolicy(
                route=self.name,
                fallback_message=(
                    "**바코드 근거 답변**\n"
                    f"• 조회 근거: 녹화 기록 `{count}건`\n"
                    "• 안내: AI 답변을 만들지 못해 조회 근거만 확인했어"
                ),
                fallback_on_timeout=True,
                timeout_message=self._deps.timeout_message,
                include_context=False,
                system_prompt=self._deps.build_system_prompt(masked, ""),
                extra_rules=(
                    "질문의 녹화 기록만 근거로 설명해. 번호와 가림 표시는 서버가 처리하니 답변에 쓰지 마. "
                    "전체 건수와 최근 상세 기록의 범위를 구분하고, 기록만으로 알 수 없는 원인은 단정하지 마."
                ),
                answer_validator=is_safe_agent_answer,
            ),
            finish=finish,
        )

    def _unavailable(self, warning: str) -> CompanyAssistantResult:
        """조회 실패는 집계 없음과 구분하고 예외 원문을 응답에 넣지 않는다."""
        return build_message_result(
            route=self.name, outcome="failed", fallback_reason="recordings_unavailable",
            body=(
                "**바코드 근거 답변**\n"
                f"• 결과: {warning}\n"
                "• 안내: DB 연결 상태를 확인한 뒤 다시 질문해줘"
            ),
        )


def _recording_evidence(context: dict[str, Any]) -> dict[str, Any]:
    """원본 캐시는 보존하고 촬영 간격, 영상 길이와 상태를 해석할 값만 복사한다."""
    # 공통 상세 조회의 식별자와 병원명은 이 답변에 필요하지 않다. 행 순서, 전체 기간
    # 요약과 최근 목록의 잘림 여부는 해석 범위에 영향을 주므로 함께 보존한다.
    summary = context["summary"]
    return {
        "route": "llm_barcode_fallback",
        "source": "box_db.recordings",
        "recordingsSummary": {
            key: summary.get(key) for key in ("recordingCount", "firstRecordedAt", "lastRecordedAt")
        },
        "recordingsContextLimit": context.get("limit"),
        "recordingsHasMore": context.get("has_more"),
        "recordingsRows": [
            {key: row.get(key) for key in ("recordedAt", "createdAt", "videoLength", "streamingStatus")}
            for row in context.get("rows") or [] if isinstance(row, dict)
        ],
    }


__all__ = [
    "BarcodeEvidenceFreeformAssistantRoute",
    "BarcodeEvidenceFreeformRouteDeps",
]
