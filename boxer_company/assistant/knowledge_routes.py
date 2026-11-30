"""채널 공통 읽기 라우트의 의존성과 실행 순서를 조립한다."""

from __future__ import annotations

from dataclasses import dataclass
import logging
from typing import Any, Callable

from boxer_company.assistant.answer_composer import CompanyEvidenceAnswerComposer
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings.context import RequestScopedRecordingsContext

# 기존 조립 코드는 이 경로에서 라우트와 콜백 타입을 함께 가져온다.
from boxer_company.devices.diagnostics.followup_route import (
    DeviceDiagnosticFollowupAssistantRoute,
    DeviceDiagnosticFollowupRouteDeps,
    DiagnosticFallbackBuilder as DiagnosticFallbackBuilder,
    DiagnosticSnapshotLoader,
)
from boxer_company.knowledge import playbook_route
from boxer_company.knowledge.playbook_route import (
    NotionFallbackBuilder as NotionFallbackBuilder,
    NotionPlaybookQAAssistantRoute,
    NotionPlaybookQARouteDeps,
    NotionReferenceSelector as NotionReferenceSelector,
    build_notion_playbook_fallback,
    build_notion_playbook_query,
    has_notion_playbook_exfiltration_pattern,
    is_notion_playbook_exfiltration_attempt,
    sanitize_notion_playbook_references,
)
from boxer_company.knowledge.playbooks import _select_notion_references
from boxer_company.recordings.barcode_evidence_route import (
    BarcodeEvidenceFreeformAssistantRoute,
    BarcodeEvidenceFreeformRouteDeps,
    FreeformSystemPromptBuilder,
    _default_freeform_system_prompt,
    _handle_request_by_default,
)


_DEFAULT_PLAYBOOK_LOOKUP = _select_notion_references


def _select_playbook_references(query: str, evidence: dict[str, Any]) -> list[dict[str, Any]]:
    # 옛 조립 경로에서 교체한 조회기만 넘긴다. 기본 조회기는 기능 모듈이 호출 시점에 고른다.
    lookup = _select_notion_references
    return playbook_route.select_playbook_references(
        query, evidence, lookup=None if lookup is _DEFAULT_PLAYBOOK_LOOKUP else lookup
    )


@dataclass(frozen=True, slots=True)
class CompanyReadOnlyKnowledgeRouteDeps:
    """읽기 라우트 조립에 필요한 채널 정책과 조회 함수를 받는다."""

    load_diagnostic_snapshot: DiagnosticSnapshotLoader
    db_configured: Callable[[], bool]
    barcode_should_handle: Callable[[CompanyAssistantRequest], bool] = (
        _handle_request_by_default
    )
    build_barcode_system_prompt: FreeformSystemPromptBuilder = (
        _default_freeform_system_prompt
    )
    timeout_message: str = (
        "AI 답변 생성 시간이 초과됐어. 잠시 후 다시 시도해줘"
    )
    include_barcode_evidence: bool = True


def build_company_read_only_knowledge_routes(
    recordings: RequestScopedRecordingsContext,
    answer_composer: CompanyEvidenceAnswerComposer,
    deps: CompanyReadOnlyKnowledgeRouteDeps,
    *,
    logger: logging.Logger | None = None,
) -> tuple[
    DeviceDiagnosticFollowupAssistantRoute
    | NotionPlaybookQAAssistantRoute
    | BarcodeEvidenceFreeformAssistantRoute,
    ...,
]:
    """진단 snapshot→운영 문서→바코드 근거 순서를 한 곳에서 고정한다."""
    routes: list[
        DeviceDiagnosticFollowupAssistantRoute
        | NotionPlaybookQAAssistantRoute
        | BarcodeEvidenceFreeformAssistantRoute
    ] = [
        DeviceDiagnosticFollowupAssistantRoute(
            DeviceDiagnosticFollowupRouteDeps(
                answer_composer=answer_composer,
                load_snapshot=deps.load_diagnostic_snapshot,
                timeout_message=deps.timeout_message,
            ),
            logger=logger,
        ),
        NotionPlaybookQAAssistantRoute(
            NotionPlaybookQARouteDeps(
                answer_composer=answer_composer,
                select_references=_select_playbook_references,
                timeout_message=deps.timeout_message,
            ),
            logger=logger,
        ),
    ]
    if deps.include_barcode_evidence:
        routes.append(
            BarcodeEvidenceFreeformAssistantRoute(
                BarcodeEvidenceFreeformRouteDeps(
                    recordings=recordings,
                    answer_composer=answer_composer,
                    db_configured=deps.db_configured,
                    should_handle=deps.barcode_should_handle,
                    build_system_prompt=(
                        deps.build_barcode_system_prompt
                    ),
                    timeout_message=deps.timeout_message,
                ),
                logger=logger,
            )
        )
    return tuple(routes)


__all__ = [
    "BarcodeEvidenceFreeformAssistantRoute",
    "BarcodeEvidenceFreeformRouteDeps",
    "CompanyReadOnlyKnowledgeRouteDeps",
    "DeviceDiagnosticFollowupAssistantRoute",
    "DeviceDiagnosticFollowupRouteDeps",
    "NotionPlaybookQAAssistantRoute",
    "NotionPlaybookQARouteDeps",
    "build_notion_playbook_fallback",
    "build_company_read_only_knowledge_routes",
    "build_notion_playbook_query",
    "has_notion_playbook_exfiltration_pattern",
    "is_notion_playbook_exfiltration_attempt",
    "sanitize_notion_playbook_references",
]
