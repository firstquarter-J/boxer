from typing import Any

from boxer.core.module_aliases import resolve_lazy_export as _resolve_lazy_export

from boxer_company.assistant.contracts import (
    AssistantFile,
    AssistantLink,
    AssistantMessage,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    SourceReference,
)

# DTO만 필요한 HTTP schema import가 DB/S3 route 의존성까지 당기지 않도록
# 구현 클래스는 기존 package-level import 호환성을 유지하며 지연 로드한다.
_LAZY_EXPORTS = {
    "BarcodeLogAssistantRoute": "boxer_company.recordings.barcode_log_route",
    "BarcodeEvidenceFreeformAssistantRoute": "boxer_company.recordings.barcode_evidence_route",
    "BarcodeEvidenceFreeformRouteDeps": "boxer_company.recordings.barcode_evidence_route",
    "BarcodeQueryAssistantRoute": "boxer_company.recordings.barcode_query_route",
    "CompanyAssistantRoute": "boxer_company.assistant.service",
    "CompanyAssistantService": "boxer_company.assistant.service",
    "CompanyEvidenceAnswerComposer": "boxer_company.assistant.answer_composer",
    "CompanyEvidenceAnswerComposerDeps": "boxer_company.assistant.answer_composer",
    "CompanyEvidenceAnswerPolicy": "boxer_company.assistant.answer_composer",
    "CompanyNotionAssistantRoute": "boxer_company.knowledge.workspace_route",
    "CompanyNotionAssistantRouteDeps": "boxer_company.knowledge.workspace_route",
    "CompanyLlmHealthAssistantRoute": "boxer_company.team.fun_route",
    "CompanyDailyFortuneAssistantRoute": "boxer_company.team.fun_route",
    "CompanyTeamFunAssistantRoute": "boxer_company.team.fun_route",
    "CompanyReadOnlyKnowledgeRouteDeps": "boxer_company.assistant.knowledge_routes",
    "CompanyAssistantRuntime": "boxer_company.assistant.runtime",
    "CompanyAssistantRuntimeDeps": "boxer_company.assistant.runtime",
    "CompanyAssistantTurn": "boxer_company.assistant.runtime",
    "DeviceDiagnosticFollowupAssistantRoute": "boxer_company.devices.diagnostics.followup_route",
    "DeviceDiagnosticFollowupRouteDeps": "boxer_company.devices.diagnostics.followup_route",
    "DeviceDbDetailAssistantRoute": "boxer_company.devices.routes.detail",
    "DeviceDetailAssistantRoute": "boxer_company.devices.routes.detail",
    "DeviceLedLogAssistantRoute": "boxer_company.devices.routes.led",
    "DeviceLedPatternGuideAssistantRoute": "boxer_company.devices.routes.led",
    "NotionPlaybookQAAssistantRoute": "boxer_company.knowledge.playbook_route",
    "NotionPlaybookQARouteDeps": "boxer_company.knowledge.playbook_route",
    "RecordingFailureAssistantRoute": "boxer_company.recordings.failure_route",
    "RequestScopedRecordingsContext": "boxer_company.recordings.context",
    "StructuredAssistantRoute": "boxer_company.assistant.structured_route",
    "WeeklyRecordingsSummaryAssistantRoute": "boxer_company.recordings.reports.weekly_route",
    "build_company_read_only_knowledge_routes": "boxer_company.assistant.knowledge_routes",
    "build_company_freeform_system_prompt": "boxer_company.assistant.freeform_prompt",
    "create_company_assistant_runtime": "boxer_company.assistant.factory",
}


def __getattr__(name: str) -> Any:
    return _resolve_lazy_export(name, _LAZY_EXPORTS, globals())


__all__ = [
    "AssistantFile",
    "AssistantLink",
    "AssistantMessage",
    "BarcodeEvidenceFreeformAssistantRoute",
    "BarcodeEvidenceFreeformRouteDeps",
    "BarcodeLogAssistantRoute",
    "BarcodeQueryAssistantRoute",
    "CompanyAssistantRequest",
    "CompanyAssistantResult",
    "CompanyAssistantRoute",
    "CompanyAssistantRuntime",
    "CompanyAssistantRuntimeDeps",
    "CompanyAssistantService",
    "CompanyAssistantTurn",
    "CompanyEvidenceAnswerComposer",
    "CompanyEvidenceAnswerComposerDeps",
    "CompanyEvidenceAnswerPolicy",
    "CompanyNotionAssistantRoute",
    "CompanyNotionAssistantRouteDeps",
    "CompanyDailyFortuneAssistantRoute",
    "CompanyLlmHealthAssistantRoute",
    "CompanyTeamFunAssistantRoute",
    "CompanyReadOnlyKnowledgeRouteDeps",
    "DeviceDiagnosticFollowupAssistantRoute",
    "DeviceDiagnosticFollowupRouteDeps",
    "DeviceDetailAssistantRoute",
    "DeviceDbDetailAssistantRoute",
    "DeviceLedLogAssistantRoute",
    "DeviceLedPatternGuideAssistantRoute",
    "NotionPlaybookQAAssistantRoute",
    "NotionPlaybookQARouteDeps",
    "RecordingFailureAssistantRoute",
    "RequestScopedRecordingsContext",
    "SourceReference",
    "StructuredAssistantRoute",
    "WeeklyRecordingsSummaryAssistantRoute",
    "build_company_freeform_system_prompt",
    "build_company_read_only_knowledge_routes",
    "create_company_assistant_runtime",
]
