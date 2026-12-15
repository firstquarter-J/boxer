"""제한 바코드의 녹화 허용 원인을 기존 operations 권한 안에서만 대조한다."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from boxer_company.assistant.agent.context import scan_target
from boxer_company.assistant.agent.loop import ReadAgent, ReadTrace
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.prompt_security import (
    build_prompt_security_refusal,
    is_prompt_exfiltration_attempt,
)
from boxer_company.assistant.transport_contracts import (
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
)
from boxer_company.config.deployment import get_deployment_profile
from boxer_company.knowledge.agent_search import search_operating_knowledge
from boxer_company.recordings.validation_investigation import ValidationInvestigation


class BarcodeInvestigationRoute:
    name = BARCODE_RECORDING_INVESTIGATION_ROUTE

    def __init__(self, agent: ReadAgent, get_s3_client: Callable[[], Any]) -> None:
        self.agent = agent
        self.get_s3_client = get_s3_client

    def handle(self, request: CompanyAssistantRequest) -> CompanyAssistantResult | None:
        if request.metadata.get("route_group") != "operations" or not request.actor_id:
            return None
        if is_prompt_exfiltration_attempt(request.question):
            return build_message_result(
                route=self.name,
                outcome="denied",
                body=build_prompt_security_refusal(),
                fallback_reason="security_refusal",
            )
        if get_deployment_profile().country != "kr":
            return build_message_result(
                route=self.name,
                outcome="no_evidence",
                body="한국 장비의 바코드 검증 정책만 확인할 수 있어.",
                fallback_reason="unsupported_country",
            )
        target = scan_target(request)
        if isinstance(target, str):
            return build_message_result(
                route=self.name,
                outcome="needs_input",
                body=target,
                fallback_reason="scan_target_required",
            )
        case = ValidationInvestigation(
            target.barcode, target.device, target.day, get_s3_client=self.get_s3_client
        )

        def lookup(name: str) -> CompanyAssistantResult:
            if name == "barcode_policy":
                return search_operating_knowledge(
                    request.question, topic="barcode_investigation"
                )
            text = case.lookup(name)
            return build_message_result(
                route=name,
                outcome="needs_input" if case.needs_input else "answered",
                body=text,
                fallback_reason="scan_target_required" if case.needs_input else None,
            )

        def conclude(trace: ReadTrace) -> CompanyAssistantResult:
            # 서버 등록과 장비 스캔을 대조하기 전에는 조사를 끝내지 않는다.
            # 누락된 증거만 보완하고 이미 시도한 조회, 실패한 조회를 반복하지 않는다.
            for required in ("scan_validation", "restriction_history", "sync_history"):
                if required not in trace.results:
                    trace.invoke(required, lookup)
                if case.needs_input:
                    return build_message_result(
                        route=self.name,
                        outcome="needs_input",
                        body=case.conclusion(),
                        used_llm=trace.model_succeeded,
                        fallback_reason="scan_target_required",
                    )
            evidence = []
            for name in (
                "scan_validation",
                "restriction_history",
                "sync_history",
                "barcode_policy",
            ):
                if name in trace.results:
                    text = trace.results[name].messages[0].body
                    if name == "barcode_policy":
                        # 버전별 출처만 덧붙인다. 다른 버전 장비에 정책을 적용하지 않는다.
                        if case.verified_version != "2.11.317":
                            continue
                        text = "\n".join(
                            line
                            for line in text.splitlines()
                            if line.startswith("근거")
                        )
                    if text and text not in evidence:
                        evidence.append(text)
            conclusion = case.conclusion()
            label = f"`{target.device}`" + (
                f" {case.resolved_date}" if case.resolved_date else ""
            )
            return build_message_result(
                route=self.name,
                outcome="answered" if case.has_scan_evidence else "no_evidence",
                body="\n\n".join([label, conclusion, *evidence]),
                used_llm=trace.model_succeeded,
                fallback_reason=trace.failure
                or (None if case.has_scan_evidence else "missing_scan_result"),
            )

        return self.agent.run(request, lookup, investigation=conclude)
