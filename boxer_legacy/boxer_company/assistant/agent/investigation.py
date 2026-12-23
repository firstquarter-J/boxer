"""제한 바코드의 녹화 허용 원인을 기존 operations 권한 안에서만 대조한다."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from boxer_company.assistant.agent.context import scan_target
from boxer_company.assistant.agent.loop import ReadAgent, ReadTrace
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import (
    INCIDENT_TOOLS,
    REQUIRED_INCIDENT_TOOLS,
)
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

        def lookup(name: str) -> SkillResult:
            if name == "barcode_policy":
                return search_operating_knowledge(
                    request.question, topic="barcode_investigation"
                )
            return case.lookup(name)

        def conclude(trace: ReadTrace) -> CompanyAssistantResult:
            # 서버 등록과 장비 스캔을 대조하기 전에는 조사를 끝내지 않는다.
            # 누락된 증거만 보완하고 이미 시도한 조회, 실패한 조회를 반복하지 않는다.
            for required in REQUIRED_INCIDENT_TOOLS:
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
            for name in INCIDENT_TOOLS:
                if name in trace.results:
                    reading = trace.results[name]
                    text = reading.notice
                    if name == "barcode_policy":
                        # 버전별 출처만 덧붙인다. 다른 버전 장비에 정책을 적용하지 않는다.
                        if case.verified_version != "2.11.317":
                            continue
                        text = "\n".join(reading.references)
                    if text and text not in evidence:
                        evidence.append(text)
            conclusion = case.conclusion()
            label = f"`{target.device}`" + (
                f" {case.resolved_date}" if case.resolved_date else ""
            )
            # 제한 등록과 동기화 이력만으로 해당 스캔의 판정을 대신할 수 없다.
            # 조회 예산을 소진해 시도하지 못한 경우도 정상 조회 후 기록 없음과 구분한다.
            scan = trace.results.get("scan_validation")
            return build_message_result(
                route=self.name,
                outcome=scan.outcome if scan else "failed",
                body="\n\n".join([label, conclusion, *evidence]),
                used_llm=trace.model_succeeded,
                fallback_reason=(scan.reason if scan else None) or trace.failure,
            )

        return self.agent.run(request, lookup, investigation=conclude)
