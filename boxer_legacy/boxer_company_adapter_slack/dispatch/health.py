"""회사 API의 LLM 상태를 확인하고 슬랙에 표시할 문구로 변환한다."""

from __future__ import annotations

from boxer_adapter_slack.events.contracts import MentionPayload
from boxer_company_adapter_slack.api.client import (
    CompanyApiContractError,
    CompanyAssistantApiClient,
)
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    build_company_assistant_request,
)


def _format_ping_llm_status(ok: bool | None) -> str:
    """API health의 삼상태를 Slack 표시 문구로만 변환한다."""

    if ok is None:
        return "미설정"
    return "가능" if ok else "불가"


def read_remote_ping_health(
    company_api_client: CompanyAssistantApiClient,
    payload: MentionPayload,
) -> bool | None:
    request = build_company_assistant_request(payload)
    result = company_api_client.answer(
        request,
        route_group="health",
    )
    if (
        result.route != "company_llm_health"
        or result.outcome != "answered"
        or result.used_llm
        or len(result.messages) != 1
        or result.sources
        or result.messages[0].delivery_scope != "conversation"
        or result.messages[0].mention_actor
        or result.messages[0].private_links
    ):
        raise CompanyApiContractError(
            "company_api_health_result_invalid"
        )
    status = str(result.messages[0].body or "").strip()
    if status == "available":
        return True
    if status == "unavailable":
        return False
    if status == "unconfigured":
        return None
    raise CompanyApiContractError(
        "company_api_health_result_invalid"
    )
