"""구버전 슬랙에서도 정책 질문의 날짜를 녹화 조회 조건으로 해석하지 않는다."""

import logging
from unittest.mock import Mock, patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.factory import create_company_assistant_runtime
from boxer_company_adapter_slack.api.routes import SlackAssistantTurns


def test_barcode_policy_uses_local_guide_without_recording_lookup():
    request = CompanyAssistantRequest(
        "slack:T1:C1:barcode-policy", "T1", "U1", "slack", "C1",
        "12345678910 핑크바코드를 10월 1일 처음 쓰고 10월 29일 기간 차단을 설정하면 언제부터 막혀?", "ko",
    )
    # 전송만 대체해 실제 슬랙과 API가 같은 질문을 처리하게 한다.
    with (
        patch("boxer_company.assistant.factory.core_settings.LLM_PROVIDER", ""),
        patch("boxer_company.assistant.factory._load_recordings_context_by_barcode") as loader,
        patch("boxer_company.knowledge.playbooks._is_company_notion_configured", return_value=False),
        patch("boxer_company.knowledge.playbooks._select_notion_playbooks") as notion,
    ):
        runtime = create_company_assistant_runtime(diagnostic_snapshot_loader=lambda _: None)
        api = Mock()
        api.answer.side_effect = lambda request, *, route_group: runtime.answer_stage(request, route_group)
        turns = SlackAssistantTurns(api, logging.getLogger(__name__))
        result = turns.read(request, "structured") or turns.read(request, "knowledge")
    api.answer.assert_called_once_with(request, route_group="knowledge")
    assert result.outcome == "answered" and not result.used_llm
    assert "11월 30일" in result.messages[0].body and "환불" not in result.messages[0].body
    loader.assert_not_called()
    notion.assert_not_called()
