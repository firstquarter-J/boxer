from __future__ import annotations

import logging
import unittest
from unittest.mock import Mock, patch

from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerComposerDeps,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.assistant.knowledge_routes import (
    NotionPlaybookQAAssistantRoute,
    NotionPlaybookQARouteDeps,
)
from boxer_company.assistant.runtime import (
    CompanyAssistantRuntime,
    CompanyAssistantRuntimeDeps,
)
from boxer_company_adapter_slack.api.routes import (
    CompanyPlaybookApiRolloutService,
    CompanyStructuredApiRolloutService,
)

_BLOCKING_CASE = "12345678910 핑크바코드를 10월 1일 처음 쓰고 10월 29일 기간 차단을 설정하면 언제부터 막혀?"


def _request(question: str) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="slack:T1:C1:barcode-policy",
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="C1",
        question=question,
        locale="ko",
    )


class _RuntimeApiClient:
    def __init__(self, runtime: CompanyAssistantRuntime) -> None:
        self.runtime = runtime
        self.calls: list[tuple[CompanyAssistantRequest, str | None]] = []

    def answer(
        self,
        request: CompanyAssistantRequest,
        *,
        route_group: str | None = None,
    ) -> CompanyAssistantResult | None:
        self.calls.append((request, route_group))
        # HTTP 전송만 대체하고, API의 실제 knowledge route 실행은 유지한다.
        if route_group != "knowledge":
            raise AssertionError("바코드 정책은 knowledge stage로만 전달해야 해")
        return self.runtime.answer_stage(request, "knowledge")


class BarcodePolicyRoutingTests(unittest.TestCase):
    def test_slack_chain_sends_policy_to_api_knowledge_and_answers_without_providers(
        self,
    ) -> None:
        # Slack의 앞선 structured wrapper부터 API 실제 route까지 연결해
        # 날짜 오류가 다시 선점하거나 외부 provider가 필요한 회귀를 막는다.
        logger = logging.getLogger("test.barcode-policy")
        logger.disabled = True
        engine = Mock(provider="claude")
        engine.answer.side_effect = AssertionError("LLM을 호출하면 안 돼")
        recordings_loader = Mock(side_effect=AssertionError("DB 조회를 하면 안 돼"))
        composer = CompanyEvidenceAnswerComposer(
            CompanyEvidenceAnswerComposerDeps(
                answer_engine=engine,
                synthesis_enabled=False,
                provider_ready=lambda: False,
            ),
            logger=logger,
        )
        runtime = CompanyAssistantRuntime(
            CompanyAssistantRuntimeDeps(
                answer_engine=engine,
                provider_ready=lambda: False,
                get_s3_client=Mock(side_effect=AssertionError("S3를 호출하면 안 돼")),
                synthesis_enabled=False,
                recordings_loader=recordings_loader,
                s3_query_enabled=lambda: False,
                db_configured=lambda: False,
            ),
            knowledge_routes=(
                NotionPlaybookQAAssistantRoute(
                    NotionPlaybookQARouteDeps(answer_composer=composer),
                    logger=logger,
                ),
            ),
            logger=logger,
        )
        api_client = _RuntimeApiClient(runtime)
        playbook = CompanyPlaybookApiRolloutService(
            None,
            api_client=api_client,  # type: ignore[arg-type]
            logger=logger,
        )
        service = CompanyStructuredApiRolloutService(
            playbook,
            api_client=api_client,  # type: ignore[arg-type]
            logger=logger,
        )

        with (
            patch(
                "boxer_company.knowledge.playbooks._is_company_notion_configured",
                return_value=False,
            ),
            patch(
                "boxer_company.knowledge.playbooks._select_notion_playbooks"
            ) as remote_notion,
            patch(
                "boxer_company.knowledge.playbooks._fetch_all_notion_blocks"
            ) as fetch_notion,
        ):
            result = service.answer(_request(_BLOCKING_CASE))
            assert result is not None
            self.assertEqual(result.route, "notion_playbook_qa")
            self.assertEqual(result.outcome, "answered")
            self.assertFalse(result.used_llm)
            body = result.messages[0].body
            self.assertNotIn("날짜 형식", body)
            self.assertIn("11월 30일", body)
            self.assertNotIn("환불", body)
            remote_notion.assert_not_called()
            fetch_notion.assert_not_called()

        self.assertEqual(
            [route_group for _, route_group in api_client.calls],
            ["knowledge"],
        )
        engine.answer.assert_not_called()
        recordings_loader.assert_not_called()


if __name__ == "__main__":
    unittest.main()
