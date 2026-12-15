from __future__ import annotations

import logging
import unittest
from dataclasses import replace
from unittest.mock import Mock

from boxer_company.assistant import (
    AssistantMessage,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    SourceReference,
)
from boxer_company_adapter_slack.api.client import (
    CompanyApiAvailabilityError,
)
from boxer_company_adapter_slack.api.routes import (
    CompanyFreeformApiRolloutService,
    CompanyNaturalLanguageReadApiRolloutService,
    CompanyNotionApiRolloutService,
)


def _request(question: str) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="slack:T1:C1:1.0",
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="1.0",
        question=question,
        locale="ko",
    )


def _result(
    route: str,
    *,
    used_llm: bool = False,
    delivery_scope: str = "conversation",
    sources: tuple[SourceReference, ...] = (),
) -> CompanyAssistantResult:
    return CompanyAssistantResult(
        route=route,
        outcome="answered",
        messages=(
            AssistantMessage(
                body=f"{route} 답변",
                delivery_scope=delivery_scope,  # type: ignore[arg-type]
            ),
        ),
        sources=sources,
        used_llm=used_llm,
    )


def _memory_source(
    uri: str = "https://unit.slack.com/archives/C1/p1792100000000001",
    *,
    source_id: str = "src_" + "a" * 64,
) -> SourceReference:
    return SourceReference(source_id=source_id, title="이전 대화 근거", uri=uri)


class CompanyApiRemoteRolloutTests(unittest.TestCase):
    def setUp(self) -> None:
        self.logger = logging.getLogger(
            f"{__name__}.{self._testMethodName}"
        )
        self.logger.disabled = True

    def test_natural_language_read_falls_through_only_on_exact_no_match(self) -> None:
        request = replace(
            _request("올라온 컷이 도합 얼마야?"), metadata={"natural_language_read_eligible": True},
        )
        no_match = replace(_result("unhandled"), outcome="no_evidence", fallback_reason="no_matching_route")
        freeform = _result("company_freeform", used_llm=True)
        freeform_client = Mock(answer=Mock(return_value=freeform))
        for result, expected in (
            (no_match, freeform),
            (replace(_result("natural_language_read"), outcome="needs_input"), None),
            (replace(_result("notion_playbook_qa"), outcome="no_evidence"), None),
            (replace(_result("natural_language_read"), outcome="denied"), None),
        ):
            with self.subTest(route=result.route, outcome=result.outcome):
                read_client = Mock(answer=Mock(return_value=result))
                natural_read = CompanyNaturalLanguageReadApiRolloutService(
                    api_client=read_client, logger=self.logger,
                )
                service = CompanyFreeformApiRolloutService(
                    natural_read, api_client=freeform_client, logger=self.logger,
                )
                self.assertIs(service.answer(request), expected or result)
                read_client.answer.assert_called_once_with(request, route_group="natural_language_read")
        freeform_client.answer.assert_called_once_with(request, route_group="freeform")

    def test_freeform_rejects_unsafe_or_malformed_memory_permalink(self) -> None:
        invalid_urls = (
            "https://unit.slack.com.evil.invalid/archives/C1/p1792100000000001",
            "https://user:pass@unit.slack.com/archives/C1/p1792100000000001",
            "https://unit.slack.com/archives/C1/p1792100000000001?cid=C_OTHER",
            "https://unit.slack.com/archives/C1/p1792100000000001?token=synthetic-value",
        )
        for uri in invalid_urls:
            with self.subTest(uri=uri):
                remote = _result("company_freeform", sources=(_memory_source(uri),))
                service = CompanyFreeformApiRolloutService(None, api_client=Mock(answer=Mock(return_value=remote)), logger=self.logger)  # type: ignore[arg-type]
                result = service.answer(_request("디디가 최근 한 말"))
                self.assertEqual(result.outcome, "failed")
                self.assertEqual(result.fallback_reason, "company_api_unsafe_memory_sources")

    def test_api_failure_never_calls_next_service(self) -> None:
        next_service = Mock()
        api = Mock()
        api.answer.side_effect = CompanyApiAvailabilityError("unavailable")
        service = CompanyNotionApiRolloutService(
            next_service,
            api_client=api,  # type: ignore[arg-type]
            logger=self.logger,
        )

        result = service.answer(
            _request("회사 노션에서 Commerce 찾아줘")
        )

        assert result is not None
        self.assertEqual(result.outcome, "failed")
        self.assertEqual(
            result.fallback_reason,
            "company_api_availability",
        )
        next_service.answer.assert_not_called()

if __name__ == "__main__":
    unittest.main()
