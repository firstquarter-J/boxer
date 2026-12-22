from __future__ import annotations

import logging
import unittest
from unittest.mock import patch

from boxer.answering import AnswerRequest, AnswerResult
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerComposerDeps,
    CompanyEvidenceAnswerPolicy,
)
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.knowledge_routes import (
    CompanyReadOnlyKnowledgeRouteDeps,
    DeviceDiagnosticFollowupAssistantRoute,
    DeviceDiagnosticFollowupRouteDeps,
    NotionPlaybookQAAssistantRoute,
    NotionPlaybookQARouteDeps,
    build_company_read_only_knowledge_routes,
)
from boxer_company.recordings.context import RequestScopedRecordingsContext


class _FakeAnswerEngine:
    def __init__(
        self,
        result: AnswerResult,
        *,
        provider: str = "claude",
    ) -> None:
        self.result = result
        self.provider = provider
        self.requests: list[AnswerRequest] = []

    def answer(self, request: AnswerRequest) -> AnswerResult:
        self.requests.append(request)
        return self.result


def _request(question: str) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        "REQ-1", "WORKSPACE-1", "ACTOR-1", "test", "CONVERSATION-1", question, "ko",
    )


def _composer(engine: _FakeAnswerEngine) -> CompanyEvidenceAnswerComposer:
    return CompanyEvidenceAnswerComposer(
        CompanyEvidenceAnswerComposerDeps(
            answer_engine=engine,  # type: ignore[arg-type]
            synthesis_enabled=True,
            provider_ready=lambda: True,
        ),
        logger=logging.getLogger(__name__),
    )


class DeviceDiagnosticFollowupAssistantRouteTests(unittest.TestCase):
    def test_rejects_other_device_before_live_evidence_builder(self) -> None:
        engine = _FakeAnswerEngine(
            AnswerResult(text="사용 안 됨", provider="claude", used_llm=True)
        )
        fallback_calls: list[str] = []
        route = DeviceDiagnosticFollowupAssistantRoute(
            DeviceDiagnosticFollowupRouteDeps(
                answer_composer=_composer(engine),
                load_snapshot=lambda request: {
                    "request": {"deviceName": "MB2-C00419"}
                },
                build_fallback=lambda question, snapshot: (
                    fallback_calls.append(question) or "사용 안 됨"
                ),
            )
        )

        result = route.handle(_request("MB2-C00999 상태 다시 봐줘"))

        assert result is not None
        self.assertEqual(result.outcome, "denied")
        self.assertEqual(result.fallback_reason, "device_scope_mismatch")
        self.assertEqual(fallback_calls, [])
        self.assertEqual(engine.requests, [])


class KnowledgeAnswerTests(unittest.TestCase):
    def test_no_reference_returns_explicit_no_evidence(self) -> None:
        engine = _FakeAnswerEngine(AnswerResult("사용 안 됨", "claude", True))
        route = NotionPlaybookQAAssistantRoute(
            NotionPlaybookQARouteDeps(
                answer_composer=_composer(engine),
                select_references=lambda *_: [],
                is_configured=lambda: True,
            )
        )
        result = route.handle(_request("LED 상태표시등 문서 뭐야?"))
        self.assertEqual(result.outcome, "no_evidence")
        self.assertEqual(result.fallback_reason, "no_references")
        self.assertEqual(engine.requests, [])

    def test_global_guard_rejects_new_other_barcode_advice(self) -> None:
        engine = _FakeAnswerEngine(AnswerResult("다른 바코드로 다시 해봐", "claude", True))
        policy = CompanyEvidenceAnswerPolicy(
            route="recording_lookup", fallback_message="조회 결과를 직접 확인해줘",
            fallback_outcome="no_evidence",
        )
        result = _composer(engine).compose(_request("조회 결과를 설명해줘"), evidence={}, policy=policy)
        self.assertEqual(result.fallback_reason, "answer_validation_failed")
        self.assertEqual(result.messages[0].body, policy.fallback_message)
        self.assertFalse(result.used_llm)


class CompanyReadOnlyKnowledgeRouteFactoryTests(unittest.TestCase):
    def test_playbook_lookup_can_be_replaced_after_routes_are_built(self) -> None:
        engine = _FakeAnswerEngine(AnswerResult(text="", provider="none", used_llm=False))
        routes = build_company_read_only_knowledge_routes(
            RequestScopedRecordingsContext(barcode=None, loader=lambda _: {}),
            _composer(engine),
            CompanyReadOnlyKnowledgeRouteDeps(
                load_diagnostic_snapshot=lambda _: None,
                db_configured=lambda: False,
            ),
        )
        route = next(route for route in routes if isinstance(route, NotionPlaybookQAAssistantRoute))
        request = _request("마미박스 초기화 방법 알려줘")
        canonical = "boxer_company.knowledge.playbook_route._select_notion_references"
        legacy = "boxer_company.assistant.knowledge_routes._select_notion_references"

        def reference(title: str) -> list[dict]:
            return [{"title": title, "url": "https://www.notion.so/reset", "previewLines": ["초기화 방법"]}]

        # 이미 만들어진 라우트가 이전 경로의 대체 함수를 사용하고 복원 뒤에는 정본을 사용한다.
        with patch(canonical, autospec=True, return_value=reference("정본 조회")) as current_lookup:
            with patch(legacy, autospec=True, return_value=reference("이전 경로 조회")) as old_lookup:
                result = route.handle(request)
                self.assertIsNotNone(result)
                self.assertEqual(result.sources[0].title, "이전 경로 조회")
                old_lookup.assert_called_once()
                current_lookup.assert_not_called()
            self.assertEqual(route.answer_playbook_question(request).sources[0].title, "정본 조회")
            current_lookup.assert_called_once()


if __name__ == "__main__":
    unittest.main()
