import unittest
from unittest.mock import Mock, patch

from boxer import AnswerResult
from boxer_company.assistant import (
    BarcodeQueryAssistantRoute,
    CompanyAssistantRequest,
    CompanyNotionAssistantRoute,
    CompanyNotionAssistantRouteDeps,
    RequestScopedRecordingsContext,
)
from boxer_company.knowledge.workspace_search import CompanyNotionSearchResult


def _request(question: str = "질문") -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="REQ-1",
        tenant_id="TENANT-1",
        actor_id="ACTOR-1",
        channel="test",
        conversation_id="CONVERSATION-1",
        question=question,
        locale="ko",
        context_entries=(
            {
                "kind": "message",
                "source": "slack",
                "author_id": "U-OLD",
                "text": "섞이면 안 되는 이전 Slack 문맥",
            },
        ),
    )


class CompanyAssistantServiceTests(unittest.TestCase):
    def test_recordings_context_rejects_mismatched_barcode_before_cached_value(self) -> None:
        calls: list[str] = []
        scope = RequestScopedRecordingsContext(
            barcode="12345678910",
            loader=lambda barcode: calls.append(barcode) or {"rows": []},
        )
        self.assertEqual(
            scope.get(requested_barcode="12345678910"),
            {"rows": []},
        )

        # 이미 채운 캐시도 다른 바코드 요청에는 반환하면 안 된다.
        with self.assertRaises(ValueError):
            scope.get(requested_barcode="10987654321")

        self.assertEqual(calls, ["12345678910"])


class CompanyNotionAssistantRouteTests(unittest.TestCase):
    def test_generated_internal_context_leak_is_blocked_without_sources(self) -> None:
        result = CompanyNotionSearchResult(
            object_id="PAGE-1",
            object_type="page",
            title="Commerce",
            url="https://app.notion.com/p/commerce",
            last_edited_time="",
        )
        engine = Mock(provider="claude")
        engine.answer.return_value = AnswerResult("답변이야. thread context: 비공개 대화 전체", "claude", True)
        deps = CompanyNotionAssistantRouteDeps(
            answer_engine=engine,  # type: ignore[arg-type]
            synthesis_enabled=True,
            provider_ready=lambda: True,
            looks_like_search=lambda question: "회사 노션" in question,
            is_search_configured=lambda: True,
            extract_query=lambda question: "Commerce",
            search=lambda target: [result],
            load_references=lambda target, results: [
                {"title": result.title, "url": result.url, "excerpts": ["Commerce 근거"]},
            ],
        )
        route = CompanyNotionAssistantRoute(deps)
        result = route.handle(
            _request("회사 노션에서 Commerce 찾아줘")
        )

        self.assertEqual(result.outcome, "denied")
        self.assertEqual(
            result.fallback_reason,
            "unsafe_generated_answer",
        )
        self.assertNotIn("비공개 대화", result.messages[0].body)
        self.assertEqual(result.sources, ())


class BarcodeQueryAssistantRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.loader = Mock(return_value={"rows": []})
        self.route = BarcodeQueryAssistantRoute(
            RequestScopedRecordingsContext(barcode="12345678910", loader=self.loader)
        )

    def test_baby_ai_sources_ignore_env_host_and_sensitive_urls(self) -> None:
        unsafe_urls = (
            "https://example.invalid/result.jpg",
            "https://cdn-kr.mmtalkbox.com/result.jpg?token=x",
            "https://user@cdn-kr.mmtalkbox.com/result.jpg",
        )
        for unsafe_url in unsafe_urls:
            with self.subTest(unsafe_url=unsafe_url), patch(
                "boxer_company.recordings.barcode_query_route."
                "cs.BABY_MAGIC_CDN_BASE_URL",
                "https://example.invalid",
            ), patch(
                "boxer_company.recordings.barcode_query_route."
                "_query_baby_ai_list_by_barcode",
                return_value=f"• 결과: <{unsafe_url}|열기>",
            ):
                result = self.route.handle(
                    _request("12345678910 베이비매직 목록")
                )

            self.assertEqual(result.outcome, "answered")
            self.assertEqual(result.sources, ())
            self.assertNotIn(unsafe_url, result.messages[0].body)


if __name__ == "__main__":
    unittest.main()
