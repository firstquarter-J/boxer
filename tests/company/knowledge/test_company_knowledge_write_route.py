from __future__ import annotations

import unittest
from dataclasses import replace
from unittest.mock import Mock

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.knowledge.thread_learning import ThreadPlaybookSaveResult
from boxer_company.knowledge.write_route import ThreadPlaybookLearningAssistantRoute


def _request() -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="req-learning",
        tenant_id="T123",
        actor_id="U123",
        channel="slack",
        conversation_id="1710000000.000001",
        question="이 스레드 학습",
        locale="ko-KR",
        context_entries=(
            {
                "kind": "message",
                "source": "slack",
                "author_id": "U123",
                "text": "장비 장애 원인과 처리 방법",
            },
        ),
        metadata={
            "route_group": "operations",
            "channel_id": "C123",
            "thread_permalink": (
                "https://humanscape.slack.com/archives/C123/"
                "p1710000000000001"
            ),
        },
    )


class ThreadPlaybookLearningAssistantRouteTests(unittest.TestCase):
    def test_discussing_or_negating_learning_never_stores_the_thread(self) -> None:
        learner = Mock()
        route = ThreadPlaybookLearningAssistantRoute(learner=learner, context_max_chars=5_000)
        for question in ("스레드 학습 방법 알려줘", "이 스레드 학습하지 마", "이 스레드 학습하고 장비 꺼줘"):
            self.assertIsNone(route.handle(replace(_request(), question=question)))
        learner.assert_not_called()

    def test_calls_learner_with_server_derived_thread_scope(self) -> None:
        captured: dict[str, object] = {}
        claude_client = object()

        def learner(context: str, **kwargs: object) -> ThreadPlaybookSaveResult:
            captured["context"] = context
            captured.update(kwargs)
            return ThreadPlaybookSaveResult(
                title="장비 장애 대응",
                page_id="page-1",
                url="https://www.notion.so/page-1",
                keywords=["장비", "장애"],
            )

        result = ThreadPlaybookLearningAssistantRoute(
            learner=learner,
            context_max_chars=5_000,
            claude_client=claude_client,
        ).handle(_request())

        assert result is not None
        self.assertEqual(result.outcome, "answered")
        self.assertEqual(captured["workspace_id"], "T123")
        self.assertEqual(captured["channel_id"], "C123")
        self.assertEqual(captured["thread_ts"], "1710000000.000001")
        self.assertEqual(captured["learned_by_user_id"], "U123")
        self.assertEqual(
            captured["thread_permalink"],
            "https://humanscape.slack.com/archives/C123/"
            "p1710000000000001",
        )
        self.assertIs(captured["claude_client"], claude_client)
        self.assertIn("장비 장애", str(captured["context"]))
        self.assertEqual(result.sources[0].uri, "https://www.notion.so/page-1")

    def test_feature_off_denies_before_learner(self) -> None:
        learner = Mock()

        result = ThreadPlaybookLearningAssistantRoute(
            learner=learner,
            feature_enabled=lambda: False,
            context_max_chars=5_000,
        ).handle(_request())

        assert result is not None
        self.assertEqual(result.outcome, "denied")
        self.assertEqual(result.fallback_reason, "feature_disabled")
        learner.assert_not_called()


if __name__ == "__main__":
    unittest.main()
