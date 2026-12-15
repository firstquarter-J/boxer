import logging
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from boxer.answering import AnswerEngine
from boxer_adapter_slack import settings
from boxer_adapter_slack.apps import knowledge
from boxer_adapter_slack.apps.loader import load_entrypoint


class SlackKnowledgeTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.env = {
            "BOXER_SLACK_KNOWLEDGE_SOURCE": "markdown",
            "BOXER_SLACK_MARKDOWN_ROOT": str(self.root),
            "BOXER_SLACK_ALLOWED_CHANNEL_IDS": "CONE, CTWO",
        }

    def handler(self, env):
        # Bolt 등록부터 네트워크로 나가는 지점만 교체하고 실제 공개 앱 팩토리와 검색을 쓴다.
        with (
            patch.dict(os.environ, env, clear=True),
            patch.object(knowledge, "create_slack_app", side_effect=lambda handler: handler),
            patch.object(knowledge, "create_answer_engine_from_settings", return_value=AnswerEngine(provider="")),
        ):
            return load_entrypoint(settings._resolve_entrypoint(os.environ))()

    def ask(self, handler, question, **event):
        payload = {"channel_id": "CONE", "user_id": "UACTOR", "question": question, **event}
        reply = Mock()
        handler(payload, reply, None, logging.getLogger("slack-knowledge-test"))
        self.assertTrue(payload["request_log"]["skip_persist"])
        return reply

    def test_access_check_precedes_source_and_model(self):
        handler = self.handler(self.env)
        with patch.object(knowledge, "answer_knowledge_question") as lookup:
            denied = self.ask(handler, "secret", channel_id="COTHER")
            self.assertIn("조회할 수 없습니다", denied.call_args.args[0])
            self.ask(handler, "secret", is_bot=True).assert_not_called()
            self.ask(handler, "secret", user_id=None).assert_not_called()
            self.ask(handler, "  ").assert_called_once()
            lookup.assert_not_called()

    def test_notion_uses_configured_page_and_renders_trusted_citation(self):
        page_id = "a" * 32
        env = {**self.env, "BOXER_SLACK_KNOWLEDGE_SOURCE": "notion", "BOXER_SLACK_NOTION_PAGE_IDS": page_id}
        # 원본 제목과 본문이 멘션처럼 보여도 알림이나 조작된 링크를 만들 수 없어야 한다.
        with (
            patch.object(knowledge.core_settings, "NOTION_TOKEN_PERSONAL", "example"),
            patch("boxer.retrieval.knowledge._load_notion_page_content_cached", return_value={
                "pageId": page_id, "title": "휴가 <!channel>", "plainText": "휴가는 그룹웨어에서 신청합니다.",
                "url": "https://untrusted.example/path",
            }) as fetch,
        ):
            reply = self.ask(self.handler(env), "휴가")
        fetch.assert_called_once_with(page_id)
        self.assertNotIn("<!channel>", reply.call_args.args[0])
        self.assertIn("&lt;!channel&gt;", reply.call_args.args[0])
        self.assertNotIn("untrusted.example", str(reply.call_args))
        self.assertIn(f"<https://www.notion.so/{page_id}|노션에서 열기>", str(reply.call_args.kwargs["blocks"]))


if __name__ == "__main__":
    unittest.main()
