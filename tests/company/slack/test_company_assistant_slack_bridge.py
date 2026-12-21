import logging
import unittest
from types import SimpleNamespace
from unittest.mock import Mock

from boxer_company.assistant import (
    AssistantMessage,
    CompanyAssistantResult,
    SourceReference,
)
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    render_company_assistant_result,
)


class CompanyAssistantSlackBridgeTests(unittest.TestCase):
    def test_requester_message_uses_dm_without_public_fallback(self) -> None:
        public_replies: list[str] = []
        client = SimpleNamespace(
            conversations_open=lambda **kwargs: {"ok": True, "channel": {"id": "D1"}},
            chat_postMessage=Mock(return_value={"ok": True}),
        )
        result = CompanyAssistantResult(
            route="private",
            outcome="answered",
            messages=(
                AssistantMessage(
                    body="개인 결과",
                    delivery_scope="requester",
                ),
            ),
        )

        sent = render_company_assistant_result(
            result,
            reply=lambda text, **kwargs: public_replies.append(text),
            actor_id="U1",
            client=client,
            logger=logging.getLogger(__name__),
        )

        self.assertEqual(sent, 1)
        self.assertEqual(public_replies, [])
        dm = client.chat_postMessage.call_args.kwargs
        self.assertEqual(dm["channel"], "D1")
        self.assertEqual(dm["text"], "개인 결과")

    def test_raw_mentions_and_malformed_links_are_not_rendered_as_slack_tokens(
        self,
    ) -> None:
        replies: list[str] = []
        result = CompanyAssistantResult(
            route="unsafe_output",
            outcome="answered",
            messages=(
                AssistantMessage(
                    body=(
                        "본문 <!channel> <@U123> "
                        "[링크](https://ok.test/a|<!here>)"
                    )
                ),
            ),
            sources=(
                SourceReference(
                    source_id="BAD",
                    title="<!everyone>|제목",
                    uri="https://ok.test/a|<!everyone>",
                ),
            ),
        )

        render_company_assistant_result(
            result,
            reply=lambda text, **kwargs: replies.append(text),
            actor_id="U1",
            client=None,
            logger=logging.getLogger(__name__),
        )

        rendered = replies[0]
        self.assertNotIn("<!channel>", rendered)
        self.assertNotIn("<@U123>", rendered)
        self.assertNotIn("<!here>", rendered)
        self.assertNotIn("<!everyone>", rendered)
        self.assertIn("&lt;!channel&gt;", rendered)
        self.assertIn("&lt;@U123&gt;", rendered)

if __name__ == "__main__":
    unittest.main()
