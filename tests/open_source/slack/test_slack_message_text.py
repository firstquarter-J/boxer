import unittest

from boxer_adapter_slack.events.blocks import slack_block_visible_text


class SlackBlockVisibleTextTests(unittest.TestCase):
    def test_visible_text_does_not_render_non_text_or_hidden_action_metadata(self) -> None:
        block = {
            "type": "actions",
            "block_id": "hidden-block",
            "metadata": {"text": "hidden-metadata"},
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "버튼"},
                    "value": "hidden-value",
                    "url": "https://hidden.invalid",
                    "action_id": "hidden-action",
                },
                {"text": 123},
                "bad-element",
            ],
            "fields": [None, {"text": []}],
        }
        # 비문자 자식이 만들던 빈 줄도 기존 daily fallback의 표시 계약대로 유지한다.
        self.assertEqual(slack_block_visible_text(block), "버튼\n")
