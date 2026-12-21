import logging
import unittest
from typing import Any
from unittest.mock import Mock, patch

from boxer_adapter_slack.events import handlers as common
from boxer_adapter_slack.events.threads import load_slack_thread_context_entries


class _FakeApp:
    def __init__(self, *args, **kwargs) -> None:
        self.args = args
        self.kwargs = kwargs
        self.handlers: dict[str, Any] = {}

    def event(self, event_name: str):
        def decorator(func):
            self.handlers[event_name] = func
            return func

        return decorator


class SlackCommonTests(unittest.TestCase):
    def test_incomplete_page_cannot_supply_the_previous_message(self) -> None:
        client = Mock()
        client.conversations_replies.return_value = {
            "messages": [
                {"ts": "100.1", "user": "U1", "text": "원글"},
                {"ts": "100.2", "user": "U1", "text": "오래된 답글"},
            ],
            "response_metadata": {"next_cursor": "more"},
        }
        args = client, logging.getLogger(__name__), "C1", "100.1", "100.5"
        self.assertEqual(load_slack_thread_context_entries(*args), [])
        root, = load_slack_thread_context_entries(*args, root_window=(2, 100))
        self.assertEqual(root["created_at"], "100.1")
        self.assertIsNone(root.get("author_id"))

    def test_app_mention_uses_authorized_bot_identity_and_preserves_other_mentions(self) -> None:
        # 전처리된 질문만 봇 멘션을 빼고 raw 본문·스레드는 첨부/명령 수집에 그대로 넘긴다.
        cases = (
            ("<@UBOT> 오늘 <@UTARGET> 가 한 말 요약해줘", "오늘 <@UTARGET> 가 한 말 요약해줘"),
            ("<@UTARGET> <@UBOT> 발언 비교", "<@UTARGET>  발언 비교"),
            ("<@UBOT|helper> 첨부 문서에서 <@UTARGET|person> 부분 찾아줘", "첨부 문서에서 <@UTARGET|person> 부분 찾아줘"),
            ("<@UBOT> <@UTARGET> 권한 부여", "<@UTARGET> 권한 부여"),
            ("<@UBOT> ping", "ping"), ("<@UBOT>", ""),
        )
        payloads = []
        client = object()
        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(lambda payload, *_args: payloads.append(payload))
            for text, expected in cases:
                with self.subTest(text=text):
                    event = {"text": text, "user": "UACTOR", "channel": "C1", "team": "T1",
                             "ts": "1792392600.000001", "thread_ts": "1792392500.000001",
                             "files": [{"id": "F1"}]}
                    app.handlers["app_mention"](event, lambda **_kwargs: None, client,
                        context={"bot_user_id": "UBOT"})
                    payload = payloads[-1]
                    self.assertEqual(payload["question"], expected)
                    self.assertEqual(payload["raw_text"], text)
                    self.assertEqual(payload["text"], text.lower())
                    self.assertEqual(payload["thread_ts"], "1792392500.000001")
                    self.assertEqual(event["files"], [{"id": "F1"}])

    def test_each_distinct_mention_replies_once_in_the_existing_thread(self) -> None:
        say_calls: list[dict[str, Any]] = []

        def mention_handler(payload, reply, client, logger: logging.Logger) -> None:
            reply("검토 결과", mention_user=False)

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler)
            # 재전달 후 같은 스레드에 동일한 질문을 다시 작성한 경우까지 구분한다.
            for event_id, ts in (("Ev1", "222.222"), ("Ev1", "222.222"), ("Ev2", "333.333")):
                app.handlers["app_mention"](
                    {
                        "text": "<@U_BOT> 변경 요청 검토",
                        "user": "U_TEST",
                        "channel": "C_TEST",
                        "ts": ts,
                        "thread_ts": "111.111",
                        "team": "T_TEST",
                    },
                    lambda **kwargs: say_calls.append(kwargs),
                    object(),
                    body={"event_id": event_id},
                )
                self.assertEqual(len(say_calls), 1 if event_id == "Ev1" else 2)

        self.assertEqual([call["thread_ts"] for call in say_calls], ["111.111", "111.111"])

if __name__ == "__main__":
    unittest.main()
