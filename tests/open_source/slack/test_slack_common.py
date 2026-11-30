import logging
import unittest
from typing import Any
from unittest.mock import patch

from boxer_adapter_slack.events import handlers as common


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
    def test_native_observer_receives_unmodified_events_before_subtype_or_empty_text_filter(self) -> None:
        observed, changed, mentions = [], [], []
        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(lambda payload, *_: mentions.append(payload),
                message_observer=lambda event, body, client: observed.append((event, body, client)),
                message_change_handler=lambda event, *_: changed.append(event))
            client, body = object(), {"team_id": "T1"}
            event = {"text": "  원문 공백\n", "user": "UA", "channel": "C1", "ts": "1792392600.000001"}
            app.handlers["message"](event, lambda **_: None, client, body)
            deleted = {"subtype": "message_deleted", "deleted_ts": event["ts"], "channel": "C1"}
            app.handlers["message"](deleted, lambda **_: None, client, body)
            app.handlers["app_mention"](event, lambda **_: None, client, body)
        self.assertEqual([row[0] for row in observed], [event, deleted, event])
        self.assertEqual(observed[0][0]["text"], "  원문 공백\n")
        self.assertEqual(changed, [deleted])
        self.assertEqual(mentions[0]["raw_text"], "  원문 공백\n")

    def test_native_observer_failure_isolated_without_exception_body_logging(self) -> None:
        mentions = []
        def observer(*_args):
            raise RuntimeError("private original must never enter logs")
        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(lambda payload, *_: mentions.append(payload), message_observer=observer)
            with self.assertLogs(common.__name__, level="WARNING") as logged:
                app.handlers["app_mention"]({"text": "질문", "user": "UA", "channel": "C1",
                    "ts": "1792392600.000001"}, lambda **_: None, object())
        self.assertEqual(len(mentions), 1)
        self.assertIn("RuntimeError", " ".join(logged.output))
        self.assertNotIn("private original", " ".join(logged.output))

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

    def test_app_mention_without_authorized_bot_identity_keeps_user_mentions(self) -> None:
        payloads = []
        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(lambda payload, *_args: payloads.append(payload))
            app.handlers["app_mention"]({"text": "<@UTARGET> 발언 요약", "user": "UACTOR",
                "channel": "C1", "team": "T1", "ts": "1792392600.000001"}, lambda **_kwargs: None, object())
        self.assertEqual(payloads[0]["question"], "<@UTARGET> 발언 요약")

    def test_app_mention_preserves_bot_origin_on_the_payload(self) -> None:
        # 봇 이벤트에도 user가 있을 수 있으므로 사람 멘션과 구분한다.
        payloads = []
        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(lambda payload, *_args: payloads.append(payload))
            event = {
                "text": "질문", "user": "UACTOR", "channel": "C1",
                "team": "T1", "ts": "1792392600.000001",
            }
            app.handlers["app_mention"](event, lambda **_kwargs: None, object())
            app.handlers["app_mention"](
                {**event, "bot_id": "BAPP"}, lambda **_kwargs: None, object(),
            )
        self.assertNotIn("is_bot", payloads[0])
        self.assertIs(payloads[1]["is_bot"], True)

    def test_app_mention_honors_request_log_skip_persist(self) -> None:
        def mention_handler(payload, reply, client, logger) -> None:
            # 원격 실행 계층이 정본 감사 로그를 남기는 요청을 재현한다.
            common._set_request_log_skip_persist(payload, True)
            reply("원격 응답", mention_user=False)

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", True),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "_persist_request_log") as persist,
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler)
            app.handlers["app_mention"](
                {
                    "text": "<@U_BOT> 민감 operation",
                    "user": "U_TEST",
                    "channel": "C_TEST",
                    "ts": "123.456",
                    "team": "T_TEST",
                },
                lambda **kwargs: None,
                object(),
            )

        persist.assert_not_called()

    def test_app_mention_prefers_official_events_envelope_workspace_id(self) -> None:
        payloads: list[dict[str, Any]] = []

        def mention_handler(payload, reply, client, logger: logging.Logger) -> None:
            payloads.append(payload)

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler)
            app.handlers["app_mention"](
                {
                    "text": "<@U_BOT> ping",
                    "user": "U_TEST",
                    "channel": "C_TEST",
                    "ts": "123.456",
                    "team": "T_EVENT_FALLBACK",
                },
                lambda **kwargs: None,
                object(),
                {"team_id": "T_ENVELOPE"},
            )

        self.assertEqual(payloads[0]["workspace_id"], "T_ENVELOPE")

    def test_message_prefers_official_events_envelope_workspace_id(self) -> None:
        payloads: list[dict[str, Any]] = []

        def mention_handler(payload, reply, client, logger: logging.Logger) -> None:
            raise AssertionError("mention handler should not run")

        def message_handler(payload, reply, client, logger: logging.Logger) -> None:
            payloads.append(payload)

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler, message_handler)
            app.handlers["message"](
                {
                    "text": "모대",
                    "user": "U_TEST",
                    "channel": "C_TEST",
                    "ts": "123.456",
                    "team": "T_EVENT_FALLBACK",
                },
                lambda **kwargs: None,
                object(),
                {"team_id": "T_ENVELOPE"},
            )

        self.assertEqual(payloads[0]["workspace_id"], "T_ENVELOPE")

    def test_app_mention_reply_forwards_optional_client_msg_id(self) -> None:
        say_calls: list[dict[str, Any]] = []

        def mention_handler(payload, reply, client, logger: logging.Logger) -> None:
            reply(
                "멱등 응답",
                mention_user=False,
                client_msg_id="8e3fa7a5-20f2-5f3b-a2a4-1e109ea900d1",
            )

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler)
            app.handlers["app_mention"](
                {
                    "text": "<@U_BOT> 멱등 응답",
                    "user": "U_TEST",
                    "channel": "C_TEST",
                    "ts": "123.456",
                    "team": "T_TEST",
                },
                lambda **kwargs: say_calls.append(kwargs),
                object(),
            )

        self.assertEqual(
            say_calls[0]["client_msg_id"],
            "8e3fa7a5-20f2-5f3b-a2a4-1e109ea900d1",
        )

    def test_app_mention_reply_supports_blocks(self) -> None:
        say_calls: list[dict[str, Any]] = []

        def mention_handler(payload, reply, client, logger: logging.Logger) -> None:
            reply(
                "주간 Recordings 요약",
                mention_user=False,
                blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": "report block"}}],
            )

        def fake_say(**kwargs) -> None:
            say_calls.append(kwargs)

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler)
            event_handler = app.handlers["app_mention"]
            event_handler(
                {
                    "text": "<@U_BOT> 지난주 초음파 영상 현황",
                    "user": "U_TEST",
                    "channel": "C_TEST",
                    "ts": "123.456",
                    "team": "T_TEST",
                },
                fake_say,
                object(),
            )

        self.assertEqual(len(say_calls), 1)
        self.assertEqual(say_calls[0]["text"], "주간 Recordings 요약")
        self.assertEqual(
            say_calls[0]["blocks"],
            [{"type": "section", "text": {"type": "mrkdwn", "text": "report block"}}],
        )
        self.assertEqual(say_calls[0]["thread_ts"], "123.456")

    def test_app_mention_reply_stays_in_existing_thread(self) -> None:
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
            app.handlers["app_mention"](
                {
                    "text": "<@U_BOT> HPA 변경 요청 검토",
                    "user": "U_TEST",
                    "channel": "C_TEST",
                    "ts": "222.222",
                    "thread_ts": "111.111",
                    "team": "T_TEST",
                },
                lambda **kwargs: say_calls.append(kwargs),
                object(),
            )

        self.assertEqual(say_calls[0]["thread_ts"], "111.111")

    def test_message_event_preserves_bot_user_id(self) -> None:
        payloads: list[dict[str, Any]] = []

        def mention_handler(payload, reply, client, logger: logging.Logger) -> None:
            raise AssertionError("mention handler should not run")

        def message_handler(payload, reply, client, logger: logging.Logger) -> None:
            payloads.append(payload)

        with (
            patch.object(common.ss, "validate_slack_tokens"),
            patch.object(common, "_validate_tokens"),
            patch.object(common.s, "REQUEST_LOG_SQLITE_ENABLED", False),
            patch.object(common.s, "REQUEST_LOG_SQLITE_INIT_ON_STARTUP", False),
            patch.object(common, "App", _FakeApp),
        ):
            app = common.create_slack_app(mention_handler, message_handler)
            event_handler = app.handlers["message"]
            event_handler(
                {
                    "text": "bot reply",
                    "subtype": "bot_message",
                    "bot_id": "B_TARGET",
                    "bot_profile": {
                        "user_id": "UTARGET",
                        "name": "buddy",
                        "app_id": "A_TARGET",
                    },
                    "channel": "C_TEST",
                    "ts": "123.456",
                    "team": "T_TEST",
                },
                lambda **kwargs: None,
                object(),
            )

        self.assertEqual(len(payloads), 1)
        self.assertEqual(payloads[0]["bot_user_id"], "UTARGET")
        self.assertEqual(payloads[0]["bot_id"], "B_TARGET")


if __name__ == "__main__":
    unittest.main()
