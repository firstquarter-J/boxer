"""Slack Bolt 멘션과 메시지 이벤트를 등록하고 확장 앱의 처리기를 호출한다."""

import logging
from collections import OrderedDict
from collections.abc import Callable
from threading import Lock
from typing import Any

from slack_bolt import App

from boxer.core import settings as s
from boxer.core.utils import _validate_tokens
from boxer.observability.request_log import _initialize_request_log_storage
from boxer_adapter_slack import settings as ss
from boxer_adapter_slack.events.contracts import (
    MentionHandler,
    MentionPayload,
    MessageHandler,
    MessagePayload,
    SlackMessageReplyFn,
    SlackReplyFn,
    SlackRequestLogContext,
)
# 기존 common 경로를 사용하는 어댑터도 같은 요청 로그 함수와 캐시를 가져간다.
from boxer_adapter_slack.events.request_log import (
    _SLACK_USER_NAME_CACHE as _SLACK_USER_NAME_CACHE,
    _ensure_request_log_context as _ensure_request_log_context,
    _extract_slack_user_name as _extract_slack_user_name,
    _load_slack_permalink as _load_slack_permalink,
    _load_slack_user_name as _load_slack_user_name,
    _mark_request_log_reply,
    _merge_request_log_metadata as _merge_request_log_metadata,
    _persist_request_log,
    _set_request_log_route as _set_request_log_route,
    _set_request_log_skip_persist as _set_request_log_skip_persist,
    _set_request_log_status,
    _should_persist_request_log_event,
    merge_request_log_metadata,
    set_request_log_route,
    set_request_log_skip_persist,
    set_request_log_status,
)
from boxer_adapter_slack.events.text import _extract_question, _format_reply_text

# 한 앱 인스턴스에서 최근 멘션의 재전달만 구분한다. 메시지 원문과 응답은 보관하지 않는다.
_RECENT_MENTION_LIMIT = 4096


def _extract_slack_workspace_id(
    event: dict[str, Any],
    body: dict[str, Any] | None,
) -> str:
    """Slack Events API envelope의 team_id를 우선해 workspace를 식별한다."""

    envelope = body if isinstance(body, dict) else {}
    return str(
        envelope.get("team_id")
        or event.get("team")
        or event.get("team_id")
        or ""
    ).strip()


def create_slack_app(
    mention_handler: MentionHandler,
    message_handler: MessageHandler | None = None,
    *,
    message_change_handler: Callable[[dict[str, Any], dict[str, Any], Any], None] | None = None,
    message_observer: Callable[[dict[str, Any], dict[str, Any], Any], Any] | None = None,
) -> App:
    ss.validate_slack_tokens()
    _validate_tokens(include_llm=False, include_data_sources=False)
    logger = logging.getLogger(__name__)
    if s.REQUEST_LOG_SQLITE_ENABLED and s.REQUEST_LOG_SQLITE_INIT_ON_STARTUP:
        try:
            init_result = _initialize_request_log_storage()
            logger.info("Initialized request log storage: %s", init_result)
        except Exception:
            logger.warning("Failed to initialize request log storage", exc_info=True)
    app = App(token=ss.SLACK_BOT_TOKEN, signing_secret=ss.SLACK_SIGNING_SECRET)
    recent_mentions: OrderedDict[str, None] = OrderedDict()
    mention_lock = Lock()

    def observe_message(event: dict[str, Any], body: dict[str, Any] | None, client: Any) -> None:
        if message_observer is None:
            return
        # 수신 원문 관찰은 본문 정리·subtype 분기보다 먼저 실행하고 응답 처리와 실패를 격리한다.
        try:
            message_observer(event, body or {}, client)
        except Exception as exc:  # noqa: BLE001 - 확장 observer의 실패와 원문을 응답 처리에서 격리한다.
            logger.warning("Message observer failed error_type=%s", type(exc).__name__)

    @app.event("app_mention")
    def handle_app_mention(
        event: dict[str, Any],
        say,
        client,
        body: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
    ) -> None:
        observe_message(event, body, client)
        # Bolt는 동일한 이벤트를 여러 스레드에 넘길 수 있다. 응답 재사용만으로는
        # 댓글과 DM이 두 번 나가므로 처리 전에 ID를 선점하고, 실제 작업은 잠금 밖에서 한다.
        # 전송 결과가 불확실해도 자동 재실행하지 않는다. 새 멘션은 같은 문구여도 별개다.
        event_id = (body or {}).get("event_id")
        if isinstance(event_id, str) and event_id.strip():
            with mention_lock:
                if event_id in recent_mentions:
                    return
                recent_mentions[event_id] = None
                if len(recent_mentions) > _RECENT_MENTION_LIMIT:
                    recent_mentions.popitem(last=False)
        raw_text = event.get("text") or ""
        text = raw_text.lower()
        user_id = event.get("user")
        thread_ts = event.get("thread_ts") or event.get("ts")
        workspace_id = _extract_slack_workspace_id(event, body)
        # Bolt 인증 결과의 앱 사용자만 호출 멘션으로 취급한다. 다른 사람 멘션은 조회 대상이다.
        bot_user_id = (context or {}).get("bot_user_id")
        bot_user_id = bot_user_id if isinstance(bot_user_id, str) else ""

        payload: MentionPayload = {
            "raw_text": raw_text,
            "text": text,
            "question": _extract_question(raw_text, bot_user_id=bot_user_id),
            "user_id": user_id,
            "workspace_id": workspace_id,
            "channel_id": event.get("channel") or "",
            "current_ts": event.get("ts") or "",
            "thread_ts": thread_ts or "",
            "request_log": {
                "route_name": "app_mention",
                "handler_type": "router",
                "status": "handled",
            },
        }
        # 사람 요청만 받는 멘션 handler가 봇 이벤트를 확인할 수 있게 한다.
        if (
            event.get("bot_id")
            or event.get("app_id")
            or event.get("subtype") == "bot_message"
        ):
            payload["is_bot"] = True
        # Slack 본문에는 코드나 비밀값이 포함될 수 있어 운영 로그에는 내용 대신 길이만 남긴다.
        logger.info("Received app_mention: user=%s text_length=%s", user_id, len(raw_text))

        def reply(
            reply_text: str,
            *,
            mention_user: bool = True,
            blocks: list[dict[str, Any]] | None = None,
            client_msg_id: str | None = None,
        ) -> Any:
            clean_text = (reply_text or "").strip()
            if not clean_text:
                clean_text = "응답 내용이 비어 있어"
            if mention_user:
                clean_text = _format_reply_text(user_id, clean_text)
            say_kwargs: dict[str, Any] = {
                "text": clean_text,
                "thread_ts": thread_ts,
                "unfurl_links": False,
                "unfurl_media": False,
            }
            if blocks:
                say_kwargs["blocks"] = blocks
            normalized_client_msg_id = str(client_msg_id or "").strip()
            if normalized_client_msg_id:
                # Slack retry에도 같은 logical 댓글을 재사용할 수 있게 adapter가 키를 지정한다.
                say_kwargs["client_msg_id"] = normalized_client_msg_id
            response = say(**say_kwargs)
            _mark_request_log_reply(payload)
            # 선택형 전달 추적이 실제 서버 발급 message ID를 사용할 수 있다.
            return response

        try:
            mention_handler(payload, reply, client, logger)
        except Exception as exc:
            _set_request_log_status(payload, "error", error_type=type(exc).__name__)
            raise
        finally:
            # 원격 실행 계층이 감사 로그를 직접 소유하는 요청은 adapter가
            # 같은 원문을 다시 저장하지 않도록 message event와 동일한
            # skip_persist 계약을 app_mention에도 적용한다.
            if _should_persist_request_log_event(
                payload,
                event_type="app_mention",
            ):
                _persist_request_log(
                    payload,
                    event_type="app_mention",
                    client=client,
                    logger=logger,
                )
            else:
                logger.debug(
                    "Skipped request log persistence for app_mention "
                    "channel=%s ts=%s",
                    payload.get("channel_id"),
                    payload.get("current_ts"),
                )

    @app.event("message")
    def handle_message_events(
        event: dict[str, Any],
        say,
        client,
        body: dict[str, Any] | None = None,
    ) -> None:
        observe_message(event, body, client)
        subtype = str(event.get("subtype") or "").strip()
        if subtype in {"message_changed", "message_deleted"} and message_change_handler is not None:
            # 원문 변경 observer는 응답 생성과 분리하며 실패가 event 처리를 막지 않는다.
            try:
                message_change_handler(event, body or {}, client)
            except Exception as exc:
                logger.warning("Message change observer failed error_type=%s", type(exc).__name__)
            return
        if subtype and subtype != "bot_message":
            logger.debug("Ignored message event subtype=%s", subtype)
            return
        if message_handler is None:
            logger.debug("Ignored message event without message_handler")
            return

        raw_text = str(event.get("text") or "").strip()
        user_id = str(event.get("user") or "").strip() or None
        bot_id = str(event.get("bot_id") or "").strip()
        bot_profile = event.get("bot_profile")
        bot_profile_dict = bot_profile if isinstance(bot_profile, dict) else {}
        # 봇 간 워크플로는 bot_id/app_id만으로 식별이 안 되는 이벤트가 있어서 bot user id도 보존한다.
        bot_user_id = str(
            bot_profile_dict.get("user_id")
            or (event.get("user") if subtype == "bot_message" else "")
            or ""
        ).strip()
        bot_name = str(
            event.get("username")
            or bot_profile_dict.get("name")
            or ""
        ).strip()
        app_id = str(
            event.get("app_id")
            or bot_profile_dict.get("app_id")
            or ""
        ).strip()
        if not raw_text or (subtype != "bot_message" and not user_id):
            logger.debug("Ignored message event without text/user")
            return

        thread_ts = event.get("thread_ts") or event.get("ts") or ""
        workspace_id = _extract_slack_workspace_id(event, body)
        payload: MessagePayload = {
            "raw_text": raw_text,
            "text": raw_text.lower(),
            "user_id": user_id,
            "bot_user_id": bot_user_id,
            "workspace_id": workspace_id,
            "channel_id": event.get("channel") or "",
            "current_ts": event.get("ts") or "",
            "thread_ts": thread_ts,
            "subtype": subtype,
            "bot_id": bot_id,
            "bot_name": bot_name,
            "app_id": app_id,
            "request_log": {
                "route_name": "message",
                "handler_type": "message_event",
                "status": "handled",
            },
        }
        # 일반 message 이벤트도 원문을 로그로 복제하지 않고 라우팅에 필요한 메타데이터만 남긴다.
        logger.info(
            "Received message: user=%s bot=%s subtype=%s text_length=%s",
            user_id or "unknown",
            bot_id or "none",
            subtype or "none",
            len(raw_text),
        )

        def reply(reply_text: str, *, thread: bool = False) -> None:
            clean_text = (reply_text or "").strip()
            if not clean_text:
                clean_text = "응답 내용이 비어 있어"
            if thread:
                say(
                    text=clean_text,
                    thread_ts=thread_ts,
                    unfurl_links=False,
                    unfurl_media=False,
                )
                _mark_request_log_reply(payload)
                return
            say(
                text=clean_text,
                unfurl_links=False,
                unfurl_media=False,
            )
            _mark_request_log_reply(payload)

        try:
            message_handler(payload, reply, client, logger)
        except Exception as exc:
            _set_request_log_status(payload, "error", error_type=type(exc).__name__)
            raise
        finally:
            if _should_persist_request_log_event(payload, event_type="message"):
                _persist_request_log(
                    payload,
                    event_type="message",
                    client=client,
                    logger=logger,
                )
            else:
                logger.debug(
                    "Skipped request log persistence for unhandled message event channel=%s ts=%s",
                    payload.get("channel_id"),
                    payload.get("current_ts"),
                )

    return app


__all__ = [
    "MentionHandler",
    "MentionPayload",
    "MessageHandler",
    "MessagePayload",
    "SlackMessageReplyFn",
    "SlackReplyFn",
    "SlackRequestLogContext",
    "create_slack_app",
    "merge_request_log_metadata",
    "set_request_log_route",
    "set_request_log_skip_persist",
    "set_request_log_status",
]
