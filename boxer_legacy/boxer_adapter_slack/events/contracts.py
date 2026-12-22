"""Slack 멘션과 메시지의 입력, 응답 콜백, 요청 로그 계약."""

import logging
from collections.abc import Callable
from datetime import datetime
from typing import Any, NotRequired, Protocol, TypedDict


class SlackRequestLogContext(TypedDict, total=False):
    route_name: str
    route_mode: str | None
    handler_type: str
    status: str
    user_name: str | None
    request_key: str | None
    subject_type: str | None
    subject_key: str | None
    requested_date: str | None
    error_type: str | None
    metadata: dict[str, Any]
    reply_count: int
    first_replied_at_utc: datetime | None
    permalink: str | None
    thread_permalink: str | None
    skip_persist: bool


class MentionPayload(TypedDict):
    raw_text: str
    text: str
    question: str
    user_id: str | None
    workspace_id: str
    channel_id: str
    current_ts: str
    thread_ts: str
    request_log: SlackRequestLogContext
    is_bot: NotRequired[bool]


class MessagePayload(TypedDict):
    raw_text: str
    text: str
    user_id: str | None
    bot_user_id: str
    workspace_id: str
    channel_id: str
    current_ts: str
    thread_ts: str
    subtype: str
    bot_id: str
    bot_name: str
    app_id: str
    request_log: SlackRequestLogContext


class SlackReplyFn(Protocol):
    def __call__(
        self,
        text: str,
        *,
        mention_user: bool = True,
        blocks: list[dict[str, Any]] | None = None,
        client_msg_id: str | None = None,
    ) -> Any: ...


MentionHandler = Callable[[MentionPayload, SlackReplyFn, Any, logging.Logger], None]


class SlackMessageReplyFn(Protocol):
    def __call__(self, text: str, *, thread: bool = False) -> None: ...


MessageHandler = Callable[[MessagePayload, SlackMessageReplyFn, Any, logging.Logger], None]
