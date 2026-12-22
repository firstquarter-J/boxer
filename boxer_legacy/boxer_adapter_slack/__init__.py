"""Slack adapter package for Boxer.

`boxer` 패키지는 채널 중립 코어를 유지하고,
Slack 런타임과 Slack 전용 어댑터는 이 패키지로 분리한다.
"""

from boxer.core.module_aliases import install_module_aliases

# 기존 설치에서 지정한 모듈 경로도 같은 구현을 불러온다.
install_module_aliases(__name__, {
    "common": "events.handlers",
    "context": "events.threads",
    "factory": "apps.loader",
    "knowledge": "apps.knowledge",
    "message_text": "events.blocks",
    "sample": "apps.sample",
    "utils": "events.text",
})

from boxer_adapter_slack.events.contracts import MentionPayload, SlackReplyFn
from boxer_adapter_slack.events.handlers import create_slack_app
from boxer_adapter_slack.events.request_log import (
    merge_request_log_metadata,
    set_request_log_route,
    set_request_log_skip_persist,
    set_request_log_status,
)
from boxer_adapter_slack.events.threads import load_slack_thread_context_entries

__all__ = [
    "MentionPayload",
    "SlackReplyFn",
    "create_slack_app",
    "load_slack_thread_context_entries",
    "merge_request_log_metadata",
    "set_request_log_route",
    "set_request_log_skip_persist",
    "set_request_log_status",
]
