# Boxer Slack Adapter

Public Slack adapter package for Boxer.

이 패키지는 `boxer` 위에 붙는 공개 Slack runtime / adapter authoring helper를 제공한다.

This package contains:

- Slack runtime
- common event/reply wrapper
- 설정한 채널에서 Markdown 또는 Notion 문서로 답하는 멘션 처리
- sample/reference adapter

## 코드 구조

- `runtime.py`는 Socket Mode로 봇을 실행하고 `settings.py`는 사용할 앱과 Slack 연결 설정을 읽는다.
- `apps/`에는 앱 선택기, 기본 샘플 앱과 Markdown 또는 Notion 지식 앱이 있다.
- `events/`에서 멘션과 메시지를 받고, 스레드 문맥과 블록 텍스트를 읽어 답변을 전달한다.

## Install

```bash
pip install -e .
pip install -e ./boxer_adapter_slack
```

## Public API

- `from boxer_adapter_slack import create_slack_app`
- `from boxer_adapter_slack import set_request_log_route`
- `from boxer_adapter_slack import MentionPayload, SlackReplyFn`

## Minimal Example

```python
from slack_bolt import App

from boxer_adapter_slack import (
    MentionPayload,
    SlackReplyFn,
    create_slack_app,
    set_request_log_route,
)


def create_app() -> App:
    def _handle_mention(payload: MentionPayload, reply: SlackReplyFn, _client, _logger) -> None:
        if payload["question"].strip() == "ping":
            set_request_log_route(payload, "sample_ping")
            reply("pong")
            return
        set_request_log_route(payload, "sample_default")
        reply("slack adapter is running")

    return create_slack_app(_handle_mention)
```

CLI entrypoint는 `boxer-slack`이다.

설정만으로 문서 질의응답을 시작하는 방법은 저장소의 [Slack 문서 질의응답](../README.md#slack-문서-질의응답)에서 확인할 수 있다.
