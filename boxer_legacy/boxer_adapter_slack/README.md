# Boxer Slack Adapter

`boxer-slack`으로 Socket Mode 봇을 실행한다. [Slack 설정과 문서 질의응답](../README.md#slack-문서-질의응답)을 마치면 다음 순서로 앱을 선택한다.

1. `ADAPTER_ENTRYPOINT`가 있으면 지정한 앱을 실행한다.
2. 문서 소스, 경로, 페이지 ID, 허용 채널 중 하나라도 설정하면 문서 앱이 설정을 검증한다. 허용한 채널에서만 현재 멘션을 검색하고 발췌와 출처를 스레드에 보낸다.
3. 둘 다 없으면 `ping`에 답하는 샘플 앱을 실행한다.

## 코드 구조

- `runtime.py`는 Socket Mode로 봇을 실행하고 `settings.py`는 사용할 앱과 Slack 연결 설정을 읽는다.
- `apps/`에는 앱 선택기, 기본 샘플 앱과 Markdown 또는 Notion 지식 앱이 있다.
- `events/`에서 멘션과 메시지를 받고, 스레드 문맥과 블록 텍스트를 읽어 답변을 전달한다.

## 설치

[코어 설치 폴더](../README.md#빠른-시작)에서 실행한다.

```bash
python -m pip install -e . -e ./boxer_adapter_slack
```

## 사용자 정의 앱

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

위 함수가 `my_project.slack`에 있으면 `ADAPTER_ENTRYPOINT=my_project.slack:create_app`으로 지정한다. 채널별 대화 수집과 접근 권한 검사는 앱에서 담당한다. [FAQ 라우터 예제](../examples/custom_adapter/)에서 질문 분기와 민감 정보 차단 예시를 볼 수 있다.
