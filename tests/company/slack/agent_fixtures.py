"""슬랙과 API 테스트에서 같은 대화와 멘션 처리기를 재사용한다."""

import logging
from unittest.mock import Mock

import pytest

from boxer_company.assistant.contracts import build_message_result
from boxer_company.assistant.transport_contracts import (
    AGENT_READ_ROUTE,
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
)
from boxer_company.config import settings
from boxer_company_adapter_slack.runtime import app

_LOGGER = logging.getLogger(__name__)
INCIDENT_ANSWER = build_message_result(
    route=BARCODE_RECORDING_INVESTIGATION_ROUTE, outcome="answered", body="스캔 당시 판정",
)
AGENT_ANSWER = build_message_result(route=AGENT_READ_ROUTE, outcome="answered", body="근거 답변")
REPEATED_QUESTION = "제한목록에 등록이 되어있는데 왜 MB2-X00001여기서 녹화가 진행되었냐고요"
# 운영 질문 구조는 유지하고 병원, 장비와 바코드는 합성 값으로 교체한다.
INCIDENT_QUESTION = (
    "테스트병원(광명) 3진료실(MB2-X00001) 2026-12-03 81000000000 핑크바코드가 녹화가 "
    "진행되었는데 동기화가 되지 않아서 녹화가 진행된 걸까요?\n"
    "MB2-X00001 2026-12-03 로그 확인 시 cfg1_barcode_sync_date”:“2026-11-26 내용이 확인되는데 "
    "11월 26일까지 핑크바코드 동기화가 되었다는 뜻인가요?"
)
INCIDENT_HISTORY = (
    {"kind": "message", "source": "slack", "author_id": "U1",
     "created_at": "1797300000.000001", "text": INCIDENT_QUESTION},
    {"kind": "message", "source": "slack", "author_id": "UBOT",
     "created_at": "1797300000.000002", "text": "다른 바코드 82000000000"},
)


def build_handler(api, render, load_context, *, enabled=False, allowed=True):
    """실제 라우팅을 사용하고 외부 조회와 전송만 대체한다."""
    return app.build_mention_handler(
        base_access_runtime=Mock(is_allowed=Mock(return_value=allowed)),
        company_api_client=api,
        conversation_memory=None,
        natural_language_read_enabled=enabled,
        routing=app.MentionRouting(
            handle_hpa=lambda _: False, handle_security_review=lambda _: False,
            is_scanner_patch=app._is_device_scanner_abi_patch_intent,
            needs_file_context=app.needs_device_file_operation_context,
            match_operation=app.match_company_operation_route,
            operation_stage=app.company_operation_legacy_stage,
        ),
        slack=app.MentionSlackIO(
            load_context=load_context, load_user_name=lambda *_: "Tester",
            load_permalink=lambda *_: None, render_result=render,
            render_download=app.render_device_file_download_delivery,
        ),
    )


@pytest.fixture
def send(monkeypatch):
    monkeypatch.setattr(settings, "AGENT_ENABLED", True)
    message_number = 0

    def invoke(question, response=None, *, actor="U1", context=(), enabled=True, bot=False):
        # 서로 다른 발화는 같은 스레드에서도 별도 요청 ID를 갖는다.
        nonlocal message_number
        message_number = max(message_number, len(context)) + 1
        api = Mock()
        api.answer.side_effect = response if callable(response) else [response]
        api.acknowledge_request_log_delivery.return_value = build_message_result(
            route="request_log_delivery", outcome="answered", body="전송 기록",
        )
        render = Mock(return_value=1)
        # 채널 응답만 대체하고 원글 보존, 최신 댓글 선택과 전송 한도는 실제 로더를 거친다.
        slack = Mock()
        slack.conversations_replies.return_value = {"messages": [
            {
                "user": entry.get("author_id"),
                "ts": entry.get("created_at", f"1797300000.{index:06d}"),
                "text": entry["text"],
            }
            for index, entry in enumerate(context, 1)
        ]}
        handler = build_handler(api, render, app.load_slack_thread_context_entries, enabled=enabled)
        reply = Mock()
        handler(
            {"question": question, "text": question, "workspace_id": "T1", "user_id": actor,
             "channel_id": "C1", "thread_ts": "1797300000.000001", "is_bot": bot,
             "current_ts": f"1797300000.{message_number:06d}"},
            reply, slack, _LOGGER,
        )
        api.answer_with_progress.assert_not_called()
        if reply.called:
            reply.assert_called_once()
            render.assert_not_called()
            api.answer.assert_not_called()
            return [], reply.call_args.args[0]
        render.assert_called_once()
        return api.answer.call_args_list, render.call_args.args[0]

    return invoke
