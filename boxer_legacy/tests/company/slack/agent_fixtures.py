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
INCIDENT_THREAD = (
    ("U1", ("테스트병원(광명) 3진료실(MB2-X00001) 2026-12-03 81000000000 핑크바코드가 녹화가 "
           "진행되었는데 동기화가 되지 않아서 녹화가 진행된 걸까요?\n\n"
           "MB2-X00001 2026-12-03 로그 확인 시 cfg1_barcode_sync_date”:“2026-11-26 내용이 확인되는데 "
           "11월 26일까지 핑크바코드 동기화가 되었다는 뜻인가요?")),
    ("U1", "81000000000 바코드는 핑크바코드로 MB2-X00001에서 녹화가 진행되면 안되는데 왜 녹화가 진행된걸까요?"),
    ("U1", REPEATED_QUESTION),
    ("U1", REPEATED_QUESTION),
    ("U2", "81000000000 바코드가 제한목록에 등록이 되어있는데 왜 MB2-X00001여기서 녹화가 진행되었을까요?"),
    ("U2", "MB2-X00001 장비의 유효성검사가 늦게 적용되었을까?"),
)


def incident_history(index):
    # 앞선 답변의 다른 바코드가 다음 질문의 대상이 되지 않는지 함께 확인한다.
    history = []
    for actor, question in INCIDENT_THREAD[:index]:
        for author, text in ((actor, question), ("UBOT", "다른 바코드 82000000000")):
            history.append(
                {
                    "kind": "message",
                    "source": "slack",
                    "author_id": author,
                    "text": text,
                    "created_at": f"1797300000.{1 + len(history):06d}",
                }
            )
    return history


def build_handler(api, render, load_context, *, enabled=False, allowed=True):
    """실제 라우팅을 사용하고 외부 조회와 전송만 대체한다."""
    return app.build_mention_handler(
        base_access_runtime=Mock(is_allowed=Mock(return_value=allowed)),
        company_api_client=api,
        conversation_memory=None,
        natural_language_read_enabled=enabled,
        remote_read_services=app._build_remote_read_service(
            api, _LOGGER, natural_language_read_enabled=enabled,
        ),
        remote_operation_service=app.wrap_company_operations_service(
            None, api, _LOGGER, app.match_company_operation_route, app.company_operation_route_names(),
        ),
        routing=app.MentionRouting(
            handle_hpa=lambda _: False, handle_security_review=lambda _: False,
            is_scanner_patch=app._is_device_scanner_abi_patch_intent,
            needs_file_context=app.needs_device_file_operation_context,
            match_operation=app.match_company_operation_route,
            operation_stage=app.company_operation_legacy_stage,
        ),
        slack=app.MentionSlackIO(
            load_context=load_context, load_user_name=lambda *_: "Tester",
            load_permalink=lambda *_: None, render_result=render, render_download=Mock(),
        ),
    )


@pytest.fixture
def send(monkeypatch):
    monkeypatch.setattr(settings, "AGENT_ENABLED", True)

    def invoke(question, *responses, actor="U1", context=(), enabled=True, bot=False):
        api = Mock()
        api.answer.side_effect = responses
        api.acknowledge_request_log_delivery.return_value = build_message_result(
            route="request_log_delivery", outcome="answered", body="전송 기록",
        )
        render = Mock(return_value=1)
        handler = build_handler(api, render, lambda *_: tuple(context), enabled=enabled)
        reply = Mock()
        handler(
            {"question": question, "text": question, "workspace_id": "T1", "user_id": actor,
             "channel_id": "C1", "thread_ts": "1797300000.000001", "is_bot": bot,
             "current_ts": f"1797300000.{1+len(context):06d}"},
            reply, Mock(), _LOGGER,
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
