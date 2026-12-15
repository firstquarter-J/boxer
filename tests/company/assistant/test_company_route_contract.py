"""슬랙 멘션의 권한, 스레드 범위와 실제 전송 결과를 검증한다."""

import logging
from dataclasses import replace
from unittest.mock import Mock

import pytest

from boxer_company.assistant.contracts import build_message_result
from boxer_company.team import context as team_chat_context
from boxer_company_adapter_slack.devices.alerts import post_device_alert_summary
from boxer_company_adapter_slack.dispatch.access import BASE_ACCESS_DENIED_REPLY
from boxer_company_adapter_slack.runtime import app
from tests.company.slack.agent_fixtures import build_handler

_CHANNEL = "C123456"
_THREAD = "1786665600.000001"


def _slack_with_upload_failure_alert(channel_id: str, root_ts: str) -> Mock:
    alert_client = Mock()
    alert_client.chat_postMessage.return_value = {"ts": root_ts}
    alert_client.chat_getPermalink.return_value = {"permalink": ""}
    post_device_alert_summary(
        alert_client,
        {
            "deviceResults": [
                {
                    "hospitalSeq": 1,
                    "hospitalName": "테스트병원",
                    "room": "정밀초음파실",
                    "device": "MB2-X00001",
                    "alertCategory": "upload",
                    "issue": "영상 업로드가 확인되지 않았어",
                    "barcode": "81000000000",
                    "sessionAtLabel": "세션 시작(추정)",
                    "sessionAt": "2026-08-14 08:50:00 KST",
                }
            ]
        },
        channel_id=channel_id,
        logger=logging.getLogger(__name__),
        include_actions=False,
        client_msg_id="11111111-1111-1111-1111-111111111111",
    )
    alert_message = alert_client.chat_postMessage.call_args.kwargs
    slack = Mock()
    slack.auth_test.return_value = {
        "ok": True,
        "user_id": "UBOXER",
        "bot_id": "BBOXER",
    }
    # 접근성 본문이 짧아져도 기존 카드의 Block Kit 식별 항목으로 대상을 찾는다.
    slack.conversations_replies.return_value = {
        "messages": [
            {
                "type": "message",
                "subtype": "bot_message",
                "ts": root_ts,
                "user": "UBOXER",
                "bot_id": "BBOXER",
                "text": "업로드 실패 영상 감지",
                "blocks": alert_message["blocks"],
            }
        ]
    }
    return slack


def _mention(question, api, slack, *, allowed=True, render=None):
    handler = build_handler(
        api, render or Mock(return_value=1), app.load_slack_thread_context_entries, allowed=allowed,
    )
    reply = Mock()
    handler(
        {"text": question, "question": question, "workspace_id": "T1", "user_id": "U1",
         "channel_id": _CHANNEL, "thread_ts": _THREAD, "current_ts": "1786665660.000001"},
        reply, slack, logging.getLogger(__name__),
    )
    return reply


def test_membership_denial_precedes_alert_lookup_and_remote_requests():
    api, slack = Mock(), Mock()
    reply = _mention("이 영상에 어떤 이상이 있는지 확인해줘", api, slack, allowed=False)
    reply.assert_called_once_with(BASE_ACCESS_DENIED_REPLY)
    assert not api.mock_calls
    slack.conversations_replies.assert_not_called()


def test_conversation_question_uses_stored_evidence_without_slack_history(monkeypatch):
    monkeypatch.setattr(team_chat_context, "TEAM_MEMBER_PROFILES", ({"name": "디디", "user_id": "UDD"},))
    api, slack = Mock(), Mock()
    api.answer.return_value = build_message_result(route="company_freeform", outcome="answered", body="대화 요약")
    _mention("오늘 디디가 한 말 요약해줘", api, slack)
    api.answer.assert_called_once()
    assert api.answer.call_args.kwargs["route_group"] == "freeform"
    assert not api.answer.call_args.args[0].context_entries
    slack.conversations_replies.assert_not_called()
    slack.conversations_history.assert_not_called()
    slack.conversations_list.assert_not_called()


def _download(question, monkeypatch):
    monkeypatch.setattr(app.cs, "DEVICE_NOTIFICATION_ALERT_CHANNEL_ID", _CHANNEL)
    slack = _slack_with_upload_failure_alert(_CHANNEL, _THREAD)
    api = Mock()
    api.answer.return_value = build_message_result(route="device_file_download", outcome="answered", body="다운로드 결과")
    _mention(question, api, slack)
    api.answer.assert_called_once()
    assert api.answer.call_args.kwargs["route_group"] == "operations"
    return api.answer.call_args.args[0], slack


def test_download_reply_uses_current_boxer_upload_alert_root(monkeypatch):
    request, slack = _download("영상 다운로드", monkeypatch)
    assert request.actor_id == "U1" and request.conversation_id == _THREAD
    for value in ("81000000000", "2026-08-14", "MB2-X00001", "영상 다운로드"):
        assert value in request.question
    slack.conversations_replies.assert_called_once_with(
        channel=_CHANNEL, ts=_THREAD, limit=1, inclusive=True,
    )


def test_explicit_download_keeps_its_own_scope_in_an_upload_alert_thread(monkeypatch):
    question = "82000000000 2026-08-13 장비명 MB2-X00002 영상 다운로드"
    request, _ = _download(question, monkeypatch)
    assert request.question == question
    assert "trusted_mda_recovery_scope" not in request.metadata


def test_final_slack_failure_does_not_ack_operation_delivery():
    api = Mock()
    result = replace(
        build_message_result(route="device_box_update", outcome="answered", body="업데이트 결과"),
        operation_result={"kind": "device_operation_delivery", "status": "pending"},
    )
    api.answer_with_progress.return_value = result
    render = Mock(side_effect=RuntimeError("render failed"))
    slack = Mock()
    slack.conversations_replies.return_value = {"messages": []}
    with pytest.raises(RuntimeError, match="render failed"):
        _mention("MB2-C00419 박스 업데이트", api, slack, render=render)
    api.answer_with_progress.assert_called_once()
    assert render.call_args.args[0] == result
    api.acknowledge_device_operation_delivery.assert_not_called()
    api.acknowledge_request_log_delivery.assert_called_once()
    assert api.acknowledge_request_log_delivery.call_args.kwargs["delivered"] is False
