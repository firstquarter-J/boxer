from __future__ import annotations

import logging
from unittest.mock import Mock

from boxer_company.recordings.media.scope import resolve_recording_media_diagnosis_scope
from boxer_company_adapter_slack.api.client import _serialize_request
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    build_company_assistant_request,
)
from boxer_company_adapter_slack.dispatch.recording_media_context import (
    load_recording_media_thread_context_entries,
)
from boxer_company_api.assistant.schemas import AssistantTurnInput

_ROOT_TS = "1793607878.637159"
_CURRENT_TS = "1793614278.637160"


def _root() -> dict:
    # 운영에서 확인한 짧은 text와 상세 block 구조를 합성 식별값으로 재현한다.
    return {
        "type": "message",
        "ts": _ROOT_TS,
        "user": "UBOXER",
        "text": "*녹화 영상 이상 알림, 장비 상태 확인 필요*",
        "metadata": {"event_payload": {"auth": "hidden-auth"}},
        "blocks": [
            {
                "type": "header",
                "block_id": "hidden-header-id",
                "text": {"type": "plain_text", "text": ":white_check_mark: 확인 완료, 녹화 영상 이상"},
            },
            {
                "type": "section",
                "block_id": "hidden-identity-id",
                "text": {"type": "mrkdwn", "text": "담당자 <@UOWNER> 처리 완료"},
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": ":gear: *장비*\n<https://device.invalid/monitor?auth=hidden-auth|MB2-TEST1>",
                    },
                    {"type": "mrkdwn", "text": ":door: *병실*\n`숨길 병실`"},
                    {"type": "mrkdwn", "text": ":label: *바코드*\n`12345678901`"},
                    {
                        "type": "mrkdwn",
                        "text": ":clock1: *세션 시작*\n2026-11-02 17:19:43 KST",
                    },
                ],
            },
            {
                "type": "section",
                "block_id": "hidden-detail-id",
                "text": {
                    "type": "mrkdwn",
                    "text": "🔎 *감지 내용*\n영상 디코딩 실패\n장비 상세 오류 없음",
                },
                "fields": [
                    {
                        "type": "mrkdwn",
                        "text": "🕒 *감지 시각*\n2026-11-02 17:24:31 KST",
                    },
                ],
            },
            {
                "type": "section",
                "block_id": "hidden-contact-id",
                "fields": [
                    {"type": "mrkdwn", "text": "📞 *전화*\n01099999999"},
                    {"type": "mrkdwn", "text": "💬 *문자*\n01088888888"},
                ],
            },
            {
                "type": "actions",
                "block_id": "hidden-action-id",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "병원 문자 보내기"},
                        "value": '{"barcode":"99999999999","auth":"hidden-auth"}',
                        "url": "https://hidden.invalid",
                    },
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "장비 음성 안내"},
                        "value": "MB2-OTHER2",
                    },
                ],
            },
        ],
    }


def _round_trip(entries: list[dict]):
    payload = {
        "workspace_id": "T1",
        "user_id": "U1",
        "channel_id": "C1",
        "current_ts": _CURRENT_TS,
        "thread_ts": _ROOT_TS,
        "question": "이 영상에 어떤 이상 있어?",
        "request_log": {"request_key": "media-block-contract"},
    }
    request = build_company_assistant_request(
        payload, context_entries=entries, metadata={"route_group": "operations"}
    )
    serialized = _serialize_request(request, route_group="operations")
    restored = AssistantTurnInput.model_validate(serialized).to_company_request(
        "media-block-contract"
    )
    return serialized, restored, resolve_recording_media_diagnosis_scope(restored)


def test_short_fallback_blocks_survive_real_slack_to_api_contract() -> None:
    root = _root()
    assert "12345678901" not in root["text"] and "MB2-TEST1" not in root["text"]
    client, fallback = Mock(), Mock()
    client.conversations_replies.return_value = {
        "messages": [root],
        "has_more": True,
        "response_metadata": {"next_cursor": "ignored-cursor"},
    }
    entries = load_recording_media_thread_context_entries(
        client,
        logging.getLogger(__name__),
        "C1",
        _ROOT_TS,
        _CURRENT_TS,
        fallback_loader=fallback,
    )
    wire, restored, scope = _round_trip(entries)
    assert len(wire["contextEntries"]) == len(restored.context_entries) == 1
    assert restored.context_entries[0]["created_at"] == _ROOT_TS
    assert (
        scope.reason is None
        and scope.barcode == "12345678901"
        and scope.device_name == "MB2-TEST1"
    )
    assert scope.recorded_at == "2026-11-02 17:19:43"
    text = wire["contextEntries"][0]["text"]
    for hidden in (
        "UOWNER",
        "숨길 병실",
        "01099999999",
        "01088888888",
        "hidden-",
        "https://",
        "auth=",
        "MB2-OTHER2",
        "99999999999",
    ):
        assert hidden not in text
    assert "*바코드*\n`12345678901`" in text and "*세션 시작*\n2026-11-02" in text
    fallback.assert_not_called()
    client.conversations_replies.assert_called_once_with(
        channel="C1", ts=_ROOT_TS, limit=1, inclusive=True
    )
    client.conversations_history.assert_not_called()


def test_many_long_replies_cannot_push_the_media_root_out_of_api_window() -> None:
    # 과거 blind spot인 loader 12개와 API 12k 제한을 실제 직렬화까지 검증한다.
    comments = [
        {"ts": f"1793610000.{index:06d}", "user": "UCOMMENT", "text": "댓글" * 3000}
        for index in range(12)
    ]
    client = Mock()
    client.conversations_replies.return_value = {
        "messages": [_root(), *comments],
        "has_more": True,
        "response_metadata": {"next_cursor": "unused"},
    }
    entries = load_recording_media_thread_context_entries(
        client, logging.getLogger(__name__), "C1", _ROOT_TS, _CURRENT_TS
    )
    wire, _, scope = _round_trip(entries)
    assert len(wire["contextEntries"]) == 1 and scope.reason is None
    assert "댓글" not in wire["contextEntries"][0]["text"]
    client.conversations_replies.assert_called_once_with(
        channel="C1", ts=_ROOT_TS, limit=1, inclusive=True
    )
