from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from boxer_company.assistant import (
    AssistantLink,
    AssistantMessage,
    CompanyAssistantResult,
)
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    render_company_assistant_result,
)
from tests.company.slack.agent_fixtures import build_handler


def _long_presigned_url() -> str:
    return (
        "https://download.example/a.mp4?X-Amz-Credential=requester"
        "&X-Amz-Security-Token=" + "a" * 3_500
    )


def test_slack_bridge_renders_private_link_in_dm_only() -> None:
    uri = _long_presigned_url()
    public_replies: list[str] = []
    client = SimpleNamespace(
        conversations_open=lambda **_kwargs: {"ok": True, "channel": {"id": "D1"}},
        chat_postMessage=Mock(return_value={"ok": True}),
    )
    result = CompanyAssistantResult(
        route="device_file_download",
        outcome="answered",
        messages=(
            AssistantMessage(body="다운로드 링크는 요청자 DM으로 보냈어"),
            AssistantMessage(
                body="개인 다운로드 결과",
                delivery_scope="requester",
                mention_actor=False,
                private_links=(
                    AssistantLink(label="a.mp4", uri=uri),
                    AssistantLink(
                        label="unsafe",
                        uri="http://download.example/unsafe",
                    ),
                ),
            ),
        ),
    )

    sent = render_company_assistant_result(
        result,
        reply=lambda text, **_kwargs: public_replies.append(text),
        actor_id="U1",
        client=client,
        logger=logging.getLogger(__name__),
    )

    assert sent == 3
    assert len(public_replies) == 1
    assert uri not in public_replies[0]
    dm_calls = [call.kwargs for call in client.chat_postMessage.call_args_list]
    assert [call["channel"] for call in dm_calls] == ["D1", "D1"]
    assert dm_calls[0]["text"] == "개인 다운로드 결과"
    assert uri in str(dm_calls[1]["text"])
    assert "unsafe" not in str(dm_calls)


def _download_delivery_result(link_count: int) -> CompanyAssistantResult:
    links = tuple(
        AssistantLink(
            label=f"file-{index}.motion.mp4",
            uri=f"https://download.example/file-{index}.motion.mp4?token={index}",
        )
        for index in range(link_count)
    )
    file_names = [link.label for link in links]
    return CompanyAssistantResult(
        route="device_file_download",
        outcome="answered",
        messages=(
            AssistantMessage(
                body="**장비 영상 다운로드 결과**\n• 링크: `25개`",
                delivery_scope="requester",
                mention_actor=False,
                private_links=links,
            ),
        ),
        operation_result={
            "kind": "device_file_download_delivery",
            "status": "pending",
            "failureNotice": (
                "**장비 영상 다운로드 결과**\n"
                "• 다운로드 링크: DM 전송 실패. 봇 DM 권한을 확인해줘"
            ),
            "linkCount": link_count,
            "links": [
                {
                    "deviceName": "MB2-C00419",
                    "fileName": file_name,
                }
                for file_name in file_names
            ],
            "delivery": {
                "barcode": "48194663047",
                "logDate": "2026-03-06",
                "usedExpandedScope": False,
                "records": [
                    {
                        "deviceName": "MB2-C00419",
                        "deviceSeq": 41,
                        "hospitalSeq": 5,
                        "hospitalRoomSeq": 8,
                        "hospitalName": "테스트병원",
                        "roomName": "1진료실",
                        "fileNames": file_names,
                        "downloadFileNames": file_names,
                    }
                ],
            },
        },
    )


@pytest.mark.parametrize(("failure", "posts"), [("channel", 0), ("send", 5), ("activity", 26)])
def test_download_audit_distinguishes_dm_failure_from_activity_failure(failure: str, posts: int) -> None:
    result = _download_delivery_result(25)
    api, client, reply = Mock(), Mock(), Mock()
    api.answer.return_value = result
    api.acknowledge_device_file_download.side_effect = RuntimeError("activity failed")
    api.acknowledge_request_log_delivery.return_value = SimpleNamespace(
        route="request_log_delivery", outcome="answered",
    )
    dm_failed = failure != "activity"
    client.conversations_open.return_value = {
        "ok": True, "channel": {"id": "C1" if failure == "channel" else "D1"},
    }
    client.chat_postMessage.return_value = {"ok": True}
    if failure == "send":
        client.chat_postMessage.side_effect = [{"ok": True}] * 4 + [RuntimeError("dm failed")]
    question = "48194663047 2026-03-06 영상다운"
    handler = build_handler(api, render_company_assistant_result, lambda *_: ())
    handler(
        {"question": question, "text": question, "workspace_id": "T1", "user_id": "U1",
         "channel_id": "C1", "thread_ts": "1797300000.000001", "current_ts": "1797300000.000001"},
        reply, client, logging.getLogger(__name__),
    )
    # 첫 실패에서 멈추고, 요약과 25개 링크가 모두 도착했을 때만 기록을 한 번 요청한다.
    client.conversations_open.assert_called_once_with(users=["U1"])
    assert client.chat_postMessage.call_count == posts
    assert api.acknowledge_device_file_download.call_count == (0 if dm_failed else 1)
    api.acknowledge_request_log_delivery.assert_called_once()
    audit = api.acknowledge_request_log_delivery.call_args.kwargs
    assert audit["delivered"] is not dm_failed
    assert bool(audit["error_type"]) is dm_failed
    reply.assert_called_once()
    public_reply = reply.call_args.args[0]
    assert ("DM 전송 실패" if dm_failed else "기록하지 못했어") in public_reply
    assert all(link.uri not in public_reply for link in result.messages[0].private_links)
