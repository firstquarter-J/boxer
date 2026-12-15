from __future__ import annotations

import json
import logging
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest
from slack_sdk.errors import SlackApiError
from slack_sdk.web.slack_response import SlackResponse

from boxer_company.automation.contracts import (
    AutomationDelivery,
    build_automation_delivery_batch_id,
)
from boxer_company_adapter_slack.automation import delivery as automation_reporter
from boxer_company_adapter_slack.automation import device_round as daily
from boxer_company_adapter_slack.automation.api_client import (
    AutomationRemoteAckResult,
    AutomationRemoteDeliveryBatch,
)

_NOW = datetime(2026, 10, 2, 23, 30, tzinfo=ZoneInfo("Asia/Seoul"))
_CYCLE_KEY = "daily:2026-10-02"


def _section(text: str) -> dict[str, object]:
    return {"type": "section", "text": {"type": "mrkdwn", "text": text}}


def _flatten(chunks: list[list[dict[str, object]]]) -> list[dict[str, object]]:
    return [block for chunk in chunks for block in chunk]


def _daily_batch() -> AutomationRemoteDeliveryBatch:
    device_count = 31
    extra_detail = "\n  *확인* " + "장비 상태와 저장 공간 정상. " * 15
    device_lines = [
        f"• *4층 {index:02d}진료실* | *MB2-TEST{index:03d}* | 🟢 *정상*\n"
        "  *에이전트 업데이트* 🟢 *업데이트 완료* | `2.0.2` -> `2.0.3`\n"
        "  *박스 업데이트* 🟢 *업데이트 완료* | `2.11.307` -> `2.11.310`"
        f"{extra_detail}"
        for index in range(1, device_count + 1)
    ]
    blocks = [
        {"type": "header", "text": {"type": "plain_text", "text": "#345 테스트병원"}},
        {
            "type": "context",
            "elements": [
                {"type": "mrkdwn", "text": f"장비 `{device_count}대` | 야간 순회"}
            ],
        },
        {
            "type": "rich_text",
            "elements": [
                {
                    "type": "rich_text_list",
                    "style": "bullet",
                    "elements": [
                        {
                            "type": "rich_text_section",
                            "elements": [
                                {
                                    "type": "text",
                                    "text": f"🟢 업데이트 성공 {device_count}대",
                                }
                            ],
                        }
                    ],
                }
            ],
        },
        {"type": "divider"},
        *[_section(line) for line in device_lines],
    ]
    delivery_id = "daily_device_round:2026-10-02:345"
    delivery = AutomationDelivery(
        delivery_id=delivery_id,
        kind="daily_device_round_report",
        payload={
            "runDate": "2026-10-02",
            "hospitalSeq": 345,
            "hospitalName": "테스트병원",
            "deviceCount": device_count,
            "scheduledDeviceCount": device_count,
            "statusCounts": {"정상": device_count},
            "updateCounts": {"agentUpdated": device_count, "boxUpdated": device_count},
            "cleanupCounts": {},
            "powerCounts": {},
            "summaryLine": f"업데이트 성공 {device_count}대",
            "messageBlocks": blocks,
            "fallbackText": "#345 테스트병원\n\n" + "\n\n".join(device_lines),
            "deviceResults": [
                {"deviceName": f"MB2-TEST{index:03d}"}
                for index in range(1, device_count + 1)
            ],
        },
    )
    return AutomationRemoteDeliveryBatch(
        batch_id=build_automation_delivery_batch_id(
            tenant_id="T1", cycle="daily_device_round", cycle_key=_CYCLE_KEY,
            delivery_ids=(delivery.delivery_id,),
        ),
        tenant_id="T1",
        cycle="daily_device_round",
        cycle_key=_CYCLE_KEY,
        scheduled_at=_NOW,
        channel_id="C123456",
        deliveries=(delivery,),
    )


class _SlackClient:
    def __init__(self, *, fail_on_body: int | None = None) -> None:
        self.messages: list[dict[str, object]] = []
        self.accepted_ids: dict[str, str] = {}
        self.fail_on_body = fail_on_body
        self.body_count = 0

    def chat_postMessage(self, **kwargs: object) -> dict[str, str]:
        self.messages.append(deepcopy(kwargs))
        if "blocks" in kwargs:
            self.body_count += 1
            if self.body_count == self.fail_on_body:
                # 일부 댓글만 전송된 상태에서 실패해도 domain receipt를
                # 확정하지 않고 같은 part ID로 재시도하는 상황을 재현한다.
                response = SlackResponse(
                    client=Mock(),
                    http_verb="POST",
                    api_url="https://slack.com/api/chat.postMessage",
                    req_args={},
                    data={"ok": False, "error": "internal_error"},
                    headers={},
                    status_code=200,
                )
                raise SlackApiError("mock Slack refusal", response)
        message_id = str(kwargs["client_msg_id"])
        timestamp = self.accepted_ids.setdefault(
            message_id,
            f"1790970600.{len(self.accepted_ids) + 1:06d}",
        )
        return {"ts": timestamp}


def _use_journal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    state_path = tmp_path / "delivery.json"
    monkeypatch.setattr(
        automation_reporter.cs, "AUTOMATION_DELIVERY_STATE_PATH", str(state_path)
    )
    # pacing 자체는 유지하되 mock 발송 검증에서 실제 1초 대기를 하지 않는다.
    monkeypatch.setattr(daily.threading, "Event", Mock())
    return state_path


def test_failed_middle_chunk_leaves_no_receipt_and_replays_same_ids(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    state_path = _use_journal(tmp_path, monkeypatch)
    batch = _daily_batch()
    blocks = batch.deliveries[0].payload["messageBlocks"]
    chunks = daily._split_daily_device_round_blocks(blocks)
    assert len(chunks) >= 3
    api = Mock(
        pull_pending=Mock(side_effect=[batch, batch, None]),
        acknowledge_batch=Mock(
            return_value=AutomationRemoteAckResult(acknowledged=True)
        ),
    )
    client = _SlackClient(fail_on_body=2)
    logger = logging.getLogger("test.daily.chunk.replay")

    with pytest.raises(SlackApiError):
        daily._run_daily_device_round_if_due(
            client, logger, now=_NOW, automation_client=api
        )
    failed_calls = deepcopy(client.messages)
    state = json.loads(state_path.read_text())["cycles"]["daily_device_round"]
    assert state["receipts"] == []
    assert state["threadReceipt"]["rootMessageId"]
    api.acknowledge_batch.assert_not_called()

    assert daily._run_daily_device_round_if_due(
        client, logger, now=_NOW, automation_client=api
    )
    replay_calls = client.messages[len(failed_calls) :]
    assert len(replay_calls) == len(chunks)
    assert [message["client_msg_id"] for message in failed_calls[1:]] == [
        message["client_msg_id"] for message in replay_calls[:2]
    ]
    assert all(
        message["thread_ts"] == state["threadReceipt"]["rootMessageId"]
        for message in replay_calls
    )
    assert _flatten([message["blocks"] for message in replay_calls]) == blocks
    receipts = json.loads(state_path.read_text())["cycles"]["daily_device_round"][
        "receipts"
    ]
    assert len(receipts) == 1
    api.acknowledge_batch.assert_not_called()

    # 다음 poll은 모든 chunk의 확정 receipt를 한 번만 ACK하고,
    # pending이 없으면 Slack 메시지를 추가로 보내지 않는다.
    message_count = len(client.messages)
    assert (
        daily._run_daily_device_round_if_due(
            client, logger, now=_NOW, automation_client=api
        )
        is False
    )
    api.acknowledge_batch.assert_called_once()
    assert len(api.acknowledge_batch.call_args.kwargs["receipts"]) == 1
    assert len(client.messages) == message_count
    assert (
        json.loads(state_path.read_text())["cycles"]["daily_device_round"]["receipts"]
        == []
    )
