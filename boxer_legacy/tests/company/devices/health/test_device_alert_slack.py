from __future__ import annotations

import json
import logging
from unittest.mock import Mock

from boxer_company.assistant.transport_contracts import (
    DEVICE_HEALTH_ALERT_MARK_DONE_ACTION,
)
from boxer_company_adapter_slack.devices import alerts as alert


def _item() -> dict[str, object]:
    return {
        "hospitalSeq": 1,
        "hospitalName": "테스트병원",
        "hospital": "#1 테스트병원",
        "room": "1진료실",
        "device": "MB2-TEST1",
        "issue": "LED 이상",
        "alertCategory": "led",
        "problemComponents": ["LED"],
    }


class _App:
    def __init__(self) -> None:
        self.actions: dict[str, object] = {}
        self.views: dict[str, object] = {}

    def action(self, action_id: str):  # type: ignore[no-untyped-def]
        def register(handler):  # type: ignore[no-untyped-def]
            self.actions[action_id] = handler
            return handler

        return register

    def view(self, callback_id: str):  # type: ignore[no-untyped-def]
        def register(handler):  # type: ignore[no-untyped-def]
            self.views[callback_id] = handler
            return handler

        return register


def _action_body(action_id: str) -> dict[str, object]:
    return {
        "trigger_id": "TRIGGER-1",
        "team": {"id": "T1"},
        "user": {"id": "U1"},
        "channel": {"id": "C123456"},
        "message": {"ts": "1723000000.000001"},
        "actions": [
            {
                "action_id": action_id,
                "action_ts": "1723000001.000001",
                "value": json.dumps(_item(), ensure_ascii=False),
            }
        ],
    }


def test_action_fails_closed_when_membership_is_missing() -> None:
    app = _App()
    bridge = Mock()
    membership = Mock(return_value=False)
    alert.attach_device_alert_actions(
        app,
        logging.getLogger("test.alert.denied"),
        membership,
        bridge,
    )
    client = Mock()

    app.actions[DEVICE_HEALTH_ALERT_MARK_DONE_ACTION](
        Mock(),
        _action_body(DEVICE_HEALTH_ALERT_MARK_DONE_ACTION),
        client,
    )

    membership.assert_called_once_with("T1", "U1")
    assert not bridge.method_calls
    client.chat_postMessage.assert_not_called()
