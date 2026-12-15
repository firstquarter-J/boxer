from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock
from zoneinfo import ZoneInfo

from boxer_company.automation.contracts import build_automation_delivery_batch_id
from boxer_company_adapter_slack.automation import delivery as automation_reporter
from boxer_company_adapter_slack.automation.api_client import (
    AutomationRemoteDeliveryBatchRef,
)
from boxer_company_adapter_slack.automation.delivery import (
    AutomationSlackDelivery,
    flush_automation_deliveries,
    remember_automation_delivery,
)

_NOW = datetime(2026, 8, 14, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))


def test_scheduler_batch_journal_acks_only_after_all_receipts_exist(
    tmp_path: Path,
) -> None:
    path = tmp_path / "delivery.json"
    delivery_ids = (
        "device_health_monitor:abc",
        "device_health_monitor:def",
    )
    batch = AutomationRemoteDeliveryBatchRef(
        batch_id=build_automation_delivery_batch_id(
            tenant_id="T1", cycle="device_health_monitor", cycle_key="continuous", delivery_ids=delivery_ids,
        ),
        tenant_id="T1", cycle="device_health_monitor", cycle_key="continuous", delivery_ids=delivery_ids,
    )
    first = AutomationSlackDelivery(
        delivery_id=delivery_ids[0],
        external_message_id="1723600000.000400",
        permalink="",
        delivered_at=_NOW,
    )
    remember_automation_delivery(
        cycle="device_health_monitor",
        cycle_key="continuous",
        delivery=first,
        batch=batch,
        state_path=path,
    )
    client = Mock()
    client.acknowledge_batch.return_value.acknowledged = True

    # 첫 POST 뒤 crash한 journal은 부분 ACK하지 않고 batch identity를 보존한다.
    assert not flush_automation_deliveries(
        client,  # type: ignore[arg-type]
        cycle="device_health_monitor",
        cycle_key="continuous",
        scheduled_at=_NOW,
        state_path=path,
    )
    client.acknowledge_batch.assert_not_called()
    partial_journal = automation_reporter.load_automation_delivery_journal(
        cycle="device_health_monitor",
        state_path=path,
    )
    assert partial_journal is not None
    assert partial_journal.batch == batch
    assert partial_journal.batch_complete is False
    assert partial_journal.receipt_delivery_ids == (delivery_ids[0],)

    remember_automation_delivery(
        cycle="device_health_monitor",
        cycle_key="continuous",
        delivery=AutomationSlackDelivery(
            delivery_id=delivery_ids[1],
            external_message_id="1723600000.000401",
            permalink="",
            delivered_at=_NOW,
        ),
        batch=batch,
        state_path=path,
    )
    assert flush_automation_deliveries(
        client,  # type: ignore[arg-type]
        cycle="device_health_monitor",
        cycle_key="continuous",
        scheduled_at=_NOW,
        state_path=path,
    )
    client.acknowledge_batch.assert_called_once()
    assert client.acknowledge_batch.call_args.kwargs["batch"] == batch
    state = json.loads(path.read_text(encoding="utf-8"))
    assert state["cycles"]["device_health_monitor"]["receipts"] == []
