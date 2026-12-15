from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from boxer_company.automation.service import (
    AutomationCycleRequest,
    AutomationCycleResult,
    AutomationCycleService,
    AutomationDelivery,
    AutomationDeliveryReceipt,
)
from boxer_company_api.scheduling.coordinator import (
    AutomationCycleTrigger,
    AutomationCycleUncertainError,
    DurableAutomationCycleCoordinator,
    JsonAutomationCycleStateStore,
)

_NOW = datetime(2026, 8, 10, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))


@dataclass
class _WeeklyHandler:
    name: str = "weekly_recordings"
    acknowledge_calls: int = 0

    def run(
        self,
        request: AutomationCycleRequest,
    ) -> AutomationCycleResult:
        return AutomationCycleResult(
            cycle="weekly_recordings",
            outcome="completed",
            cursor={"cycleCompleted": True},
            deliveries=(
                AutomationDelivery(
                    delivery_id="weekly_recordings:2026-08-03",
                    kind="weekly_recordings_report",
                    payload={"totalCount": 10},
                ),
            ),
            metrics={"recordingCount": 10},
        )

    def acknowledge(
        self,
        request: AutomationCycleRequest,
        receipts: tuple[AutomationDeliveryReceipt, ...],
    ) -> dict[str, Any]:
        self.acknowledge_calls += 1
        raise RuntimeError("private sheet response")


def _trigger(
    request_id: str,
    *,
    receipts: tuple[AutomationDeliveryReceipt, ...] = (),
    ack_only: bool = False,
) -> AutomationCycleTrigger:
    return AutomationCycleTrigger(
        request_id=request_id,
        tenant_id="T1",
        cycle="weekly_recordings",
        cycle_key="weekly:2026-08-03",
        scheduled_at=_NOW,
        delivery_receipts=receipts,
        ack_only=ack_only,
    )


def _coordinator(
    state_path: Path,
    handler: _WeeklyHandler,
) -> DurableAutomationCycleCoordinator:
    return DurableAutomationCycleCoordinator(
        AutomationCycleService((handler,)),  # type: ignore[arg-type]
        JsonAutomationCycleStateStore(state_path),
        clock=lambda: _NOW,
    )


def test_delivery_ack_hook_failure_keeps_receipt_unapplied_and_blocks_retry(
    tmp_path: Path,
) -> None:
    handler = _WeeklyHandler()
    coordinator = _coordinator(tmp_path / "automation.json", handler)
    first = coordinator.run(_trigger("cycle:first"))
    receipt = AutomationDeliveryReceipt(
        delivery_id=first.deliveries[0].delivery_id,
        status="sent",
        external_message_id="171.001",
        permalink="https://example.slack.com/archives/C1/p1",
        delivered_at=_NOW,
    )

    with pytest.raises(RuntimeError):
        coordinator.run(
            _trigger(
                "cycle:ack",
                receipts=(receipt,),
                ack_only=True,
            )
        )
    with pytest.raises(AutomationCycleUncertainError):
        coordinator.run(
            _trigger(
                "cycle:ack-again",
                receipts=(receipt,),
                ack_only=True,
            )
        )

    assert handler.acknowledge_calls == 1


def test_daily_progress_is_cas_persisted_before_failed_run_returns(
    tmp_path: Path,
) -> None:
    @dataclass
    class _FailingProgressHandler:
        name: str = "daily_device_round"

        def run(
            self,
            request: AutomationCycleRequest,
        ) -> AutomationCycleResult:
            assert request.progress_callback is not None
            request.progress_callback(
                {
                    **dict(request.cursor),
                    "activeHospitalSeq": 22,
                    "activeHospitalName": "테스트병원",
                    "activeHospitalStartedAt": _NOW.isoformat(),
                    "activeHospitalDeviceCount": 2,
                    "activeDeviceIndex": 1,
                    "activeDeviceName": "MB2-TEST",
                    "activeDeviceUpdatedAt": _NOW.isoformat(),
                }
            )
            raise RuntimeError("synthetic device failure")

    state_path = tmp_path / "daily-progress.json"
    coordinator = DurableAutomationCycleCoordinator(
        AutomationCycleService((_FailingProgressHandler(),)),  # type: ignore[arg-type]
        JsonAutomationCycleStateStore(state_path),
        clock=lambda: _NOW,
    )
    options = {
        "autoUpdateAgent": False,
        "autoUpdateBoxFree": False,
        "autoUpdateBoxPaid": False,
        "autoCleanupTrashCan": False,
        "autoPowerOff": False,
    }

    with pytest.raises(RuntimeError, match="synthetic device failure"):
        coordinator.run(
            AutomationCycleTrigger(
                request_id="cycle:daily:progress-failed",
                tenant_id="T1",
                cycle="daily_device_round",
                cycle_key="daily:2026-08-10",
                scheduled_at=_NOW,
                options=options,
            )
        )

    document = json.loads(state_path.read_text(encoding="utf-8"))
    state = next(iter(document["cycles"].values()))
    # handler 완료를 기다리지 않고 device_started 시점의 active cursor와
    # 같은 request in-flight가 한 revision에 함께 남는다.
    assert state["cursor"]["activeHospitalSeq"] == 22
    assert state["cursor"]["activeDeviceIndex"] == 1
    assert state["cursor"]["activeDeviceName"] == "MB2-TEST"
    assert state["inFlight"]["requestId"] == (
        "cycle:daily:progress-failed"
    )
