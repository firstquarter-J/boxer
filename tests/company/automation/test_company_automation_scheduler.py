from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from boxer_company.automation.schedule import AutomationScheduleConfig
from boxer_company.common.protected_json import create_protected_json_file
from boxer_company_api.scheduling.coordinator import (
    JsonAutomationCycleStateStore,
    automation_state_key,
)
from boxer_company_api.scheduling.scheduler import (
    AutomationDeliveryTarget,
    AutomationScheduler,
    AutomationSchedulerSettings,
    ScheduledAutomationRun,
)

_KST = ZoneInfo("Asia/Seoul")
_TENANT = "T1"
_DAILY_OPTIONS = {
    "autoUpdateAgent": False,
    "autoUpdateBoxFree": False,
    "autoUpdateBoxPaid": False,
    "autoCleanupTrashCan": False,
    "autoPowerOff": False,
}


def _settings(
    tmp_path: Path,
    *cycles: str,
    schedule: AutomationScheduleConfig | None = None,
) -> AutomationSchedulerSettings:
    # 운영은 CLI로 생성한 파일만 사용한다. daily 설정이 사라진 파일을
    # 환경 기본값으로 되돌리지 않도록 테스트에도 초기 revision을 준비한다.
    state_path = tmp_path / "automation.json"
    if not state_path.exists():
        create_protected_json_file(
            state_path, {"version": 1, "cycles": {}}, label="automation",
        )
    return AutomationSchedulerSettings(
        tenant_id=_TENANT,
        state_path=str(tmp_path / "automation.json"),
        enabled_cycles=cycles,  # type: ignore[arg-type]
        schedule=schedule or AutomationScheduleConfig(),
        delivery_targets={
            cycle: AutomationDeliveryTarget("C123456")
            for cycle in cycles
            if cycle != "sms_delivery"
        },  # type: ignore[arg-type]
        daily_options=_DAILY_OPTIONS,
    )


def test_weekly_query_retry_survives_restart_and_stops_after_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from pymysql.err import OperationalError

    from boxer_company.automation import service as automation
    from boxer_company.automation.service import (
        AutomationCycleService,
        AutomationDeliveryReceipt,
        WeeklyRecordingsCycleHandler,
    )
    from boxer_company_api.scheduling.coordinator import (
        AutomationCycleTrigger,
        DurableAutomationCycleCoordinator,
    )

    # 실제 handler/coordinator/scheduler를 연결해 실패 완료와 발송 ACK를 구분한다.
    now = datetime(2026, 10, 5, 9, 0, tzinfo=_KST)
    calls = 0

    def summary(**_kwargs: Any) -> dict[str, Any]:
        nonlocal calls, now
        calls += 1
        if calls == 1:
            now += timedelta(seconds=25)
            raise OperationalError(3024, "private-db-timeout")
        return {"weekStartDate": "2026-09-28", "weekEndDate": "2026-10-04", "totalCount": 3}

    monkeypatch.setattr(automation, "_build_weekly_recordings_report_summary", summary)
    settings = _settings(tmp_path, "weekly_recordings")
    store = JsonAutomationCycleStateStore(settings.state_path)
    coordinator = DurableAutomationCycleCoordinator(
        AutomationCycleService((WeeklyRecordingsCycleHandler(),)), store, clock=lambda: now,
    )
    triggers = []

    def run_cycle(run: ScheduledAutomationRun) -> None:
        trigger = AutomationCycleTrigger(
            request_id=run.request_id, tenant_id=run.tenant_id, cycle=run.cycle,
            cycle_key=run.cycle_key, scheduled_at=run.scheduled_at,
            delivery_target={"channelId": "C123456", "conversation": {}},
        )
        triggers.append(trigger)
        coordinator.run(trigger)

    scheduler = AutomationScheduler(settings, store, run_cycle)
    scheduler.run_once(now=now)
    key = automation_state_key(_TENANT, "weekly_recordings", "weekly:2026-09-28")
    failed_state = store.load(key)
    assert calls == 1
    assert "inFlight" not in failed_state
    assert failed_state["cycleCompleted"] is False
    assert failed_state["pendingDeliveries"] == []
    assert failed_state["cursor"]["queryRetryable"] is True
    assert failed_state["lastCompletedAt"] == now.isoformat()

    # 재시작 후에도 시작 시각이 아닌 실패 완료 시각부터 정확히 5분을 기다린다.
    scheduler = AutomationScheduler(settings, JsonAutomationCycleStateStore(settings.state_path), run_cycle)
    assert scheduler.run_once(now=now + timedelta(minutes=5, microseconds=-1)).attempted == ()
    assert calls == 1
    now += timedelta(minutes=5)
    assert scheduler.run_once(now=now).attempted == ("weekly_recordings",)
    state = store.load(key)
    assert calls == 2
    assert triggers[0].request_id != triggers[1].request_id
    assert "queryRetryable" not in state["cursor"]
    assert "inFlight" not in state
    assert len(state["pendingDeliveries"]) == 1
    assert state["cycleCompleted"] is False
    assert scheduler.run_once(now=now + timedelta(minutes=6)).attempted == ()

    coordinator.run(AutomationCycleTrigger(
        request_id="weekly:ack", tenant_id=_TENANT, cycle="weekly_recordings",
        cycle_key="weekly:2026-09-28", scheduled_at=now, ack_only=True,
        delivery_receipts=(AutomationDeliveryReceipt(
            delivery_id="weekly_recordings:2026-09-28", status="sent", delivered_at=now,
        ),),
    ))
    assert store.load(key)["cycleCompleted"] is True
    assert scheduler.run_once(now=now + timedelta(minutes=7)).attempted == ()
    assert calls == 2


def test_daily_scheduler_uses_server_options_and_window_identity(
    tmp_path: Path,
) -> None:
    store = JsonAutomationCycleStateStore(tmp_path / "automation.json")
    runs: list[ScheduledAutomationRun] = []
    settings = _settings(
        tmp_path,
        "daily_device_round",
        schedule=AutomationScheduleConfig(
            daily_start_hour=22,
            daily_end_hour=6,
        ),
    )
    scheduler = AutomationScheduler(settings, store, runs.append)

    tick = scheduler.run_once(
        now=datetime(2026, 8, 25, 0, 1, tzinfo=_KST)
    )

    assert tick.attempted == ("daily_device_round",)
    assert runs[0].cycle_key == "daily:2026-08-24"
    assert dict(runs[0].options) == _DAILY_OPTIONS
