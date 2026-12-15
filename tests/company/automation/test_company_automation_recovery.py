from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from boxer_company.sms.delivery_cycle import (
    claim_automatic_sms_delivery,
)
from boxer_company_api.scheduling.coordinator import (
    JsonAutomationCycleStateStore,
    automation_state_key,
)
from boxer_company_api.scheduling.recovery import (
    AutomationRecoveryError,
    resolve_automatic_sms_uncertain_claim,
    resolve_automation_uncertain_state,
)

_TENANT = "lifex"
_CYCLE = "device_health_monitor"
_CYCLE_KEY = "continuous"
_STATE_KEY = automation_state_key(_TENANT, _CYCLE, _CYCLE_KEY)
_REQUEST_ID = "automation:device-health:run:abc"


def _sms_state(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    """recovery 테스트도 운영과 같은 canonical initialized 두 파일을 쓴다."""

    outbox = tmp_path / "sms-outbox.json"
    claims = outbox.with_name(f"{outbox.name}.automatic-claims.json")
    outbox.write_text('{"items":[],"version":1}\n', encoding="utf-8")
    claims.write_text('{"claims":{},"version":2}\n', encoding="utf-8")
    os.chmod(outbox, 0o600)
    os.chmod(claims, 0o600)
    monkeypatch.setenv("SMS_DELIVERY_OUTBOX_PATH", str(outbox))
    return outbox


def _set_state(store: JsonAutomationCycleStateStore, state: dict[str, Any]) -> None:
    store.mutate_cycle(_STATE_KEY, lambda _exists, _current: (state, None))


def test_retry_clears_only_exact_inflight_marker(tmp_path: Path) -> None:
    path = tmp_path / "automation.json"
    store = JsonAutomationCycleStateStore(path)
    _set_state(
        store,
        {
            "cursor": {"lastRunAt": "before"},
            "inFlight": {
                "requestId": _REQUEST_ID,
                "startedAt": "2026-08-14T01:00:00+00:00",
            },
        },
    )

    result = resolve_automation_uncertain_state(
        state_path=path,
        tenant_id=_TENANT,
        cycle=_CYCLE,
        cycle_key=_CYCLE_KEY,
        expected_request_id=_REQUEST_ID,
        decision="retry",
        now=datetime(2026, 8, 14, 2, 0, tzinfo=UTC),
    )

    state = store.load(_STATE_KEY)
    assert result["marker"] == "inFlight"
    assert "inFlight" not in state
    assert state["cursor"] == {"lastRunAt": "before"}
    assert state["manualResolutions"][0]["requestHash"]
    assert _REQUEST_ID not in str(result)


def test_resolution_fails_closed_for_wrong_request(
    tmp_path: Path,
) -> None:
    path = tmp_path / "automation.json"
    store = JsonAutomationCycleStateStore(path)
    _set_state(
        store,
        {
            "inFlight": {"requestId": _REQUEST_ID},
        },
    )

    with pytest.raises(AutomationRecoveryError):
        resolve_automation_uncertain_state(
            state_path=path,
            tenant_id=_TENANT,
            cycle=_CYCLE,
            cycle_key=_CYCLE_KEY,
            expected_request_id="automation:wrong",
            decision="retry",
        )
    assert store.load(_STATE_KEY)["inFlight"]["requestId"] == _REQUEST_ID


def test_sms_recovery_settles_only_exact_claim_after_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    outbox = _sms_state(tmp_path, monkeypatch)
    now = datetime(2026, 8, 14, 2, 0, tzinfo=UTC)
    assert claim_automatic_sms_delivery(
        "MB2-C00419",
        "video_signal",
        claimed_at=now,
        outbox_path=outbox,
    )
    assert claim_automatic_sms_delivery(
        "MB2-C00570",
        "audio",
        claimed_at=now,
        outbox_path=outbox,
    )

    result = resolve_automatic_sms_uncertain_claim(
        outbox_path=outbox,
        device_name="MB2-C00419",
        alert_category="video_signal",
        now=now,
    )

    assert result["previousState"] == "pending"
    assert result["state"] == "settled"
    assert "MB2-C00419" not in str(result)
    assert claim_automatic_sms_delivery(
        "MB2-C00419",
        "video_signal",
        claimed_at=now.replace(minute=1),
        outbox_path=outbox,
    )
    assert not claim_automatic_sms_delivery(
        "MB2-C00570",
        "audio",
        claimed_at=now.replace(day=15),
        outbox_path=outbox,
    )
