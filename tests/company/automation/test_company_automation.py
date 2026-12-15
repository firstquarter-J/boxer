from __future__ import annotations

from datetime import datetime
from typing import Any
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from boxer_company.automation import service as automation
from boxer_company.automation.service import (
    AutomationCycleRequest,
    DailyDeviceRoundCycleHandler,
    SmsDeliveryCycleHandler,
)

_KST = ZoneInfo("Asia/Seoul")


def _request(
    cycle: str,
    *,
    cursor: dict[str, Any] | None = None,
    options: dict[str, Any] | None = None,
) -> AutomationCycleRequest:
    return AutomationCycleRequest(
        request_id="cycle:test:1",
        tenant_id="lifex",
        cycle=cycle,  # type: ignore[arg-type]
        scheduled_at=datetime(2026, 8, 10, 9, 0, tzinfo=_KST),
        cursor=cursor or {},
        options=options or {},
    )


@pytest.mark.parametrize("option", (
    "autoUpdateBoxFree", "autoUpdateBoxPaid", "autoCleanupTrashCan", "autoPowerOff",
))
def test_us_daily_cycle_rejects_forbidden_work_before_device_calls(
    monkeypatch: pytest.MonkeyPatch, option: str,
) -> None:
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    calls = []
    monkeypatch.setattr(automation, "_build_daily_device_round_summary", lambda **kwargs: calls.append(kwargs))
    options = {"autoUpdateAgent": True, "autoUpdateBoxFree": False, "autoUpdateBoxPaid": False,
               "autoCleanupTrashCan": False, "autoPowerOff": False}
    with pytest.raises(ValueError, match="configuration_invalid"):
        DailyDeviceRoundCycleHandler().run(_request("daily_device_round", options={**options, option: True}))
    assert not calls


def test_legacy_sms_patch_controls_the_provider_and_restores_it() -> None:
    from boxer_company import automation as legacy

    # 모의 공급자를 예전 이름으로 설정해도 실제 서비스가 같은 함수를 호출해야 한다.
    original = automation.run_sms_delivery_cycle_once
    request = _request("sms_delivery")
    with patch.object(automation, "run_sms_delivery_cycle_once") as outer:
        with patch("boxer_company.automation.run_sms_delivery_cycle_once", return_value=3) as inner:
            assert automation.run_sms_delivery_cycle_once is inner
            result = SmsDeliveryCycleHandler().run(request)
            assert result.metrics["updatedCount"] == 3
            inner.assert_called_once()
            assert inner.call_args.kwargs == {"now": request.scheduled_at}
        assert legacy.run_sms_delivery_cycle_once is automation.run_sms_delivery_cycle_once is outer
        outer.assert_not_called()
    assert legacy.run_sms_delivery_cycle_once is automation.run_sms_delivery_cycle_once is original
