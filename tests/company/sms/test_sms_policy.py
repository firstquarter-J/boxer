from __future__ import annotations

import logging
from unittest.mock import Mock


def test_disabled_sms_never_enters_configured_external_provider(monkeypatch) -> None:
    from boxer_company.devices.routes import alert_action as route

    # 과거 provider 설정이 남아 있어도 공통 발송 경계에서 먼저 차단한다.
    monkeypatch.setenv("BOXER_COMPANY_SMS_ENABLED", "false")
    monkeypatch.setattr(route.company_settings, "DEVICE_HEALTH_MONITOR_SMS_PROVIDER", "solapi")
    post = Mock(side_effect=AssertionError("provider must not be called"))
    monkeypatch.setattr(route.requests, "post", post)

    result = route._send_device_health_alert_sms({}, logger=logging.getLogger(__name__))

    assert result == {"status": "disabled", "ok": False}
    post.assert_not_called()
