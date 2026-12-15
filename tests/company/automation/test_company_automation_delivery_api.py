from __future__ import annotations

from unittest.mock import Mock

from fastapi.testclient import TestClient

from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)

_TOKEN = "t" * 48


def _settings(
    *,
    capabilities: frozenset[str] = frozenset(
        {"assistant.automation.transport"}
    ),
    scheduler_enabled: bool = True,
) -> CompanyApiSettings:
    return CompanyApiSettings(
        host="127.0.0.1",
        port=8010,
        callers=(
            CompanyApiCallerSettings(
                caller_id="slack-prod",
                token=_TOKEN,
                tenant_ids=frozenset({"T1"}),
                channels=frozenset({"slack"}),
                actor_ids=frozenset({"*"}),
                capabilities=capabilities,
            ),
        ),
        automation_enabled_cycles=frozenset({"device_notification_alert"}),
        automation_scheduler_enabled=scheduler_enabled,
    )


def test_transport_requires_capability_and_scheduler_feature() -> None:
    denied = (
        (_settings(capabilities=frozenset()), 403),
        (_settings(scheduler_enabled=False), 503),
    )
    for settings, expected_status in denied:
        broker = Mock()
        app = create_company_api_app(
            settings=settings,
            assistant_runtime=Mock(),
            readiness_probe=lambda: True,
            automation_coordinator=None,
            automation_delivery_broker=broker,
        )
        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/automation/deliveries/pull",
                headers={"Authorization": f"Bearer {_TOKEN}", "X-Request-ID": "transport:denied"},
                json={"tenantId": "T1"},
            )
        assert response.status_code == expected_status
        broker.pull.assert_not_called()
