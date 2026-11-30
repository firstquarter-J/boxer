from __future__ import annotations

from unittest.mock import Mock

import pytest

from boxer_company.assistant.routing.automation import DAILY_AUTO_UPDATE_ROUTE
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.automation.update_route import (
    DailyAutoUpdateAssistantRoute,
    DailyAutoUpdateStatus,
)
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.assistant.help_text import _build_usage_help_response


def _request(question: str) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="command-us",
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="C1",
        question=question,
        locale="ko",
        metadata={"route_group": "operations", "country": "kr"},
    )


@pytest.fixture(autouse=True)
def us_deployment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("AWS_REGION", "us-east-1")


@pytest.fixture
def control() -> Mock:
    control = Mock()
    control.read.return_value = DailyAutoUpdateStatus(
        enabled={"agent": True, "box_free": False, "box_paid": False, "box_all": False},
        daily_enabled=True,
    )
    return control


@pytest.mark.parametrize("action,enabled", [("켜", True), ("꺼", False)])
def test_unqualified_us_app_update_command_uses_country_wide_target(
    action: str, enabled: bool, control: Mock
) -> None:
    request = _request(f"<@U123> 마미박스 자동 업데이트 {action}")
    assert match_company_operation_route(request) == DAILY_AUTO_UPDATE_ROUTE
    control.set_enabled.return_value = DailyAutoUpdateStatus(
        enabled={"agent": True, "box_all": enabled}, daily_enabled=True
    )

    result = DailyAutoUpdateAssistantRoute(control).handle(request)

    assert result is not None and result.outcome == "answered"
    control.set_enabled.assert_called_once_with(request, "box_all", enabled)
    assert "다음 병원 순회" in result.messages[0].body


@pytest.mark.parametrize(
    "question",
    [
        "마미박스 무료병원 자동 업데이트 켜",
        "마미박스 유료병원 자동 업데이트 꺼",
        "마미박스 자동 업데이트 켜지 마",
        "마미박스 자동 업데이트 켜 그리고 꺼",
        "MB2-U00134 마미박스 자동 업데이트 켜",
    ],
)
def test_us_route_rejects_group_specific_or_non_exact_changes(
    question: str, control: Mock
) -> None:
    result = DailyAutoUpdateAssistantRoute(control).handle(_request(question))

    assert result is not None and result.outcome == "needs_input"
    control.set_enabled.assert_not_called()
    assert "무료병원" not in result.messages[0].body
    assert "유료병원" not in result.messages[0].body


def test_us_status_and_usage_help_only_show_supported_targets(control: Mock) -> None:
    request = _request("데일리 자동 업데이트 상태")
    result = DailyAutoUpdateAssistantRoute(control).handle(request)

    assert result is not None and result.outcome == "answered"
    control.read.assert_called_once_with(request)
    control.set_enabled.assert_not_called()
    assert "에이전트: **켜짐**" in result.messages[0].body
    assert "마미박스: **꺼짐**" in result.messages[0].body
    help_body = _build_usage_help_response()
    assert "`마미박스 자동 업데이트 켜`" in help_body
    assert "`마미박스 자동 업데이트 꺼`" in help_body
    for body in (result.messages[0].body, help_body):
        assert "무료병원" not in body
        assert "유료병원" not in body
