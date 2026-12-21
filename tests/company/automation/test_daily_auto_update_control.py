from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.factory import create_company_assistant_runtime
from boxer_company.assistant.routing.automation import (
    DAILY_AUTO_UPDATE_ROUTE,
)
from boxer_company.automation.schedule import AutomationScheduleConfig
from boxer_company.automation.update_route import (
    DailyAutoUpdateAssistantRoute,
)
from boxer_company.common.protected_json import create_protected_json_file
from boxer_company_api.app import (
    create_company_api_app,
)
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)
from boxer_company_api.scheduling.coordinator import (
    JsonAutomationCycleStateStore,
)
from boxer_company_api.scheduling.device_updates import (
    DailyAutoUpdateController,
    resolve_daily_auto_update_options,
)
from boxer_company_api.scheduling.scheduler import (
    AutomationDeliveryTarget,
    AutomationScheduler,
    AutomationSchedulerSettings,
)

_DEFAULTS = {"agent": True, "box_free": True, "box_paid": False, "box_all": False}
_US_DEFAULTS = {**_DEFAULTS, "box_free": False}
_TOKEN = "t" * 48


def _request(question: str, request_id: str = "command-1") -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id=request_id,
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="C1",
        question=question,
        locale="ko",
        metadata={"route_group": "operations"},
    )


def _controller(path: Path, defaults: dict[str, bool] = _DEFAULTS) -> DailyAutoUpdateController:
    return DailyAutoUpdateController(
        JsonAutomationCycleStateStore(path),
        tenant_id="T1",
        defaults=defaults,
        daily_enabled=True,
    )


@pytest.fixture
def state_path(tmp_path: Path) -> Path:
    path = tmp_path / "automation.json"
    create_protected_json_file(path, {"version": 1, "cycles": {}}, label="automation")
    return path


def test_only_explicit_commands_control_auto_update() -> None:
    control = Mock()
    route = DailyAutoUpdateAssistantRoute(control)
    for question in ("마미박스 무료병원 자동 업데이트 끄지 마", "`에이전트 자동 업데이트 켜`"):
        assert route.handle(_request(question)) is None
    control.read.assert_not_called()
    control.set_enabled.assert_not_called()


def test_scheduler_reads_latest_settings_without_restart(state_path: Path) -> None:
    runs = []
    options = {
        "autoUpdateAgent": True,
        "autoUpdateBoxFree": True,
        "autoUpdateBoxPaid": False,
        "autoCleanupTrashCan": True,
        "autoPowerOff": True,
    }
    scheduler = AutomationScheduler(
        AutomationSchedulerSettings(
            tenant_id="T1",
            state_path=str(state_path),
            enabled_cycles=("daily_device_round",),
            schedule=AutomationScheduleConfig(),
            delivery_targets={
                "daily_device_round": AutomationDeliveryTarget("C123456")
            },
            daily_options=options,
        ),
        JsonAutomationCycleStateStore(state_path),
        runs.append,
    )
    now = datetime(2026, 9, 17, 22, 0, tzinfo=ZoneInfo("Asia/Seoul"))
    scheduler.run_once(now=now)
    _controller(state_path).set_enabled(_request(""), "box_free", False)
    scheduler.run_once(now=now)
    assert dict(runs[0].options) == options
    assert dict(runs[1].options) == {**options, "autoUpdateBoxFree": False}
    assert (
        resolve_daily_auto_update_options(
            JsonAutomationCycleStateStore(state_path), "T2", options
        )
        == options
    )


@pytest.mark.parametrize(
    "country,question,target,enabled",
    [
        ("kr", "마미박스 무료병원 자동 업데이트 꺼", "box_free", False),
        ("us", "마미박스 자동 업데이트 켜", "box_all", True),
    ],
)
def test_http_turn_permissions_dispatch_replay_and_slack_contract(
    state_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    country: str,
    question: str,
    target: str,
    enabled: bool,
) -> None:
    # 실제 factory·HTTP 경계를 통과하되 장비/Slack/LLM provider는 호출하지 않는다.
    # 로컬 권한·replay 검증을 개발 환경의 S3 복구 설정에서 분리하고 외부 복구도 금지한다.
    monkeypatch.setattr(
        "boxer.observability.request_log.s.REQUEST_LOG_SQLITE_S3_RESTORE_ON_STARTUP",
        False,
    )
    restore = Mock(side_effect=AssertionError("이 계약 테스트는 S3 복구를 호출하면 안 됨"))
    monkeypatch.setattr(
        "boxer.observability.request_log._restore_request_log_from_s3",
        restore,
    )
    defaults = _DEFAULTS
    if country == "us":
        monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
        defaults = _US_DEFAULTS
    control = _controller(state_path, defaults)
    with patch("boxer_company.assistant.factory.core_settings.LLM_PROVIDER", ""):
        runtime = create_company_assistant_runtime(daily_auto_update_control=control)
    caller = CompanyApiCallerSettings(
        caller_id="slack-test",
        token=_TOKEN,
        tenant_ids=frozenset({"T1"}),
        channels=frozenset({"slack"}),
        actor_ids=frozenset({"U1"}),
        capabilities=frozenset({"assistant.turn.read", "assistant.operation.execute"}),
    )
    settings = CompanyApiSettings(
        host="127.0.0.1",
        port=8010,
        callers=(caller,),
        live_device_enabled=False,
        request_log_enabled=True,
        request_log_path=str(state_path.with_name("requests.db")),
    )
    if country == "us":
        settings = replace(
            settings,
            deployment_country="us",
            deployment_aws_region="us-east-1",
            deployment_timezone_name="America/Los_Angeles",
        )
    payload = {
        "tenantId": "T1",
        "actorId": "U1",
        "channel": "slack",
        "conversationId": "C1",
        "question": question,
        "locale": "ko",
        "contextEntries": [],
    }
    headers = {"Authorization": f"Bearer {_TOKEN}", "X-Request-ID": "http-control-1"}
    if country == "us":
        headers["X-Boxer-Country"] = "us"
    for allowed, status in ((False, 403), (True, 200)):
        current = (
            settings
            if allowed
            else replace(
                settings,
                callers=(
                    replace(caller, capabilities=frozenset({"assistant.turn.read"})),
                ),
            )
        )
        # 실제 운영은 프로세스 시작 전에 국가별 provider를 불러온다. 테스트는
        # 한 프로세스에서 두 배포를 검증하므로 해당 스냅샷 검증만 대체한다.
        with patch("boxer_company_api.app._deployment_matches_process", return_value=True):
            app = create_company_api_app(
                settings=current, assistant_runtime=runtime, readiness_probe=lambda: True
            )
        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/assistant/turns", headers=headers, json=payload
            )
            assert response.status_code == status
            if allowed:
                assert response.json()["route"] == DAILY_AUTO_UPDATE_ROUTE
                assert response.json()["outcome"] == "answered"
                assert control.read(_request("")).enabled == {**defaults, target: enabled}
                before = state_path.read_bytes()
                replay = client.post(
                    "/internal/v1/assistant/turns", headers=headers, json=payload
                )
                assert replay.status_code == 200
                assert state_path.read_bytes() == before
                from boxer_company_adapter_slack.api.client import (
                    _deserialize_result,
                )

                assert (
                    _deserialize_result(response, "http-control-1").route
                    == DAILY_AUTO_UPDATE_ROUTE
                )
            else:
                assert control.read(_request("")).enabled == defaults
    restore.assert_not_called()
