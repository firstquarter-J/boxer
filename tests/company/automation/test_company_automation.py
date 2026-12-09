from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import textwrap
from typing import Any
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import pytest

from boxer_company.automation import service as automation
from boxer_company.automation.service import (
    AutomationCycleContractError,
    AutomationCycleRequest,
    AutomationCycleResult,
    AutomationCycleService,
    AutomationDelivery,
    DailyDeviceRoundCycleHandler,
    SmsDeliveryCycleHandler,
    WeeklyRecordingsCycleHandler,
    build_default_automation_cycle_service,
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


def test_cycle_contract_hides_state_and_payload_from_repr() -> None:
    request = _request(
        "sms_delivery",
        cursor={"marker": "private-person-value"},
    )
    delivery = AutomationDelivery(
        delivery_id="sms_delivery:1",
        kind="sms_delivery_result",
        payload={"marker": "private-person-value"},
    )
    result = AutomationCycleResult(
        cycle="sms_delivery",
        outcome="completed",
        cursor={"marker": "private-person-value"},
        deliveries=(delivery,),
        metrics={"updatedCount": 1},
    )

    # 디버그 repr가 상태나 delivery 원문을 우연히 로그에 남기지 않아야 한다.
    assert "private-person-value" not in repr(request)
    assert "private-person-value" not in repr(delivery)
    assert "private-person-value" not in repr(result)


@pytest.mark.parametrize(
    "payload",
    (
        {"apiToken": "secret-value"},
        {"nested": {"error": "password=secret-value"}},
        {"message": "Bearer secret-value"},
    ),
)
def test_delivery_rejects_secret_and_raw_error_fields(
    payload: dict[str, Any],
) -> None:
    with pytest.raises(AutomationCycleContractError):
        AutomationDelivery(
            delivery_id="health:1",
            kind="device_health_alert",
            payload=payload,
        )


def test_service_calls_mutation_capable_handler_once_without_logging_exception(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret_marker = "phone-number-or-secret-marker"

    @dataclass
    class FailingHandler:
        name: str = "daily_device_round"
        calls: int = 0

        def run(
            self,
            request: AutomationCycleRequest,
        ) -> AutomationCycleResult:
            self.calls += 1
            raise RuntimeError(secret_marker)

    handler = FailingHandler()
    service = AutomationCycleService(
        (handler,),  # type: ignore[arg-type]
        logger=logging.getLogger("test_company_automation"),
    )

    with caplog.at_level(logging.WARNING):
        with pytest.raises(RuntimeError):
            service.run(_request("daily_device_round"))

    assert handler.calls == 1
    assert secret_marker not in caplog.text
    assert "error_type=RuntimeError" in caplog.text


def test_weekly_cycle_returns_channel_neutral_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []

    def _fake_summary(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "weekStartDate": "2026-08-03",
            "weekEndDate": "2026-08-09",
            "hospitalCount": 2,
            "totalCount": 31,
            "topRows": [],
        }

    monkeypatch.setattr(
        automation,
        "_build_weekly_recordings_report_summary",
        _fake_summary,
    )

    result = WeeklyRecordingsCycleHandler().run(
        _request("weekly_recordings")
    )

    assert len(calls) == 1
    assert calls[0]["include_new_barcodes"] is True
    assert result.outcome == "completed"
    assert result.auto_retry_allowed is False
    assert result.cursor["lastReportedWeekStartDate"] == "2026-08-03"
    assert result.cursor["cycleCompleted"] is True
    assert result.deliveries[0].kind == "weekly_recordings_report"
    assert result.deliveries[0].payload["totalCount"] == 31
    assert "blocks" not in result.deliveries[0].payload
    assert "channel" not in result.deliveries[0].payload


@pytest.mark.parametrize("code", [1205, 1213, 2003, 2006, 2013, 3024])
def test_weekly_read_failure_defers_without_partial_delivery(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, code: int,
) -> None:
    from pymysql.err import OperationalError

    # 집계 도중 실패해도 부분 보고서나 원문 오류를 저장·발송하지 않는다.
    def fail(**_kwargs: Any) -> None:
        raise OperationalError(code, "private-db-error")

    monkeypatch.setattr(automation, "_build_weekly_recordings_report_summary", fail)
    result = WeeklyRecordingsCycleHandler().run(_request("weekly_recordings"))
    assert result.outcome == "no_change"
    assert result.cursor == {"cycleCompleted": False, "queryRetryable": True}
    assert result.deliveries == ()
    assert result.auto_retry_allowed is False
    assert result.metrics == {"queryErrorCode": code, "deliveryCount": 0}
    assert "private-db-error" not in caplog.text
    assert f"error_code={code}" in caplog.text


@pytest.mark.parametrize("error", [ValueError("invalid summary"), RuntimeError("unknown failure")])
def test_weekly_unknown_failure_is_not_reclassified_as_retryable(
    monkeypatch: pytest.MonkeyPatch, error: Exception,
) -> None:
    def fail(**_kwargs: Any) -> None:
        raise error

    monkeypatch.setattr(automation, "_build_weekly_recordings_report_summary", fail)
    with pytest.raises(type(error)):
        WeeklyRecordingsCycleHandler().run(_request("weekly_recordings"))


def test_weekly_database_auth_failure_is_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    from pymysql.err import OperationalError

    def fail(**_kwargs: Any) -> None:
        raise OperationalError(1045, "private-db-auth")

    monkeypatch.setattr(automation, "_build_weekly_recordings_report_summary", fail)
    with pytest.raises(OperationalError):
        WeeklyRecordingsCycleHandler().run(_request("weekly_recordings"))


@pytest.mark.parametrize("country", ("kr", "us"))
def test_daily_cycle_reuses_sync_domain_once_and_redacts_raw_error(
    monkeypatch: pytest.MonkeyPatch, country: str,
) -> None:
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", country)
    monkeypatch.setenv("AWS_REGION", "us-east-1" if country == "us" else "ap-northeast-2")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles" if country == "us" else "Asia/Seoul")
    calls: list[dict[str, Any]] = []

    def _fake_summary(**kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "hospitalSeq": 22,
            "hospitalName": "테스트병원",
            "deviceCount": 1,
            "candidateHospitalCount": 2,
            "processedCandidateCount": 2,
            "nextHospitalSeq": 23,
            "hospitalScope": "all",
            "hospitalOrder": "hospital_seq_asc",
            "statusCounts": {"이상": 1},
            "updateCounts": {"agentUpdated": 1},
            "cleanupCounts": {"executed": 1},
            "powerCounts": {"poweredOff": 0},
            "deviceResults": [
                {
                    "deviceName": "MB2-TEST",
                    "roomName": "진료실",
                    "overallLabel": "점검 불가",
                    "componentLabels": {
                        "audio": "정상",
                        "pm2": "정상",
                        "storage": "확인 필요",
                        "captureboard": "정상",
                        "led": "정상",
                    },
                    "statusPayload": {
                        "ssh": {
                            "ready": False,
                            "host": "synthetic-secret-host",
                            "port": 22022,
                            "command": "echo synthetic-secret-command",
                            "env": {"PRIVATE": "synthetic-secret-env"},
                        },
                        "overview": {
                            "storage": {
                                "label": "확인 필요",
                                "filesystemUsedPercent": 81,
                                "detail": "synthetic-secret-detail",
                            }
                        },
                    },
                    "initialPlan": {
                        "agent": {"currentVersion": "1.0.0"},
                        "box": {"currentVersion": "2.0.0"},
                    },
                    "finalPlan": {
                        "agent": {
                            "currentVersion": "1.1.0",
                            "isHealthy": True,
                        },
                        "box": {
                            "currentVersion": "2.1.0",
                            "alreadyLatest": True,
                        },
                    },
                    "agentAction": {
                        "status": "completed",
                        "ok": True,
                        "payload": {
                            "command": "synthetic-secret-agent-command"
                        },
                    },
                    "boxAction": {
                        "status": "completed",
                        "ok": True,
                        "payload": {
                            "response": "{\"secret\":\"synthetic-secret-json\"}"
                        },
                    },
                    "powerAction": {
                        "status": "completed",
                        "ok": True,
                        "payload": {"host": "synthetic-secret-power-host"},
                    },
                    "trashcanCleanup": {
                        "status": "failed",
                        "detail": "synthetic-secret-cleanup-detail",
                    },
                    "error": "password=synthetic-secret-error",
                }
            ],
        }

    monkeypatch.setattr(
        automation,
        "_build_daily_device_round_summary",
        _fake_summary,
    )
    result = DailyDeviceRoundCycleHandler().run(
        _request(
            "daily_device_round",
            cursor={"processedHospitalSeqs": [21]},
            options={
                "autoUpdateAgent": True,
                "autoUpdateBoxFree": False,
                "autoUpdateBoxPaid": False,
                "autoUpdateBoxAll": country == "us",
                "autoCleanupTrashCan": country == "kr",
                "autoPowerOff": False,
            },
        )
    )

    assert len(calls) == 1
    assert calls[0]["auto_update_agent"] is True
    assert calls[0]["auto_update_box_free"] is False
    assert calls[0]["auto_update_box_paid"] is False
    assert calls[0]["auto_update_box_all"] is (country == "us")
    assert calls[0]["auto_cleanup_trashcan"] is (country == "kr")
    assert calls[0]["auto_power_off"] is False
    assert result.cursor["processedHospitalSeqs"] == [21, 22]
    assert result.cursor["windowCompletedAt"] == (
        "2026-08-10T09:00:00+09:00"
    )
    assert result.cursor["cycleCompleted"] is True
    assert result.cursor["hospitalScope"] == "all"
    assert result.deliveries[0].kind == "daily_device_round_report"
    payload = result.deliveries[0].payload
    device = payload["deviceResults"][0]
    assert set(device) == {
        "deviceName",
        "roomName",
        "overallLabel",
        "networkUnavailable",
        "issueSummary",
        "storage",
        "cleanup",
        "agentUpdate",
        "boxUpdate",
        "power",
    }
    assert device["networkUnavailable"] is True
    assert device["storage"]["filesystemUsedPercent"] == 81
    assert set(device["agentUpdate"]) == {
        "actionable",
        "statusKind",
        "label",
        "summary",
    }
    assert set(device["boxUpdate"]) == set(device["agentUpdate"])
    assert set(device["power"]) == {
        "visible",
        "statusKind",
        "label",
        "summary",
    }
    serialized = json.dumps(
        [delivery.payload for delivery in result.deliveries],
        ensure_ascii=False,
        sort_keys=True,
    )
    # 실행용 구조와 synthetic secret은 transport가 받을 domain payload 전에 사라져야 한다.
    for forbidden in (
        "statusPayload",
        '"command"',
        '"host"',
        '"port"',
        '"env"',
        '"error"',
        '"detail"',
        "synthetic-secret",
    ):
        assert forbidden not in serialized


@pytest.mark.parametrize(
    ("agent_is_latest", "agent_action", "expected_kind", "expected_label"),
    (
        (True, None, "latest", "업데이트 불필요"),
        (False, None, "pending", "업데이트 필요"),
        (
            False,
            {"status": "already_latest", "ok": True, "confirmedVersion": "2.0.4"},
            "latest",
            "업데이트 불필요",
        ),
        (
            False,
            {"status": "retry_deferred", "ok": False, "retryAt": "2026-11-17T12:00:00.000Z"},
            "pending",
            "업데이트 보류",
        ),
    ),
    ids=("latest", "healthy-but-outdated", "installer-confirmed-no-change", "installer-retry-deferred"),
)
def test_daily_agent_only_presentation_reports_agent_without_skipped_warnings(
    monkeypatch: pytest.MonkeyPatch,
    agent_is_latest: bool,
    agent_action: dict[str, Any] | None,
    expected_kind: str,
    expected_label: str,
) -> None:
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    skipped_components = ("audio", "storage", "captureboard", "led")
    # 실행 중인 에이전트도 최신 버전이 아닐 수 있다. 설치기가 이미 최신이라고
    # 답하면 실제 설치 완료와 구분하고 영수증에서 확인한 버전을 보여준다.
    current_version = "2.0.4" if agent_is_latest else "2.0.3"
    device = {
        "deviceName": "MB2-TEST",
        "roomName": "테스트 진료실",
        "agentOnly": True,
        "overallLabel": "정상",
        "componentLabels": {
            **dict.fromkeys(skipped_components, "미점검"),
            "pm2": "정상",
        },
        "statusPayload": {
            "ssh": {"ready": True},
            "overview": {
                key: {"label": "미점검", "summary": "에이전트 전용 순회로 점검 생략"}
                for key in skipped_components
            },
        },
        "trashcanCleanup": {
            "status": "unavailable",
            "label": "실행 불가",
            "detail": "TrashCan 용량 계산이 불완전해서 정리를 보류했어",
        },
        "finalPlan": {
            "agent": {
                "connected": True,
                "currentVersion": current_version,
                "isHealthy": True,
                "isLatest": agent_is_latest,
                "shouldUpdate": not agent_is_latest,
                "reason": "에이전트 정상" if agent_is_latest else "에이전트 2.0.3 -> 2.0.4",
            },
            "box": {"reason": "앱 업데이트 점검 생략"},
        },
        "agentAction": agent_action,
    }
    summary = {
        "hospitalSeq": 355,
        "hospitalName": "테스트병원",
        "deviceCount": 1,
        "scheduledDeviceCount": 1,
        "autoUpdateAgent": True,
        "autoUpdateBox": False,
        "autoCleanupTrashCan": False,
        "autoPowerOff": False,
        "statusCounts": {"정상": 1},
        "deviceResults": [device],
    }
    payload = automation._project_daily_device_round_presentation(
        summary,
        scheduled_at=datetime(
            2026, 11, 17, 2, 12, tzinfo=ZoneInfo("America/Los_Angeles"),
        ),
    )

    for rendered in (
        payload["fallbackText"],
        json.dumps(payload["messageBlocks"], ensure_ascii=False),
    ):
        assert "MB2-TEST" in rendered
        assert "에이전트 업데이트" in rendered
        assert expected_label in rendered
        if agent_action and agent_action["status"] == "retry_deferred":
            assert "2026-11-17 04:00:00 America/Los_Angeles" in rendered
        else:
            assert "2.0.4" in rendered
        assert "업데이트 완료" not in rendered
        assert "점검 생략" not in rendered
        assert "디스크 정리" not in rendered
        assert "박스 업데이트" not in rendered
    projected_device, = payload["deviceResults"]
    assert "agentOnly" not in projected_device
    assert projected_device["issueSummary"] == ""
    assert projected_device["cleanup"]["visible"] is False
    assert projected_device["boxUpdate"]["actionable"] is False
    assert projected_device["boxUpdate"]["statusKind"] == "skipped"
    assert projected_device["agentUpdate"]["actionable"] is (expected_kind == "pending")
    assert projected_device["agentUpdate"]["statusKind"] == expected_kind


def test_daily_cycle_checkpoints_each_legacy_progress_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    checkpoints: list[dict[str, Any]] = []

    def _fake_summary(**kwargs: Any) -> dict[str, Any]:
        progress = kwargs["progress_callback"]
        progress(
            "hospital_started",
            {
                "hospitalSeq": 22,
                "hospitalName": "테스트병원",
                "deviceCount": 2,
                "startedAt": "2026-08-10T09:00:00+09:00",
            },
        )
        progress(
            "device_started",
            {
                "hospitalSeq": 22,
                "hospitalName": "테스트병원",
                "deviceCount": 2,
                "deviceIndex": 1,
                "deviceName": "MB2-TEST",
                "updatedAt": "2026-08-10T09:01:00+09:00",
            },
        )
        return {
            "hospitalSeq": 22,
            "hospitalName": "테스트병원",
            "deviceCount": 1,
            "candidateHospitalCount": 1,
            "processedCandidateCount": 1,
            "hospitalScope": "all",
            "hospitalOrder": "hospital_seq_asc",
            "statusCounts": {"정상": 1},
            "deviceResults": [],
        }

    monkeypatch.setattr(
        automation,
        "_build_daily_device_round_summary",
        _fake_summary,
    )
    request = AutomationCycleRequest(
        request_id="cycle:progress:1",
        tenant_id="lifex",
        cycle="daily_device_round",
        scheduled_at=datetime(2026, 8, 10, 9, 0, tzinfo=_KST),
        cursor={"windowKey": "2026-08-10"},
        options={
            "autoUpdateAgent": False,
            "autoUpdateBoxFree": False,
            "autoUpdateBoxPaid": False,
            "autoCleanupTrashCan": False,
            "autoPowerOff": False,
        },
        progress_callback=lambda cursor: checkpoints.append(dict(cursor)),
    )

    result = DailyDeviceRoundCycleHandler().run(request)

    assert len(checkpoints) == 2
    assert checkpoints[0]["activeHospitalSeq"] == 22
    assert "activeDeviceIndex" not in checkpoints[0]
    assert checkpoints[1]["activeHospitalStartedAt"] == (
        "2026-08-10T09:00:00+09:00"
    )
    assert checkpoints[1]["activeDeviceIndex"] == 1
    assert checkpoints[1]["activeDeviceName"] == "MB2-TEST"
    # 병원 실행 완료 cursor는 local reporter처럼 active progress를 닫는다.
    assert "activeHospitalSeq" not in result.cursor


def test_daily_cycle_rejects_non_boolean_mutation_option(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    called = False

    def _fake_summary(**kwargs: Any) -> dict[str, Any]:
        nonlocal called
        called = True
        return {}

    monkeypatch.setattr(
        automation,
        "_build_daily_device_round_summary",
        _fake_summary,
    )

    with pytest.raises(AutomationCycleContractError):
        DailyDeviceRoundCycleHandler().run(
            _request(
                "daily_device_round",
                options={"autoUpdateAgent": "true"},
            )
        )

    # 잘못된 mutation 설정은 어떤 장비 호출보다 먼저 차단한다.
    assert called is False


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


def test_default_service_registers_channel_neutral_company_cycles() -> None:
    service = build_default_automation_cycle_service()

    assert service.cycle_names == (
        "weekly_recordings",
        "daily_device_round",
        "device_health_monitor",
        "device_notification_alert",
        "sms_delivery",
    )


def test_sms_delivery_cycle_runs_once_without_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[datetime] = []

    def _fake_cycle(logger: logging.Logger, *, now: datetime) -> int:
        del logger
        calls.append(now)
        return 3

    monkeypatch.setattr(
        automation,
        "run_sms_delivery_cycle_once",
        _fake_cycle,
    )
    request = _request("sms_delivery")
    result = SmsDeliveryCycleHandler().run(request)

    assert calls == [request.scheduled_at]
    assert result.outcome == "completed"
    assert result.deliveries == ()
    assert result.metrics == {"updatedCount": 3, "deliveryCount": 0}
    assert result.cursor["cycleCompleted"] is False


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


def test_legacy_monkeypatch_and_delete_share_service_attributes(monkeypatch: pytest.MonkeyPatch) -> None:
    from boxer_company import automation as legacy

    original = automation._build_weekly_recordings_report_summary
    with monkeypatch.context() as changes:
        summary = Mock(return_value={"totalCount": 7})
        changes.setattr(legacy, "_build_weekly_recordings_report_summary", summary)
        assert automation._build_weekly_recordings_report_summary is summary
        result = WeeklyRecordingsCycleHandler().run(_request("weekly_recordings"))
        summary.assert_called_once()
        assert result.deliveries[0].payload["totalCount"] == 7
        changes.delattr(legacy, "_build_weekly_recordings_report_summary")
        assert not hasattr(automation, "_build_weekly_recordings_report_summary")
    assert legacy._build_weekly_recordings_report_summary is original
    assert automation._build_weekly_recordings_report_summary is original


@pytest.mark.parametrize("legacy_first", [True, False], ids=["legacy-first", "service-first"])
@pytest.mark.parametrize("name", ["run_sms_delivery_cycle_once", "_synthetic_cycle"])
def test_nested_create_patches_restore_both_automation_names(legacy_first: bool, name: str) -> None:
    from boxer_company import automation as legacy

    # 두 경로를 번갈아 교체한다. 종료 후 기존 함수와 처음부터 없던 이름을 구분한다.
    outer, inner = (legacy, automation) if legacy_first else (automation, legacy)
    missing = object()
    original = getattr(automation, name, missing)
    with patch.object(outer, name, create=True) as first:
        with patch.object(inner, name, create=True) as second:
            assert getattr(outer, name) is getattr(inner, name) is second
        assert getattr(outer, name) is getattr(inner, name) is first
    assert getattr(legacy, name, missing) is getattr(automation, name, missing) is original
    if original is missing:
        assert name not in vars(legacy) and name not in vars(automation)


def _run_isolated_python(script: str) -> None:
    subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script)],
        check=True, cwd=Path(__file__).resolve().parents[3],
        env={**os.environ, "BOXER_SKIP_DOTENV": "true"}, timeout=15,
    )


def test_contract_only_namespace_inspection_keeps_providers_unloaded() -> None:
    # 기본 설치에서는 vars를 포함해 계약을 살펴보는 것만으로 실행 모듈에 진입하지 않는다.
    _run_isolated_python("""
        import sys
        sys.modules["paramiko"] = None
        import boxer_company.automation as automation
        namespace = vars(automation)
        from boxer_company.automation.contracts import AutomationCycleRequest

        assert namespace["contracts"].AutomationCycleRequest is AutomationCycleRequest
        assert "boxer_company.automation.service" not in sys.modules
        assert "boxer_company.devices" not in sys.modules
        assert "boxer_company.sms.delivery_cycle" not in sys.modules
    """)


def test_first_access_can_patch_an_existing_provider_with_create() -> None:
    # 기존 경로를 patch하는 것이 서비스에 대한 첫 접근이어도 원본을 삭제하지 않는다.
    _run_isolated_python("""
        import sys
        from unittest.mock import patch

        from boxer_company.automation import contracts
        assert "boxer_company.automation.service" not in sys.modules
        with patch("boxer_company.automation.run_sms_delivery_cycle_once", create=True) as mock:
            from boxer_company import automation
            from boxer_company.automation import service
            assert automation.run_sms_delivery_cycle_once is service.run_sms_delivery_cycle_once is mock

        from boxer_company.sms.delivery_cycle import run_sms_delivery_cycle_once as original
        assert automation.run_sms_delivery_cycle_once is service.run_sms_delivery_cycle_once is original
    """)
