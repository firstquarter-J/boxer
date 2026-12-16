"""기존 장비 조회를 공유하는 웹 스냅샷의 권한과 원천 경계를 확인한다."""

from datetime import date, datetime, timedelta, timezone
from io import StringIO
import json
from unittest.mock import Mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from boxer_company.devices import dashboard
from boxer_company.recordings import device_summary
from boxer_company_api.config.settings import CompanyApiCallerSettings
from boxer_company_api.dashboard import create_dashboard_router
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.problems import install_problem_handlers


def test_web_dashboard_query_detail_and_snapshot_scope(monkeypatch):
    load_inventory = Mock(
        return_value=[
            {"deviceSeq": 1, "deviceName": "MB2-X00001", "hospitalName": "가상 병원",
             "hospitalSeq": 3, "roomName": "진료실", "hospitalTelephone": "개인정보"},
            {"deviceSeq": 2, "deviceName": "MB2-X00002", "hospitalName": "가상 병원"},
        ]
    )
    monkeypatch.setattr(dashboard, "load_managed_device_rows", load_inventory)
    redis = Mock()
    now = datetime.now(timezone.utc)
    redis.load_device_and_agent_states.return_value = {
        "MB2-X00001": {
            "deviceState": {"isConnected": True, "updatedAt": now.isoformat()},
            "agentState": {"isConnected": True},
        },
        "MB2-X00002": {
            "deviceState": {"isConnected": False, "updatedAt": (now - timedelta(hours=2)).isoformat()},
            "agentState": {"isConnected": False},
        },
    }
    monkeypatch.setattr(dashboard.DeviceStateRedisClient, "from_settings", lambda: redis)
    # 레거시 writer에서 verified=false여도 SSH로 확인한 LED 이상은 집계한다.
    line = json.dumps({
        "eventType": "ssh_verified_abnormal",
        "createdAt": now.isoformat(),
        "hospitalSeq": 3,
        "deviceName": "MB2-X00001",
        "component": "led",
        "componentLabels": {"led": "이상"},
        "ssh": {"ready": True, "verified": False},
    }) + "\n"
    log_path = Mock()
    log_path.open.side_effect = lambda **_: StringIO(line)
    monkeypatch.setattr(dashboard, "device_health_event_log_path", lambda _: log_path)
    monkeypatch.setattr(dashboard, "_load_recent_notifications", lambda *_: {})
    monkeypatch.setattr(dashboard, "load_device_recording_summaries", lambda *_: {
        1: {"recordingCount": 0, "lastRecordedAt": None}
    })
    tenant = "T1"
    service = dashboard.DeviceDashboard(tenant)
    token = "x" * 48
    callers = CallerRegistry((
        CompanyApiCallerSettings(
            caller_id="web-test", token=token, tenant_ids=frozenset({tenant}),
            channels=frozenset({"web"}), actor_ids=frozenset({"U1"}),
            capabilities=frozenset({"assistant.turn.read", "assistant.dashboard.read"}),
        ),
    ))
    app = FastAPI()
    app.include_router(create_dashboard_router(service, callers, lambda: True))
    install_problem_handlers(app)
    scope = {"tenantId": tenant, "actorId": "U1", "channel": "web"}
    path = "/internal/v1/dashboard/devices"
    headers = {"Authorization": f"Bearer {token}", "X-Boxer-Country": "kr",
               "X-Request-ID": "dashboard-test-1"}
    with TestClient(app, headers=headers) as client:
        assert client.post(path + "/query", json={**scope, "tenantId": "T2"}).status_code == 403
        assert client.post(path + "/query", json={**scope, "actorId": "U2"}).status_code == 403
        load_inventory.assert_not_called()
        result = client.post(path + "/query", json={**scope, "status": "attention"}).json()
        assert result["counts"] == {"attention": 1, "unknown": 1, "healthy": 0}
        assert result["total"] == 2
        (device,) = result["devices"]
        assert device["deviceSeq"] == 1 and device["recordingCount"] == 0
        assert [event["kind"] for event in device["events"]] == ["led"]
        assert "개인정보" not in str(result)
        detail = client.post(path + "/1", json={**scope, "snapshotId": result["snapshotId"]}).json()
        assert detail["device"] == device
        assert service.resolve(tenant, 1, result["snapshotId"]) == device
        stale = client.post(path + "/1", json={**scope, "snapshotId": "a" * 32})
        assert stale.status_code == 409 and stale.json()["code"] == "snapshot_expired"
        load_inventory.assert_called_once()
        redis.load_device_and_agent_states.assert_called_once()


def test_device_recording_aggregate_uses_single_kst_day_in_utc(monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "kr")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Seoul")
    monkeypatch.setenv("AWS_REGION", "ap-northeast-2")
    monkeypatch.setattr(device_summary.settings, "DB_QUERY_ENABLED", True)
    connection = Mock()
    cursor_manager = connection.cursor.return_value = Mock()
    cursor_manager.__enter__ = Mock()
    cursor_manager.__exit__ = Mock()
    cursor = cursor_manager.__enter__.return_value
    cursor.fetchall.return_value = [
        {"deviceSeq": 1, "recordingCount": 2, "lastRecordedAt": datetime(2026, 12, 4, 1)},
    ]
    monkeypatch.setattr(device_summary, "_create_db_connection", lambda _: connection)
    result = device_summary.load_device_recording_summaries([1, 2], date(2026, 12, 4))
    assert result == {
        1: {"recordingCount": 2, "lastRecordedAt": "2026-12-04T10:00:00+09:00"},
        2: {"recordingCount": 0, "lastRecordedAt": None},
    }
    cursor.execute.assert_called_once()
    sql, params = cursor.execute.call_args.args
    assert "recordedAt >= %s AND recordedAt < %s" in sql
    assert params == (datetime(2026, 12, 3, 15), datetime(2026, 12, 4, 15), 1, 2)
