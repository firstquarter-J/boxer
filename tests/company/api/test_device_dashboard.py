"""기존 장비 조회를 공유하는 웹 스냅샷의 권한과 원천 경계를 확인한다."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from io import StringIO
from unittest.mock import Mock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from boxer_company.devices import dashboard, inventory
from boxer_company.recordings import device_summary
from boxer_company_api.config.settings import CompanyApiCallerSettings
from boxer_company_api.dashboard import create_dashboard_router
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.problems import install_problem_handlers


def test_web_dashboard_query_detail_and_snapshot_scope(monkeypatch):
    load_inventory = Mock(
        return_value=[
            {"deviceSeq": 1, "deviceName": "MB2-X00001", "hospitalName": "가상 병원",
             "hospitalSeq": 3, "roomName": "진료실", "hospitalTelephone": "개인정보",
             "hospitalLat": 35.1796, "hospitalLng": 129.0756},
            {"deviceSeq": 2, "deviceName": "MB2-X00002", "hospitalName": "가상 병원",
             "hospitalSeq": 4, "hospitalLat": 37.498069763183594, "hospitalLng": 127.03636169433594},
        ]
    )
    monkeypatch.setattr(dashboard, "load_managed_device_rows", load_inventory)
    redis = Mock()
    now = datetime.now(UTC)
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
    hospitals_path = "/internal/v1/dashboard/hospitals"
    headers = {"Authorization": f"Bearer {token}", "X-Boxer-Country": "kr",
               "X-Request-ID": "dashboard-test-1"}
    with TestClient(app, headers=headers) as client:
        assert client.post(path + "/query", json={**scope, "tenantId": "T2"}).status_code == 403
        assert client.post(path + "/query", json={**scope, "actorId": "U2"}).status_code == 403
        assert client.post(hospitals_path + "/3", json={**scope, "actorId": "U2"}).status_code == 403
        assert client.post(hospitals_path + "/query", json=scope, headers={
            "X-Boxer-Country": "us",
        }).status_code == 403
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

        hospitals_result = client.post(hospitals_path + "/query", json=scope).json()
        assert hospitals_result == {
            "country": "kr", "snapshotId": result["snapshotId"], "asOf": result["asOf"],
            "sourceErrors": [], "hospitals": [
                {"hospitalSeq": 3, "hospitalName": "가상 병원", "lat": 35.1796, "lng": 129.0756,
                 "deviceCount": 1, "counts": {"attention": 1, "unknown": 0, "healthy": 0}},
                {"hospitalSeq": 4, "hospitalName": "가상 병원", "lat": None, "lng": None,
                 "deviceCount": 1, "counts": {"attention": 0, "unknown": 1, "healthy": 0}},
            ],
        }
        hospital_detail = client.post(hospitals_path + "/3", json=scope).json()
        assert hospital_detail["hospital"] == hospitals_result["hospitals"][0]
        assert hospital_detail["devices"] == [device]
        assert client.post(hospitals_path + "/9", json=scope).status_code == 404
        load_inventory.assert_called_once_with(include_coordinates=True)
        redis.load_device_and_agent_states.assert_called_once()

        service._current = replace(service._current, as_of=now - timedelta(seconds=65))
        load_inventory.side_effect = RuntimeError("DB offline")
        unavailable = client.post(hospitals_path + "/3", json=scope).json()
        assert unavailable["sourceErrors"] == ["inventory"]
        assert unavailable["hospital"]["counts"] == {"attention": 0, "unknown": 1, "healthy": 0}
        assert unavailable["devices"][0]["status"] == "unknown"


def test_inventory_reads_coordinates_only_for_opted_in_call(monkeypatch):
    monkeypatch.setattr(inventory.settings, "DB_QUERY_ENABLED", True)
    connection = Mock()
    cursor_manager = connection.cursor.return_value
    cursor_manager.__enter__ = Mock()
    cursor_manager.__exit__ = Mock()
    cursor = cursor_manager.__enter__.return_value
    cursor.fetchall.return_value = []
    monkeypatch.setattr(inventory, "_create_db_connection", lambda _: connection)

    inventory.load_managed_device_rows(device_names=["MB2-X00001"], include_contacts=True)
    monitoring_sql, params = cursor.execute.call_args.args
    assert "h.lat" not in monitoring_sql and "h.lng" not in monitoring_sql
    assert "h.telephone" in monitoring_sql and params == ("MB2-X00001",)
    assert "h.deviceAlertPhone AS hospitalDeviceAlertPhone" in monitoring_sql

    inventory.load_managed_device_rows(include_coordinates=True)
    dashboard_sql, params = cursor.execute.call_args.args
    assert "h.lat AS hospitalLat, h.lng AS hospitalLng" in dashboard_sql
    assert "h.telephone" not in dashboard_sql and "h.deviceAlertPhone" not in dashboard_sql
    assert not params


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
