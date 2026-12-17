"""기존 장비 조회를 공유하는 웹 스냅샷의 권한과 원천 경계를 확인한다."""

import json
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from io import StringIO
from unittest.mock import Mock
from zipfile import ZipFile

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from boxer_company.devices import dashboard, hospital_locations, inventory
from boxer_company.devices.import_hospital_locations import build_directory
from boxer_company.recordings import device_summary
from boxer_company_api.config.settings import CompanyApiCallerSettings
from boxer_company_api.dashboard import create_dashboard_router
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.problems import install_problem_handlers


def test_web_dashboard_query_detail_and_snapshot_scope(monkeypatch):
    monkeypatch.setattr(dashboard, "verified_locations", dict)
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
                 "locationVerified": False, "deviceCount": 1, "counts": {"attention": 1, "unknown": 0, "healthy": 0}},
                {"hospitalSeq": 4, "hospitalName": "가상 병원", "lat": None, "lng": None,
                 "locationVerified": False, "deviceCount": 1, "counts": {"attention": 0, "unknown": 1, "healthy": 0}},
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
    assert all(field not in monitoring_sql for field in ("h.lat", "h.lng", "h.address", "h.zipcode", "h.city"))
    assert "h.telephone" in monitoring_sql and params == ("MB2-X00001",)
    assert "h.deviceAlertPhone AS hospitalDeviceAlertPhone" in monitoring_sql

    inventory.load_managed_device_rows(include_coordinates=True)
    dashboard_sql, params = cursor.execute.call_args.args
    assert "hospitalLat" in dashboard_sql and "hospitalLng" in dashboard_sql
    assert "h.address AS hospitalAddress" in dashboard_sql and "h.zipcode AS hospitalZipcode" in dashboard_sql
    assert "h.telephone" not in dashboard_sql and "h.deviceAlertPhone" not in dashboard_sql
    assert not params


def test_hospital_directory_prefers_verified_addresses_and_rejects_ambiguous_updates(tmp_path, monkeypatch):
    archive = tmp_path / "hira.zip"
    with ZipFile(archive, "w") as source:
        source.writestr("1.병원정보서비스.csv", (
            "요양기관명,우편번호,주소,좌표(X),좌표(Y)\n"
            "가상병원,01234,서울 가상로87번길 5,126.98,37.55\n"
            "다른병원,01234,서울 가상로87번길 5,126.99,37.56\n"
            "가상의원,01234,서울 가상길 9,126.97,37.57\n"
        ).encode("cp949"))
    index = tmp_path / "locations.sqlite3"
    monkeypatch.setattr(hospital_locations.settings, "HOSPITAL_LOCATIONS_PATH", str(index))
    base = {
        "hospitalName": "가상 병원", "hospitalZipcode": "01234", "hospitalAddress": "가상로 87번길 5-0",
        "hospitalLat": 37.49810028076172, "hospitalLng": 127.03600311279297,
    }
    rows = [
        # 원본의 유효한 좌표도 검증 대상이다. 같은 건물의 다른 병원과 구분한다.
        {**base, "hospitalLat": 37.5501, "hospitalLng": 126.98},
        {**base, "hospitalAddress": "", "hospitalCity": "가상구"},
    ]
    for seq, row in enumerate(rows, 1):
        row.update(hospitalSeq=seq, deviceSeq=seq, deviceName=f"장비{seq}")
    reviews = tmp_path / "reviews.jsonl"
    reviews.write_text(json.dumps({
        "fingerprint": hospital_locations.review_key(rows[1]), "address": "01234 가상길 9", "name": "가상의원",
    }))
    hospitals = {row["hospitalSeq"]: row for row in rows}
    build_directory(archive, index, hospitals, reviews)
    with pytest.raises(ValueError):
        build_directory(archive, index, {1: {**rows[0], "hospitalName": "미확인"}}, reviews)
    monkeypatch.setattr(dashboard, "load_managed_device_rows", lambda **_: rows)
    redis = Mock()
    redis.load_device_and_agent_states.return_value = {}
    monkeypatch.setattr(dashboard.DeviceStateRedisClient, "from_settings", lambda: redis)
    for name in ("_load_recent_notifications", "_load_recent_led_checks", "load_device_recording_summaries"):
        monkeypatch.setattr(dashboard, name, lambda *_: {})

    service = dashboard.DeviceDashboard("T1")
    first, second = (service.hospital_detail("T1", seq) for seq in (1, 2))
    assert first["verifiedAddress"] == "서울 가상로87번길 5"
    assert first["hospital"]["locationVerified"] and first["hospital"]["lat"] == 37.55
    assert second["verifiedAddress"] == "서울 가상길 9" and second["hospital"]["lng"] == 126.97

    # 등록 정보가 바뀌면 예전 검증본은 무효다. 파일 장애 때는 기본값을 제외한 원본만 남긴다.
    rows[1]["hospitalAddress"] = "이전로 3"
    moved = dashboard.DeviceDashboard("T1").hospital_detail("T1", 2)
    assert moved["verifiedAddress"] is None and moved["hospital"]["lat"] is None
    index.unlink()
    fallback = dashboard.DeviceDashboard("T1").hospital_detail("T1", 1)
    assert fallback["verifiedAddress"] is None and fallback["hospital"]["lat"] == 37.5501
    assert not index.exists()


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
