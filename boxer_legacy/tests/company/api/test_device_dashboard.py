"""기존 장비 조회를 공유하는 웹 스냅샷의 권한과 원천 경계를 확인한다."""

import json
from datetime import UTC, date, datetime, timedelta
from unittest.mock import MagicMock, Mock
from zipfile import ZipFile

import pytest

from boxer_company.devices import dashboard, hospital_locations, inventory
from boxer_company.devices.import_hospital_locations import build_directory
from boxer_company.recordings import device_summary

_SCOPE = {"tenantId": "T1", "actorId": "U1", "channel": "web"}


def test_web_dashboard_query_detail_and_snapshot_scope(monkeypatch, web_client):
    monkeypatch.setattr(hospital_locations, "verified_locations", dict)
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
    now = datetime(2026, 12, 4, 1, tzinfo=UTC)
    clock = Mock(wraps=datetime)
    clock.now.side_effect = lambda zone: now.astimezone(zone)
    monkeypatch.setattr(dashboard, "datetime", clock)
    states = {
        "MB2-X00001": {
            "deviceState": {"isConnected": True, "updatedAt": now.isoformat()},
            "agentState": {"isConnected": True},
        },
        "MB2-X00002": {
            "deviceState": {"isConnected": False, "updatedAt": (now - timedelta(hours=2)).isoformat()},
            "agentState": {"isConnected": False},
        },
    }
    read_connections = Mock(return_value=states)
    monkeypatch.setattr(dashboard, "read_connections", read_connections)
    monkeypatch.setattr(dashboard, "_load_recent_led_checks", lambda _: {(3, "MB2-X00001"): now.isoformat()})
    monkeypatch.setattr(dashboard, "_load_recent_notifications", lambda *_: {})
    recordings = Mock(return_value={"recordingCount": 0, "lastRecordedAt": None})
    monkeypatch.setattr(device_summary, "load_recording_summary", recordings)
    path = "/internal/v1/dashboard/devices"
    hospitals_path = "/internal/v1/dashboard/hospitals"
    with web_client("kr") as client:
        assert client.post(path + "/query", json={**_SCOPE, "tenantId": "T2"}).status_code == 403
        assert client.post(hospitals_path + "/3", json={**_SCOPE, "actorId": "U3"}).status_code == 403
        load_inventory.assert_not_called()
        result = client.post(path + "/query", json={**_SCOPE, "status": "attention"}).json()
        assert result["counts"] == {"attention": 1, "unknown": 1, "healthy": 0}
        (device,) = result["devices"]
        assert device["deviceSeq"] == 1 and "recordingCount" not in device
        assert [event["kind"] for event in device["events"]] == ["led"]
        assert "개인정보" not in str(result)
        detail = client.post(path + "/1", json={**_SCOPE, "snapshotId": result["snapshotId"]}).json()
        assert detail["device"] == device
        stale = client.post(path + "/1", json={**_SCOPE, "snapshotId": "a" * 32})
        assert stale.status_code == 409 and stale.json()["code"] == "snapshot_expired"

        hospitals_result = client.post(hospitals_path + "/query", json=_SCOPE).json()
        first, second = hospitals_result["hospitals"]
        assert hospitals_result["snapshotId"] == result["snapshotId"]
        assert first["lat"] == 35.1796 and first["counts"]["attention"] == 1
        assert second["lat"] is None and second["counts"]["unknown"] == 1
        hospital_detail = client.post(hospitals_path + "/3", json=_SCOPE).json()
        assert hospital_detail["devices"] == [device]
        assert client.post(hospitals_path + "/9", json=_SCOPE).status_code == 404
        load_inventory.assert_called_once_with(include_coordinates=True)
        read_connections.assert_called_once_with("kr")
        recordings.assert_not_called()

        # 이름이 같은 다른 병원은 제외하고 선택한 대상만 읽는다. 결과는 공유 스냅샷에 남지 않는다.
        requested = {**_SCOPE, "includeRecordings": True}
        one = client.post(path + "/1", json=requested).json()["todayRecordings"]
        assert one["count"] == 0 and one["lastRecordedAt"] is None
        recordings.assert_called_once_with([1], now.date())
        hospital = client.post(hospitals_path + "/4", json=requested).json()["todayRecordings"]
        assert hospital["count"] == 0 and "lastRecordedAt" not in hospital
        recordings.assert_called_with([2], now.date())
        recordings.side_effect = TimeoutError()
        assert client.post(path + "/1", json=requested).status_code == 503
        assert "todayRecordings" not in client.post(path + "/1", json=_SCOPE).json()
        recordings.reset_mock()

        # 조회 실패 직후의 60초 캐시가 이전 목록의 5분 유효기간을 연장하면 안 된다.
        now += timedelta(minutes=4, seconds=35)
        load_inventory.side_effect = RuntimeError("DB offline")
        unavailable = client.post(hospitals_path + "/3", json=_SCOPE).json()
        assert unavailable["sourceErrors"] == ["inventory"]
        assert unavailable["hospital"]["counts"] == {"attention": 0, "unknown": 1, "healthy": 0}
        assert client.post(hospitals_path + "/3", json=requested).status_code == 503
        recordings.assert_not_called()
        now += timedelta(seconds=25)
        assert client.post(hospitals_path + "/3", json=_SCOPE).status_code == 503


def test_inventory_reads_coordinates_only_for_opted_in_call(monkeypatch):
    monkeypatch.setattr(inventory.settings, "DB_QUERY_ENABLED", True)
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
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
    states = {}
    read_connections = Mock(return_value=states)
    monkeypatch.setattr(dashboard, "read_connections", read_connections)
    for name in ("_load_recent_notifications", "_load_recent_led_checks"):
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
    connection = MagicMock()
    connection.__enter__.return_value = connection
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = {"recordingCount": 2, "lastRecordedAt": datetime(2026, 12, 4, 1)}
    monkeypatch.setattr(device_summary, "_create_db_connection", lambda _: connection)
    result = device_summary.load_recording_summary([1, 2], date(2026, 12, 4))
    assert result == {"recordingCount": 2, "lastRecordedAt": "2026-12-04T10:00:00+09:00"}
    cursor.execute.assert_called_once()
    sql, params = cursor.execute.call_args.args
    assert "recordedAt >= %s AND recordedAt < %s" in sql
    assert params == (datetime(2026, 12, 3, 15), datetime(2026, 12, 4, 15), 1, 2)


def test_us_map_only_token_and_24_hour_window_across_dst(monkeypatch, tmp_path, web_client):
    # 미국 서부 3월 9일 00:30의 최근 24시간에는 3월 7일 23:30부터의 점검도 들어간다.
    now = datetime(2026, 3, 9, 7, 30, tzinfo=UTC)
    clock = Mock(wraps=datetime)
    clock.now.side_effect = lambda zone: now.astimezone(zone)
    monkeypatch.setattr(dashboard, "datetime", clock)
    monkeypatch.setattr(dashboard, "device_health_event_log_path", lambda day: tmp_path / day.date().isoformat())
    (tmp_path / "2026-03-07").write_text(json.dumps({
        "eventType": "ssh_verified_abnormal", "createdAt": "2026-03-07T23:42:00-08:00",
        "hospitalSeq": 3, "deviceName": "test", "component": "led",
        "componentLabels": {"led": "이상"}, "ssh": {"ready": True, "verified": False},
    }))
    load = Mock(return_value=[{
        "deviceSeq": 1, "deviceName": "test", "hospitalSeq": 3, "hospitalName": "Test Hospital",
        "hospitalLat": 35.1796, "hospitalLng": 129.0756,
    }])
    monkeypatch.setattr(dashboard, "load_managed_device_rows", load)
    states = {"test": {
        "deviceState": {"isConnected": True, "updatedAt": now.isoformat()}, "agentState": {"isConnected": True},
    }}
    read_connections = Mock(return_value=states)
    monkeypatch.setattr(dashboard, "read_connections", read_connections)
    db = MagicMock()
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = []
    monkeypatch.setattr(dashboard, "_create_db_connection", lambda _: db)
    monkeypatch.setattr(hospital_locations, "verified_locations", Mock())
    recordings = Mock(return_value={"recordingCount": 2})
    monkeypatch.setattr(device_summary, "load_recording_summary", recordings)

    # 이 테스트 프로세스만 미국 배포로 간주하고 실제 호출자 등록과 HTTP 권한 검사를 거친다.
    monkeypatch.setattr("boxer_company_api.app._deployment_matches_process", lambda _: True)
    with web_client("us") as client:
        path = "/internal/v1/dashboard/hospitals"
        assert client.post(path + "/query", json=_SCOPE, headers={"X-Boxer-Country": "kr"}).status_code == 403
        assert client.post("/internal/v1/dashboard/devices/query", json=_SCOPE).status_code == 404
        assert client.post("/internal/v1/assistant/turns", json={
            **_SCOPE, "conversationId": "test", "locale": "ko", "question": "오늘 녹화 몇 건이야?",
        }).status_code == 403
        result = client.post(path + "/3", json=_SCOPE).json()
        assert cursor.execute.call_args.args[1][:2] == (datetime(2026, 3, 8, 7, 30), datetime(2026, 3, 9, 7, 30))
        load.assert_called_once_with(include_coordinates=False)
        recordings.assert_not_called()

        # UTC와 한국에서 다음 날인 시각에도 미국 현지 날짜로 선택한 병원만 집계한다.
        now = datetime(2026, 3, 10, 6, 30, tzinfo=UTC)
        manual = client.post(path + "/3", json={**_SCOPE, "includeRecordings": True}).json()
        assert manual["todayRecordings"]["count"] == 2
        recordings.assert_called_once_with([1], date(2026, 3, 9))
    assert result["country"] == "us" and result["asOf"] == "2026-03-09T00:30:00-07:00"
    assert result["hospital"]["lat"] is None and result["verifiedAddress"] is None
    (device,) = result["devices"]
    assert device["status"] == "attention" and device["events"][0]["kind"] == "led"
    hospital_locations.verified_locations.assert_not_called()


def test_fleet_only_api_loads_on_authorized_request_and_skips_led(monkeypatch, web_client):
    monkeypatch.setattr("boxer_company_api.app._deployment_matches_process", lambda _: True)
    inventory = Mock(return_value=[{
        "deviceSeq": 8, "deviceName": "vn-test", "hospitalSeq": 5, "hospitalName": "Test",
    }])
    redis = Mock()
    redis.load_device_and_agent_states.return_value = {}
    monkeypatch.setattr(dashboard.DeviceStateRedisClient, "from_settings", lambda: redis)
    monkeypatch.setattr(dashboard, "_load_recent_notifications", lambda *_: {})
    led = Mock()
    monkeypatch.setattr(dashboard, "load_managed_device_rows", inventory)
    monkeypatch.setattr(dashboard, "_load_recent_led_checks", led)
    path = "/internal/v1/dashboard/hospitals"
    with web_client("vn") as client:
        # 지도 전용 배포는 기동, 상태 확인, 다른 국가의 요청에서 업무 데이터에 접근하지 않는다.
        assert {route.path for route in client.app.routes} == {
            "/health/live", "/health/ready", path + "/query", path + "/{hospital_seq}",
        }
        assert client.get("/health/ready").status_code == 200
        assert client.post(path + "/query", headers={"X-Boxer-Country": "id"}, json=_SCOPE).status_code == 403
        inventory.assert_not_called()
        result = client.post(path + "/query", json=_SCOPE).json()
        assert result["country"] == "vn" and result["hospitals"][0]["deviceCount"] == 1
        assert client.post(path + "/5", json=_SCOPE).status_code == 200
        redis.load_device_and_agent_states.assert_called_once_with(["vn-test"], paced=True)
        inventory.assert_called_once_with(include_coordinates=False)
        led.assert_not_called()
