import json
from datetime import UTC, date, datetime
from unittest.mock import MagicMock, Mock

from boxer_company.devices import dashboard
from boxer_company.recordings import device_summary

_SCOPE = {"tenantId": "T1", "actorId": "U1", "channel": "web"}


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
