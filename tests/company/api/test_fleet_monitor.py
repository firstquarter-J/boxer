"""운영 데이터 없이 실제 API의 자동 관측, 이력 재생과 국가별 접근 범위를 검증한다."""

from datetime import UTC, datetime, timedelta
from threading import Event
from unittest.mock import Mock

import pytest

from boxer_company.devices import dashboard, fleet_metrics, hospital_locations
from boxer_company.recordings import device_summary

_SCOPE = {"tenantId": "T1", "actorId": "U1", "channel": "web"}
_PATH = "/internal/v1/dashboard/hospitals"


@pytest.mark.parametrize("country", ["kr", "us", "vn"])
def test_record_and_replay_with_country_scoped_web_caller(monkeypatch, tmp_path, web_client, country):
    monkeypatch.setattr("boxer_company_api.app._deployment_matches_process", lambda _: True)
    now = datetime(2026, 12, 4, 1, tzinfo=UTC)
    clock = Mock(wraps=datetime)
    clock.now.side_effect = lambda zone: now.astimezone(zone)
    monkeypatch.setattr(dashboard, "datetime", clock)
    sampling = Event()
    version = "2.11.320"
    events = {}

    def inventory(*, include_coordinates):
        sampling.set()
        return [{
            "hospitalSeq": 3, "hospitalName": "가상 병원", "deviceSeq": 1, "deviceName": "test-device",
            "version": version, **({"isPinkBarcode": None} if include_coordinates else {}),
        }]

    monkeypatch.setattr(dashboard, "load_managed_device_rows", inventory)
    monkeypatch.setattr(hospital_locations, "verified_locations", dict)
    monkeypatch.setattr(dashboard, "_load_recent_notifications", lambda *_: events)
    monkeypatch.setattr(dashboard, "_load_recent_led_checks", lambda *_: {})
    redis = Mock()
    redis.load_device_and_agent_states.return_value = {}
    monkeypatch.setattr(dashboard.DeviceStateRedisClient, "from_settings", lambda: redis)
    recordings = Mock(return_value={1: {"recordingCount": 2, "lastRecordedAt": now.isoformat()}})
    monkeypatch.setattr(device_summary, "load_device_recording_summaries", recordings)
    monkeypatch.setattr(fleet_metrics, "load_recording_baselines", lambda *_: {1: 12.5})
    monkeypatch.setattr(fleet_metrics, "load_weekly_alerts", lambda *_: {1: {"captureboard": 2}})
    monkeypatch.setattr(fleet_metrics, "load_update_states", lambda *_: {"test-device": "success"})

    with web_client(country, history_path=tmp_path / "history.db") as client:
        # 첫 HTTP 요청 전 관측이 시작되어야 한다. 화면 조회는 같은 시각의 수집 결과를 공유한다.
        if country == "vn":
            # 운영 API의 전체 라우터를 등록한 뒤 권한으로만 막는 실수를 감지한다.
            assert {route.path for route in client.app.routes} == {
                "/health/live", "/health/ready", _PATH + "/query", _PATH + "/{hospital_seq}",
            }
            assert client.post(_PATH + "/query", headers={"X-Boxer-Country": "id"}, json=_SCOPE).status_code == 403
        assert sampling.wait(3)
        first = client.post(_PATH + "/query", json=_SCOPE).json()
        assert first["asOf"] == first["historyStart"] == first["historyEnd"]
        metrics = first["hospitals"][0]["metrics"]
        assert metrics["recordings"] == 2 and metrics["baseline"] == 12.5
        assert metrics["alerts"] == {"captureboard": 2} and metrics["updates"] == {"success": 1}
        assert metrics["contract"] == ("paid" if country == "kr" else None)
        question = client.post(_PATH + "/query", json={**_SCOPE, "mapQuestion": "녹화가 없는 병원"})
        detail = client.post(_PATH + "/3", json=_SCOPE).json()["devices"][0]
        if country == "kr":
            assert question.json()["filter"] == "zero" and detail["recordingCount"] == 2
        else:
            assert question.status_code == 403
            assert detail["recordingCount"] is None and detail["lastRecordedAt"] is None

        # 다음 관측에서 원천이 중단돼도 과거 재생은 저장된 병원 집계만 사용한다.
        now += timedelta(minutes=1)
        version = "2.11.321"
        events[1] = [{"kind": "captureboard", "occurredAt": (now - timedelta(seconds=15)).isoformat()}]
        recordings.side_effect = RuntimeError("unavailable")
        current = client.post(_PATH + "/query", json=_SCOPE).json()
        assert "recordings" in current["sourceErrors"]
        assert current["hospitals"][0]["metrics"]["recordings"] is None
        replay = {**_SCOPE, "at": first["asOf"]}
        assert client.post(_PATH + "/query", json={**replay, "actorId": "U3"}).status_code == 403
        previous = client.post(_PATH + "/query", json=replay).json()
        assert previous["hospitals"] == first["hospitals"] and "test-device" not in str(previous)
        assert recordings.call_count == 2

        # 변경 전에 발생한 기존 알림은 새 버전의 후속 알림에 포함하지 않는다.
        stats = current["hospitals"][0]["metrics"]["versions"][version]
        assert stats["changed"] == 1 and stats["afterAlert"] == 0
        now += timedelta(minutes=1)
        events[1].append({"kind": "captureboard", "occurredAt": (now - timedelta(seconds=10)).isoformat()})
        current = client.post(_PATH + "/query", json=_SCOPE).json()
        assert current["hospitals"][0]["metrics"]["versions"][version]["afterAlert"] == 1
