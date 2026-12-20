from datetime import UTC, datetime, timedelta
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest

from boxer_company.devices import dashboard
from boxer_company.devices.fleet_history import FleetHistory
from boxer_company.devices.fleet_monitor import FleetMonitor


def _site(count: int, seq: int = 1) -> dict:
    return {"hospitalSeq": seq, "hospitalName": f"병원{seq}", "deviceCount": count, "metrics": {}}


def test_playback_preserves_scope_and_real_observation_times_across_dst(tmp_path):
    path = tmp_path / "history.db"
    history = FleetHistory(path, country="us", tenant_id="T1")
    assert history.bounds() == (None, None)
    zone = ZoneInfo("America/Los_Angeles")
    first = datetime(2026, 11, 1, 1, 59, tzinfo=zone)
    second = datetime(2026, 11, 1, 1, 0, tzinfo=zone, fold=1)
    history.record(first, [_site(2), _site(1, 2)], [])
    # 구버전 관측의 녹화량은 재생에서 제외하고 장비 알림과 관련 오류는 유지한다.
    legacy = {**_site(2), "metrics": {"recordings": 7, "baseline": 4.5, "alerts": {"recording": 2}}}
    history.record(second, [legacy], ["notifications", "baseline", "recordings"])
    # 재시작 뒤 같은 관측 또는 지연된 수집이 이미 저장된 상태를 바꾸면 안 된다.
    reopened = FleetHistory(path, country="us", tenant_id="T1")
    reopened.record(second, [], [])
    reopened.record(first, [], [])
    assert reopened.bounds() == (first.isoformat(), second.isoformat())
    assert reopened.at(first)["hospitals"] == [_site(2), _site(1, 2)]
    frame = reopened.at(second.astimezone(UTC) + timedelta(seconds=10))
    assert frame["hospitals"] == [{**_site(2), "metrics": {"alerts": {"recording": 2}}}]
    assert frame["sourceErrors"] == ["notifications"]
    assert frame["asOf"] == second.isoformat() and len(frame["snapshotId"]) == 32
    with pytest.raises(ValueError, match="scope"):
        FleetHistory(path, country="kr", tenant_id="T1")
    with pytest.raises(ValueError, match="scope"):
        FleetHistory(path, country="us", tenant_id="T2")


def test_fleet_only_sampling_skips_local_led_log_and_keeps_country_scope(tmp_path, monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "vn")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Ho_Chi_Minh")
    monkeypatch.setenv("AWS_REGION", "ap-southeast-1")
    monkeypatch.setattr(dashboard, "load_managed_device_rows", lambda **_: [])
    led = Mock()
    monkeypatch.setattr(dashboard, "_load_recent_led_checks", led)
    path = tmp_path / "history.db"
    history = FleetHistory(path, country="vn", tenant_id="T1")
    service = dashboard.DeviceDashboard("T1", monitor=FleetMonitor(history))
    observed = service.sample()
    led.assert_not_called()
    frame = history.at(observed)
    assert frame["asOf"] == observed.astimezone(ZoneInfo("Asia/Ho_Chi_Minh")).isoformat()
    assert frame["sourceErrors"] == []
    # 같은 UTC+7 지역도 관측 이력 파일을 공유할 수 없다.
    with pytest.raises(ValueError, match="scope"):
        FleetHistory(path, country="id", tenant_id="T1")


def test_count_movements_exclude_observation_gaps_and_incomplete_inventory(tmp_path):
    history = FleetHistory(tmp_path / "history.db", country="kr", tenant_id="T1")
    start = datetime(2026, 12, 1, tzinfo=UTC)
    # 알림만 누락된 1분 전후의 증감은 유지하고, 장비 목록이 누락된 3분 전후만 제외한다.
    errors = {1: ["notifications"], 3: ["inventory"]}
    for minute, count in enumerate([2, 5, 4, 1, 3, 0, 1]):
        history.record(start + timedelta(minutes=minute), [_site(count)] if count else [],
                       errors.get(minute, []))
    assert history.summary(start + timedelta(minutes=1)) == {1: {"added": 3, "removed": 0}}
    assert history.at(start + timedelta(minutes=8)) is None
    history.record(start + timedelta(minutes=9), [_site(7)], [])
    assert history.summary(start + timedelta(minutes=9)) == {1: {"added": 3, "removed": 1}}
    assert history.summary(start + timedelta(days=30, minutes=1)) == {1: {"added": 0, "removed": 1}}


def test_retention_keeps_unchanged_hospital_and_prior_movements_at_oldest_frame(tmp_path):
    history = FleetHistory(tmp_path / "history.db", country="kr", tenant_id="T1")
    start = datetime(2026, 1, 1, tzinfo=UTC)
    first_move = start + timedelta(minutes=1)
    boundary = start + timedelta(minutes=2)
    last = boundary + timedelta(days=90)
    history.record(start, [_site(1), _site(2, 2)], [])
    history.record(first_move, [_site(1), _site(3, 2)], [])
    history.record(boundary, [_site(1), _site(1, 2)], [])
    # 만료한 관측의 병원 정보는 재생할 수 없어도 그때의 증가는 첫 재생 시점의 30일 합계에 포함된다.
    history.record(last, [_site(3)], [])
    assert history.bounds() == (boundary.isoformat(), last.isoformat())
    assert history.at(first_move) is None
    assert history.at(boundary)["hospitals"] == [_site(1), _site(1, 2)]
    assert history.summary(boundary) == {2: {"added": 1, "removed": 2}}
    assert history.at(last)["hospitals"] == [_site(3)]
