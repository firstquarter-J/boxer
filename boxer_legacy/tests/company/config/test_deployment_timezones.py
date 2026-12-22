"""국가별 달력과 DST 경계가 조회, 원격 수집과 답변까지 같은 범위를 유지한다."""

import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from boxer_company.devices.diagnostics import network as device_network_probe
from boxer_company.devices.diagnostics import network_window as device_network_window
from boxer_company.integrations import box_db
from boxer_company.recordings import barcode_log
from boxer_company.recordings.reports.weekly import (
    _weekly_recordings_report_date_range_to_utc_range,
)


@pytest.fixture
def us_profile(monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/New_York")
    # 서버의 이전 TZ가 남아 있어도 새 명시 설정이 조회의 정본이다.
    monkeypatch.setenv("TZ", "Asia/Seoul")


@pytest.mark.parametrize("zone", ("America/New_York", "America/Los_Angeles"))
@pytest.mark.parametrize("day,hours", (("2026-03-08", 23), ("2026-11-01", 25)))
def test_db_weekly_and_network_share_dst_calendar_day(us_profile, monkeypatch, zone, day, hours):
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", zone)
    start, end = box_db._local_date_to_utc_range(day)
    assert end - start == timedelta(hours=hours)
    local_date = date.fromisoformat(day)
    assert _weekly_recordings_report_date_range_to_utc_range(local_date, local_date) == (start, end)
    reference = datetime.combine(local_date + timedelta(days=1), datetime.min.time(), tzinfo=ZoneInfo(zone))
    window = device_network_window.resolve_network_window(day, now=reference)
    assert window["timezone"] == zone
    assert window["endEpoch"] - window["startEpoch"] == hours * 3600
    assert device_network_window.validate_network_window(window) == window
    with pytest.raises(device_network_window.NetworkDateWindowError):
        device_network_window.validate_network_window({**window, "endEpoch": window["endEpoch"] + 1})


def test_dst_barcode_rows_without_file_id_are_not_assigned_to_first_repeated_session(us_profile, monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    sessions = [
        {
            "start_line_no": start, "end_line_no": start + 1, "stop_line_no": start + 1,
            "start_time_label": "01:10:00", "stop_time_label": "01:20:00", "stop_token": "C_STOPSESS",
        }
        for start in (1, 3)
    ]
    rows = [{"recordedAt": datetime(2026, 11, 1, hour, 15, tzinfo=UTC), "videoLength": 60} for hour in (8, 9)]
    matches = barcode_log._match_recordings_rows_to_sessions(["noop"] * 4, sessions, rows)
    assert matches == {1: [], 2: []}
    assert all(session["recordings_time_ambiguous"] for session in sessions)
    message, _, _ = barcode_log._build_session_recording_result_text(
        ["noop"] * 4, sessions[0], [], [], recordings_on_date_count=2, session_recordings_rows=[])
    assert "연결 확인 불가" in message and "영상 기록 없음" not in message
    card = []
    barcode_log._append_session_card(card, index=1, source_lines=["noop"] * 4, session=sessions[0],
        session_scan_events=[], session_motion_events=[], session_restart_events=[], session_error_lines=[],
        diagnostic_scan_events=[], recordings_on_date_count=2, session_recordings_rows=[])
    assert "DB 영상 기록(세션 기준): 확인 불가" in "\n".join(card)


def test_us_remote_app_timezone_mismatch_never_reads_logs_or_reports_pass(us_profile):
    # OS의 로그 날짜 기준을 모르면 배포 zone으로 파일과 원문 시각을 추측하지 않는다.
    script = ("_TZ_NAME='America/New_York'\n_TZ_LABEL='America/New_York'\n_REQUIRE_DEVICE_LOG_TIMEZONE=True\n" +
        device_network_probe._REMOTE_COMMON + device_network_probe._REMOTE_APP_HISTORY +
        "\nfrom unittest.mock import patch\n"
        "with patch('builtins.open',side_effect=FileNotFoundError), patch('os.path.realpath',return_value='/usr/share/zoneinfo/Asia/Seoul'):\n    main()")
    completed = subprocess.run([sys.executable, "-c", script], env={**os.environ, "TZ": "America/New_York"},
        capture_output=True, text=True, check=True)
    result = json.loads(completed.stdout)
    assert result["status"] == "timezone_mismatch" and result["filesRead"] == 0 and result["events"] == []
    window = device_network_window.resolve_network_window("2026-11-01", now=datetime(2026, 11, 2, 12, tzinfo=UTC))
    summary = device_network_probe.build_network_summary({
        "network_state": {"ok": True, "output": json.dumps({"status": "ok", "interface": "enp1s0",
            "connectionType": "wired", "carrier": True, "hasDefaultRoute": True})},
        "network_link_history": {"ok": True, "output": json.dumps({"status": "ok", "events": []})},
        "network_app_history": {"ok": True, "output": json.dumps(result)},
    }, window)
    assert summary["status"] != "pass" and "장비 로그 시간대 확인 필요" in summary["summary"]
