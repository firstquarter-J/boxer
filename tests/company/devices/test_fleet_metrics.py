import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from boxer_company.devices import fleet_metrics
from boxer_company.recordings import device_summary


def test_missing_time_index_does_not_report_zero_recordings(monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "id")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Jakarta")
    monkeypatch.setenv("AWS_REGION", "ap-southeast-3")
    monkeypatch.setattr(device_summary.settings, "DB_QUERY_ENABLED", True)
    db = MagicMock()
    monkeypatch.setattr(device_summary, "_create_db_connection", lambda _: db)
    cursor = db.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = None
    now = datetime(2026, 12, 20, tzinfo=UTC)
    assert device_summary.load_device_recording_summaries([1], now.date()) == {}
    assert device_summary.load_recording_baselines([1], now) == {}
    cursor.fetchall.assert_not_called()


def test_us_recordings_compare_local_clock_across_dst_and_keep_zero(monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setattr(device_summary.settings, "DB_QUERY_ENABLED", True)
    db = MagicMock()
    cursor = db.cursor.return_value.__enter__.return_value
    monkeypatch.setattr(device_summary, "_create_db_connection", lambda _: db)
    cursor.fetchall.return_value = [{"deviceSeq": 1, "recordingCount": 9}]

    # 3월 15일 오전 10시의 비교 대상에는 서머타임 시작일 오전 10시가 포함된다.
    now = datetime(2026, 3, 15, 17, tzinfo=UTC)
    assert fleet_metrics.load_recording_baselines([1, 2], now) == {1: 2.25, 2: 0}
    assert cursor.execute.call_args.args[1][:4] == (
        datetime(2026, 3, 8, 8), datetime(2026, 3, 8, 17),
        datetime(2026, 3, 1, 8), datetime(2026, 3, 1, 18),
    )
    with pytest.raises(ValueError):
        fleet_metrics.load_recording_baselines([1], now.replace(hour=9, minute=30))


def test_update_requires_post_request_version_and_does_not_assume_failure(monkeypatch):
    now = datetime(2026, 12, 1, 13, tzinfo=UTC)
    # 실제 선택 쿼리에서 빈 결과가 앞선 요청을 가리지 않는지 확인한다.
    data = """
    WITH agent_log(seq, deviceName, type, message, createdAt) AS (VALUES
      (1, 'done', 'BOX_UPDATE', '{"version":"2.11.320"}', '2026-12-01 12:56:00'),
      (2, 'done', 'BOX_UPDATE_RESULT', 'null', '2026-12-01 12:57:00'),
      (3, 'waiting', 'BOX_UPDATE', '{"version":"2.11.320"}', '2026-12-01 12:59:00'),
      (4, 'unknown', 'BOX_UPDATE', '{"version":"2.11.321"}', '2026-12-01 12:51:00'),
      (5, 'error', 'BOX_UPDATE_RESULT', '"Invalid version format: X"', '2026-12-01 12:59:00')
    )
    """

    def query(sql, params):
        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.create_function("JSON_UNQUOTE", 1, lambda s: s.strip('"') if s else s)
            return db.execute(data + sql % tuple("?" * len(params)), tuple(map(str, params))).fetchall()

    monkeypatch.setattr(fleet_metrics, "_rows", query)
    reported = {"isConnected": True, "version": "2.11.320", "updatedAt": "2026-12-01T12:58:00Z"}
    states = {key: {"deviceState": reported} for key in ("done", "waiting", "unknown", "error")}
    assert fleet_metrics.load_update_states(list(states), now, states) == {
        "done": "success", "waiting": "requested", "error": "failed",
    }
