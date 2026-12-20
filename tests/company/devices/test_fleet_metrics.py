import sqlite3
from contextlib import closing
from datetime import UTC, datetime

from boxer_company.devices import fleet_metrics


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
