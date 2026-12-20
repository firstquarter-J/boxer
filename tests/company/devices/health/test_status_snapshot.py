import json

import pytest

from boxer_company.devices.health import status_snapshot


def test_snapshot_excludes_device_payload_and_rejects_old_reports(tmp_path, monkeypatch):
    monkeypatch.setattr(status_snapshot, "device_health_event_log_dir", lambda: tmp_path)
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "kr")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Seoul")
    monkeypatch.setattr(status_snapshot.time, "time", lambda: 1000)
    status_snapshot.publish_connections({"box": {
        "deviceState": {"updatedAt": "2026-12-21T01:00:00Z", "status": "STANDBY",
                        "isConnected": True, "screenshot": "private"},
        "agentState": {"isConnected": False, "ssh": "private"},
    }})
    state = status_snapshot.read_connections("kr")
    assert state["box"]["agentState"] == {"isConnected": False}
    assert "private" not in json.dumps(state)
    with pytest.raises(FileNotFoundError):
        status_snapshot.read_connections("us")
    monkeypatch.setattr(status_snapshot.time, "time", lambda: 1150)
    with pytest.raises(ValueError, match="expired"):
        status_snapshot.read_connections("kr")
