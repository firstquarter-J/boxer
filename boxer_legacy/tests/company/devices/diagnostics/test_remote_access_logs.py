from unittest.mock import Mock

import pytest

from boxer_company.devices.diagnostics import remote_access_logs as logs
from boxer_company.devices.diagnostics.agent import render_device


@pytest.fixture
def fetch(monkeypatch):
    monkeypatch.setattr(logs.settings, "S3_QUERY_ENABLED", True)
    monkeypatch.setattr(logs.cs, "S3_LOG_BUCKET", "test-logs")
    fetch = Mock()
    monkeypatch.setattr(logs, "_fetch_s3_device_log_lines", fetch)
    return fetch


def test_ssh_error_is_redacted_and_distinct_from_socket_reconnection(fetch):
    fetch.return_value = {"found": True, "lines": [
        "2026-12-21_10:30:00.000 [Endpoint] warn: Socket Disconnect - Reason: ping timeout",
        "2026-12-21_10:31:00.000 [Endpoint] info: Socket Connected",
        '2026-12-21_10:31:01.000 [Endpoint] info: All Configs: [{"SSH_ERROR":"user@host: No space left on device"}]',
    ]}
    result = logs.summarize_remote_access_logs("MB2-X00001", Mock(), day="2026-12-21")
    assert result.source == "S3" and result.outcome == "answered"
    assert result.facts["sshSnapshotTime"] == "10:31:01" and "저장 공간" in result.facts["sshError"]
    assert "user@host" not in str(result) and "MB2-X00001" not in str(result.facts)
    text = render_device(result)
    assert "발생 시각 미확인" in text and "10:30:00 앱 소켓 끊김" in text and "10:31:00 앱 소켓 연결" in text


def test_cleared_ssh_error_is_not_revived_by_an_unrelated_failure(fetch):
    fetch.return_value = {"found": True, "lines": [
        '2026-12-21_09:00:00.000 [Endpoint] info: All Configs: [{"SSH_ERROR":"Connection refused"}]',
        '2026-12-21_09:05:00.000 [Endpoint] info: All Configs: [{"SSH_ERROR":""}]',
        "2026-12-21_09:06:00.000 [Uploader] error: Connection refused",
    ]}
    result = logs.summarize_remote_access_logs("MB2-X00001", Mock(), day="2026-12-21")
    assert result.facts["sshError"] == "없음" and "연결 거부" not in render_device(result)


@pytest.mark.parametrize("response, expected", [
    ({"found": False, "lookup_status": "not_found"}, "no_evidence"),
    ({"found": True, "lines": ["2026-12-20_23:00:00.000 [Endpoint] warn: Socket Disconnect"]}, "no_evidence"),
    ({"found": False, "lookup_status": "not_found_or_forbidden"}, "failed"),
])
def test_missing_daily_evidence_and_access_denied_are_distinct(fetch, response, expected):
    fetch.return_value = response
    result = logs.summarize_remote_access_logs("MB2-X00001", Mock(), day="2026-12-21")
    assert result.outcome == expected and not result.facts and result.notice
