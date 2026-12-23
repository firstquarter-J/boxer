import pytest

from boxer_company.devices.diagnostics.agent import render_device
from boxer_company.devices.diagnostics.connection import read_device_connection
from boxer_company.devices.diagnostics.remote_access_scope import RemoteAccessScopeError
from boxer_company.integrations import mda


@pytest.fixture
def device(monkeypatch):
    row = {
        "deviceName": "MB2-X00001",
        "hospital": {"hospitalName": "예시병원"},
        "hospitalRoom": {"roomName": "2진료실"},
    }
    monkeypatch.setattr(mda, "_execute_mda_graphql", lambda *_: {"paginatedDevices": {"nodes": [row]}})
    return row


def test_open_tunnel_shows_local_time_without_endpoint(device, monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    device["deviceState"] = {"isConnected": True, "updatedAt": "2026-07-02T02:03:04Z"}
    device["agentState"] = {"agentSsh": {"status": "open", "host": "internal.invalid", "port": 45678}}
    result = read_device_connection("MB2-X00001", None)
    assert result.source == "MDA" and result.facts["appConnected"] is True
    assert result.facts["sshReady"] is True and result.facts["sshAttempted"] is False
    assert not any(value in str(result.facts) for value in ("MB2-X00001", "예시병원", "internal.invalid", "45678"))
    text = render_device(result)
    assert "MB2-X00001" in text and "2026-07-01 19:03:04" in text and "SSH 접속 정보 있음" in text
    assert "실제 SSH 접속은 시도하지 않았어" in text


def test_missing_reports_and_invalid_endpoint_do_not_prove_disconnection(device):
    device["agentState"] = {"agentSsh": {
        "status": "open", "host": "internal.invalid", "port": -1, "error": "user@internal.invalid connection refused",
    }}
    result = read_device_connection("MB2-X00001", None)
    assert all(result.facts[key] is None for key in ("appConnected", "agentConnected", "sshReady"))
    assert result.facts["sshError"] == "연결 거부" and "internal.invalid" not in str(result)
    assert "앱 미확인, 에이전트 미확인, SSH 접속 정보 미확인" in render_device(result)


def test_missing_device_and_failed_lookup_are_distinct(device, monkeypatch):
    device.clear()
    missing = read_device_connection("MB2-X00001", None)
    assert missing.outcome == "no_evidence" and not missing.facts

    def unavailable(*_):
        raise OSError("internal.invalid")

    monkeypatch.setattr(mda, "_execute_mda_graphql", unavailable)
    failed = read_device_connection("MB2-X00001", None)
    assert failed.outcome == "failed" and failed.reason == "device_connection_failed"
    assert not failed.facts and "internal.invalid" not in str(failed)
    assert "조회하지 못했어" in render_device(failed)


@pytest.mark.parametrize("change", [{"deviceName": "MB2-X000010"}, {"hospitalRoom": {"roomName": "1진료실"}}])
def test_partial_match_or_changed_installation_stops_diagnosis(device, change):
    device.update(change)
    with pytest.raises(RemoteAccessScopeError):
        read_device_connection("MB2-X00001", ("예시병원", "2진료실"))
