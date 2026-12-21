"""네트워크 조회 날짜가 수집, 원인 판단과 사용자 답변까지 유지되는지 검증한다."""

import json
from datetime import datetime
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from boxer_company.devices.diagnostics import analysis as diagnostics
from boxer_company.devices.diagnostics import network
from boxer_company.knowledge.evidence_rules import _transform_company_retrieval_payload

_KST = ZoneInfo("Asia/Seoul")
_NOW = datetime(2026, 10, 22, 12, 30, tzinfo=_KST)
_QUESTION = (
    "MB2-C00330 네트워크 오류 원인 확인해줘. 마미박스 앱 문제인지 유선 네트워크 연결 문제인지, "
    "시스템 로그와 앱 로그를 함께 보고 근거랑 점검할 부분까지 알려줘."
)


def _check(payload):
    return {"ok": True, "output": json.dumps(payload)}


def _checks(*, carrier=True, link_events=(), app_events=()):
    return {
        "network_state": _check({
            "status": "ok", "interface": "enp1s0", "connectionType": "wired",
            "carrier": carrier, "operstate": "up" if carrier else "down",
            "hasDefaultRoute": carrier, "capturedAt": _NOW.isoformat(timespec="seconds"),
        }),
        "network_link_history": _check({"status": "ok", "events": list(link_events)}),
        "network_app_history": _check({"status": "ok", "events": list(app_events)}),
    }


def test_device_number_does_not_select_a_network_log_date():
    window = network.resolve_network_window("MB2-1218 어제 네트워크 진단", now=_NOW)
    assert window["date"] == "2026-10-21"


def test_past_day_diagnosis_does_not_promote_current_link_failure_to_past_cause():
    # 오늘의 실제 단절은 어제 조회에서 어제 장애의 증거가 되면 안 된다.
    window = network.resolve_network_window("2026-10-21 " + _QUESTION, now=_NOW)
    summary = network.build_network_summary(_checks(carrier=False), window=window)

    assert summary["classification"] not in {"network_link_failure", "network_route_failure"}
    assert summary["status"] != "pass"
    lines = "\n".join(diagnostics._diagnostic_network_lines({"network": summary}))
    assert "2026-10-21" in lines
    assert "72시간" not in lines


def test_followup_replaces_old_day_evidence_before_llm_transform():
    question = "어제 " + _QUESTION
    window = network.resolve_network_window(question, now=_NOW)
    old_window = network.resolve_network_window("2026-10-20 " + _QUESTION, now=_NOW)
    previous = {
        "route": "device_diagnostic_snapshot",
        "request": {"deviceName": "MB2-C00330", "capturedAt": "2026-10-20T12:30:00+09:00"},
        "networkWindow": old_window,
        "ssh": {"ready": True},
        "checks": {"app_recent_logs": {"output": "old-day-log-sentinel"}},
        "summary": {"interestingLogLines": [{"line": "old-day-log-sentinel"}]},
    }
    client = Mock()
    with (
        patch.object(diagnostics, "resolve_network_window", return_value=window),
        patch.object(diagnostics, "_wait_for_mda_device_agent_ssh", return_value={
            "ready": True, "device": {
                "deviceName": "MB2-C00330", "agentSsh": {"host": "example.invalid", "port": 2222},
            },
        }),
        patch.object(diagnostics, "_connect_device_ssh_client", return_value={"ok": True, "client": client}),
        patch.object(diagnostics, "_run_device_diagnostic_commands", return_value=_checks()) as run,
    ):
        evidence = diagnostics._build_device_diagnostic_followup_evidence(question, previous)

    assert run.call_args.kwargs["network_window"] == window
    assert run.call_args.kwargs["network_only_logs"] is True
    assert evidence["networkWindow"] == window
    assert evidence["followupLiveCheck"]["networkWindow"] == window
    assert evidence["followupLiveCheck"]["summary"]["network"]["networkWindow"] == window
    transformed = _transform_company_retrieval_payload(evidence)
    assert "old-day-log-sentinel" not in json.dumps(transformed)
    assert previous["checks"]["app_recent_logs"]["output"] == "old-day-log-sentinel"
    assert window["label"] in diagnostics._build_device_diagnostic_followup_fallback(question, evidence)
