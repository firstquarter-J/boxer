"""OS 링크 근거와 앱 오류의 구분, 제한된 수집과 비밀값 제외를 검증한다."""

import datetime
import json
import os
import unittest
from unittest.mock import patch

from boxer_company.devices.diagnostics import network

_BOOT = "a" * 32
_STAMP = "2026-10-22T09:15:42+09:00"
_NOW = datetime.datetime.fromisoformat("2026-10-22T12:30:00.500000+09:00")
_TEST_DEPLOYMENT = {
    "BOXER_COMPANY_COUNTRY": "kr",
    "AWS_REGION": "ap-northeast-2",
    "BOXER_COMPANY_TIMEZONE": "Asia/Seoul",
}
# 이 fixture의 사건은 한국 장비 기준이다. CI host의 TZ를 조회 날짜 설정으로 쓰지 않는다.
with patch.dict(os.environ, _TEST_DEPLOYMENT):
    _WINDOW = network.resolve_network_window("", _NOW)


def _check(value):
    return {"ok": True, "output": json.dumps(value)}


def _event(stamp, state, *, interface="enp1s0", source="kernel", boot=_BOOT, elapsed=1000, transition=None):
    return {
        "timestamp": stamp, "state": state, "source": source, "interface": interface,
        "boot": boot, "bootElapsedSeconds": elapsed, "transition": transition or "link_" + state,
    }


def _checks(events=None, app_events=None, **state):
    return {
        "network_state": _check({
            "status": "ok", "interface": "enp1s0", "connectionType": "wired", "carrier": True,
            "operstate": "up", "hasDefaultRoute": True, "dnsServers": ["192.0.2.53"], **state,
            "networkWindow": _WINDOW,
        }),
        "network_link_history": _check({"status": "ok", "events": events or []}),
        "network_app_history": _check({"status": "ok", "events": app_events or []}),
    }


class _KoreanDeploymentTestCase(unittest.TestCase):
    def setUp(self):
        environment = patch.dict(os.environ, _TEST_DEPLOYMENT)
        environment.start()
        self.addCleanup(environment.stop)


class NetworkSummaryTests(_KoreanDeploymentTestCase):
    def test_c00330_link_loss_precedes_app_errors_and_current_recovery(self):
        # 실제 장애의 09:15 단절, 09:16 소켓 timeout, 09:32 재부팅 복구를 재현한다.
        events = [
            _event("2026-10-22T08:21:54+09:00", "up", elapsed=5),
            _event(_STAMP, "down"),
            _event("2026-10-22T09:15:42+09:00", "down", source="systemd-networkd.service", transition="lost_carrier"),
            _event("2026-10-22T09:32:39+09:00", "down", boot="b" * 32, elapsed=6),
            _event("2026-10-22T09:32:39+09:00", "up", boot="b" * 32, elapsed=6),
        ]
        app = [{"timestamp": "2026-10-22T09:16:11+09:00", "kind": "socket_error"}]
        result = network.build_network_summary(_checks(events, app))
        self.assertEqual(result["classification"], "network_link_failure")
        self.assertEqual(result["status"], "check_needed")
        self.assertIn("현재 링크는 연결", result["summary"])
        self.assertIn("1건", result["summary"])
        self.assertTrue(result["correlation"]["linkBeforeAppError"])
        self.assertIn("09:15:42", result["evidence"][0]["timestamp"])
        self.assertIn("랜포트", result["action"])
