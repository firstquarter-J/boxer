import unittest
from datetime import datetime
from unittest.mock import patch
from zoneinfo import ZoneInfo

from boxer_company.automation import device_round as rounder


def _build_status_payload(*, ssh_ready: bool = True, overall: str = "정상") -> dict:
    status_map = {
        "정상": ("pass", "정상"),
        "확인 필요": ("warning", "확인 필요"),
        "이상": ("fail", "이상"),
    }
    component_status, component_label = status_map.get(overall, ("warning", "확인 필요"))
    return {
        "ssh": {"ready": ssh_ready, "reason": "ready" if ssh_ready else "agent_ssh_not_ready"},
        "overview": {
            "audio": {"status": component_status, "label": component_label},
            "pm2": {"status": component_status, "label": component_label},
            "storage": {
                "status": component_status,
                "label": component_label,
                "directorySharePercent": 10.0,
                "expiredFileCount": 0,
                "fileCount": 12,
                "directorySizeBytes": 2 * 1024 * 1024 * 1024,
                "displayPath": "AppData/TrashCan",
            },
            "captureboard": {"status": component_status, "label": component_label},
            "led": {"status": component_status, "label": component_label},
        },
    }


def _build_maintenance_status_payload(*, ssh_ready: bool = True, overall: str = "정상") -> dict:
    payload = _build_status_payload(ssh_ready=ssh_ready, overall=overall)
    payload["route"] = "daily_device_round_maintenance_probe"
    return payload


def _build_update_payload(
    *,
    box_version: str,
    latest_box_version: str,
    agent_version: str,
    agent_latest: bool,
    connected: bool = True,
    gate_ok: bool = True,
) -> dict:
    return {
        "device": {
            "deviceName": "MB2-C00419",
            "version": box_version,
            "hospitalName": "테스트병원",
            "roomName": "1진료실",
            "isConnected": connected,
        },
        "latestVersion": latest_box_version,
        "boxRuntime": {
            "ssh": {"ready": True, "reason": "ready"},
            "process": {
                "name": "mommybox-v2",
                "status": "online",
                "version": box_version,
            },
        },
        "agentRuntime": {
            "ssh": {"ready": True, "reason": "ready"},
            "process": {
                "name": "mommybox-agent",
                "status": "online",
                "version": agent_version,
            },
            "repo": {
                "available": True,
                "reason": "ok",
                "head": "abcdef0",
                "originMain": "abcdef0" if agent_latest else "1234567",
                "branch": "main",
                "packageVersion": agent_version,
                "originPackageVersion": agent_version if agent_latest else "2.0.1",
                "latest": agent_latest,
            },
        },
        "agentGate": {
            "ok": gate_ok,
            "version": agent_version,
            "reason": "선행조건 충족" if gate_ok else "에이전트 2.0 이상이 필요해",
        },
    }


class DailyDeviceRoundExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        source = patch("boxer_company.automation.device_round._get_mda_device_detail", side_effect=lambda name: {
            "deviceName": name, "isConnected": True, "version": "3.2.0",
        })
        self.device_detail = source.start()
        self.addCleanup(source.stop)

    @patch("boxer_company.automation.device_round._request_device_box_update")
    @patch("boxer_company.automation.device_round._request_device_agent_update")
    @patch("boxer_company.automation.device_round._query_device_update_status")
    @patch("boxer_company.automation.device_round._build_daily_device_round_maintenance_status")
    def test_runs_agent_then_box_update_when_enabled(
        self,
        mock_build_daily_device_round_maintenance_status,
        mock_query_device_update_status,
        mock_request_device_agent_update,
        mock_request_device_box_update,
    ) -> None:
        mock_build_daily_device_round_maintenance_status.return_value = (
            "status text",
            _build_maintenance_status_payload(overall="정상"),
        )
        mock_query_device_update_status.side_effect = [
            (
                "initial update status",
                _build_update_payload(
                    box_version="3.2.0",
                    latest_box_version="3.2.10",
                    agent_version="1.9.0",
                    agent_latest=False,
                    gate_ok=False,
                ),
            ),
            (
                "after agent update",
                _build_update_payload(
                    box_version="3.2.0",
                    latest_box_version="3.2.10",
                    agent_version="2.0.0",
                    agent_latest=True,
                    gate_ok=True,
                ),
            ),
            (
                "after box update",
                _build_update_payload(
                    box_version="3.2.10",
                    latest_box_version="3.2.10",
                    agent_version="2.0.0",
                    agent_latest=True,
                    gate_ok=True,
                ),
            ),
        ]
        mock_request_device_agent_update.return_value = (
            "agent update result",
            {
                "route": "device_agent_update",
                "payload": {
                    "precheck": {
                        "process": {
                            "version": "1.9.0",
                        },
                        "repo": {
                            "packageVersion": "1.9.0",
                        },
                    }
                },
                "dispatch": {"status": True},
                "wait": {"ok": True, "status": "completed"},
            },
        )
        mock_request_device_box_update.return_value = (
            "box update result",
            {
                "route": "device_box_update",
                "payload": {
                    "device": {
                        "version": "3.2.0",
                    },
                    "precheck": {
                        "process": {
                            "version": "3.2.0",
                        }
                    },
                },
                "dispatch": {"status": True},
                "wait": {"ok": True, "status": "completed"},
            },
        )

        result = rounder._run_daily_device_round_for_device(
            "MB2-C00419",
            auto_update_agent=True,
            auto_update_box=True,
        )

        mock_request_device_agent_update.assert_called_once()
        self.assertEqual(mock_request_device_agent_update.call_args.args, ("MB2-C00419 에이전트 업데이트",))
        self.assertNotIn("resend_ssh_open", mock_request_device_agent_update.call_args.kwargs)
        self.assertEqual(mock_request_device_agent_update.call_args.kwargs["prechecked_runtime"]["process"]["version"], "1.9.0")
        self.assertEqual(mock_query_device_update_status.call_count, 3)
        mock_request_device_box_update.assert_called_once_with(
            "MB2-C00419 장비 업데이트",
            device_name="MB2-C00419",
            require_fresh_idle=True,
        )
        self.assertEqual(result["overallLabel"], "정상")
        self.assertTrue(result["initialPlan"]["agent"]["shouldUpdate"])
        self.assertTrue(result["agentAction"]["ok"])
        self.assertTrue(result["boxAction"]["ok"])
        self.assertTrue(result["finalPlan"]["box"]["alreadyLatest"])
        self.assertEqual(result["priorityLabel"], "정상")
        self.assertEqual(result["priorityReason"], "업데이트/용량 정리 대상 없음")
        self.assertEqual(result["agentActionText"], "에이전트 업데이트 완료")
        self.assertEqual(result["boxActionText"], "박스 업데이트 완료")


class DailyDeviceRoundSummaryTests(unittest.TestCase):
    @patch("boxer_company.automation.device_round._run_daily_device_round_for_device")
    @patch("boxer_company.automation.device_round._load_daily_device_round_devices")
    @patch("boxer_company.automation.device_round._load_daily_device_round_hospital_candidates")
    def test_paid_hospital_uses_paid_box_flag_and_keeps_cleanup_power_off_free_only(
        self,
        mock_load_candidates,
        mock_load_devices,
        mock_run_daily_device_round_for_device,
    ) -> None:
        mock_load_candidates.return_value = [
            {
                "hospitalSeq": 30,
                "hospitalName": "유료병원",
                "isPinkBarcode": None,
                "deviceCount": 1,
            },
        ]
        mock_load_devices.return_value = [
            {"deviceName": "MB2-C00010", "hospitalSeq": 30, "hospitalName": "유료병원", "roomName": "1진료실"},
        ]
        mock_run_daily_device_round_for_device.return_value = {
            "overallLabel": "정상",
            "initialPlan": {"agent": {"shouldUpdate": True}, "box": {"shouldUpdate": False}},
            "finalPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
            "trashcanCleanup": {"required": False, "executed": False, "status": "disabled"},
            "agentAction": {"ok": True, "status": "completed"},
            "boxAction": None,
        }

        summary = rounder._build_daily_device_round_summary(
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
            state={},
            auto_update_agent=True,
            auto_update_box_free=True,
            auto_update_box_paid=False,
            auto_cleanup_trashcan=True,
            auto_power_off=True,
        )

        # 유료병원은 무료병원 플래그가 켜져 있어도 유료 플래그(False)를 적용하고,
        # 에이전트 업데이트는 병원 구분 없이 실행한다. 휴지통 정리·전원 차단은
        # 기존 운영 범위인 무료병원에서만 유지한다.
        self.assertFalse(summary["hospitalFreeBarcode"])
        self.assertFalse(summary["autoUpdateBox"])
        self.assertTrue(summary["autoUpdateBoxFree"])
        self.assertFalse(summary["autoUpdateBoxPaid"])
        self.assertFalse(summary["autoCleanupTrashCan"])
        self.assertFalse(summary["autoPowerOff"])
        mock_run_daily_device_round_for_device.assert_called_once_with(
            "MB2-C00010",
            auto_update_agent=True,
            auto_update_box=False,
            auto_cleanup_trashcan=False,
            auto_power_off=False,
        )

    @patch("boxer_company.automation.device_round._run_daily_device_round_for_device")
    @patch("boxer_company.automation.device_round._load_daily_device_round_devices")
    @patch("boxer_company.automation.device_round._load_daily_device_round_hospital_candidates")
    def test_all_scope_updates_both_hospital_types_and_reports_idle_deferral(
        self, load_candidates, load_devices, process_device,
    ) -> None:
        load_devices.return_value = [{"deviceName": "MB2-C00010"}]
        process_device.return_value = {
            "overallLabel": "정상",
            "initialPlan": {"box": {"shouldUpdate": True}},
            "finalPlan": {"box": {"shouldUpdate": True}},
            "boxAction": {"ok": False, "status": "idle_deferred"},
        }
        for marker in (None, "2026-06-01"):
            with self.subTest(pink_barcode=marker):
                load_candidates.return_value = [
                    {"hospitalSeq": 30, "hospitalName": "미국 병원", "isPinkBarcode": marker},
                ]
                summary = rounder._build_daily_device_round_summary(auto_update_box_all=True)

                self.assertEqual(load_candidates.call_args.kwargs["hospital_scope"], "all")
                self.assertTrue(summary["autoUpdateBoxAll"])
                self.assertTrue(summary["autoUpdateBox"])
                self.assertTrue(process_device.call_args.kwargs["auto_update_box"])
                self.assertTrue(process_device.call_args.kwargs["safe_automatic_box"])
                self.assertEqual(summary["updateCounts"]["boxCandidates"], 1)
                self.assertEqual(summary["updateCounts"]["boxUpdateFailed"], 0)
