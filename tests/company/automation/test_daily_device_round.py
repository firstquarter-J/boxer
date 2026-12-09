import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

from boxer_company.automation import device_round as rounder
from boxer_company.devices.diagnostics import status as status_probe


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


class DailyDeviceRoundSelectionTests(unittest.TestCase):
    def test_excludes_prefixed_hospitals_from_candidates(self) -> None:
        self.assertTrue(rounder._is_daily_device_round_excluded_hospital_name("4_입고"))
        self.assertTrue(rounder._is_daily_device_round_excluded_hospital_name("0_테스트"))
        self.assertTrue(rounder._is_daily_device_round_excluded_hospital_name("7_창고"))
        self.assertFalse(rounder._is_daily_device_round_excluded_hospital_name("8_운영"))
        self.assertFalse(rounder._is_daily_device_round_excluded_hospital_name("장비 창고"))
        self.assertFalse(rounder._is_daily_device_round_excluded_hospital_name("루이스산부인과의원(동작)"))

    def test_selects_next_hospital_after_last_seq_and_wraps(self) -> None:
        candidates = [
            {"hospitalSeq": 10, "hospitalName": "A", "deviceCount": 2},
            {"hospitalSeq": 20, "hospitalName": "B", "deviceCount": 3},
            {"hospitalSeq": 30, "hospitalName": "C", "deviceCount": 1},
        ]

        selected = rounder._select_daily_device_round_hospital(
            candidates,
            state={"lastHospitalSeq": 20},
        )
        wrapped = rounder._select_daily_device_round_hospital(
            candidates,
            state={"lastHospitalSeq": 30},
        )

        self.assertEqual(selected["hospitalSeq"], 30)
        self.assertEqual(wrapped["hospitalSeq"], 10)
        self.assertEqual(
            rounder._resolve_next_daily_device_round_hospital_seq(candidates, 30),
            10,
        )

    def test_selects_next_hospital_by_candidate_order_not_seq(self) -> None:
        candidates = [
            {"hospitalSeq": 30, "hospitalName": "C", "monthlyRecordingCount": 90},
            {"hospitalSeq": 10, "hospitalName": "A", "monthlyRecordingCount": 80},
            {"hospitalSeq": 20, "hospitalName": "B", "monthlyRecordingCount": 70},
        ]

        selected = rounder._select_daily_device_round_hospital(
            candidates,
            state={"lastHospitalSeq": 30},
        )

        self.assertEqual(selected["hospitalSeq"], 10)
        self.assertEqual(
            rounder._resolve_next_daily_device_round_hospital_seq(candidates, 10),
            20,
        )

    def test_skips_already_processed_hospitals_in_same_window(self) -> None:
        candidates = [
            {"hospitalSeq": 10, "hospitalName": "A", "deviceCount": 2},
            {"hospitalSeq": 20, "hospitalName": "B", "deviceCount": 3},
            {"hospitalSeq": 30, "hospitalName": "C", "deviceCount": 1},
        ]

        selected = rounder._select_daily_device_round_hospital(
            candidates,
            state={
                "lastHospitalSeq": 10,
                "nextHospitalSeq": 20,
                "processedHospitalSeqs": [10, 20],
            },
        )
        completed = rounder._select_daily_device_round_hospital(
            candidates,
            state={
                "lastHospitalSeq": 30,
                "nextHospitalSeq": 10,
                "processedHospitalSeqs": [10, 20, 30],
            },
        )

        self.assertEqual(selected["hospitalSeq"], 30)
        self.assertIsNone(completed)

    def test_prefers_active_hospital_before_next_hospital(self) -> None:
        candidates = [
            {"hospitalSeq": 10, "hospitalName": "A", "deviceCount": 2},
            {"hospitalSeq": 20, "hospitalName": "B", "deviceCount": 3},
            {"hospitalSeq": 30, "hospitalName": "C", "deviceCount": 1},
        ]

        selected = rounder._select_daily_device_round_hospital(
            candidates,
            state={
                "lastHospitalSeq": 10,
                "nextHospitalSeq": 30,
                "processedHospitalSeqs": [10],
                "activeHospitalSeq": 20,
            },
        )

        self.assertEqual(selected["hospitalSeq"], 20)

    @patch("boxer_company.automation.device_round._create_db_connection")
    def test_load_candidates_can_limit_to_free_barcode_hospitals(
        self,
        mock_create_db_connection,
    ) -> None:
        cursor = MagicMock()
        cursor.fetchall.return_value = [
            {
                "hospitalSeq": 10,
                "hospitalName": "무료병원",
                "isPinkBarcode": "2026-06-01",
                "deviceCount": 2,
            },
            {
                "hospitalSeq": 20,
                "hospitalName": "4_입고",
                "isPinkBarcode": "2026-06-01",
                "deviceCount": 1,
            },
        ]
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value = cursor
        mock_create_db_connection.return_value = connection

        with (
            patch.object(rounder.s, "DB_HOST", "db.example"),
            patch.object(rounder.s, "DB_USERNAME", "user"),
            patch.object(rounder.s, "DB_PASSWORD", "password"),
            patch.object(rounder.s, "DB_DATABASE", "box"),
        ):
            candidates = rounder._load_daily_device_round_hospital_candidates(
                hospital_scope="free_barcode",
                hospital_order="recordings_month_desc",
                now=datetime(2026, 6, 12, 10, 30, tzinfo=ZoneInfo("Asia/Seoul")),
            )

        executed_sql = cursor.execute.call_args.args[0]
        params = cursor.execute.call_args.args[1]
        self.assertIn("h.isPinkBarcode AS isPinkBarcode", executed_sql)
        self.assertIn("h.isPinkBarcode IS NOT NULL", executed_sql)
        self.assertIn("FROM recordings r", executed_sql)
        self.assertIn("COUNT(*) AS monthlyRecordingCount", executed_sql)
        self.assertIn("ORDER BY monthlyRecordingCount DESC, d.hospitalSeq ASC", executed_sql)
        self.assertEqual(
            params,
            (
                datetime(2026, 5, 31, 15, 0),
                datetime(2026, 6, 30, 15, 0),
            ),
        )
        self.assertEqual(
            candidates,
            [
                {
                    "hospitalSeq": 10,
                    "hospitalName": "무료병원",
                    "isPinkBarcode": "2026-06-01",
                    "monthlyRecordingCount": 0,
                    "deviceCount": 2,
                }
            ],
        )
        connection.close.assert_called_once()

    @patch("boxer_company.automation.device_round._create_db_connection")
    def test_load_candidates_can_target_non_free_or_all_hospitals(
        self,
        mock_create_db_connection,
    ) -> None:
        cursor = MagicMock()
        cursor.fetchall.return_value = []
        connection = MagicMock()
        connection.cursor.return_value.__enter__.return_value = cursor
        mock_create_db_connection.return_value = connection

        with (
            patch.object(rounder.s, "DB_HOST", "db.example"),
            patch.object(rounder.s, "DB_USERNAME", "user"),
            patch.object(rounder.s, "DB_PASSWORD", "password"),
            patch.object(rounder.s, "DB_DATABASE", "box"),
        ):
            rounder._load_daily_device_round_hospital_candidates(
                hospital_scope="non_free_barcode",
                hospital_order="recordings_month_asc",
            )
            rounder._load_daily_device_round_hospital_candidates(
                hospital_scope="all",
                hospital_order="hospital_seq_asc",
            )

        non_free_sql = cursor.execute.call_args_list[0].args[0]
        all_sql = cursor.execute.call_args_list[1].args[0]
        self.assertIn("h.isPinkBarcode IS NULL", non_free_sql)
        self.assertIn("ORDER BY monthlyRecordingCount ASC, d.hospitalSeq ASC", non_free_sql)
        self.assertNotIn("h.isPinkBarcode IS NULL", all_sql)
        self.assertNotIn("h.isPinkBarcode IS NOT NULL", all_sql)
        self.assertIn("ORDER BY d.hospitalSeq ASC", all_sql)


class DailyDeviceRoundExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        source = patch("boxer_company.automation.device_round._get_mda_device_detail", side_effect=lambda name: {
            "deviceName": name, "isConnected": True, "version": "3.2.0",
        })
        self.device_detail = source.start()
        self.addCleanup(source.stop)

    def test_agent_only_offline_and_exhausted_ssh_failure_do_not_attempt_installation(self) -> None:
        for connected in (False, True):
            with self.subTest(connected=connected), \
                    patch("boxer_company.devices.update._read_agent_runtime_state") as read_agent, \
                    patch("boxer_company.devices.update._read_box_runtime_state") as read_box, \
                    patch("boxer_company.devices.update._get_mda_latest_device_version") as latest_box, \
                    patch("boxer_company.automation.device_round._collect_runtime_checks") as storage, \
                    patch("boxer_company.automation.device_round._run_device_trashcan_cleanup") as cleanup, \
                    patch("boxer_company.automation.device_round._request_device_agent_update") as install:
                self.device_detail.side_effect = None
                self.device_detail.return_value = {"deviceName": "MB2-C00419", "isConnected": connected}
                read_agent.return_value = {"device": self.device_detail.return_value,
                                           "ssh": {"ready": False, "reason": "connect_failed"}}
                result = rounder._run_daily_device_round_for_device("MB2-C00419", auto_update_agent=True)
                self.assertEqual(read_agent.call_count, int(connected))
                if connected:
                    self.assertTrue(read_agent.call_args.kwargs["recover_stale_ssh"])
                    self.assertNotIn("resend_ssh_open", read_agent.call_args.kwargs)
                for unused in (read_box, latest_box, storage, cleanup, install):
                    unused.assert_not_called()
                self.assertEqual(result["overallLabel"], "점검 불가")
                self.assertFalse(result["initialPlan"]["agent"]["shouldUpdate"])
                self.assertFalse(result["finalPlan"]["agent"]["isLatest"])
                self.assertFalse(result["finalPlan"]["agent"]["isHealthy"])
                self.assertIsNone(result["agentAction"])
                # 연결이 막힌 장비에서도 에이전트 점검 불가 이유를 표시한다.
                line = rounder._build_daily_device_round_device_line(result)
                self.assertIn("*에이전트 업데이트*", line)
                self.assertIn("*점검 불가*", line)
                self.assertIn("SSH 연결 불가" if connected else "연결 끊김", line)
                self.assertNotIn("디스크 정리", line)
                self.assertNotIn("박스 업데이트", line)

    def test_agent_only_reuses_runtime_and_keeps_receipt_separate_from_repo_observations(self) -> None:
        initial = _build_update_payload(box_version="3.2.0", latest_box_version="3.2.10",
                                        agent_version="2.0.3", agent_latest=False)["agentRuntime"]
        initial["device"] = {"deviceName": "MB2-C00419", "isConnected": True}
        final = {**initial, "process": {**initial["process"], "version": "2.0.4"},
                 "repo": {**initial["repo"], "head": "a" * 40, "originMain": "b" * 40, "latest": False}}
        receipt = {"request": "c" * 32, "phase": "committed", "version": "2.0.4", "revision": "a" * 40}
        with patch("boxer_company.devices.update._read_agent_runtime_state", return_value=initial) as read_agent, \
                patch("boxer_company.devices.update._read_box_runtime_state") as read_box, \
                patch("boxer_company.devices.update._get_mda_latest_device_version") as latest_box, \
                patch("boxer_company.automation.device_round._collect_runtime_checks") as storage, \
                patch("boxer_company.automation.device_round._request_device_agent_update", return_value=("confirmed", {
                    "route": "device_agent_update", "dispatch": {"status": True},
                    "wait": {"ok": True, "status": "completed", "runtime": final, "installer": receipt},
                })) as install:
            result = rounder._run_daily_device_round_for_device("MB2-C00419", auto_update_agent=True)
        read_agent.assert_called_once()
        self.assertIs(install.call_args.kwargs["prechecked_runtime"], initial)
        self.assertNotIn("resend_ssh_open", install.call_args.kwargs)
        for unused in (read_box, latest_box, storage):
            unused.assert_not_called()
        self.assertEqual(result["finalUpdateStatusPayload"]["agentRuntime"], final)
        self.assertEqual(result["finalUpdateStatusPayload"]["agentUpdateReceipt"], receipt)
        self.assertFalse(result["finalPlan"]["agent"]["isLatest"])
        self.assertTrue(result["agentAction"]["ok"])
        self.assertEqual(result["componentLabels"]["storage"], "미점검")
        self.assertEqual(result["statusPayload"]["request"]["component"], "agent")
        self.assertEqual(result["finalPlan"]["box"]["reason"], "앱 업데이트 점검 생략")
        self.assertIn("*업데이트 완료* | 설치 확정 버전 `2.0.4`", rounder._build_daily_device_round_device_line(result))

    def test_agent_receipt_latest_does_not_report_an_install(self) -> None:
        # 완료 폴링은 이미 최신인 요청에도 completed를 반환한다.
        action = rounder._build_daily_device_round_action_result(
            result_text="설치기 확인",
            result_payload={
                "route": "device_agent_update",
                "wait": {
                    "ok": True,
                    "status": "completed",
                    "installer": {"phase": "already_latest", "version": "2.0.4", "revision": "a" * 40},
                },
            },
        )
        report_line = rounder._build_daily_device_round_device_line({
            "agentOnly": True,
            "finalPlan": {"agent": {"currentVersion": "2.0.3", "shouldUpdate": True}},
            "agentAction": action,
        })
        self.assertIn("*업데이트 불필요* | 설치기 확인 버전 `2.0.4`", report_line)

    @patch.dict("os.environ", {"BOXER_COMPANY_COUNTRY": "kr", "AWS_REGION": "ap-northeast-2", "BOXER_COMPANY_TIMEZONE": "Asia/Seoul"})
    def test_agent_retry_deferred_stays_an_update_candidate(self) -> None:
        action = rounder._build_daily_device_round_action_result(
            result_text="보류",
            result_payload={
                "route": "device_agent_update",
                "dispatch": {"status": False},
                "wait": {"ok": False, "status": "retry_deferred", "installer": {
                    "phase": "retry_deferred", "version": "2.0.5", "retryAt": "2026-12-10T02:03:04.000Z",
                }},
            },
        )
        plan = {"currentVersion": "2.0.3", "shouldUpdate": True}
        self.assertFalse(action["ok"])
        self.assertFalse(action["dispatchStatus"])
        self.assertEqual(action["confirmedVersion"], "")
        self.assertEqual(rounder._daily_device_round_agent_outcome(plan, action), "pending")
        device_result = {
            "agentOnly": True, "finalPlan": {"agent": plan}, "agentAction": action,
        }
        report_line = rounder._build_daily_device_round_device_line(device_result)
        self.assertIn("*업데이트 보류* | 재시도 가능 시각 `2026-12-10 11:03:04 KST`", report_line)
        self.assertEqual(
            rounder._build_daily_device_round_summary_lines({"deviceResults": [device_result]}),
            ["• 에이전트 업데이트 보류 `1대`"],
        )

    def test_receipt_does_not_relabel_old_process_or_unknown_final_repo(self) -> None:
        old = {"device": {"deviceName": "MB2-C00419", "isConnected": True},
               "ssh": {"ready": True}, "process": {"pid": 123, "status": "online", "version": "1.2.0"}}
        receipt = {"phase": "already_latest", "version": "2.0.4", "revision": "a" * 40}
        result = rounder._reuse_daily_agent_update_status({"agentRuntime": old}, {
            "precheck": old, "wait": {"ok": True, "installer": receipt},
        })
        self.assertEqual(result["agentRuntime"], old)
        self.assertNotIn("repo", result["agentRuntime"])
        self.assertEqual(result["agentUpdateReceipt"], receipt)

    def test_undispatched_request_is_not_an_installation_failure(self) -> None:
        runtime = {"device": {"deviceName": "MB2-C00419", "isConnected": True},
                   "ssh": {"ready": True}, "process": {"status": "online", "version": "1.2.0"}}
        with patch("boxer_company.devices.update._read_agent_runtime_state", return_value=runtime), \
                patch("boxer_company.automation.device_round._request_device_agent_update", return_value=("not requested", {
                    "route": "device_agent_update", "precheck": runtime, "dispatch": None, "wait": None,
                })):
            result = rounder._run_daily_device_round_for_device("MB2-C00419", auto_update_agent=True)
        self.assertIsNone(result["agentAction"])

    def test_agent_only_prefers_fresh_disconnect_during_tunnel_recovery(self) -> None:
        fresh = _build_update_payload(box_version="3.2.0", latest_box_version="3.2.10",
                                      agent_version="2.0.4", agent_latest=True)["agentRuntime"]
        fresh["device"] = {"deviceName": "MB2-C00419", "isConnected": False}
        with patch("boxer_company.devices.update._read_agent_runtime_state", return_value=fresh) as read_agent, \
                patch("boxer_company.automation.device_round._request_device_agent_update") as install:
            result = rounder._run_daily_device_round_for_device("MB2-C00419", auto_update_agent=True)
            for invalid in ({"deviceName": "MB2-C00420", "isConnected": False},
                            {"deviceName": "MB2-C00419", "isConnected": "false"}):
                read_agent.return_value = {**fresh, "device": invalid}
                with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                    rounder._run_daily_device_round_for_device("MB2-C00419", auto_update_agent=True)
        install.assert_not_called()
        self.assertFalse(result["finalUpdateStatusPayload"]["device"]["isConnected"])
        for key in ("connected", "isHealthy", "isLatest", "shouldUpdate"):
            self.assertFalse(result["finalPlan"]["agent"][key])
        self.assertEqual(result["overallLabel"], "확인 필요")
        self.assertIsNone(result["agentAction"])
        reused = rounder._reuse_daily_agent_update_status({
            "device": {"deviceName": "MB2-C00419", "isConnected": True},
        }, {"device": {"deviceName": "MB2-C00419", "isConnected": True}, "wait": {"runtime": fresh}})
        self.assertFalse(reused["device"]["isConnected"])

    def test_storage_component_probe_uses_only_cleanup_commands(self) -> None:
        # 야간 순회 유지보수는 하드웨어 이상 감지 명령 없이 용량 판단 명령만 실행해야 해.
        self.assertEqual(
            status_probe._PROBE_COMPONENT_COMMAND_KEYS["storage"],
            (
                "disk_usage_root",
                "trashcan_dir_usage",
                "trashcan_file_count",
                "trashcan_expired_file_count",
            ),
        )

    @patch("boxer_company.automation.device_round._build_trashcan_storage_summary_from_checks")
    @patch("boxer_company.automation.device_round._collect_runtime_checks")
    def test_builds_maintenance_status_with_storage_only_probe(
        self,
        mock_collect_runtime_checks,
        mock_build_trashcan_storage_summary_from_checks,
    ) -> None:
        mock_collect_runtime_checks.return_value = (
            {"ssh": {"ready": True, "reason": "ready"}},
            {},
            {"disk_usage_root": {"ok": True, "output": "df output"}},
        )
        mock_build_trashcan_storage_summary_from_checks.return_value = {
            "status": "pass",
            "label": "정상",
            "trashcanOverviewDetail": "TrashCan 정상",
        }

        text, payload = rounder._build_daily_device_round_maintenance_status("MB2-C00419")
        priority = rounder._build_daily_device_round_priority(payload)

        mock_collect_runtime_checks.assert_called_once_with("MB2-C00419", "storage")
        self.assertIn("야간 순회 유지보수 점검", text)
        self.assertEqual(payload["route"], "daily_device_round_maintenance_probe")
        self.assertEqual(payload["request"]["purpose"], "nightly_update_and_cleanup")
        self.assertEqual(payload["overview"]["storage"]["label"], "정상")
        self.assertEqual(
            payload["overview"]["led"]["summary"],
            "장비 자체 이벤트와 LED 전용 감시가 이상 알림을 담당해",
        )
        self.assertEqual(priority["reason"], "업데이트/용량 정리 대상 없음")

    @patch("boxer_company.automation.device_round._build_trashcan_storage_summary_from_checks")
    @patch("boxer_company.automation.device_round._collect_runtime_checks")
    def test_maintenance_status_does_not_label_cleanup_target_as_abnormal(
        self,
        mock_collect_runtime_checks,
        mock_build_trashcan_storage_summary_from_checks,
    ) -> None:
        mock_collect_runtime_checks.return_value = (
            {"ssh": {"ready": True, "reason": "ready"}},
            {},
            {"trashcan_dir_usage": {"ok": True, "output": "du output"}},
        )
        mock_build_trashcan_storage_summary_from_checks.return_value = {
            "status": "fail",
            "label": "이상",
            "trashcanStatus": "fail",
            "trashcanLabel": "이상",
            "summary": "TrashCan 용량이 자동 정리 기준 `60%`를 넘겼어",
        }

        _, payload = rounder._build_daily_device_round_maintenance_status("MB2-C00419")

        self.assertEqual(payload["overview"]["storage"]["status"], "warning")
        self.assertEqual(payload["overview"]["storage"]["label"], "확인 필요")
        self.assertEqual(payload["overview"]["storage"]["trashcanStatus"], "warning")
        self.assertEqual(payload["overview"]["storage"]["trashcanLabel"], "확인 필요")
        self.assertEqual(rounder._daily_device_round_status_label(payload), "확인 필요")

    def test_defers_priority_when_network_is_unavailable(self) -> None:
        priority = rounder._build_daily_device_round_priority(
            _build_status_payload(ssh_ready=False)
        )

        self.assertFalse(priority["eligible"])
        self.assertEqual(priority["label"], "판단 보류")
        self.assertEqual(priority["reason"], "네트워크 연결 불가로 이상 징후 판단 보류")

    def test_marks_pm2_failure_as_high_priority_when_network_is_available(self) -> None:
        status_payload = _build_status_payload(overall="정상")
        status_payload["overview"]["pm2"] = {"status": "fail", "label": "이상"}

        priority = rounder._build_daily_device_round_priority(status_payload)

        self.assertTrue(priority["eligible"])
        self.assertEqual(priority["label"], "높음")
        self.assertEqual(priority["reason"], "pm2 이상")

    def test_marks_storage_warning_as_medium_priority_when_network_is_available(self) -> None:
        status_payload = _build_status_payload(overall="정상")
        status_payload["overview"]["storage"] = {"status": "warning", "label": "확인 필요"}

        priority = rounder._build_daily_device_round_priority(status_payload)

        self.assertTrue(priority["eligible"])
        self.assertEqual(priority["label"], "중간")
        self.assertEqual(priority["reason"], "용량 확인 필요")

    def test_builds_issue_line_with_component_summary_before_generic_reason(self) -> None:
        device_line = rounder._build_daily_device_round_device_line(
            {
                "deviceName": "MB2-D00268",
                "roomName": "4층 3진료실",
                "overallLabel": "확인 필요",
                "priorityReason": "용량 확인 필요",
                "componentLabels": {
                    "audio": "정상",
                    "pm2": "정상",
                    "storage": "확인 필요",
                    "captureboard": "정상",
                    "led": "정상",
                },
                "statusPayload": {
                    "route": "daily_device_round_maintenance_probe",
                    "ssh": {"ready": True, "reason": "ready"},
                    "overview": {
                        "storage": {
                            "status": "warning",
                            "label": "확인 필요",
                            "summary": "TrashCan 용량이 빠르게 커지고 있어",
                            "directorySharePercent": 43.8,
                            "directorySizeBytes": 95.6 * 1024**3,
                            "expiredFileCount": 4520,
                            "cleanupAgeDays": 30,
                            "overviewDetail": "경로 `AppData/TrashCan` / 폴더 `95.6 GB` (43.8%) / 파일 `5728개` / 30일 초과 `4520개`",
                        }
                    },
                },
                "trashcanCleanup": {
                    "status": "disabled",
                    "label": "꺼짐",
                    "detail": "기준 `60%` 미만 | 현재 `43.8%`",
                    "required": False,
                    "executed": False,
                },
                "finalPlan": {
                    "agent": {
                        "reason": "에이전트 정상",
                        "currentVersion": "2.0.0",
                        "isLatest": True,
                        "shouldUpdate": False,
                    },
                    "box": {
                        "reason": "박스 최신",
                        "currentVersion": "2.11.300",
                        "latestVersion": "2.11.300",
                        "alreadyLatest": True,
                        "shouldUpdate": False,
                    },
                },
                "agentAction": None,
                "boxAction": None,
            }
        )

        self.assertIn(
            "  *확인*  TrashCan 용량이 빠르게 커지고 있어 | 현재 `43.8%` / 폴더 `95.6 GB` / `30일` 초과 `4,520개`",
            device_line,
        )
        self.assertNotIn("  *확인*  용량 확인 필요", device_line)

    def test_build_update_plan_falls_back_to_agent_runtime_gate(self) -> None:
        plan = rounder._build_daily_device_round_update_plan(
            {
                "device": {
                    "deviceName": "MB2-C00419",
                    "version": "2.11.299",
                    "isConnected": True,
                },
                "latestVersion": "2.11.300",
                "boxRuntime": {
                    "process": {
                        "name": "mommybox-v2",
                        "status": "online",
                        "version": "2.11.299",
                    }
                },
                "agentRuntime": {
                    "process": {
                        "name": "mommybox-agent",
                        "status": "online",
                        "version": "2.0.0",
                    },
                    "repo": {
                        "available": True,
                        "latest": True,
                        "packageVersion": "2.0.0",
                    },
                },
            }
        )

        self.assertTrue(plan["agent"]["isLatest"])
        self.assertFalse(plan["agent"]["shouldUpdate"])
        self.assertEqual(plan["agent"]["reason"], "에이전트 정상")
        self.assertTrue(plan["box"]["gateOk"])
        self.assertTrue(plan["box"]["shouldUpdate"])
        self.assertEqual(plan["box"]["reason"], "박스 2.11.299 -> 2.11.300")

    def test_build_update_plan_updates_online_v2_runtime_when_repo_is_outdated(self) -> None:
        plan = rounder._build_daily_device_round_update_plan(
            {
                "device": {
                    "deviceName": "MB2-C00419",
                    "version": "2.11.299",
                    "isConnected": True,
                },
                "latestVersion": "2.11.300",
                "boxRuntime": {
                    "process": {
                        "name": "mommybox-v2",
                        "status": "online",
                        "version": "2.11.299",
                    }
                },
                "agentRuntime": {
                    "process": {
                        "name": "mommybox-agent",
                        "status": "online",
                        "version": "2.0.0",
                    },
                    "repo": {
                        "available": True,
                        "latest": False,
                        "packageVersion": "2.0.0",
                        "originPackageVersion": "2.0.1",
                    },
                },
                "agentGate": {
                    "ok": True,
                    "version": "2.0.0",
                    "source": "pm2",
                    "reason": "에이전트 2.0.0 확인돼서 박스 업데이트 진행 가능해",
                    "minimumVersion": "2.0.0",
                },
            }
        )

        self.assertTrue(plan["agent"]["isHealthy"])
        self.assertFalse(plan["agent"]["isLatest"])
        self.assertTrue(plan["agent"]["shouldUpdate"])
        self.assertEqual(plan["agent"]["reason"], "에이전트 2.0.0 -> 2.0.1")

    def test_build_update_plan_updates_online_v2_runtime_when_repo_is_missing(self) -> None:
        plan = rounder._build_daily_device_round_update_plan(
            {
                "device": {
                    "deviceName": "MB2-C00419",
                    "version": "2.11.299",
                    "isConnected": True,
                },
                "latestVersion": "2.11.300",
                "boxRuntime": {
                    "process": {
                        "name": "mommybox-v2",
                        "status": "online",
                        "version": "2.11.299",
                    }
                },
                "agentRuntime": {
                    "process": {
                        "name": "mommybox-agent",
                        "status": "online",
                        "version": "2.0.0",
                    },
                    "repo": {
                        "available": False,
                        "reason": "repo_missing",
                        "packageVersion": "",
                        "latest": False,
                    },
                },
                "agentGate": {
                    "ok": True,
                    "version": "2.0.0",
                    "source": "pm2",
                    "reason": "에이전트 2.0.0 확인돼서 박스 업데이트 진행 가능해",
                    "minimumVersion": "2.0.0",
                },
            }
        )

        self.assertTrue(plan["agent"]["isHealthy"])
        self.assertFalse(plan["agent"]["isLatest"])
        self.assertTrue(plan["agent"]["shouldUpdate"])
        self.assertEqual(plan["agent"]["reason"], "에이전트 repo 없음")
        self.assertEqual(
            rounder._describe_daily_device_round_action(
                None,
                route_kind="agent",
                plan=plan["agent"],
            ),
            "에이전트 업데이트 후보",
        )

    def test_build_update_plan_updates_agent_when_repo_missing_but_pm2_version_is_too_old(self) -> None:
        plan = rounder._build_daily_device_round_update_plan(
            {
                "device": {
                    "deviceName": "MB2-C00819",
                    "version": "",
                    "isConnected": True,
                },
                "latestVersion": "2.11.300",
                "boxRuntime": {
                    "process": {
                        "name": "mommybox-v2",
                        "status": "online",
                        "version": "2.9.276",
                    }
                },
                "agentRuntime": {
                    "process": {
                        "name": "mommybox-v2-agent",
                        "status": "online",
                        "version": "1.5.0",
                    },
                    "repo": {
                        "available": False,
                        "reason": "repo_missing",
                        "packageVersion": "",
                        "latest": False,
                    },
                },
                "agentGate": {
                    "ok": False,
                    "version": "1.5.0",
                    "source": "pm2",
                    "reason": "에이전트 1.5.0라서 박스 업데이트를 막았어. 먼저 에이전트 2.0 이상으로 올려줘",
                    "minimumVersion": "2.0.0",
                },
            }
        )

        self.assertTrue(plan["agent"]["shouldUpdate"])
        self.assertEqual(plan["agent"]["reason"], "에이전트 1.5.0 업데이트 필요")
        self.assertFalse(plan["box"]["shouldUpdate"])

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

    @patch("boxer_company.automation.device_round._request_device_power_off")
    @patch("boxer_company.automation.device_round._query_device_update_status")
    @patch("boxer_company.automation.device_round._build_daily_device_round_maintenance_status")
    def test_runs_power_off_after_checks_when_enabled(
        self,
        mock_build_daily_device_round_maintenance_status,
        mock_query_device_update_status,
        mock_request_device_power_off,
    ) -> None:
        mock_build_daily_device_round_maintenance_status.return_value = (
            "status text",
            _build_maintenance_status_payload(overall="정상"),
        )
        mock_query_device_update_status.return_value = (
            "update status",
            _build_update_payload(
                box_version="2.11.300",
                latest_box_version="2.11.300",
                agent_version="2.0.0",
                agent_latest=True,
            ),
        )
        mock_request_device_power_off.return_value = (
            "power off result",
            {
                "route": "device_power_off",
                "dispatch": {"status": True},
                "wait": {"ok": True, "status": "completed"},
            },
        )

        result = rounder._run_daily_device_round_for_device(
            "MB2-C00419",
            auto_power_off=True,
        )

        mock_request_device_power_off.assert_called_once_with(
            "MB2-C00419 장비 종료",
            device_name="MB2-C00419",
        )
        self.assertTrue(result["powerAction"]["ok"])
        self.assertEqual(result["powerActionText"], "장비 종료 완료")

    @patch("boxer_company.automation.device_round._request_device_agent_update")
    @patch("boxer_company.automation.device_round._query_device_update_status")
    @patch("boxer_company.automation.device_round._build_daily_device_round_maintenance_status")
    def test_runs_agent_update_when_repo_missing_but_pm2_version_is_too_old(
        self,
        mock_build_daily_device_round_maintenance_status,
        mock_query_device_update_status,
        mock_request_device_agent_update,
    ) -> None:
        mock_build_daily_device_round_maintenance_status.return_value = (
            "status text",
            _build_maintenance_status_payload(overall="정상"),
        )
        mock_query_device_update_status.side_effect = [
            (
                "initial update status",
                {
                    "device": {
                        "deviceName": "MB2-C00819",
                        "version": "",
                        "hospitalName": "통일산부인과의원(서초)",
                        "roomName": "2진료실",
                        "isConnected": True,
                    },
                    "latestVersion": "2.11.300",
                    "boxRuntime": {
                        "process": {
                            "name": "mommybox-v2",
                            "status": "online",
                            "version": "2.9.276",
                        }
                    },
                    "agentRuntime": {
                        "process": {
                            "name": "mommybox-v2-agent",
                            "status": "online",
                            "version": "1.5.0",
                        },
                        "repo": {
                            "available": False,
                            "reason": "repo_missing",
                            "packageVersion": "",
                            "latest": False,
                        },
                    },
                    "agentGate": {
                        "ok": False,
                        "version": "1.5.0",
                        "source": "pm2",
                        "reason": "에이전트 1.5.0라서 박스 업데이트를 막았어. 먼저 에이전트 2.0 이상으로 올려줘",
                        "minimumVersion": "2.0.0",
                    },
                },
            ),
            (
                "final update status",
                {
                    "device": {
                        "deviceName": "MB2-C00819",
                        "version": "",
                        "hospitalName": "통일산부인과의원(서초)",
                        "roomName": "2진료실",
                        "isConnected": True,
                    },
                    "latestVersion": "2.11.300",
                    "boxRuntime": {
                        "process": {
                            "name": "mommybox-v2",
                            "status": "online",
                            "version": "2.9.276",
                        }
                    },
                    "agentRuntime": {
                        "process": {
                            "name": "mommybox-v2-agent",
                            "status": "online",
                            "version": "2.0.0",
                        },
                        "repo": {
                            "available": False,
                            "reason": "repo_missing",
                            "packageVersion": "",
                            "latest": False,
                        },
                    },
                    "agentGate": {
                        "ok": True,
                        "version": "2.0.0",
                        "source": "pm2",
                        "reason": "에이전트 2.0.0 확인돼서 박스 업데이트 진행 가능해",
                        "minimumVersion": "2.0.0",
                    },
                },
            ),
        ]
        mock_request_device_agent_update.return_value = (
            "agent update result",
            {
                "route": "device_agent_update",
                "payload": {
                    "precheck": {
                        "process": {
                            "version": "1.5.0",
                        }
                    },
                },
                "dispatch": {"status": True},
                "wait": {"ok": True, "status": "completed"},
            },
        )

        result = rounder._run_daily_device_round_for_device(
            "MB2-C00819",
            auto_update_agent=True,
            auto_update_box=False,
        )

        mock_request_device_agent_update.assert_called_once()
        self.assertEqual(mock_request_device_agent_update.call_args.args, ("MB2-C00819 에이전트 업데이트",))
        self.assertNotIn("resend_ssh_open", mock_request_device_agent_update.call_args.kwargs)
        self.assertEqual(mock_request_device_agent_update.call_args.kwargs["prechecked_runtime"]["process"]["version"], "1.5.0")
        self.assertTrue(result["initialPlan"]["agent"]["shouldUpdate"])
        self.assertEqual(result["initialPlan"]["agent"]["reason"], "에이전트 1.5.0 업데이트 필요")
        self.assertTrue(result["agentAction"]["ok"])


class DailyDeviceRoundSummaryTests(unittest.TestCase):
    @patch("boxer_company.automation.device_round._run_daily_device_round_for_device")
    @patch("boxer_company.automation.device_round._load_daily_device_round_devices")
    @patch("boxer_company.automation.device_round._load_daily_device_round_hospital_candidates")
    def test_builds_summary_and_next_hospital(
        self,
        mock_load_hospitals,
        mock_load_devices,
        mock_run_for_device,
    ) -> None:
        mock_load_hospitals.return_value = [
            {"hospitalSeq": 10, "hospitalName": "A병원", "deviceCount": 1},
            {"hospitalSeq": 20, "hospitalName": "B병원", "deviceCount": 2},
        ]
        mock_load_devices.return_value = [
            {
                "deviceName": "MB2-C00001",
                "hospitalName": "B병원",
                "roomName": "1진료실",
            },
            {
                "deviceName": "MB2-C00002",
                "hospitalName": "B병원",
                "roomName": "2진료실",
            },
        ]
        mock_run_for_device.side_effect = [
            {
                "deviceName": "MB2-C00001",
                "hospitalName": "B병원",
                "roomName": "1진료실",
                "overallLabel": "정상",
                "priorityEligible": True,
                "priorityScore": 0,
                "priorityLabel": "정상",
                "priorityReason": "원격 점검상 이상 징후 없음",
                "componentLabels": {
                    "audio": "정상",
                    "pm2": "정상",
                    "storage": "정상",
                    "captureboard": "정상",
                    "led": "정상",
                },
                "storageDetails": {
                    "diskLabel": "정상",
                    "diskDetail": "경로 `/` / 사용량 `12%` / 여유 `190.0 GB` / 전체 `218.0 GB` / 파일시스템 `/dev/sda2`",
                    "trashcanLabel": "정상",
                    "trashcanDetail": "경로 `AppData/TrashCan` / 폴더 `2.0 GB` (`0.9%`) / 파일 `20개` / 30일 초과 `0개`",
                },
                "trashcanCleanup": {
                    "status": "disabled",
                    "label": "꺼짐",
                    "detail": "기준 `60%` 미만 | 현재 `10%`",
                    "required": False,
                    "executed": False,
                },
                "initialPlan": {
                    "agent": {"shouldUpdate": False, "isLatest": True, "reason": "에이전트 정상"},
                    "box": {"shouldUpdate": False, "alreadyLatest": True, "reason": "박스 최신"},
                },
                "finalPlan": {
                    "agent": {"shouldUpdate": False, "isLatest": True, "reason": "에이전트 정상"},
                    "box": {"shouldUpdate": False, "alreadyLatest": True, "reason": "박스 최신"},
                },
                "agentAction": None,
                "boxAction": None,
                "agentActionText": "에이전트 정상",
                "boxActionText": "박스 최신",
            },
            {
                "deviceName": "MB2-C00002",
                "hospitalName": "B병원",
                "roomName": "2진료실",
                "overallLabel": "확인 필요",
                "priorityEligible": True,
                "priorityScore": 1,
                "priorityLabel": "낮음",
                "priorityReason": "오디오 확인 필요",
                "componentLabels": {
                    "audio": "확인 필요",
                    "pm2": "정상",
                    "storage": "정상",
                    "captureboard": "정상",
                    "led": "정상",
                },
                "storageDetails": {
                    "diskLabel": "정상",
                    "diskDetail": "경로 `/` / 사용량 `18%` / 여유 `178.0 GB` / 전체 `218.0 GB` / 파일시스템 `/dev/sda2`",
                    "trashcanLabel": "정상",
                    "trashcanDetail": "경로 `AppData/TrashCan` / 폴더 `9.0 GB` (`4.1%`) / 파일 `120개` / 30일 초과 `4개`",
                },
                "trashcanCleanup": {
                    "status": "completed",
                    "label": "성공",
                    "detail": "`30일` 초과 `4개` 삭제 / `9.0 GB` -> `6.0 GB` / 현재 `55%` / 남은 `30일` 초과 `0개`",
                    "required": True,
                    "executed": True,
                },
                "initialPlan": {
                    "agent": {"shouldUpdate": True, "isLatest": False, "reason": "에이전트 1.9.0 업데이트 필요"},
                    "box": {"shouldUpdate": False, "alreadyLatest": False, "reason": "선행조건 미충족"},
                },
                "finalPlan": {
                    "agent": {"shouldUpdate": False, "isLatest": True, "reason": "에이전트 정상"},
                    "box": {"shouldUpdate": True, "alreadyLatest": False, "reason": "박스 3.2.0 -> 3.2.10"},
                },
                "agentAction": {"ok": True, "status": "completed"},
                "boxAction": None,
                "agentActionText": "에이전트 업데이트 완료",
                "boxActionText": "박스 업데이트 후보",
            },
        ]

        summary = rounder._build_daily_device_round_summary(
            now=datetime(2026, 4, 8, 9, 30, tzinfo=ZoneInfo("Asia/Seoul")),
            state={"lastHospitalSeq": 10},
            auto_update_agent=True,
            auto_update_box_free=False,
            auto_update_box_paid=False,
        )

        self.assertEqual(summary["hospitalSeq"], 20)
        self.assertEqual(summary["hospitalName"], "B병원")
        self.assertEqual(summary["deviceCount"], 2)
        self.assertEqual(summary["statusCounts"]["정상"], 1)
        self.assertEqual(summary["statusCounts"]["확인 필요"], 1)
        self.assertEqual(summary["updateCounts"]["agentCandidates"], 1)
        self.assertEqual(summary["updateCounts"]["agentUpdated"], 1)
        self.assertEqual(summary["updateCounts"]["boxCandidates"], 1)
        self.assertEqual(summary["cleanupCounts"]["candidates"], 1)
        self.assertEqual(summary["cleanupCounts"]["executed"], 1)
        self.assertEqual(summary["nextHospitalSeq"], 10)
        self.assertEqual(summary["hospitalScope"], "free_barcode")
        self.assertEqual(summary["hospitalCandidateScope"], "free_barcode_hospitals")
        self.assertEqual(summary["hospitalOrder"], "recordings_month_asc")
        mock_load_hospitals.assert_called_once_with(
            hospital_scope="free_barcode",
            hospital_order="recordings_month_asc",
            now=datetime(2026, 4, 8, 9, 30, tzinfo=ZoneInfo("Asia/Seoul")),
        )

    @patch("boxer_company.automation.device_round._run_daily_device_round_for_device")
    @patch("boxer_company.automation.device_round._load_daily_device_round_devices")
    @patch("boxer_company.automation.device_round._load_daily_device_round_hospital_candidates")
    def test_emits_progress_callback_before_processing_devices(
        self,
        mock_load_candidates,
        mock_load_devices,
        mock_run_daily_device_round_for_device,
    ) -> None:
        mock_load_candidates.return_value = [
            {"hospitalSeq": 20, "hospitalName": "B병원", "deviceCount": 2},
        ]
        mock_load_devices.return_value = [
            {"deviceName": "MB2-C00001", "hospitalSeq": 20, "hospitalName": "B병원", "roomName": "1진료실"},
            {"deviceName": "MB2-C00002", "hospitalSeq": 20, "hospitalName": "B병원", "roomName": "2진료실"},
        ]
        mock_run_daily_device_round_for_device.side_effect = [
            {
                "overallLabel": "정상",
                "initialPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
                "finalPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
                "trashcanCleanup": {"required": False, "executed": False, "status": "disabled"},
                "agentAction": None,
                "boxAction": None,
            },
            {
                "overallLabel": "점검 불가",
                "initialPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
                "finalPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
                "trashcanCleanup": {"required": False, "executed": False, "status": "disabled"},
                "agentAction": None,
                "boxAction": None,
            },
        ]
        events: list[tuple[str, dict]] = []

        summary = rounder._build_daily_device_round_summary(
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
            state={"lastHospitalSeq": 10},
            auto_update_agent=True,
            auto_update_box_free=False,
            auto_update_box_paid=False,
            progress_callback=lambda event, payload: events.append((event, payload)),
        )

        self.assertEqual(events[0][0], "hospital_started")
        self.assertEqual(events[0][1]["hospitalSeq"], 20)
        self.assertEqual(events[0][1]["deviceCount"], 2)
        self.assertEqual(events[1][0], "device_started")
        self.assertEqual(events[1][1]["deviceIndex"], 1)
        self.assertEqual(events[2][0], "device_started")
        self.assertEqual(events[2][1]["deviceIndex"], 2)
        self.assertEqual(summary["hospitalSeq"], 20)
        self.assertEqual(summary["hospitalScope"], "free_barcode")
        self.assertEqual(summary["hospitalCandidateScope"], "free_barcode_hospitals")
        self.assertEqual(summary["hospitalOrder"], "recordings_month_asc")
        mock_load_candidates.assert_called_once_with(
            hospital_scope="free_barcode",
            hospital_order="recordings_month_asc",
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )

    @patch("boxer_company.automation.device_round._run_daily_device_round_for_device")
    @patch("boxer_company.automation.device_round._load_daily_device_round_devices")
    @patch("boxer_company.automation.device_round._load_daily_device_round_hospital_candidates")
    def test_builds_summary_limits_candidates_to_free_barcode_hospitals_by_default(
        self,
        mock_load_candidates,
        mock_load_devices,
        mock_run_daily_device_round_for_device,
    ) -> None:
        mock_load_candidates.return_value = [
            {
                "hospitalSeq": 20,
                "hospitalName": "무료병원",
                "isPinkBarcode": "2026-06-01",
                "deviceCount": 1,
            },
        ]
        mock_load_devices.return_value = [
            {"deviceName": "MB2-C00001", "hospitalSeq": 20, "hospitalName": "무료병원", "roomName": "1진료실"},
        ]
        mock_run_daily_device_round_for_device.return_value = {
            "overallLabel": "정상",
            "initialPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": True}},
            "finalPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
            "trashcanCleanup": {"required": False, "executed": False, "status": "disabled"},
            "agentAction": None,
            "boxAction": {"ok": True, "status": "completed"},
        }

        summary = rounder._build_daily_device_round_summary(
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
            state={},
            auto_update_agent=True,
            auto_update_box_free=True,
            auto_update_box_paid=False,
        )

        self.assertEqual(summary["hospitalSeq"], 20)
        self.assertEqual(summary["hospitalScope"], "free_barcode")
        self.assertEqual(summary["hospitalCandidateScope"], "free_barcode_hospitals")
        self.assertEqual(summary["hospitalOrder"], "recordings_month_asc")
        self.assertEqual(summary["updateCounts"]["boxCandidates"], 1)
        self.assertEqual(summary["updateCounts"]["boxUpdated"], 1)
        self.assertTrue(summary["hospitalFreeBarcode"])
        self.assertTrue(summary["autoUpdateBox"])
        self.assertTrue(summary["autoUpdateBoxFree"])
        self.assertFalse(summary["autoUpdateBoxPaid"])
        mock_load_candidates.assert_called_once_with(
            hospital_scope="free_barcode",
            hospital_order="recordings_month_asc",
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )
        mock_run_daily_device_round_for_device.assert_called_once_with(
            "MB2-C00001",
            auto_update_agent=True,
            auto_update_box=True,
            auto_cleanup_trashcan=False,
            auto_power_off=False,
        )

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
    def test_paid_hospital_runs_box_update_when_paid_flag_enabled(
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
            "initialPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": True}},
            "finalPlan": {"agent": {"shouldUpdate": False}, "box": {"shouldUpdate": False}},
            "trashcanCleanup": {"required": False, "executed": False, "status": "disabled"},
            "agentAction": None,
            "boxAction": {"ok": True, "status": "completed"},
        }

        summary = rounder._build_daily_device_round_summary(
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
            state={},
            auto_update_agent=True,
            auto_update_box_free=False,
            auto_update_box_paid=True,
        )

        self.assertFalse(summary["hospitalFreeBarcode"])
        self.assertTrue(summary["autoUpdateBox"])
        self.assertEqual(summary["updateCounts"]["boxUpdated"], 1)
        mock_run_daily_device_round_for_device.assert_called_once_with(
            "MB2-C00010",
            auto_update_agent=True,
            auto_update_box=True,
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

    def test_formats_report_with_hospital_label_and_multiline_device_lines(self) -> None:
        report_text = rounder._format_daily_device_round_report(
            {
                "hospitalSeq": 604,
                "hospitalName": "루이스산부인과의원(동작)",
                "deviceCount": 1,
                "scheduledDeviceCount": 1,
                "autoUpdateAgent": False,
                "autoUpdateBox": False,
                "autoCleanupTrashCan": False,
                "statusCounts": {"정상": 1, "확인 필요": 0, "이상": 0, "점검 불가": 0},
                "updateCounts": {
                    "agentCandidates": 0,
                    "agentUpdated": 0,
                    "agentUpdateFailed": 0,
                    "boxCandidates": 1,
                    "boxUpdated": 0,
                    "boxUpdateFailed": 0,
                },
                "cleanupCounts": {
                    "candidates": 0,
                    "executed": 0,
                    "failed": 0,
                },
                "deviceResults": [
                    {
                        "deviceName": "MB2-C01431",
                        "roomName": "1진료실",
                        "overallLabel": "정상",
                        "priorityEligible": True,
                        "priorityScore": 0,
                        "priorityLabel": "정상",
                        "priorityReason": "원격 점검상 이상 징후 없음",
                        "componentLabels": {
                            "audio": "정상",
                            "pm2": "정상",
                            "storage": "정상",
                            "captureboard": "정상",
                            "led": "정상",
                        },
                        "storageDetails": {
                            "diskLabel": "정상",
                            "diskDetail": "경로 `/` / 사용량 `12%` / 여유 `190.0 GB` / 전체 `218.0 GB` / 파일시스템 `/dev/sda2`",
                            "trashcanLabel": "정상",
                            "trashcanDetail": "경로 `AppData/TrashCan` / 폴더 `2.0 GB` (`0.9%`) / 파일 `20개` / 30일 초과 `0개`",
                        },
                        "statusPayload": {
                            "overview": {
                                "storage": {
                                    "filesystemUsedPercent": 12,
                                    "filesystemAvailableBytes": 190 * 1024**3,
                                    "filesystemSizeBytes": 218 * 1024**3,
                                    "directorySizeBytes": 2 * 1024**3,
                                    "directorySharePercent": 0.9,
                                    "fileCount": 20,
                                    "expiredFileCount": 0,
                                    "cleanupAgeDays": 30,
                                }
                            }
                        },
                        "trashcanCleanup": {
                            "label": "꺼짐",
                            "detail": "기준 `60%` 미만 | 현재 `12%`",
                        },
                        "finalPlan": {
                            "agent": {
                                "reason": "에이전트 정상",
                                "currentVersion": "2.0.0",
                                "isLatest": True,
                            },
                            "box": {
                                "reason": "박스 2.11.299 -> 2.11.300",
                                "currentVersion": "2.11.299",
                                "latestVersion": "2.11.300",
                                "alreadyLatest": False,
                                "shouldUpdate": True,
                            },
                        },
                        "agentAction": None,
                        "boxAction": None,
                    }
                ],
            },
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )

        self.assertIn("마미박스 일일 순회 업데이트 | #604 루이스산부인과의원(동작)", report_text)
        self.assertIn("*#604 루이스산부인과의원(동작)*", report_text)
        self.assertNotIn("• 자동 동작:", report_text)
        self.assertIn("• 🟢 확인/작업 장비 없음", report_text)
        self.assertIn("• 박스 업데이트 대상 `1`", report_text)
        self.assertNotIn("업데이트 성공", report_text)
        self.assertNotIn("디스크 정리 실행", report_text)
        self.assertIn("*확인/작업 장비*", report_text)
        self.assertIn("• *1진료실*  |  *MB2-C01431*  |  🟢 *정상*", report_text)
        self.assertNotIn("*이슈*", report_text)
        self.assertNotIn("*점검*", report_text)
        self.assertNotIn("*디스크 용량*", report_text)
        self.assertNotIn("*TrashCan 용량*", report_text)
        self.assertNotIn("*디스크 정리*", report_text)
        self.assertNotIn("*에이전트 업데이트*", report_text)
        self.assertIn("  *박스 업데이트*  🟠 *업데이트 필요* | 박스 2.11.299 -> 2.11.300", report_text)

    def test_formats_box_success_with_previous_and_final_version(self) -> None:
        report_text = rounder._format_daily_device_round_report(
            {
                "hospitalSeq": 604,
                "hospitalName": "루이스산부인과의원(동작)",
                "deviceCount": 1,
                "scheduledDeviceCount": 1,
                "autoUpdateAgent": True,
                "autoUpdateBox": True,
                "autoCleanupTrashCan": True,
                "statusCounts": {"정상": 1, "확인 필요": 0, "이상": 0, "점검 불가": 0},
                "updateCounts": {
                    "agentCandidates": 0,
                    "agentUpdated": 0,
                    "agentUpdateFailed": 0,
                    "boxCandidates": 1,
                    "boxUpdated": 1,
                    "boxUpdateFailed": 0,
                },
                "cleanupCounts": {
                    "candidates": 1,
                    "executed": 1,
                    "failed": 0,
                },
                "deviceResults": [
                    {
                        "deviceName": "MB2-C01431",
                        "roomName": "1진료실",
                        "overallLabel": "정상",
                        "priorityEligible": True,
                        "priorityScore": 0,
                        "priorityLabel": "정상",
                        "priorityReason": "원격 점검상 이상 징후 없음",
                        "componentLabels": {
                            "audio": "정상",
                            "pm2": "정상",
                            "storage": "정상",
                            "captureboard": "정상",
                            "led": "정상",
                        },
                        "storageDetails": {
                            "diskLabel": "정상",
                            "diskDetail": "경로 `/` / 사용량 `12%` / 여유 `190.0 GB` / 전체 `218.0 GB` / 파일시스템 `/dev/sda2`",
                            "trashcanLabel": "정상",
                            "trashcanDetail": "경로 `AppData/TrashCan` / 폴더 `9.0 GB` (`4.1%`) / 파일 `120개` / 30일 초과 `4개`",
                        },
                        "statusPayload": {
                            "overview": {
                                "storage": {
                                    "filesystemUsedPercent": 12,
                                    "filesystemAvailableBytes": 190 * 1024**3,
                                    "filesystemSizeBytes": 218 * 1024**3,
                                    "directorySizeBytes": 9 * 1024**3,
                                    "directorySharePercent": 4.1,
                                    "fileCount": 120,
                                    "expiredFileCount": 4,
                                    "cleanupAgeDays": 30,
                                }
                            }
                        },
                        "trashcanCleanup": {
                            "label": "성공",
                            "detail": "`30일` 초과 `4개` 삭제 / `9.0 GB` -> `6.0 GB` / 현재 `55%` / 남은 `30일` 초과 `0개`",
                        },
                        "finalPlan": {
                            "agent": {
                                "reason": "에이전트 정상",
                                "currentVersion": "2.0.0",
                                "isLatest": True,
                            },
                            "box": {
                                "reason": "박스 최신",
                                "currentVersion": "2.11.300",
                                "latestVersion": "2.11.300",
                                "alreadyLatest": True,
                                "shouldUpdate": False,
                            },
                        },
                        "agentAction": None,
                        "boxAction": {
                            "ok": True,
                            "status": "completed",
                            "payload": {
                                "device": {"version": "2.11.299"},
                                "precheck": {
                                    "process": {"version": "2.11.299"},
                                },
                            },
                        },
                    }
                ],
            },
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )

        self.assertIn("• 🟢 확인/작업 장비 없음", report_text)
        self.assertIn("• 박스 업데이트 성공 `1`", report_text)
        self.assertIn("• 🧹 디스크 정리 실행 `1`", report_text)
        self.assertIn("*확인/작업 장비*", report_text)
        self.assertIn("  *디스크 정리*  *성공* | `30일` 초과 `4개` 삭제 / `9.0 GB` -> `6.0 GB` / 현재 `55%` / 남은 `30일` 초과 `0개`", report_text)
        self.assertNotIn("*에이전트 업데이트*", report_text)
        self.assertIn("  *박스 업데이트*  🟢 *업데이트 완료* | `2.11.299` -> `2.11.300`", report_text)

    def test_formats_ssh_unavailable_device_as_single_guidance_line(self) -> None:
        report_text = rounder._format_daily_device_round_report(
            {
                "hospitalSeq": 24,
                "hospitalName": "푸른산부인과의원(전주)",
                "deviceCount": 1,
                "scheduledDeviceCount": 1,
                "autoUpdateAgent": False,
                "autoUpdateBox": False,
                "autoCleanupTrashCan": True,
                "statusCounts": {"정상": 0, "확인 필요": 0, "이상": 0, "점검 불가": 1},
                "updateCounts": {
                    "agentCandidates": 0,
                    "agentUpdated": 0,
                    "agentUpdateFailed": 0,
                    "boxCandidates": 0,
                    "boxUpdated": 0,
                    "boxUpdateFailed": 0,
                },
                "cleanupCounts": {
                    "candidates": 0,
                    "executed": 0,
                    "failed": 0,
                },
                "deviceResults": [
                    {
                        "deviceName": "MB1-B00461",
                        "roomName": "1진료실",
                        "overallLabel": "점검 불가",
                        "priorityLabel": "판단 보류",
                        "priorityReason": "네트워크 연결 불가로 이상 징후 판단 보류",
                        "componentLabels": {
                            "audio": "확인 필요",
                            "pm2": "확인 필요",
                            "storage": "확인 필요",
                            "captureboard": "확인 필요",
                            "led": "확인 필요",
                        },
                        "storageDetails": {
                            "diskLabel": "확인 필요",
                            "diskDetail": "",
                            "trashcanLabel": "확인 필요",
                            "trashcanDetail": "",
                        },
                        "trashcanCleanup": {
                            "label": "실행 불가",
                            "detail": "SSH 연결 불가라 정리 판단을 못 했어",
                        },
                        "statusPayload": {
                            "ssh": {"ready": False, "reason": "agent_ssh_not_ready"},
                        },
                        "finalPlan": {
                            "agent": {"reason": "장비 agent 연결 끊김", "shouldUpdate": False},
                            "box": {"reason": "장비 agent 연결 끊김", "shouldUpdate": False},
                        },
                        "agentAction": None,
                        "boxAction": None,
                    }
                ],
            },
            now=datetime(2026, 4, 11, 0, 46, 43, tzinfo=ZoneInfo("Asia/Seoul")),
        )

        self.assertIn("• ⚫ 점검 불가 `1`", report_text)
        self.assertNotIn("업데이트 성공", report_text)
        self.assertNotIn("디스크 정리 실행", report_text)
        self.assertIn("*확인/작업 장비*", report_text)
        self.assertIn("• *1진료실*  |  *MB1-B00461*  |  ⚫ *점검 불가*", report_text)
        self.assertIn("  *안내*  ⚫ *장비 종료 또는 네트워크 연결 불가로 점검 불가*", report_text)
        self.assertNotIn("*디스크 용량*", report_text)
        self.assertNotIn("*디스크 정리*", report_text)
        self.assertNotIn("*에이전트 업데이트*", report_text)
        self.assertNotIn("*박스 업데이트*", report_text)

    def test_builds_blocks_with_separate_device_sections(self) -> None:
        blocks = rounder._build_daily_device_round_blocks(
            {
                "hospitalSeq": 604,
                "hospitalName": "루이스산부인과의원(동작)",
                "deviceCount": 2,
                "scheduledDeviceCount": 2,
                "autoUpdateAgent": False,
                "autoUpdateBox": False,
                "autoCleanupTrashCan": True,
                "statusCounts": {"정상": 2, "확인 필요": 0, "이상": 0, "점검 불가": 0},
                "updateCounts": {
                    "agentCandidates": 0,
                    "agentUpdated": 0,
                    "agentUpdateFailed": 0,
                    "boxCandidates": 2,
                    "boxUpdated": 0,
                    "boxUpdateFailed": 0,
                },
                "cleanupCounts": {
                    "candidates": 1,
                    "executed": 1,
                    "failed": 0,
                },
                "deviceResults": [
                    {
                        "deviceName": "MB2-C01431",
                        "roomName": "1진료실",
                        "overallLabel": "정상",
                        "priorityEligible": True,
                        "priorityScore": 0,
                        "priorityLabel": "정상",
                        "priorityReason": "원격 점검상 이상 징후 없음",
                        "componentLabels": {
                            "audio": "정상",
                            "pm2": "정상",
                            "storage": "정상",
                            "captureboard": "정상",
                            "led": "정상",
                        },
                        "storageDetails": {
                            "diskLabel": "정상",
                            "diskDetail": "경로 `/` / 사용량 `12%` / 여유 `190.0 GB` / 전체 `218.0 GB` / 파일시스템 `/dev/sda2`",
                            "trashcanLabel": "정상",
                            "trashcanDetail": "경로 `AppData/TrashCan` / 폴더 `2.0 GB` (`0.9%`) / 파일 `20개` / 30일 초과 `0개`",
                        },
                        "trashcanCleanup": {
                            "label": "꺼짐",
                            "detail": "기준 `60%` 미만 | 현재 `12%`",
                        },
                        "finalPlan": {
                            "agent": {"reason": "에이전트 정상", "currentVersion": "2.0.0", "isLatest": True},
                            "box": {
                                "reason": "박스 2.11.299 -> 2.11.300",
                                "currentVersion": "2.11.299",
                                "latestVersion": "2.11.300",
                                "alreadyLatest": False,
                                "shouldUpdate": True,
                            },
                        },
                        "agentAction": None,
                        "boxAction": None,
                    },
                    {
                        "deviceName": "MB2-C01432",
                        "roomName": "2진료실",
                        "overallLabel": "정상",
                        "priorityEligible": True,
                        "priorityScore": 0,
                        "priorityLabel": "정상",
                        "priorityReason": "원격 점검상 이상 징후 없음",
                        "componentLabels": {
                            "audio": "정상",
                            "pm2": "정상",
                            "storage": "정상",
                            "captureboard": "정상",
                            "led": "정상",
                        },
                        "storageDetails": {
                            "diskLabel": "정상",
                            "diskDetail": "경로 `/` / 사용량 `18%` / 여유 `178.0 GB` / 전체 `218.0 GB` / 파일시스템 `/dev/sda2`",
                            "trashcanLabel": "정상",
                            "trashcanDetail": "경로 `AppData/TrashCan` / 폴더 `9.0 GB` (`4.1%`) / 파일 `120개` / 30일 초과 `4개`",
                        },
                        "trashcanCleanup": {
                            "label": "성공",
                            "detail": "`30일` 초과 `4개` 삭제 / `9.0 GB` -> `6.0 GB` / 현재 `55%` / 남은 `30일` 초과 `0개`",
                        },
                        "finalPlan": {
                            "agent": {"reason": "에이전트 정상", "currentVersion": "2.0.0", "isLatest": True},
                            "box": {
                                "reason": "박스 2.11.299 -> 2.11.300",
                                "currentVersion": "2.11.299",
                                "latestVersion": "2.11.300",
                                "alreadyLatest": False,
                                "shouldUpdate": True,
                            },
                        },
                        "agentAction": None,
                        "boxAction": None,
                    },
                ],
            },
            now=datetime(2026, 4, 8, 22, 0, tzinfo=ZoneInfo("Asia/Seoul")),
        )

        self.assertEqual(blocks[0]["type"], "header")
        self.assertIn("#604 루이스산부인과의원(동작)", blocks[0]["text"]["text"])
        self.assertEqual(blocks[1]["type"], "header")
        self.assertEqual(blocks[1]["text"]["text"], "#604 루이스산부인과의원(동작)")
        self.assertEqual(blocks[2]["type"], "context")
        self.assertIn("발송 `2026-04-08 22:00:00 KST` | 장비 `2대`", blocks[2]["elements"][0]["text"])
        self.assertEqual(blocks[3]["type"], "rich_text")
        self.assertEqual(blocks[3]["elements"][0]["type"], "rich_text_list")
        self.assertEqual("🟢 확인/작업 장비 없음", blocks[3]["elements"][0]["elements"][0]["elements"][0]["text"])
        self.assertEqual("박스 업데이트 대상 `2`", blocks[3]["elements"][0]["elements"][1]["elements"][0]["text"])
        self.assertEqual("🧹 디스크 정리 실행 `1`", blocks[3]["elements"][0]["elements"][2]["elements"][0]["text"])
        self.assertEqual(blocks[4]["type"], "divider")
        self.assertEqual(blocks[5]["type"], "section")
        self.assertIn("*1진료실*  |  *MB2-C01431*  |  🟢 *정상*", blocks[5]["text"]["text"])
        self.assertEqual(blocks[6]["type"], "section")
        self.assertIn("*2진료실*  |  *MB2-C01432*  |  🟢 *정상*", blocks[6]["text"]["text"])


if __name__ == "__main__":
    unittest.main()
