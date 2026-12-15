import json
import unittest
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

from boxer_company.devices.update import (
    _AGENT_INSTALL_SCRIPT_COMMAND,
    _AGENT_INSTALLER_ACTIVE_STATUS_COMMAND,
    _AGENT_INSTALLER_CLI,
    _AGENT_INSTALLER_SETUP_COMMAND,
    _confirm_fresh_box_update_idle,
    _DeviceSshOpenBudget,
    _dispatch_device_agent_install_script,
    _is_forward_v2_box_update,
    _request_device_box_update,
    _run_remote_ssh_command,
    _wait_for_agent_update_completion,
)
from tests.company.fixtures.ssh import FakeSshStream


class DeviceUpdateExecutionTests(unittest.TestCase):
    @patch("boxer_company.devices.update._wait_for_box_update_completion")
    @patch("boxer_company.devices.update._update_mda_device_box")
    @patch("boxer_company.devices.update._send_mda_device_ping")
    @patch("boxer_company.devices.update._read_agent_runtime_state")
    @patch("boxer_company.devices.update._read_box_runtime_state")
    @patch("boxer_company.devices.update._get_mda_latest_device_version")
    @patch("boxer_company.devices.update._get_mda_device_detail")
    def test_automatic_update_requires_current_idle_state_before_dispatch(
        self, get_device, get_latest, read_box, read_agent, send_ping, dispatch, wait,
    ) -> None:
        device_name = "MB2-C00419"
        now = datetime.now(UTC)
        previous = {
            "deviceName": device_name,
            "isConnected": True,
            "deviceIsConnected": True,
            "deviceStatus": "NOSESS",
            "isRecording": False,
            "isUploading": False,
            "deviceUpdatedAt": (now - timedelta(seconds=180)).isoformat(),
        }
        current = {**previous, "deviceUpdatedAt": now.isoformat()}
        read_box.return_value = {
            "ssh": {"ready": True},
            "process": {"name": "mommybox-v2", "status": "online"},
        }
        read_agent.return_value = {
            "ssh": {"ready": True},
            "process": {"name": "mommybox-agent", "status": "online", "version": "2.0.4"},
        }
        send_ping.return_value = {"status": True}
        dispatch.return_value = {"status": True}
        wait.return_value = {"ok": True, "status": "completed"}

        # 한국은 기존 버전 선택으로 V3도 처리하고 미국은 공개된 상위 V2만 선택한다.
        for current_version, target_version, update_options, version_filters in (
            ("3.2.0", "3.2.10", {"require_fresh_idle": True}, {}),
            ("2.11.316", "2.11.320", {"safe_automatic": True}, {"visible_major": 2}),
        ):
            read_box.return_value["process"]["version"] = current_version
            get_latest.return_value = {"versionName": target_version}
            for observed, expected_status in (
                ({**current, "isRecording": True}, "idle_deferred"),
                (current, "completed"),
            ):
                with self.subTest(target=target_version, recording=observed["isRecording"]):
                    get_device.side_effect = [previous, previous, observed]
                    send_ping.reset_mock()
                    dispatch.reset_mock()
                    with patch("boxer_company.devices.update.time.sleep"):
                        _, payload = _request_device_box_update(f"{device_name} 박스 업데이트", **update_options)
                    self.assertEqual(payload["wait"]["status"], expected_status)
                    get_latest.assert_called_with(**version_filters)
                    send_ping.assert_called_once_with(device_name)
                    if expected_status == "completed":
                        dispatch.assert_called_once_with(device_name, version=target_version, silent=False)
                    else:
                        dispatch.assert_not_called()

    @patch("boxer_company.devices.update.time.monotonic")
    @patch("boxer_company.devices.update._send_mda_device_ping", return_value={"status": True})
    @patch("boxer_company.devices.update._get_mda_device_detail")
    def test_automatic_idle_confirmation_rejects_unchanged_timestamp(self, get_device, send_ping, monotonic) -> None:
        device_name = "MB2-C00419"
        state = {
            "deviceName": device_name,
            "isConnected": True,
            "deviceIsConnected": True,
            "deviceStatus": "NOSESS",
            "isRecording": False,
            "isUploading": False,
            "deviceUpdatedAt": datetime.now(UTC).isoformat(),
        }
        get_device.side_effect = [state, state]
        monotonic.side_effect = [0, 0, 11, 11]
        self.assertEqual(
            _confirm_fresh_box_update_idle(device_name),
            "device_ping_state_not_refreshed",
        )
        send_ping.assert_called_once_with(device_name)

    def test_automatic_update_requires_online_v2_and_strictly_newer_target(self) -> None:
        self.assertTrue(_is_forward_v2_box_update(
            {"version": "2.11.316", "status": "online"}, "2.11.320",
        ))
        for version, status in (("2.11.321", "online"), ("3.2.0", "online"), ("2.11.316", "stopped")):
            with self.subTest(version=version, status=status):
                self.assertFalse(_is_forward_v2_box_update({"version": version, "status": status}, "2.11.320"))


class AgentInstallerContractTests(unittest.TestCase):
    REQUEST = "a" * 32
    REVISION = "b" * 40

    def setUp(self) -> None:
        password = patch("boxer_company.devices.update.cs.DEVICE_SSH_PASSWORD", "synthetic-setup-password")
        password.start()
        self.addCleanup(password.stop)

    @patch("boxer_company.devices.update._run_remote_ssh_command")
    @patch("boxer_company.devices.update._open_device_ssh_for_update")
    def test_initial_setup_then_update_once_on_same_connection(self, mock_open, mock_run) -> None:
        setup = {"ok": True, "exitStatus": 0, "output": json.dumps({"phase": "ready", "setupReady": True, "cli": _AGENT_INSTALLER_CLI})}
        accepted = {"ok": True, "exitStatus": 0, "output": json.dumps({"accepted": True, "phase": "queued", "request": self.REQUEST})}
        preflight = {"ok": True, "exitStatus": 0, "output": '{"installerMissing":true}'}
        client = MagicMock()
        mock_open.return_value = ({}, {"ready": True}, client)
        mock_run.side_effect = [preflight, setup, accepted]
        budget = _DeviceSshOpenBudget()
        result = _dispatch_device_agent_install_script("MB2-U00044", resend_ssh_open=False, ssh_open_budget=budget)
        self.assertTrue(result["status"])
        self.assertEqual(result["requestId"], self.REQUEST)
        mock_open.assert_called_once_with("MB2-U00044", resend_ssh_open=False, ssh_open_budget=budget)
        calls = mock_run.call_args_list
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(call.args[0] is client for call in calls))
        self.assertEqual([call.kwargs["command"] for call in calls], [_AGENT_INSTALLER_ACTIVE_STATUS_COMMAND, _AGENT_INSTALLER_SETUP_COMMAND, _AGENT_INSTALL_SCRIPT_COMMAND])
        self.assertNotIn("mutation", calls[0].kwargs)
        self.assertEqual(calls[1].kwargs["stdin_text"], "synthetic-setup-password\n")
        self.assertTrue(calls[1].kwargs["mutation"])
        self.assertTrue(calls[2].kwargs["mutation"])
        self.assertNotIn("stdin_text", calls[2].kwargs)
        self.assertNotIn("synthetic-setup-password", str(result))
        client.close.assert_called_once()

    @patch("boxer_company.devices.update._run_remote_ssh_command")
    @patch("boxer_company.devices.update._open_device_ssh_for_update")
    def test_update_failure_never_retries_setup_or_dispatch(self, mock_open, mock_run) -> None:
        failure = {"ok": False, "exitStatus": None, "reason": "timeout", "output": ""}
        client = MagicMock()
        mock_open.return_value = ({}, {"ready": True}, client)
        ready = {"ok": True, "exitStatus": 0, "output": '{"phase":"idle","setupReady":true}'}
        mock_run.side_effect = [ready, failure]
        self.assertFalse(_dispatch_device_agent_install_script("MB2-U00044")["status"])
        self.assertEqual(mock_run.call_count, 2)
        self.assertEqual(mock_run.call_args.kwargs["command"], _AGENT_INSTALL_SCRIPT_COMMAND)
        client.close.assert_called_once()

    @patch("boxer_company.devices.update.time.sleep")
    @patch("boxer_company.devices.update.time.monotonic", side_effect=[0, 1, 2])
    @patch("boxer_company.devices.update._read_agent_runtime_state")
    def test_waits_for_matching_commit_even_when_old_process_is_online(self, mock_read, mock_clock, mock_sleep) -> None:
        def state(phase: str) -> dict:
            return {"process": {"status": "online", "version": "2.0.0", "pid": 99},
                    "installer": {"request": self.REQUEST, "phase": phase, "version": "2.0.3", "revision": self.REVISION}}
        mock_read.side_effect = [state("queued"), state("trial"), state("committed")]
        budget = _DeviceSshOpenBudget()
        result = _wait_for_agent_update_completion("MB2-U00044", update_request_id=self.REQUEST, resend_ssh_open=False, ssh_open_budget=budget)
        self.assertTrue(result["ok"])
        self.assertEqual(result["attempts"], 3)
        self.assertEqual(result["observedVersion"], "2.0.3")
        for call in mock_read.call_args_list:
            self.assertEqual(call.kwargs["update_request_id"], self.REQUEST)
            self.assertIs(call.kwargs["ssh_open_budget"], budget)
            self.assertFalse(call.kwargs["resend_ssh_open"])

    @patch("boxer_company.devices.update.time.sleep")
    @patch("boxer_company.devices.update.time.monotonic", side_effect=[0, 10000])
    @patch("boxer_company.devices.update._read_agent_runtime_state")
    def test_rejects_other_request_commit(self, mock_read, mock_clock, mock_sleep) -> None:
        mock_read.return_value = {"process": {"status": "online", "version": "2.0.3"},
                                  "installer": {"request": "c" * 32, "phase": "committed", "version": "2.0.3", "revision": self.REVISION}}
        result = _wait_for_agent_update_completion("MB2-U00044", update_request_id=self.REQUEST)
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], "timed_out")
        mock_sleep.assert_not_called()


class DeviceUpdateSshLifecycleTests(unittest.TestCase):
    @patch("boxer_company.devices.update._wait_for_ssh_exit_status")
    @patch("boxer_company.devices.update._mark_company_api_mutation_attempted")
    def test_sends_secret_only_to_stdin_before_wait_and_redacts_remote_echo(self, mock_mark, mock_wait) -> None:
        # 합성 비밀번호의 echo가 돌아와도 결과 payload에 남기지 않는다.
        secret = "synthetic-stdin-secret"
        events = []
        stdin = MagicMock()
        stdin.write.side_effect = lambda value: events.append(("write", value))
        stdin.flush.side_effect = lambda: events.append(("flush",))
        stdin.channel.shutdown_write.side_effect = lambda: events.append(("eof",))
        stdout = FakeSshStream("ready " + secret, 0)
        stderr = FakeSshStream("echo " + secret, 0)
        client = MagicMock()
        client.exec_command.side_effect = lambda *args, **kwargs: events.append(("exec",)) or (stdin, stdout, stderr)
        mock_mark.side_effect = lambda: events.append(("mutation",))
        mock_wait.side_effect = lambda *args, **kwargs: events.append(("wait",)) or 0

        result = _run_remote_ssh_command(client, command=_AGENT_INSTALLER_SETUP_COMMAND, timeout_sec=120, mutation=True, stdin_text=secret + "\n")

        self.assertTrue(result["ok"])
        self.assertEqual(events, [("mutation",), ("exec",), ("write", secret + "\n"), ("flush",), ("eof",), ("wait",)])
        self.assertNotIn(secret, str(result))
        self.assertNotIn(secret, str(client.exec_command.call_args))
        self.assertIn("[REDACTED]", result["output"])
        self.assertEqual(result["stdout"], "ready [REDACTED]")
        self.assertEqual(result["stderr"], "echo [REDACTED]")
        self.assertEqual(result["output"], "ready [REDACTED]\necho [REDACTED]")
        stdin.close.assert_called_once()
        self.assertTrue(stdout.closed and stderr.closed)
