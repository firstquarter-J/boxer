import json
import unittest
from unittest.mock import patch

from boxer_company.devices.diagnostics.status import (
    _collect_runtime_checks,
    _patch_device_pm2_memory,
    _render_device_remote_access_probe_result,
    _run_remote_ssh_command,
)
from tests.company.fixtures.ssh import FakeSshClient, NeverReadySshClient


def _pm2_memory_jlist(
    max_memory_restart: int | str | None,
    env_max_memory_restart: int | str | None = None,
) -> str:
    pm2_env: dict[str, object] = {
        "status": "online",
        "restart_time": 1,
        "version": "2.11.300",
    }
    if max_memory_restart is not None:
        pm2_env["max_memory_restart"] = max_memory_restart
    if env_max_memory_restart is not None:
        pm2_env["env"] = {
            "max_memory_restart": env_max_memory_restart,
        }
    return json.dumps(
        [
            {
                "name": "mommybox-v2",
                "pm2_env": pm2_env,
                "monit": {
                    "cpu": 0,
                    "memory": 12345678,
                },
            }
        ]
    )


class DeviceRemoteAccessAndMemoryPatchExecutionTests(unittest.TestCase):
    def test_closed_endpoint_does_not_prove_firewall_failure(self) -> None:
        text = _render_device_remote_access_probe_result(
            device_name="MB2-X00001",
            device_info={
                "deviceIsConnected": None,
                "isConnected": True,
                "agentSsh": {"host": "example.invalid", "port": 12345, "status": "close"},
            },
            ping_result={"status": True},
        )
        self.assertIn("미준비", text)
        self.assertIn("터널 생성 상태", text)
        self.assertNotIn("방화벽", text)

    def test_api_runtime_probe_opens_missing_endpoint_once_without_resend(
        self,
    ) -> None:
        missing_device = {
            "deviceName": "MB2-C00419",
            "agentSsh": None,
        }
        with (
            patch(
                "boxer_company.integrations.mda.time.monotonic",
                side_effect=[0, 0, 1, 2],
            ),
            patch(
                "boxer_company.integrations.mda.time.sleep",
                return_value=None,
            ),
            patch(
                "boxer_company.integrations.mda.cs.MDA_SSH_POLL_TIMEOUT_SEC",
                2,
            ),
            patch(
                "boxer_company.integrations.mda.cs.MDA_SSH_POLL_INTERVAL_SEC",
                1,
            ),
            patch(
                "boxer_company.integrations.mda.cs.MDA_SSH_POLL_RESEND_EVERY",
                1,
            ),
            patch(
                "boxer_company.integrations.mda.cs.MDA_SSH_OPEN_HOST",
                "remotes.example",
            ),
            patch(
                "boxer_company.integrations.mda._get_mda_device_agent_ssh",
                return_value=missing_device,
            ),
            patch(
                "boxer_company.integrations.mda._open_mda_device_ssh",
                return_value={"status": True},
            ) as open_ssh,
        ):
            evidence, _, checks = _collect_runtime_checks(
                "MB2-C00419",
                "pm2",
                resend_ssh_open=False,
                allow_force_reopen=False,
            )

        open_ssh.assert_called_once_with(
            "MB2-C00419",
            host="remotes.example",
        )
        self.assertFalse(evidence["ssh"]["ready"])
        self.assertEqual(checks, {})

    def test_patches_device_memory_only_when_precheck_is_not_4gb(self) -> None:
        client = FakeSshClient(
            [
                {
                    "exit_status": 0,
                    "stdout": _pm2_memory_jlist(209715200),
                    "stderr": "",
                },
                {
                    "exit_status": 0,
                    "stdout": "deleted\nstarted\nsaved",
                    "stderr": "",
                },
                {
                    "exit_status": 0,
                    "stdout": _pm2_memory_jlist(4294967296),
                    "stderr": "",
                },
            ]
        )

        with (
            patch(
                "boxer_company.devices.diagnostics.status._wait_for_mda_device_agent_ssh",
                return_value={
                    "ready": True,
                    "pollCount": 0,
                    "reusedExisting": True,
                    "device": {
                        "deviceName": "MB2-C00419",
                        "version": "2.11.300",
                        "hospitalName": "아이사랑산부인과의원(부산)",
                        "roomName": "2진료실",
                        "agentSsh": {
                            "host": "127.0.0.1",
                            "port": 22,
                        },
                    },
                },
            ),
            patch(
                "boxer_company.devices.diagnostics.status._connect_device_ssh_client",
                return_value={
                    "ok": True,
                    "client": client,
                },
            ),
        ):
            result_text, evidence = _patch_device_pm2_memory("MB2-C00419")

        self.assertIn("*장비 메모리 패치*", result_text)
        self.assertIn("• 판정: *완료*", result_text)
        self.assertIn("• 사전 확인: `pm2_env.max_memory_restart=209715200 (200.0 MB)`", result_text)
        self.assertIn("• 실행 후 확인: `pm2_env.max_memory_restart=4294967296 (4.0 GB)`", result_text)
        self.assertEqual(evidence["precheck"]["display"], "pm2_env.max_memory_restart=209715200 (200.0 MB)")
        self.assertEqual(evidence["execution"]["summary"], "메모리 패치 실행")
        self.assertTrue(evidence["verification"]["hasExpectedLimit"])
        self.assertEqual(len(client.commands), 3)
        self.assertIn("pm2 jlist", client.commands[0])
        self.assertIn("delete app[key].max_memory_restart", client.commands[1])
        self.assertIn("--only mommybox-v2", client.commands[1])
        self.assertTrue(client.closed)


class DeviceStatusProbeSshLifecycleTests(unittest.TestCase):
    def test_times_out_and_closes_stalled_channel(self) -> None:
        client = NeverReadySshClient()

        with patch("boxer_company.integrations.ssh.time.monotonic", side_effect=[0, 2]):
            result = _run_remote_ssh_command(
                client,
                command="sleep forever",
                summary="테스트 명령",
                timeout_sec=1,
            )

        self.assertFalse(result["ok"])
        self.assertEqual(result["reason"], "timeout")
        self.assertIsNone(result["exitStatus"])
        self.assertEqual(len(client.streams), 2)
        self.assertTrue(all(stream.closed for stream in client.streams))
        self.assertTrue(all(stream.channel.closed for stream in client.streams))
