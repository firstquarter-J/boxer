import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from boxer_company.devices.ssh_security import (
    company_api_device_ssh_context,
)
from boxer_company.integrations.mda import (
    _get_mda_latest_device_version,
    _open_mda_device_ssh,
    _send_mda_device_command,
    _wait_for_mda_device_agent_ssh,
)


class MdaSshOpenTests(unittest.TestCase):
    @patch("boxer_company.integrations.mda._execute_mda_graphql_request")
    @patch(
        "boxer_company.integrations.mda._get_mda_access_token",
        return_value="cached-token",
    )
    def test_api_ssh_open_does_not_retry_unauthorized_mutation(
        self,
        get_access_token,
        execute_request,
    ) -> None:
        execute_request.side_effect = RuntimeError("Unauthorized")

        with (
            company_api_device_ssh_context(),
            self.assertRaisesRegex(RuntimeError, "Unauthorized"),
        ):
            _open_mda_device_ssh(
                "MB2-C00419",
                host="tunnel.internal",
            )

        get_access_token.assert_called_once_with()
        execute_request.assert_called_once()

class MdaLatestDeviceVersionTests(unittest.TestCase):
    @patch("boxer_company.integrations.mda._execute_mda_graphql")
    def test_automatic_update_uses_only_visible_v2_releases(self, execute) -> None:
        visible_v2 = {"versionName": "2.11.320", "visibleFlag": True}
        other_versions = [
            {"versionName": "2.11.321", "visibleFlag": False},
            {"versionName": "3.2.10", "visibleFlag": True},
        ]
        execute.return_value = {"deviceVersions": [visible_v2, *other_versions]}
        self.assertEqual(
            _get_mda_latest_device_version(visible_major=2)["versionName"],
            "2.11.320",
        )
        execute.return_value = {"deviceVersions": other_versions}
        with self.assertRaisesRegex(RuntimeError, "최신 박스 버전"):
            _get_mda_latest_device_version(visible_major=2)

class MdaDeviceCommandTests(unittest.TestCase):
    @patch("boxer_company.integrations.mda._execute_mda_graphql_request")
    @patch(
        "boxer_company.integrations.mda._get_mda_access_token",
        return_value="cached-token",
    )
    def test_api_device_command_does_not_retry_unauthorized_mutation(
        self,
        get_access_token,
        execute_request,
    ) -> None:
        execute_request.side_effect = RuntimeError("Unauthorized")

        with (
            company_api_device_ssh_context(),
            self.assertRaisesRegex(RuntimeError, "Unauthorized"),
        ):
            _send_mda_device_command(
                "MB2-C00419",
                command="scansim",
                acme="S_VOICE1",
            )

        get_access_token.assert_called_once_with()
        execute_request.assert_called_once()

    def test_same_device_concurrent_waits_send_open_once(self) -> None:
        # 첫 request가 endpoint를 연 뒤 두 번째 request는 lock 안에서 재조회한다.
        state_lock = threading.Lock()
        start = threading.Barrier(2)
        state = {"ready": False, "open_count": 0}

        def get_device_ssh(_device_name: str):
            with state_lock:
                ready = state["ready"]
            return {
                "deviceName": "MB2-C00419",
                "agentSsh": (
                    {
                        "host": "remotes.example",
                        "port": 61001,
                        "status": "open",
                    }
                    if ready
                    else None
                ),
            }

        def open_device_ssh(_device_name: str, *, host: str):
            self.assertEqual(host, "remotes.example")
            with state_lock:
                state["open_count"] += 1
                state["ready"] = True
            return {"status": True}

        def wait_for_endpoint():
            start.wait(timeout=2)
            return _wait_for_mda_device_agent_ssh(
                "MB2-C00419",
                host="remotes.example",
                poll_timeout_sec=2,
                poll_interval_sec=1,
                resend_enabled=False,
            )

        with (
            patch(
                "boxer_company.integrations.mda.time.sleep",
                return_value=None,
            ),
            patch(
                "boxer_company.integrations.mda._get_mda_device_agent_ssh",
                side_effect=get_device_ssh,
            ),
            patch(
                "boxer_company.integrations.mda._open_mda_device_ssh",
                side_effect=open_device_ssh,
            ),
            ThreadPoolExecutor(max_workers=2) as executor,
        ):
            results = list(
                executor.map(lambda _index: wait_for_endpoint(), range(2))
            )

        self.assertEqual(state["open_count"], 1)
        self.assertTrue(all(result["ready"] for result in results))
        self.assertEqual(
            sorted(result["reusedExisting"] for result in results),
            [False, True],
        )

if __name__ == "__main__":
    unittest.main()
