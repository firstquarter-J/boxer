from __future__ import annotations

from collections import deque
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.routing.operations import (
    as_operations_request,
)
from boxer_company.config import settings as cs
from boxer_company.devices.routes.operations import (
    DeviceOperationsAssistantRoute,
    DeviceOperationsRouteDeps,
)
from boxer_company.devices.scanner_patch import (
    DeviceScannerAbiPatchError,
    _apply_device_scanner_abi_patch,
    _execute_monitored_patch,
)


def _request(question: str) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="REQ-SCANNER-PATCH-1",
        tenant_id="TENANT-1",
        actor_id="ACTOR-1",
        channel="slack",
        conversation_id="THREAD-1",
        question=question,
        locale="ko",
        metadata={"channel_id": "CHANNEL-1"},
    )


def _fresh_device_info(
    *,
    updated_at: datetime | None = None,
    status: str = "NOSESS",
    is_recording: object = False,
) -> dict[str, object]:
    timestamp = updated_at or datetime.now(UTC)
    return {
        "deviceName": "MB2-A00037",
        "isConnected": True,
        "deviceIsConnected": True,
        "deviceStatus": status,
        "isRecording": is_recording,
        "isUploading": False,
        "deviceUpdatedAt": timestamp.isoformat(),
    }


def _patch_runtime_enabled():
    return patch.multiple(
        cs,
        DEVICE_SCANNER_ABI_PATCH_ENABLED=True,
        MDA_GRAPHQL_URL="https://mda.example/graphql",
        MDA_ADMIN_USER_PASSWORD="configured",
        DEVICE_SSH_PASSWORD="configured",
        DEVICE_SCANNER_ABI_PATCH_STATE_MAX_AGE_SEC=120,
        DEVICE_SCANNER_ABI_PATCH_TIMEOUT_SEC=780,
    )


def test_assistant_feature_flag_off_never_calls_patch_dependency() -> None:
    operation = Mock()
    route = DeviceOperationsAssistantRoute(
        replace(
            DeviceOperationsRouteDeps(),
            apply_scanner_abi_patch=operation,
        )
    )

    with patch.object(cs, "DEVICE_SCANNER_ABI_PATCH_ENABLED", False):
        result = route.handle(
            as_operations_request(
                _request("MB2-A00037 스캐너 패치")
            )
        )

    assert result is not None
    assert result.outcome == "failed"
    assert result.fallback_reason == "device_runtime_not_configured"
    assert "비활성화" in result.messages[0].body
    operation.assert_not_called()


def test_domain_operation_never_opens_ssh_when_initial_state_is_active() -> None:
    with (
        _patch_runtime_enabled(),
        patch(
            "boxer_company.devices.scanner_patch."
            "_get_mda_device_detail",
            return_value=_fresh_device_info(status="RECORDING"),
        ),
        patch(
            "boxer_company.devices.scanner_patch."
            "_open_device_ssh_for_update",
        ) as open_ssh,
        pytest.raises(DeviceScannerAbiPatchError) as exc_info,
    ):
        _apply_device_scanner_abi_patch(
            "MB2-A00037 스캐너 패치",
            device_name="MB2-A00037",
            resend_ssh_open=False,
        )

    assert exc_info.value.fallback_reason == "device_scanner_abi_patch_not_idle"
    open_ssh.assert_not_called()


def test_monitored_executor_keeps_polling_after_gate_until_pm2_stop() -> None:
    # SSH 출력은 단일 읽기 스레드에서 소비한다. 승인 파일 전송 직후 녹화가 시작된다.
    output: deque[bytes] = deque()
    channel = Mock()
    channel.recv_ready.side_effect = lambda: bool(output)
    channel.recv.side_effect = lambda _size: output.popleft()
    channel.recv_stderr_ready.return_value = False
    channel.exit_status_ready.return_value = False
    channel.sendall.side_effect = lambda _script: output.append(b"AWAITING_IDLE_CONFIRMATION\n")
    client = Mock()
    client.exec_command.return_value = tuple(Mock(channel=channel) for _ in range(3))
    sftp = client.open_sftp.return_value
    sftp.rename.side_effect = lambda _src, _dst: output.append(b"IDLE_CONFIRMATION_ACCEPTED\n")
    baseline = datetime.now(UTC) - timedelta(seconds=1)
    refreshed = datetime.now(UTC)
    ping = Mock(return_value={"status": True})

    def load_state(device_name: str) -> dict[str, object]:
        assert device_name == "MB2-A00037"
        if sftp.rename.called:
            return _fresh_device_info(
                updated_at=refreshed,
                is_recording=True,
            )
        return _fresh_device_info(
            updated_at=refreshed if ping.called else baseline
        )

    with (
        _patch_runtime_enabled(),
        patch(
            "boxer_company.devices.scanner_patch."
            "_STATE_POLL_INTERVAL_SEC",
            0.0,
        ),
        patch(
            "boxer_company.devices.scanner_patch."
            "_GATE_STATE_POLL_INTERVAL_SEC",
            0.0,
        ),
        patch(
            "boxer_company.devices.scanner_patch."
            "_ABORT_WAIT_TIMEOUT_SEC",
            0.0,
        ),
        patch(
            "boxer_company.devices.scanner_patch."
            "_mark_company_api_mutation_attempted",
        ),
        patch(
            "boxer_company.devices.scanner_patch."
            "_terminate_remote_patch",
            return_value=True,
        ) as terminate,
    ):
        result = _execute_monitored_patch(
            client,
            device_name="MB2-A00037",
            script_payload=b"#!/usr/bin/env bash\n",
            state_loader=load_state,
            ping_sender=ping,
        )

    assert result["ok"] is False
    assert result["reason"] == "recording_state_unknown_or_active"
    assert result["gateAccepted"] is True
    assert result["pm2Stopping"] is False
    terminate.assert_called_once()
    assert not any(
        ".node-hid-abi-pid." in call.args[0]
        for call in sftp.remove.call_args_list
    )
