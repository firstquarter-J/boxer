from boxer_company.assistant.routing.common import _normalize_device_question
from boxer_company.assistant.routing.devices import (
    _LEADING_DEVICE_UPDATE_SCOPE_PATTERN,
    _extract_device_name_for_update,
)
import json
import logging
import re
import shlex
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from boxer_company.common.formatting import _display_value
from boxer_company.config import settings as cs
from boxer_company.config.deployment import get_deployment_profile
from boxer_company.hpa.workflow import redact_sensitive_text
from boxer_company.assistant.routing.read import _extract_device_name_scope
from boxer_company.devices.files import _connect_device_ssh_client
from boxer_company.devices.ssh_security import (
    _mark_company_api_mutation_attempted,
)
from boxer_company.devices.diagnostics.status import _connect_runtime_probe, _parse_pm2_processes
from boxer_company.integrations.mda import (
    _IdleAssessment,
    _assess_mda_device_idle,
    _get_mda_device_agent_ssh,
    _get_mda_device_detail,
    _get_mda_latest_device_version,
    _send_mda_device_ping,
    _update_mda_device_box,
    _wait_for_mda_device_agent_ssh,
)
from boxer_company.integrations.ssh import _close_ssh_streams, _wait_for_ssh_exit_status

_SEMVER_PATTERN = re.compile(r"(?<!\d)(\d+\.\d+\.\d+)(?!\d)")
_AGENT_GIT_KV_PATTERN = re.compile(r"^(HEAD|ORIGIN_MAIN|BRANCH|PKG_VERSION|ORIGIN_PKG_VERSION)=(.*)$")

_LOGIN_SHELL_USER_PATH_EXPORT = 'export PATH="$HOME/.npm-global/bin:$HOME/bin:/usr/local/bin:$PATH"; '
_PM2_JLIST_COMMAND = (
    "bash -lc '"
    f"{_LOGIN_SHELL_USER_PATH_EXPORT}"
    "if command -v pm2 >/dev/null 2>&1; then "
    "pm2 jlist 2>&1; "
    "else echo pm2_missing; fi'"
)
_AGENT_GIT_STATUS_COMMAND = (
    "bash -lc '"
    "if [ -d /home/mommytalk/mommybox-v2-agent/.git ]; then "
    "cd /home/mommytalk/mommybox-v2-agent && "
    "GIT_SSH_COMMAND=\"ssh -o StrictHostKeyChecking=no\" git fetch origin --tags -f >/dev/null 2>&1 || true; "
    "printf \"HEAD=%s\\n\" \"$(git rev-parse HEAD 2>/dev/null)\"; "
    "printf \"ORIGIN_MAIN=%s\\n\" \"$(git rev-parse origin/main 2>/dev/null)\"; "
    "printf \"BRANCH=%s\\n\" \"$(git rev-parse --abbrev-ref HEAD 2>/dev/null)\"; "
    "if [ -f package.json ]; then "
    "node -e \"console.log((JSON.parse(require(\\\"fs\\\").readFileSync(\\\"package.json\\\",\\\"utf8\\\")).version)||\\\"\\\")\" 2>/dev/null "
    "| sed \"s/^/PKG_VERSION=/\"; "
    "fi; "
    "git show origin/main:package.json 2>/dev/null "
    "| node -e \"let s=\\\"\\\";process.stdin.on(\\\"data\\\",d=>s+=d);process.stdin.on(\\\"end\\\",()=>{try{console.log((JSON.parse(s).version)||\\\"\\\")}catch(_){}})\" 2>/dev/null "
    "| sed \"s/^/ORIGIN_PKG_VERSION=/\"; "
    "else echo repo_missing; fi'"
)
_AGENT_INSTALL_SCRIPT_URL = "https://mommybox-release.s3.ap-northeast-2.amazonaws.com/agent/installer/install-agent.sh"
_AGENT_INSTALLER_CLI = "/opt/mommybox-agent-installer/current/safe_agent.js"
_AGENT_INSTALLER_COMMAND = f"LC_ALL=C sudo -n -- /usr/bin/node {_AGENT_INSTALLER_CLI}"
_AGENT_INSTALL_SCRIPT_COMMAND = _AGENT_INSTALLER_COMMAND + " update --version latest"
_AGENT_INSTALLER_SETUP_COMMAND = (
    "LC_ALL=C sudo -S -p '' -- /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin /bin/bash -c "
    + shlex.quote(
        # 최초 배치만 관리자 권한으로 수행한다. 일반 사용자의 다운로드 파일은 실행하지 않는다.
        'set -eu; umask 077; BOXER_AGENT_INSTALLER_DIR="$(mktemp -d /tmp/boxer-agent-installer.XXXXXXXX)"; '
        'trap \'find "$BOXER_AGENT_INSTALLER_DIR" -depth -delete\' EXIT; '
        'curl --fail --silent --show-error --location --proto =https --proto-redir =https '
        '--connect-timeout 15 --max-time 60 '
        f'--output "$BOXER_AGENT_INSTALLER_DIR/install-agent.sh" {_AGENT_INSTALL_SCRIPT_URL}; '
        'bash "$BOXER_AGENT_INSTALLER_DIR/install-agent.sh" --safe setup'
    )
)
_AGENT_INSTALLER_STATUS_COMMAND = _AGENT_INSTALLER_COMMAND + " status --request "
_AGENT_INSTALLER_ACTIVE_STATUS_COMMAND = (
    f"if [ -f {_AGENT_INSTALLER_CLI} ]; then "
    f"{_AGENT_INSTALLER_COMMAND} status --active; "
    "else printf '%s\\n' '{\"installerMissing\":true}'; fi"
)
_AGENT_UPDATE_REQUEST_PATTERN = re.compile(r"^[a-f0-9]{32}$")
_AGENT_UPDATE_REVISION_PATTERN = re.compile(r"^[a-f0-9]{40}$")
_AGENT_INSTALLER_FAILURE_PHASES = {"rolled_back", "failed", "rollback_failed", "prepare_failed"}
_BOX_UPDATE_WAIT_TIMEOUT_SEC = 300
_BOX_UPDATE_IDLE_REFRESH_TIMEOUT_SEC = 10
_AGENT_UPDATE_WAIT_TIMEOUT_SEC = max(300, int(cs.DEVICE_AGENT_UPDATE_WAIT_TIMEOUT_SEC or 600))
_AGENT_INSTALL_SCRIPT_TIMEOUT_SEC = max(120, _AGENT_UPDATE_WAIT_TIMEOUT_SEC)
_DEVICE_POWER_OFF_WAIT_TIMEOUT_SEC = max(15, int(cs.DEVICE_POWER_OFF_WAIT_TIMEOUT_SEC or 60))
_DEVICE_POWER_OFF_POLL_INTERVAL_SEC = 3
_DEVICE_POWER_OFF_DISPATCH_DELAY_SEC = max(1, int(cs.DEVICE_POWER_OFF_DISPATCH_DELAY_SEC or 2))
_DEVICE_POWER_OFF_LOG_PATH = "/tmp/boxer-device-poweroff.log"
_DEVICE_POWER_OFF_PRECHECK_COMMAND = (
    "bash -lc '"
    "if [ \"$(id -u)\" -eq 0 ]; then "
    "  SUDO_PREFIX=\"\"; "
    "elif command -v sudo >/dev/null 2>&1 && sudo -n true >/dev/null 2>&1; then "
    "  SUDO_PREFIX=\"sudo -n \"; "
    "else "
    "  echo privilege_missing; exit 91; "
    "fi; "
    "for candidate in /sbin/shutdown /usr/sbin/shutdown /sbin/poweroff /usr/sbin/poweroff; do "
    "  if [ -x \"$candidate\" ]; then "
    "    printf \"SUDO_PREFIX=%s\\n\" \"$SUDO_PREFIX\"; "
    "    printf \"COMMAND_PATH=%s\\n\" \"$candidate\"; "
    "    exit 0; "
    "  fi; "
    "done; "
    "echo poweroff_command_missing; exit 92'"
)
_UPDATE_POLL_INTERVAL_SEC = 5
_AGENT_MINIMUM_FOR_BOX_UPDATE = (2, 0, 0)
_BOX_PM2_NAMES = {"mommybox-v2"}
_AGENT_PM2_NAMES = {"mommybox-v2-agent", "mommybox-agent"}
_DeviceUpdateDispatchNoticeFn = Callable[[str], None]


def _log_agent_installer_failure(
    device_name: str, stage: str, result: dict[str, Any], *, reason: str,
) -> None:
    # 요약에서 사라지는 실패 근거만 기존 운영 로그에 남긴다. 전체 값을 가린 뒤 축약한다.
    def safe_text(value: Any, limit: int) -> str:
        text = str(value or "")
        password = cs.DEVICE_SSH_PASSWORD
        if password:
            text = text.replace(password, "[REDACTED]")
        return " ".join(redact_sensitive_text(text).split())[:limit]

    exit_status = result.get("exitStatus")
    # 장비 설치 실패를 추적하는 로거 이름은 Python 패키지 경로와 별도로 유지한다.
    logging.getLogger("boxer_company.routers.device_update").warning(
        "Agent installer failed deviceName=%s stage=%s exitStatus=%s reason=%s stderr=%s",
        safe_text(device_name, 100), stage,
        exit_status if type(exit_status) is int else None,
        safe_text(result.get("reason") or reason, 100),
        safe_text(result.get("stderr"), 500),
    )


@dataclass
class _DeviceSshOpenBudget:
    """명시적으로 제한한 operation의 신규 reverse SSH 횟수를 추적한다."""

    initial_open_used: bool = False


def _extract_requested_update_version(question: str) -> str | None:
    matched = _SEMVER_PATTERN.search(_normalize_device_question(question))
    if not matched:
        return None
    return str(matched.group(1) or "").strip() or None


def _resolve_update_device_name(question: str, device_name: str | None = None) -> str:
    normalized_question = _normalize_device_question(question)
    matched = _LEADING_DEVICE_UPDATE_SCOPE_PATTERN.search(normalized_question)
    leading_device_name = " ".join(str(matched.group(1) or "").split()).strip() if matched else ""
    resolved = str(
        device_name
        or _extract_device_name_scope(normalized_question)
        or leading_device_name
        or _extract_device_name_for_update(normalized_question)
        or ""
    ).strip()
    if not resolved:
        raise ValueError("장비명을 같이 입력해줘. 예: `MB2-C00419 박스 업데이트`")
    return resolved


def _build_device_update_config_message() -> str:
    return (
        "장비 업데이트 기능 설정이 부족해. "
        "MDA_GRAPHQL_URL, MDA_ADMIN_USER_PASSWORD, DEVICE_SSH_PASSWORD가 필요해"
    )


def _build_device_power_control_config_message() -> str:
    return (
        "장비 종료 기능 설정이 부족해. "
        "MDA_GRAPHQL_URL, MDA_ADMIN_USER_PASSWORD, DEVICE_SSH_PASSWORD가 필요해"
    )


def _build_device_header_lines(
    *,
    title: str,
    device_name: str,
    device_info: dict[str, Any],
) -> list[str]:
    lines = [
        title,
        f"• 장비: `{_display_value(device_info.get('deviceName'), default=device_name)}`",
    ]
    hospital_name = _display_value(device_info.get("hospitalName"), default="")
    room_name = _display_value(device_info.get("roomName"), default="")
    if hospital_name or room_name:
        lines.append(f"• 위치: `{hospital_name or '미확인'}` / `{room_name or '미확인'}`")
    return lines


def _build_device_snapshot(device_name: str, device_info: dict[str, Any] | None) -> dict[str, Any]:
    info = device_info if isinstance(device_info, dict) else {}
    return {
        "deviceName": _display_value(info.get("deviceName"), default=device_name),
        "version": _display_value(info.get("version"), default=""),
        "hospitalName": _display_value(info.get("hospitalName"), default=""),
        "roomName": _display_value(info.get("roomName"), default=""),
        "isConnected": bool(info.get("isConnected")),
    }


def _merge_device_snapshot(
    device_name: str, current: dict[str, Any], observed: Any,
) -> dict[str, Any]:
    # 같은 장비에서 실제로 읽은 bool 연결 상태만 이전 스냅샷보다 우선한다.
    if (not isinstance(observed, dict) or observed.get("deviceName") != device_name
            or type(observed.get("isConnected")) is not bool):
        raise ValueError("사전 확인한 장비 정보가 조회 대상과 달라")
    return {**current, **observed}


def _connection_label(is_connected: bool) -> str:
    return "연결됨" if is_connected else "끊김"


def _run_remote_ssh_command(
    client: Any,
    *,
    command: str,
    timeout_sec: int,
    mutation: bool = False,
    stdin_text: str | None = None,
) -> dict[str, Any]:
    normalized_command = str(command or "").strip()
    actual_timeout = max(1, int(timeout_sec or cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10))
    stdin = None
    stdout = None
    stderr = None
    try:
        if mutation:
            # command/timeout preflight를 끝낸 뒤 실제 remote exec 직전에 표시한다.
            _mark_company_api_mutation_attempted()
        stdin, stdout, stderr = client.exec_command(normalized_command, timeout=actual_timeout)
        if stdin_text is not None:
            # 비밀번호는 명령/환경에 넣지 않고 EOF까지 보낸 뒤 원격 종료를 기다린다.
            stdin.write(stdin_text)
            stdin.flush()
            stdin.channel.shutdown_write()
        exit_status = _wait_for_ssh_exit_status(stdout, stderr, timeout_sec=actual_timeout)
        stdout_text = (stdout.read() or b"").decode("utf-8", errors="replace").strip()
        stderr_text = (stderr.read() or b"").decode("utf-8", errors="replace").strip()
        if stdin_text:
            for supplied in {stdin_text, stdin_text.rstrip("\r\n")} - {""}:
                stdout_text = stdout_text.replace(supplied, "[REDACTED]")
                stderr_text = stderr_text.replace(supplied, "[REDACTED]")
        combined = stdout_text
        if stderr_text:
            combined = combined or stderr_text
            if stdout_text and stderr_text not in stdout_text:
                combined = f"{stdout_text}\n{stderr_text}"
        return {
            "ok": exit_status == 0,
            "exitStatus": exit_status,
            "output": combined,
            "stdout": stdout_text,
            "stderr": stderr_text,
            "reason": "" if exit_status == 0 else f"ssh_exit_{exit_status}",
        }
    except Exception as exc:  # pragma: no cover - network/remote dependent
        return {
            "ok": False,
            "exitStatus": None,
            "output": "",
            "stdout": "",
            "stderr": "",
            "reason": "timeout" if isinstance(exc, TimeoutError) else type(exc).__name__.lower(),
        }
    finally:
        _close_ssh_streams(stdin, stdout, stderr)


def _wait_for_device_update_ssh(
    device_name: str,
    *,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
) -> dict[str, Any]:
    """기본 재전송을 유지하고 명시적인 제한 호출만 단일 open을 쓴다."""

    if resend_ssh_open:
        return _wait_for_mda_device_agent_ssh(device_name)
    if ssh_open_budget is None:
        return _wait_for_mda_device_agent_ssh(
            device_name,
            resend_enabled=False,
        )
    if not ssh_open_budget.initial_open_used:
        result = _wait_for_mda_device_agent_ssh(
            device_name,
            resend_enabled=False,
        )
        # reusedExisting=False면 성공 여부와 무관하게 initial open은 이미 전송됐다.
        if not bool(result.get("reusedExisting")):
            ssh_open_budget.initial_open_used = True
        return result

    # 호출자가 명시적으로 단일 open 예산을 고른 경우에는 그 예산을 쓴 뒤
    # MDA 상태만 읽는다.
    current_state = _get_mda_device_agent_ssh(device_name)
    device_info = current_state if isinstance(current_state, dict) else {}
    agent_ssh = (
        device_info.get("agentSsh")
        if isinstance(device_info.get("agentSsh"), dict)
        else {}
    )
    ready = bool(agent_ssh.get("host")) and bool(agent_ssh.get("port"))
    return {
        "opened": None,
        "device": current_state,
        "pollCount": 0,
        "ready": ready,
        "reusedExisting": ready,
    }


def _open_device_ssh_for_update(
    device_name: str,
    *,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
) -> tuple[dict[str, Any], dict[str, Any], Any | None]:
    wait_result = _wait_for_device_update_ssh(
        device_name,
        resend_ssh_open=resend_ssh_open,
        ssh_open_budget=ssh_open_budget,
    )
    device_info = wait_result.get("device") if isinstance(wait_result.get("device"), dict) else {}
    agent_ssh = device_info.get("agentSsh") if isinstance(device_info.get("agentSsh"), dict) else {}
    host = _display_value(agent_ssh.get("host"), default="")
    try:
        port = int(agent_ssh.get("port") or 0)
    except (TypeError, ValueError):
        port = 0

    ssh_state = {
        "ready": bool(wait_result.get("ready")) and bool(host) and port > 0,
        "reason": "ready" if bool(wait_result.get("ready")) and bool(host) and port > 0 else "agent_ssh_not_ready",
        "host": host,
        "port": port,
    }
    if not ssh_state["ready"]:
        return device_info, ssh_state, None

    connection = _connect_device_ssh_client(host, port)
    if not connection.get("ok"):
        ssh_state["ready"] = False
        ssh_state["reason"] = _display_value(connection.get("reason"), default="ssh_connect_failed")
        return device_info, ssh_state, None
    return device_info, ssh_state, connection["client"]


def _select_pm2_process(output: str, target_names: set[str]) -> dict[str, Any] | None:
    parsed = _parse_pm2_processes(output)
    if not parsed.get("available"):
        return None
    candidates = [
        item
        for item in (parsed.get("processes") or [])
        if isinstance(item, dict) and _display_value(item.get("name"), default="") in target_names
    ]
    if not candidates:
        return None
    return sorted(
        candidates,
        key=lambda item: (
            0 if _display_value(item.get("status"), default="").strip().lower() == "online" else 1,
            int(item.get("restartCount") or 0),
        ),
    )[0]


def _parse_agent_repo_state(output: str) -> dict[str, Any]:
    normalized = str(output or "").strip()
    if normalized == "repo_missing":
        return {
            "available": False,
            "reason": "repo_missing",
            "head": "",
            "originMain": "",
            "branch": "",
            "packageVersion": "",
            "originPackageVersion": "",
            "latest": False,
        }

    values: dict[str, str] = {}
    for line in normalized.splitlines():
        matched = _AGENT_GIT_KV_PATTERN.match(line.strip())
        if not matched:
            continue
        values[matched.group(1)] = matched.group(2).strip()

    head = values.get("HEAD", "")
    origin_main = values.get("ORIGIN_MAIN", "")
    branch = values.get("BRANCH", "")
    package_version = values.get("PKG_VERSION", "")
    origin_package_version = values.get("ORIGIN_PKG_VERSION", "")
    return {
        "available": bool(head or origin_main or branch),
        "reason": "ok" if head or origin_main or branch else "parse_failed",
        "head": head,
        "originMain": origin_main,
        "branch": branch,
        "packageVersion": package_version,
        "originPackageVersion": origin_package_version,
        "latest": bool(head and origin_main and head == origin_main and branch == "main"),
    }


def _parse_agent_installer_response(output: str) -> dict[str, Any] | None:
    # 접수와 완료는 공통 설치기의 단일 JSON 응답으로만 판정한다.
    try:
        value = json.loads(str(output or ""))
    except (ValueError, TypeError):
        return None
    return value if isinstance(value, dict) else None


def _parse_agent_installer_result(result: dict[str, Any]) -> dict[str, Any] | None:
    # sudo 안내는 stderr에 있어도 정상 명령을 실패시키지 않는다. 영수증은 stdout 전체 하나만 검증한다.
    if "stdout" in result:
        output = result["stdout"]
        if not isinstance(output, str):
            return None
    else:
        # 분리 출력이 없는 기존 provider와 mock만 기존 output 계약을 읽는다.
        output = result.get("output", "")
    return _parse_agent_installer_response(output)


def _agent_installer_release_valid(value: dict[str, Any], *, allow_unknown_version: bool = False) -> bool:
    version = value.get("version")
    return bool(
        (isinstance(version, str) and re.fullmatch(r"\d+\.\d+\.\d+", version)
         or allow_unknown_version and "version" in value and version is None)
        and isinstance(value.get("revision"), str)
        and _AGENT_UPDATE_REVISION_PATTERN.fullmatch(value["revision"])
    )


def _format_agent_installer_retry_at(value: Any) -> str:
    # 설치기는 밀리초 단위 UTC로 재접수 가능 시각을 보낸다.
    # 배포 시간대로 변환해 국가별 운영자가 각자 현지 시각으로 같은 재시도 시점을 확인하게 한다.
    if not isinstance(value, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z", value,
    ):
        return ""
    profile = get_deployment_profile()
    try:
        retry_at = datetime.fromisoformat(value).astimezone(profile.timezone)
    except (ValueError, OverflowError):
        return ""
    return f"{retry_at:%Y-%m-%d %H:%M:%S} {profile.timezone_label}"


def _format_agent_installer_errors(installer: dict[str, Any]) -> list[str]:
    lines = []
    if installer.get("error"):
        lines.append(f"• 설치기 오류: `{_display_value(installer['error'], default='미확인')}`")
    # 성공 전에 발생한 일시 오류를 실패처럼 표시하지 않고 진단 코드만 출력한다.
    phase = installer.get("phase")
    confirm_error = installer.get("lastConfirmError")
    if (isinstance(phase, str) and phase in _AGENT_INSTALLER_FAILURE_PHASES
        and isinstance(confirm_error, str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,100}", confirm_error)):
        lines.append(f"• 마지막 확정 검증 오류: `{confirm_error}`")
    return lines


def _agent_installer_preflight_state(result: dict[str, Any]) -> str:
    # 확인된 미설치/구형 응답과 sudo 권한 오류만 관리자 배치를 허용한다.
    exit_status = result.get("exitStatus")
    if type(exit_status) is not int or result.get("reason") == "timeout":
        return "unknown"
    value = _parse_agent_installer_result(result)
    if result.get("ok") is True and exit_status == 0 and value:
        if value.get("setupReady") is True:
            return "ready"
        if value.get("installerMissing") is True or value.get("setupReady") is False:
            return "setup"
        if "setupReady" not in value and isinstance(value.get("phase"), str) and value["phase"] in {
            "idle", "queued", "preparing", "prepared", "armed", "activating", "trial",
            "committing", "committed", "rolling_back", "rolled_back", "rollback_failed",
            "failed", "prepare_failed", "already_latest",
        }:
            return "setup"
    if result.get("ok") is False and exit_status == 1:
        output = str(result.get("output") or "").lower()
        if re.search(
            r"(?:^|\n)(?:sudo: (?:a password is required|a terminal is required to read the password|"
            r"no tty present and no askpass program specified)|(?:sudo: )?sorry, user [^\n]+ "
            r"is not allowed to execute|(?:sudo: )?[^\n]+ is not in the sudoers file)",
            output,
        ):
            return "setup"
    return "unknown"


def _read_box_runtime_state(
    device_name: str,
    *,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
) -> dict[str, Any]:
    device_info, ssh_state, client = _open_device_ssh_for_update(
        device_name,
        resend_ssh_open=resend_ssh_open,
        ssh_open_budget=ssh_open_budget,
    )
    state: dict[str, Any] = {
        "device": _build_device_snapshot(device_name, device_info),
        "ssh": ssh_state,
        "process": None,
    }
    if client is None:
        return state

    try:
        pm2_result = _run_remote_ssh_command(
            client,
            command=_PM2_JLIST_COMMAND,
            timeout_sec=max(12, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
        )
    finally:
        client.close()

    state["pm2"] = pm2_result
    state["process"] = _select_pm2_process(_display_value(pm2_result.get("output"), default=""), _BOX_PM2_NAMES)
    return state


def _read_agent_runtime_state(
    device_name: str,
    *,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
    update_request_id: str | None = None,
    recover_stale_ssh: bool = False,
) -> dict[str, Any]:
    if recover_stale_ssh:
        # 전용 순회도 기존 스토리지 점검과 같은 터널 복구와 활성 연결 보호를 유지한다.
        probe, device_info, connection = _connect_runtime_probe(device_name, "agent", resend_ssh_open=resend_ssh_open)
        ssh_state = probe.get("ssh") or {"ready": False, "reason": "ssh_not_ready"}
        client = connection.get("client") if connection.get("ok") else None
    else:
        device_info, ssh_state, client = _open_device_ssh_for_update(
            device_name, resend_ssh_open=resend_ssh_open, ssh_open_budget=ssh_open_budget,
        )
    state: dict[str, Any] = {
        "device": _build_device_snapshot(device_name, device_info),
        "ssh": ssh_state,
        "process": None,
        "installerStatus": {"available": None, "reason": "ssh_not_ready" if not ssh_state.get("ready") else "unknown"},
        "repo": {
            "available": False,
            "reason": "ssh_not_ready" if not ssh_state.get("ready") else "unknown",
            "head": "",
            "originMain": "",
            "branch": "",
            "packageVersion": "",
            "originPackageVersion": "",
            "latest": False,
        },
    }
    if client is None:
        return state

    try:
        if isinstance(update_request_id, str) and _AGENT_UPDATE_REQUEST_PATTERN.fullmatch(update_request_id):
            # 완료 poll은 영수증부터 읽는다. 준비 중에는 PM2와 Git 조회를 반복하지 않는다.
            installer_result = _run_remote_ssh_command(
                client,
                command=_AGENT_INSTALLER_STATUS_COMMAND + update_request_id,
                timeout_sec=max(12, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
            )
            state["installerCommand"] = installer_result
            installer = _parse_agent_installer_result(installer_result) if installer_result.get("ok") else None
            state["installer"] = installer
            matching = isinstance(installer, dict) and installer.get("request") == update_request_id
            phase = installer.get("phase") if matching and isinstance(installer.get("phase"), str) else ""
            terminal = matching and (
                phase in _AGENT_INSTALLER_FAILURE_PHASES
                or phase in {"committed", "already_latest"} and _agent_installer_release_valid(installer)
            )
            if not terminal:
                return state
        pm2_result = _run_remote_ssh_command(
            client,
            command=_PM2_JLIST_COMMAND,
            timeout_sec=max(12, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
        )
        repo_result = _run_remote_ssh_command(
            client,
            command=_AGENT_GIT_STATUS_COMMAND,
            timeout_sec=max(20, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
        )
        if update_request_id is None:
            # 요청 ID가 없는 재조회도 같은 SSH 연결에서 활성 설치 요청을 확인한다.
            installer_result = _run_remote_ssh_command(
                client,
                command=_AGENT_INSTALLER_ACTIVE_STATUS_COMMAND,
                timeout_sec=max(12, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
            )
            state["installerCommand"] = installer_result
            installer = _parse_agent_installer_result(installer_result) if installer_result.get("ok") else None
            if installer == {"installerMissing": True}:
                state["installerStatus"] = {"available": False, "reason": "installer_missing"}
            elif (
                isinstance(installer, dict)
                and isinstance(installer.get("phase"), str)
                and (
                    "request" not in installer
                    or isinstance(installer["request"], str) and _AGENT_UPDATE_REQUEST_PATTERN.fullmatch(installer["request"])
                )
            ):
                state["installer"] = installer
                state["installerStatus"] = {"available": True, "reason": "ready"}
            else:
                # 미설치와 조회 실패를 구분하고 기존 PM2와 repo 결과는 유지한다.
                state["installerStatus"] = {"available": None, "reason": "status_unavailable"}
    finally:
        client.close()

    state["pm2"] = pm2_result
    state["repoCommand"] = repo_result
    state["process"] = _select_pm2_process(_display_value(pm2_result.get("output"), default=""), _AGENT_PM2_NAMES)
    if repo_result.get("ok"):
        state["repo"] = _parse_agent_repo_state(_display_value(repo_result.get("output"), default=""))
    else:
        state["repo"] = {
            "available": False,
            "reason": _display_value(repo_result.get("reason"), default="repo_check_failed"),
            "head": "",
            "originMain": "",
            "branch": "",
            "packageVersion": "",
            "originPackageVersion": "",
            "latest": False,
        }
    return state


def _format_pm2_process_line(process: dict[str, Any] | None, fallback: str) -> str:
    if not isinstance(process, dict):
        return fallback
    name = _display_value(process.get("name"), default="미확인")
    status = _display_value(process.get("status"), default="미확인") or "미확인"
    version = _display_value(process.get("version"), default="")
    parts = [name, status]
    if version:
        parts.append(f"v{version}")
    return " / ".join(parts)


def _format_agent_repo_line(repo: dict[str, Any]) -> str:
    if not repo.get("available"):
        reason = _display_value(repo.get("reason"), default="확인 불가")
        return f"확인 불가 ({reason})"
    head = _display_value(repo.get("head"), default="")
    origin_main = _display_value(repo.get("originMain"), default="")
    branch = _display_value(repo.get("branch"), default="")
    package_version = _display_value(repo.get("packageVersion"), default="")
    origin_package_version = _display_value(repo.get("originPackageVersion"), default="")
    parts = [f"branch `{branch or '미확인'}`"]
    if package_version:
        parts.append(f"pkg `{package_version}`")
    if origin_package_version and origin_package_version != package_version:
        parts.append(f"origin pkg `{origin_package_version}`")
    if head:
        parts.append(f"head `{head[:7]}`")
    if origin_main:
        parts.append(f"origin/main `{origin_main[:7]}`")
    parts.append("latest" if repo.get("latest") else "outdated")
    return " / ".join(parts)


def _resolve_agent_runtime_version(agent_runtime: dict[str, Any]) -> str:
    process = agent_runtime.get("process") if isinstance(agent_runtime.get("process"), dict) else {}
    repo = agent_runtime.get("repo") if isinstance(agent_runtime.get("repo"), dict) else {}
    for version in (
        _display_value(repo.get("packageVersion"), default=""),
        _display_value((process or {}).get("version"), default=""),
    ):
        if version:
            return version
    return ""


def _parse_semver_parts(version: str | None) -> tuple[int, int, int] | None:
    raw = str(version or "").strip()
    matched = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)", raw)
    if not matched:
        return None
    return int(matched.group(1)), int(matched.group(2)), int(matched.group(3))


def _describe_agent_box_update_gate(agent_runtime: dict[str, Any]) -> dict[str, Any]:
    process = agent_runtime.get("process") if isinstance(agent_runtime.get("process"), dict) else {}
    repo = agent_runtime.get("repo") if isinstance(agent_runtime.get("repo"), dict) else {}
    candidates = (
        ("repo", _display_value(repo.get("packageVersion"), default="")),
        ("pm2", _display_value((process or {}).get("version"), default="")),
    )
    selected_source = ""
    selected_version = ""
    selected_parts: tuple[int, int, int] | None = None
    for source, version in candidates:
        parts = _parse_semver_parts(version)
        if parts is None:
            continue
        selected_source = source
        selected_version = version
        selected_parts = parts
        break

    minimum_text = ".".join(str(part) for part in _AGENT_MINIMUM_FOR_BOX_UPDATE)
    if selected_parts is None:
        return {
            "ok": False,
            "version": "",
            "source": "",
            "reason": "에이전트 버전을 확인하지 못했어. 먼저 에이전트 2.0 이상으로 올려줘",
            "minimumVersion": minimum_text,
        }
    if selected_parts < _AGENT_MINIMUM_FOR_BOX_UPDATE:
        return {
            "ok": False,
            "version": selected_version,
            "source": selected_source,
            "reason": f"에이전트 {selected_version}라서 박스 업데이트를 막았어. 먼저 에이전트 2.0 이상으로 올려줘",
            "minimumVersion": minimum_text,
        }
    return {
        "ok": True,
        "version": selected_version,
        "source": selected_source,
        "reason": f"에이전트 {selected_version} 확인돼서 박스 업데이트 진행 가능해",
        "minimumVersion": minimum_text,
    }


def _wait_for_box_update_completion(
    device_name: str,
    target_version: str,
    *,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
) -> dict[str, Any]:
    deadline = time.monotonic() + _BOX_UPDATE_WAIT_TIMEOUT_SEC
    attempts = 0
    last_state: dict[str, Any] = {}
    while True:
        attempts += 1
        last_state = _read_box_runtime_state(
            device_name,
            resend_ssh_open=resend_ssh_open,
            ssh_open_budget=ssh_open_budget,
        )
        process = last_state.get("process") if isinstance(last_state.get("process"), dict) else {}
        status = _display_value((process or {}).get("status"), default="").strip().lower()
        version = _display_value((process or {}).get("version"), default="")
        if status == "online" and version == target_version:
            return {
                "ok": True,
                "status": "completed",
                "attempts": attempts,
                "observedVersion": version,
                "observedStatus": status,
                "runtime": last_state,
            }
        if time.monotonic() >= deadline:
            break
        time.sleep(_UPDATE_POLL_INTERVAL_SEC)

    process = last_state.get("process") if isinstance(last_state.get("process"), dict) else {}
    return {
        "ok": False,
        "status": "timed_out",
        "attempts": attempts,
        "observedVersion": _display_value((process or {}).get("version"), default=""),
        "observedStatus": _display_value((process or {}).get("status"), default=""),
        "runtime": last_state,
    }


def _wait_for_agent_update_completion(
    device_name: str,
    *,
    baseline_runtime: dict[str, Any] | None = None,
    update_request_id: str | None = None,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
) -> dict[str, Any]:
    deadline = time.monotonic() + _AGENT_UPDATE_WAIT_TIMEOUT_SEC
    attempts = 0
    last_state: dict[str, Any] = {}
    if not isinstance(update_request_id, str) or not _AGENT_UPDATE_REQUEST_PATTERN.fullmatch(update_request_id):
        return {"ok": False, "status": "invalid_request", "attempts": 0, "runtime": {}}
    while True:
        attempts += 1
        last_state = _read_agent_runtime_state(
            device_name,
            resend_ssh_open=resend_ssh_open,
            ssh_open_budget=ssh_open_budget,
            update_request_id=update_request_id,
        )
        process = last_state.get("process") if isinstance(last_state.get("process"), dict) else {}
        status = _display_value((process or {}).get("status"), default="").strip().lower()
        current_version = _resolve_agent_runtime_version(last_state)
        installer = last_state.get("installer")
        installer = installer if isinstance(installer, dict) else {}
        phase = installer.get("phase") if isinstance(installer.get("phase"), str) else ""
        # 이전 PID나 버전의 online은 성공 근거가 아니다. 같은 요청의 확정만 인정한다.
        matching_request = installer.get("request") == update_request_id
        if matching_request and phase in {"committed", "already_latest"} and _agent_installer_release_valid(installer):
            return {
                "ok": True,
                "status": "completed",
                "attempts": attempts,
                "observedStatus": status,
                "observedVersion": installer["version"],
                "installer": installer,
                "runtime": last_state,
            }
        if matching_request and phase in _AGENT_INSTALLER_FAILURE_PHASES:
            return {
                "ok": False,
                "status": phase,
                "attempts": attempts,
                "observedStatus": status,
                "observedVersion": current_version,
                "installer": installer,
                "runtime": last_state,
            }
        if time.monotonic() >= deadline:
            break
        time.sleep(_UPDATE_POLL_INTERVAL_SEC)

    process = last_state.get("process") if isinstance(last_state.get("process"), dict) else {}
    return {
        "ok": False,
        "status": "timed_out",
        "attempts": attempts,
        "observedStatus": _display_value((process or {}).get("status"), default=""),
        "observedVersion": _display_value((process or {}).get("version"), default=""),
        "installer": installer if matching_request else {},
        "runtime": last_state,
    }


def _parse_device_power_off_precheck(output: str) -> dict[str, Any]:
    lines = [line.strip() for line in str(output or "").splitlines() if line.strip()]
    if not lines:
        return {
            "ok": False,
            "reason": "poweroff_precheck_empty",
            "commandPath": "",
            "sudoPrefix": "",
            "command": "",
            "commandLabel": "",
        }

    values: dict[str, str] = {}
    for line in lines:
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()

    command_path = values.get("COMMAND_PATH", "")
    sudo_prefix = values.get("SUDO_PREFIX", "")
    if not command_path:
        reason = lines[-1]
        return {
            "ok": False,
            "reason": reason or "poweroff_precheck_failed",
            "commandPath": "",
            "sudoPrefix": "",
            "command": "",
            "commandLabel": "",
        }

    if cs.DEVICE_POWER_OFF_COMMAND:
        actual_command = cs.DEVICE_POWER_OFF_COMMAND
        command_label = "custom"
    elif command_path.endswith("/shutdown"):
        actual_command = f"{sudo_prefix}{command_path} -h now"
        command_label = "shutdown"
    else:
        actual_command = f"{sudo_prefix}{command_path}"
        command_label = "poweroff"

    return {
        "ok": True,
        "reason": "ok",
        "commandPath": command_path,
        "sudoPrefix": sudo_prefix,
        "command": actual_command,
        "commandLabel": command_label,
    }


def _build_device_power_off_dispatch_command(actual_command: str) -> str:
    delayed_command = f"sleep {_DEVICE_POWER_OFF_DISPATCH_DELAY_SEC}; {actual_command}"
    # SSH 세션이 끊기기 전에 wrapper가 먼저 종료되도록 실제 전원 종료는 백그라운드로 예약해.
    return (
        "bash -lc "
        + shlex.quote(
            "nohup sh -c "
            + shlex.quote(delayed_command)
            + f" >{_DEVICE_POWER_OFF_LOG_PATH} 2>&1 < /dev/null & echo poweroff_scheduled"
        )
    )


def _prepare_device_power_off_command(client: Any) -> dict[str, Any]:
    if cs.DEVICE_POWER_OFF_COMMAND:
        return {
            "ok": True,
            "reason": "custom_command",
            "commandPath": "",
            "sudoPrefix": "",
            "command": cs.DEVICE_POWER_OFF_COMMAND,
            "commandLabel": "custom",
            "result": {
                "ok": True,
                "exitStatus": 0,
                "output": "custom_command",
                "reason": "",
            },
        }

    result = _run_remote_ssh_command(
        client,
        command=_DEVICE_POWER_OFF_PRECHECK_COMMAND,
        timeout_sec=max(10, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
    )
    parsed = _parse_device_power_off_precheck(_display_value(result.get("output"), default=""))
    parsed["result"] = result
    if not result.get("ok"):
        parsed["ok"] = False
        parsed["reason"] = parsed.get("reason") or _display_value(result.get("reason"), default="poweroff_precheck_failed")
    return parsed


def _wait_for_device_power_off_completion(device_name: str) -> dict[str, Any]:
    deadline = time.monotonic() + _DEVICE_POWER_OFF_WAIT_TIMEOUT_SEC
    attempts = 0
    last_device: dict[str, Any] | None = None
    last_ping: dict[str, Any] | None = None
    while True:
        attempts += 1
        try:
            last_device = _get_mda_device_detail(device_name)
        except Exception:
            last_device = None
        try:
            last_ping = _send_mda_device_ping(device_name)
        except Exception as exc:
            last_ping = {
                "status": False,
                "message": type(exc).__name__,
            }
        device_payload = last_device if isinstance(last_device, dict) else {}
        agent_connected = bool(device_payload.get("isConnected"))
        device_connected = bool(device_payload.get("deviceIsConnected"))
        ping_ok = bool((last_ping or {}).get("status"))
        # 종료 직후 MDA 상태가 잠깐 남을 수 있어서 agent/device 상태와 ping이 같이 꺼졌는지 본다.
        if isinstance(last_device, dict) and not agent_connected and not device_connected and not ping_ok:
            return {
                "ok": True,
                "status": "completed",
                "attempts": attempts,
                "device": _build_device_snapshot(device_name, last_device),
                "ping": last_ping,
            }
        if time.monotonic() >= deadline:
            break
        time.sleep(_DEVICE_POWER_OFF_POLL_INTERVAL_SEC)

    return {
        "ok": False,
        "status": "timed_out",
        "attempts": attempts,
        "device": _build_device_snapshot(device_name, last_device),
        "ping": last_ping,
    }


def _dispatch_device_agent_install_script(
    device_name: str,
    *,
    resend_ssh_open: bool = True,
    ssh_open_budget: _DeviceSshOpenBudget | None = None,
) -> dict[str, Any]:
    device_info, ssh_state, client = _open_device_ssh_for_update(
        device_name,
        resend_ssh_open=resend_ssh_open,
        ssh_open_budget=ssh_open_budget,
    )
    dispatch_payload: dict[str, Any] = {
        "affected": 0,
        "status": False,
        "message": "",
        "method": "ssh_install_script",
        "device": _build_device_snapshot(device_name, device_info),
        "ssh": ssh_state,
        "command": "safe_agent.js update --version latest",
    }
    if client is None:
        dispatch_payload["message"] = (
            f"SSH로 install-agent 스크립트를 실행할 수 없어 (`{_display_value(ssh_state.get('reason'), default='unknown')}`)"
        )
        return dispatch_payload

    try:
        preflight = _run_remote_ssh_command(
            client,
            command=_AGENT_INSTALLER_ACTIVE_STATUS_COMMAND,
            timeout_sec=max(12, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
        )
        dispatch_payload["setupPreflight"] = preflight
        readiness = _agent_installer_preflight_state(preflight)
        if readiness == "unknown":
            _log_agent_installer_failure(device_name, "preflight", preflight, reason="invalid_installer_status")
            dispatch_payload["message"] = "공통 설치기 준비 상태를 명확히 확인하지 못해 변경을 멈췄어"
            return dispatch_payload
        if readiness == "setup":
            password = cs.DEVICE_SSH_PASSWORD
            if not isinstance(password, str) or not password or any(value in password for value in ("\n", "\r", "\0")):
                dispatch_payload["message"] = "공통 설치기 최초 설정에 필요한 관리자 인증정보가 없어"
                return dispatch_payload
            setup_result = _run_remote_ssh_command(
                client,
                command=_AGENT_INSTALLER_SETUP_COMMAND,
                timeout_sec=_AGENT_INSTALL_SCRIPT_TIMEOUT_SEC,
                mutation=True,
                stdin_text=password + "\n",
            )
            dispatch_payload["setup"] = setup_result
            setup_receipt = _parse_agent_installer_result(setup_result)
            if not (
                setup_result.get("ok") is True and type(setup_result.get("exitStatus")) is int
                and setup_result["exitStatus"] == 0
                and setup_receipt and set(setup_receipt) == {"phase", "setupReady", "cli"}
                and setup_receipt.get("phase") == "ready" and setup_receipt.get("setupReady") is True
                and setup_receipt.get("cli") == _AGENT_INSTALLER_CLI
            ):
                _log_agent_installer_failure(device_name, "setup", setup_result, reason="invalid_setup_receipt")
                dispatch_payload["message"] = "공통 설치기 최초 설정을 확인하지 못해 업데이트를 요청하지 않았어"
                return dispatch_payload
        # setup 이후 업데이트는 정확히 한 번만 보낸다. 실패/불명확 응답 뒤 재배치하지 않는다.
        install_result = _run_remote_ssh_command(
            client,
            command=_AGENT_INSTALL_SCRIPT_COMMAND,
            timeout_sec=_AGENT_INSTALL_SCRIPT_TIMEOUT_SEC,
            mutation=True,
        )
    finally:
        client.close()

    dispatch_payload["result"] = install_result
    receipt = _parse_agent_installer_result(install_result) if install_result.get("ok") else None
    queued = bool(
        receipt and receipt.get("accepted") is True and receipt.get("phase") == "queued"
        and isinstance(receipt.get("request"), str) and _AGENT_UPDATE_REQUEST_PATTERN.fullmatch(receipt["request"])
    )
    already_latest = bool(
        receipt and receipt.get("accepted") is False and receipt.get("needsUpdate") is False
        and receipt.get("phase") == "already_latest" and _agent_installer_release_valid(receipt)
    )
    retry_at = ""
    if (receipt and receipt.get("accepted") is False and receipt.get("needsUpdate") is True
        and receipt.get("phase") == "retry_deferred"
        and _agent_installer_release_valid(receipt, allow_unknown_version=True)):
        retry_at = _format_agent_installer_retry_at(receipt.get("retryAt"))
    dispatch_payload["status"] = queued or already_latest
    dispatch_payload["affected"] = 1 if queued else 0
    if queued or already_latest:
        dispatch_payload["receipt"] = receipt
        dispatch_payload["phase"] = receipt["phase"]
        dispatch_payload["requestId"] = receipt.get("request")
        dispatch_payload["message"] = "공통 설치기 업데이트 요청 접수, 확정 대기 중" if queued else "공통 설치기에서 이미 최신 버전임을 확인했어"
    elif retry_at:
        # 설치기가 현재 리비전의 재시도를 제한한 정상 응답이다.
        # 새 설치 요청 ID가 없으므로 접수 상태와 작업 건수는 초기값을 유지한다.
        dispatch_payload["receipt"] = receipt
        dispatch_payload["phase"] = "retry_deferred"
        dispatch_payload["message"] = f"재시도 가능 시각 `{retry_at}`"
    else:
        reason = _display_value(install_result.get("reason"), default="unknown") if not install_result.get("ok") else "invalid_installer_receipt"
        _log_agent_installer_failure(device_name, "update", install_result, reason=reason)
        dispatch_payload["message"] = (
            f"install-agent 요청 접수 실패 (`{reason}`)"
        )
    return dispatch_payload


def _render_device_update_status_result(
    *,
    device_name: str,
    device_info: dict[str, Any] | None,
    latest_box_version: str,
    box_runtime: dict[str, Any],
    agent_runtime: dict[str, Any],
) -> str:
    snapshot = _build_device_snapshot(device_name, device_info)
    lines = _build_device_header_lines(
        title="*장비 업데이트 상태*",
        device_name=device_name,
        device_info=snapshot,
    )
    if not device_info:
        lines.append("• 결과: *확인 불가*")
        lines.append("• 안내: MDA에서 장비를 찾지 못했어")
        return "\n".join(lines)

    lines.append(f"• MDA 연결: *{_connection_label(bool(snapshot.get('isConnected')))}*")
    lines.append(f"• MDA 박스 버전: `{_display_value(snapshot.get('version'), default='미확인')}`")
    lines.append(f"• 최신 박스 버전: `{latest_box_version or '미확인'}`")

    box_ssh = box_runtime.get("ssh") if isinstance(box_runtime.get("ssh"), dict) else {}
    if not box_ssh.get("ready"):
        lines.append(f"• 런타임 박스 상태: SSH 확인 불가 (`{_display_value(box_ssh.get('reason'), default='unknown')}`)")
    else:
        lines.append(
            f"• 런타임 박스 상태: `{_format_pm2_process_line(box_runtime.get('process'), 'mommybox-v2 미감지')}`"
        )

    agent_ssh = agent_runtime.get("ssh") if isinstance(agent_runtime.get("ssh"), dict) else {}
    if not agent_ssh.get("ready"):
        lines.append(f"• 런타임 에이전트 상태: SSH 확인 불가 (`{_display_value(agent_ssh.get('reason'), default='unknown')}`)")
    else:
        lines.append(
            f"• 런타임 에이전트 상태: `{_format_pm2_process_line(agent_runtime.get('process'), 'mommybox-agent 미감지')}`"
        )
        repo = agent_runtime.get("repo") if isinstance(agent_runtime.get("repo"), dict) else {}
        lines.append(f"• 에이전트 repo 상태: `{_format_agent_repo_line(repo)}`")
    installer = agent_runtime.get("installer") if isinstance(agent_runtime.get("installer"), dict) else {}
    installer_status = agent_runtime.get("installerStatus") if isinstance(agent_runtime.get("installerStatus"), dict) else {}
    request_id = installer.get("request")
    if isinstance(request_id, str) and _AGENT_UPDATE_REQUEST_PATTERN.fullmatch(request_id):
        lines.append(f"• 자동 업데이트 요청: `{request_id}`")
        lines.append(f"• 자동 업데이트 상태: `{_display_value(installer.get('phase'), default='미확인')}`")
        lines.extend(_format_agent_installer_errors(installer))
    elif installer_status.get("available") is False:
        lines.append("• 자동 업데이트 요청: 없음 (안전 설치기 미설치)")
    elif installer_status.get("available") is True and isinstance(installer.get("phase"), str):
        lines.append("• 자동 업데이트 요청: 없음 (요청 기록 없음)")
    else:
        lines.append(f"• 자동 업데이트 상태: 미확인 (`{_display_value(installer_status.get('reason'), default='unknown')}`)")
    agent_gate = _describe_agent_box_update_gate(agent_runtime)
    lines.append(
        f"• 박스 업데이트 선행조건: *{'충족' if agent_gate.get('ok') else '미충족'}* | "
        f"{_display_value(agent_gate.get('reason'), default='미확인')}"
    )

    return "\n".join(lines)


def _build_device_update_started_notice(result_payload: dict[str, Any]) -> str:
    route = _display_value(result_payload.get("route"), default="")
    request_payload = result_payload.get("request") if isinstance(result_payload.get("request"), dict) else {}
    device_payload = result_payload.get("device") if isinstance(result_payload.get("device"), dict) else {}
    precheck_payload = result_payload.get("precheck") if isinstance(result_payload.get("precheck"), dict) else {}
    device_name = _display_value(
        device_payload.get("deviceName"),
        default=_display_value(request_payload.get("deviceName"), default="미확인"),
    )

    if route == "device_agent_update":
        current_agent_version = _resolve_agent_runtime_version(precheck_payload)
        lines = [
            "*장비 에이전트 업데이트 진행 중*",
            f"• 장비: `{device_name}`",
            f"• 현재 에이전트 버전: `{current_agent_version or '미확인'}`",
            "• 대상: `latest`",
            "• 안내: 업데이트 중이야. 완료되면 다시 알려줄게",
        ]
        return "\n".join(lines)

    if route == "device_power_off":
        lines = [
            "*장비 전원 종료 진행 중*",
            f"• 장비: `{device_name}`",
            "• 안내: 종료 명령은 보냈고 실제 오프라인 여부를 확인 중이야",
        ]
        return "\n".join(lines)

    requested_version = _display_value(request_payload.get("requestedVersion"), default="")
    current_box_version = _display_value(device_payload.get("version"), default="")
    lines = [
        "*장비 박스 업데이트 진행 중*",
        f"• 장비: `{device_name}`",
        f"• 현재 박스 버전: `{current_box_version or '미확인'}`",
        f"• 대상 박스 버전: `{requested_version or '미확인'}`",
        "• 안내: 업데이트 중이야. 완료되면 다시 알려줄게",
    ]
    return "\n".join(lines)


def _latest_box_version_for_update(*, safe_automatic: bool) -> dict[str, Any]:
    # 미국 자동 순회의 계획과 실행에서 동일한 공개 V2 릴리즈를 선택한다.
    if safe_automatic:
        return _get_mda_latest_device_version(visible_major=2)
    return _get_mda_latest_device_version()


def _is_forward_v2_box_update(process: Mapping[str, Any], latest_version: str) -> bool:
    current_parts = _parse_semver_parts(process.get("version"))
    latest_parts = _parse_semver_parts(latest_version)
    return (
        _display_value(process.get("status"), default="").strip().lower() == "online"
        and current_parts is not None
        and latest_parts is not None
        and current_parts[0] == latest_parts[0] == 2
        and current_parts < latest_parts
    )


def _can_refresh_connected_box_state(state: _IdleAssessment) -> bool:
    return (
        state.reason == "device_not_standby"
        and state.status == "CONNECTED"
        and state.is_recording is False
        and state.is_uploading is False
    )


def _confirm_fresh_box_update_idle(device_name: str) -> str:
    """직전 ping 이후 새로 확인한 MDA 상태에서만 업데이트를 허용한다."""

    try:
        previous = _assess_mda_device_idle(
            _get_mda_device_detail(device_name),
            expected_device=device_name,
            max_age_sec=None,
        )
        # 재접속 직후 CONNECTED는 대기 보고가 오기 전 상태다. 이 경우 ping만 먼저 허용한다.
        awaiting_standby = _can_refresh_connected_box_state(previous)
        if not previous.ok and not awaiting_standby:
            return previous.reason
        last_updated_epoch = previous.updated_epoch
        if last_updated_epoch is None:
            return "device_state_timestamp_invalid"
        if _send_mda_device_ping(device_name).get("status") is not True:
            return "device_ping_failed"

        deadline = time.monotonic() + _BOX_UPDATE_IDLE_REFRESH_TIMEOUT_SEC
        while time.monotonic() < deadline:
            current = _assess_mda_device_idle(
                _get_mda_device_detail(device_name),
                expected_device=device_name,
                max_age_sec=_BOX_UPDATE_IDLE_REFRESH_TIMEOUT_SEC,
            )
            if awaiting_standby and _can_refresh_connected_box_state(current):
                # 상태 조회가 앱 응답보다 먼저 끝날 수 있다. CONNECTED인 동안은 전송 없이 기다린다.
                if current.updated_epoch is None:
                    return "device_state_timestamp_invalid"
                last_updated_epoch = max(last_updated_epoch, current.updated_epoch)
            elif current.updated_epoch is not None and current.updated_epoch > last_updated_epoch:
                if time.monotonic() >= deadline:
                    break
                return "" if current.ok else current.reason
            elif not current.ok and current.reason != "device_state_stale":
                return current.reason
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(1, remaining))
    except (RuntimeError, OSError, ValueError):
        return "device_state_refresh_failed"
    return "device_ping_state_not_refreshed"


def _request_device_box_update(
    question: str,
    device_name: str | None = None,
    on_dispatched: _DeviceUpdateDispatchNoticeFn | None = None,
    *,
    resend_ssh_open: bool = True,
    safe_automatic: bool = False,
    require_fresh_idle: bool = False,
) -> tuple[str, dict[str, Any]]:
    normalized_device_name = _resolve_update_device_name(question, device_name)
    if _extract_requested_update_version(question):
        raise ValueError("박스 업데이트는 최신만 지원해. 예: `MB2-C00419 박스 업데이트`")

    device_info = _get_mda_device_detail(normalized_device_name)
    latest_device_version = _latest_box_version_for_update(safe_automatic=safe_automatic)
    latest_version = _display_value(latest_device_version.get("versionName"), default="")
    snapshot = _build_device_snapshot(normalized_device_name, device_info)
    # 명시적으로 재전송을 끈 호출만 precheck와 완료 poll이 예산을 공유한다.
    ssh_open_budget = (
        None if resend_ssh_open else _DeviceSshOpenBudget()
    )
    ssh_options = (
        {}
        if resend_ssh_open
        else {
            "resend_ssh_open": False,
            "ssh_open_budget": ssh_open_budget,
        }
    )
    precheck_runtime = _read_box_runtime_state(
        normalized_device_name,
        **ssh_options,
    )
    agent_runtime = _read_agent_runtime_state(
        normalized_device_name,
        **ssh_options,
    )
    agent_gate = _describe_agent_box_update_gate(agent_runtime)
    payload: dict[str, Any] = {
        "route": "device_box_update",
        "source": "mda_graphql+ssh",
        "request": {
            "deviceName": normalized_device_name,
            "requestedVersion": latest_version,
            "silent": False,
        },
        "device": snapshot,
        "latestVersion": latest_version,
        "precheck": precheck_runtime,
        "agentPrecheck": agent_runtime,
        "agentGate": agent_gate,
        "dispatch": None,
        "wait": None,
    }

    lines = _build_device_header_lines(
        title="*장비 박스 업데이트*",
        device_name=normalized_device_name,
        device_info=snapshot,
    )
    if not device_info:
        lines.append("• 결과: *요청 불가*")
        lines.append("• 안내: MDA에서 장비를 찾지 못했어")
        return "\n".join(lines), payload

    lines.append(f"• MDA 연결: *{_connection_label(bool(snapshot.get('isConnected')))}*")
    lines.append(f"• 현재 박스 버전: `{_display_value(snapshot.get('version'), default='미확인')}`")
    lines.append(f"• 최신 박스 버전: `{latest_version or '미확인'}`")
    lines.append(
        f"• SSH 사전 확인: `{_format_pm2_process_line(precheck_runtime.get('process'), 'mommybox-v2 미감지')}`"
        if (precheck_runtime.get("ssh") or {}).get("ready")
        else f"• SSH 사전 확인: 불가 (`{_display_value(((precheck_runtime.get('ssh') or {}) if isinstance(precheck_runtime.get('ssh'), dict) else {}).get('reason'), default='unknown')}`)"
    )
    lines.append(
        f"• 에이전트 선행 확인: `{_format_pm2_process_line(agent_runtime.get('process'), 'mommybox-agent 미감지')}`"
        if (agent_runtime.get("ssh") or {}).get("ready")
        else f"• 에이전트 선행 확인: 불가 (`{_display_value(((agent_runtime.get('ssh') or {}) if isinstance(agent_runtime.get('ssh'), dict) else {}).get('reason'), default='unknown')}`)"
    )
    lines.append(f"• 선행조건 판정: *{'충족' if agent_gate.get('ok') else '미충족'}*")

    pre_process = precheck_runtime.get("process") if isinstance(precheck_runtime.get("process"), dict) else {}
    if (
        _display_value((pre_process or {}).get("status"), default="").strip().lower() == "online"
        and _display_value((pre_process or {}).get("version"), default="") == latest_version
    ):
        payload["wait"] = {"status": "already_latest", "ok": True, "runtime": precheck_runtime}
        lines.append("• 결과: *생략*")
        lines.append("• 안내: 이미 최신 박스 버전으로 실행 중이야")
        return "\n".join(lines), payload

    if not snapshot.get("isConnected"):
        lines.append("• 결과: *요청 불가*")
        lines.append("• 안내: 장비 agent 연결이 끊겨 있어. 장비 온라인 상태를 먼저 확인해")
        return "\n".join(lines), payload

    if not agent_gate.get("ok"):
        lines.append("• 결과: *요청 불가*")
        lines.append(f"• 안내: {_display_value(agent_gate.get('reason'), default='에이전트 2.0 이상이 필요해')}")
        lines.append(f"• 조치: 먼저 `{normalized_device_name} 에이전트 업데이트`를 실행해")
        return "\n".join(lines), payload

    if safe_automatic and not _is_forward_v2_box_update(pre_process, latest_version):
        payload["wait"] = {"ok": False, "status": "runtime_deferred"}
        lines.append("• 결과: *업데이트 보류*")
        lines.append("• 안내: 현재 앱이 정상 실행 중인 이전 V2 버전인지 확인해줘")
        return "\n".join(lines), payload

    # 국가별 릴리즈 조건과 별개로 자동 순회는 명령을 보내기 직전에 앱의 유휴 상태를 확인한다.
    if require_fresh_idle or safe_automatic:
        idle_reason = _confirm_fresh_box_update_idle(normalized_device_name)
        if idle_reason:
            payload["wait"] = {"ok": False, "status": "idle_deferred", "reason": idle_reason}
            lines.append("• 결과: *업데이트 보류*")
            lines.append("• 안내: 장비의 최근 유휴 상태를 확인하지 못했어")
            return "\n".join(lines), payload

    dispatch_result = _update_mda_device_box(normalized_device_name, version=latest_version, silent=False)
    payload["dispatch"] = dispatch_result
    if not dispatch_result.get("status"):
        lines.append("• 결과: *요청 실패*")
        lines.append(f"• MDA 응답: {_display_value(dispatch_result.get('message'), default='미확인')}")
        return "\n".join(lines), payload

    if on_dispatched is not None:
        on_dispatched(_build_device_update_started_notice(payload))

    wait_result = _wait_for_box_update_completion(
        normalized_device_name,
        latest_version,
        **ssh_options,
    )
    payload["wait"] = wait_result
    wait_runtime = wait_result.get("runtime") if isinstance(wait_result.get("runtime"), dict) else {}
    lines.append("• MDA 응답: 업데이트 요청 전송 완료")
    lines.append(
        f"• SSH 완료 확인: `{_format_pm2_process_line(wait_runtime.get('process'), 'mommybox-v2 미감지')}`"
    )
    if wait_result.get("ok"):
        lines.append("• 결과: *완료*")
        lines.append(f"• 안내: SSH 기준 `mommybox-v2`가 최신 버전 `{latest_version}`로 online 상태야")
    else:
        lines.append("• 결과: *확인 필요*")
        lines.append(
            f"• 안내: {_BOX_UPDATE_WAIT_TIMEOUT_SEC}초 안에 최신 버전 online 상태까지는 못 봤어. `"
            f"{normalized_device_name} 업데이트 상태`나 `{normalized_device_name} pm2 상태`로 다시 확인해"
        )
    return "\n".join(lines), payload


def _request_device_agent_update(
    question: str,
    device_name: str | None = None,
    on_dispatched: _DeviceUpdateDispatchNoticeFn | None = None,
    *,
    resend_ssh_open: bool = True,
    prechecked_runtime: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    normalized_device_name = _resolve_update_device_name(question, device_name)
    if _extract_requested_update_version(question):
        raise ValueError("에이전트 업데이트는 최신만 지원해. 예: `MB2-C00419 에이전트 업데이트`")

    # 순회가 방금 확인한 같은 장비의 결과만 재사용하며 수동 요청의 기본 조회는 유지한다.
    if prechecked_runtime is not None:
        device_info = _merge_device_snapshot(normalized_device_name, {}, prechecked_runtime.get("device"))
    else:
        device_info = _get_mda_device_detail(normalized_device_name)
    snapshot = _build_device_snapshot(normalized_device_name, device_info)
    # 재전송 제한 호출만 precheck·dispatch·poll을 한 open 예산으로 묶는다.
    ssh_open_budget = (
        None if resend_ssh_open else _DeviceSshOpenBudget()
    )
    ssh_options = (
        {}
        if resend_ssh_open
        else {
            "resend_ssh_open": False,
            "ssh_open_budget": ssh_open_budget,
        }
    )
    precheck_runtime = prechecked_runtime if prechecked_runtime is not None else _read_agent_runtime_state(
        normalized_device_name, **ssh_options,
    )
    payload: dict[str, Any] = {
        "route": "device_agent_update",
        "source": "mda_graphql+ssh_install_script",
        "request": {
            "deviceName": normalized_device_name,
            "requestedVersion": "latest",
            "force": False,
        },
        "device": snapshot,
        "precheck": precheck_runtime,
        "dispatch": None,
        "wait": None,
    }

    lines = _build_device_header_lines(
        title="*장비 에이전트 업데이트*",
        device_name=normalized_device_name,
        device_info=snapshot,
    )
    if not device_info:
        lines.append("• 결과: *요청 불가*")
        lines.append("• 안내: MDA에서 장비를 찾지 못했어")
        return "\n".join(lines), payload

    lines.append(f"• MDA 연결: *{_connection_label(bool(snapshot.get('isConnected')))}*")
    lines.append(
        f"• SSH 사전 확인: `{_format_pm2_process_line(precheck_runtime.get('process'), 'mommybox-agent 미감지')}`"
        if (precheck_runtime.get("ssh") or {}).get("ready")
        else f"• SSH 사전 확인: 불가 (`{_display_value(((precheck_runtime.get('ssh') or {}) if isinstance(precheck_runtime.get('ssh'), dict) else {}).get('reason'), default='unknown')}`)"
    )
    pre_repo = precheck_runtime.get("repo") if isinstance(precheck_runtime.get("repo"), dict) else {}
    if pre_repo:
        lines.append(f"• 에이전트 repo 사전 확인: `{_format_agent_repo_line(pre_repo)}`")
    # 최신 여부도 공통 설치기가 판정해 박서만의 업데이트 우회를 없앤다.
    lines.append("• 실행 경로: `safe_agent.js update --version latest`")

    if not snapshot.get("isConnected"):
        lines.append("• 결과: *요청 불가*")
        lines.append("• 안내: 장비 agent 연결이 끊겨 있어. 장비 온라인 상태를 먼저 확인해")
        return "\n".join(lines), payload

    if prechecked_runtime is not None and not (precheck_runtime.get("ssh") or {}).get("ready"):
        lines.append("• 결과: *판단 보류*")
        lines.append("• 안내: 앞선 SSH 연결 확인이 실패해 설치 요청을 보내지 않았어")
        return "\n".join(lines), payload

    dispatch_result = _dispatch_device_agent_install_script(
        normalized_device_name,
        **ssh_options,
    )
    payload["dispatch"] = dispatch_result
    if dispatch_result.get("phase") == "retry_deferred":
        # 야간 순회가 wait에서 결과를 읽는다. 여기서 보류를 확정해 진행 알림과 폴링을 건너뛴다.
        payload["wait"] = {
            "status": "retry_deferred", "ok": False, "installer": dispatch_result["receipt"],
        }
        lines.append("• 결과: *업데이트 보류*")
        lines.append(f"• 안내: {dispatch_result['message']}")
        return "\n".join(lines), payload

    if not dispatch_result.get("status"):
        lines.append("• 결과: *요청 실패*")
        lines.append(f"• SSH 스크립트 결과: {_display_value(dispatch_result.get('message'), default='미확인')}")
        return "\n".join(lines), payload

    if dispatch_result.get("phase") == "already_latest":
        receipt = dispatch_result["receipt"]
        payload["wait"] = {"status": "already_latest", "ok": True, "installer": receipt, "runtime": precheck_runtime}
        lines.append("• 결과: *생략*")
        lines.append(f"• 안내: 공통 설치기에서 이미 최신 버전 `{receipt['version']}`임을 확인했어")
        return "\n".join(lines), payload

    if on_dispatched is not None:
        on_dispatched(_build_device_update_started_notice(payload))

    wait_result = _wait_for_agent_update_completion(
        normalized_device_name,
        baseline_runtime=precheck_runtime,
        update_request_id=dispatch_result.get("requestId"),
        **ssh_options,
    )
    payload["wait"] = wait_result
    wait_runtime = wait_result.get("runtime") if isinstance(wait_result.get("runtime"), dict) else {}
    wait_repo = wait_runtime.get("repo") if isinstance(wait_runtime.get("repo"), dict) else {}
    installer = wait_result.get("installer") if isinstance(wait_result.get("installer"), dict) else {}
    lines.append(f"• 설치 요청: `{_display_value(dispatch_result.get('requestId'), default='미확인')}`")
    lines.append(f"• 공통 설치기 상태: `{_display_value(installer.get('phase'), default='확정 대기 중')}`")
    lines.append(
        f"• SSH 완료 확인: `{_format_pm2_process_line(wait_runtime.get('process'), 'mommybox-agent 상태 미확인' if 'pm2' not in wait_runtime else 'mommybox-agent 미감지')}`"
    )
    lines.append(f"• 에이전트 repo 완료 확인: `{_format_agent_repo_line(wait_repo)}`")
    if wait_result.get("ok"):
        lines.append("• 결과: *완료*")
        lines.append(f"• 안내: 공통 설치기가 같은 요청의 버전 `{installer.get('version', '')}` 설치를 확정했어")
    elif wait_result.get("status") in _AGENT_INSTALLER_FAILURE_PHASES:
        lines.append("• 결과: *업데이트 실패*")
        lines.append(f"• 안내: 공통 설치기가 `{wait_result['status']}` 상태를 보고했어")
        lines.extend(_format_agent_installer_errors(installer))
    else:
        lines.append("• 결과: *확인 필요*")
        lines.append(
            f"• 안내: {_AGENT_UPDATE_WAIT_TIMEOUT_SEC}초 안에 공통 설치기의 요청 확정 상태까지는 못 봤어. "
            f"`{normalized_device_name} 업데이트 상태`나 `{normalized_device_name} pm2 상태`로 다시 확인해"
        )
    return "\n".join(lines), payload


def _request_device_power_off(
    question: str,
    device_name: str | None = None,
    on_dispatched: _DeviceUpdateDispatchNoticeFn | None = None,
    *,
    resend_ssh_open: bool = True,
) -> tuple[str, dict[str, Any]]:
    normalized_device_name = _resolve_update_device_name(question, device_name)
    ssh_open_budget = (
        None if resend_ssh_open else _DeviceSshOpenBudget()
    )
    ssh_options = (
        {}
        if resend_ssh_open
        else {
            "resend_ssh_open": False,
            "ssh_open_budget": ssh_open_budget,
        }
    )
    device_info, ssh_state, client = _open_device_ssh_for_update(
        normalized_device_name,
        **ssh_options,
    )
    snapshot = _build_device_snapshot(normalized_device_name, device_info)
    payload: dict[str, Any] = {
        "route": "device_power_off",
        "source": "ssh",
        "request": {
            "deviceName": normalized_device_name,
            "requestedAction": "power_off",
        },
        "device": snapshot,
        "precheck": None,
        "dispatch": None,
        "wait": None,
    }

    lines = _build_device_header_lines(
        title="*장비 전원 종료*",
        device_name=normalized_device_name,
        device_info=snapshot,
    )
    if not device_info:
        lines.append("• 결과: *요청 불가*")
        lines.append("• 안내: MDA에서 장비를 찾지 못했어")
        return "\n".join(lines), payload

    lines.append(f"• MDA 연결: *{_connection_label(bool(snapshot.get('isConnected')))}*")
    lines.append(
        f"• SSH 사전 확인: 연결 가능 (`{_display_value(ssh_state.get('host'), default='미확인')}:{int(ssh_state.get('port') or 0)}`)"
        if ssh_state.get("ready")
        else f"• SSH 사전 확인: 불가 (`{_display_value(ssh_state.get('reason'), default='unknown')}`)"
    )

    if not snapshot.get("isConnected"):
        payload["wait"] = {"status": "already_offline", "ok": True, "runtime": {"ssh": ssh_state}}
        lines.append("• 결과: *생략*")
        lines.append("• 안내: 이미 장비 agent 연결이 끊겨 있어. 전원이 꺼졌거나 네트워크가 끊긴 상태야")
        if client is not None:
            client.close()
        return "\n".join(lines), payload

    if client is None:
        lines.append("• 결과: *요청 불가*")
        lines.append(f"• 안내: SSH 연결을 못 열었어 (`{_display_value(ssh_state.get('reason'), default='unknown')}`)")
        return "\n".join(lines), payload

    try:
        # 종료는 되돌리기 어려운 액션이라 실제 종료 커맨드를 고르기 전에 권한/경로를 먼저 확인해.
        precheck = _prepare_device_power_off_command(client)
        payload["precheck"] = precheck
        if not precheck.get("ok"):
            lines.append("• 결과: *요청 실패*")
            reason = _display_value(precheck.get("reason"), default="poweroff_precheck_failed")
            if reason == "privilege_missing":
                lines.append("• 안내: 장비에서 비대화형 sudo 권한이 없어 종료 명령을 못 보냈어")
            elif reason == "poweroff_command_missing":
                lines.append("• 안내: 장비에서 종료 명령 경로를 찾지 못했어")
            else:
                lines.append(f"• 안내: 종료 사전 확인에 실패했어 (`{reason}`)")
            return "\n".join(lines), payload

        dispatch_command = _build_device_power_off_dispatch_command(
            _display_value(precheck.get("command"), default="")
        )
        dispatch_result = _run_remote_ssh_command(
            client,
            command=dispatch_command,
            timeout_sec=max(10, int(cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC or 10)),
            mutation=True,
        )
    finally:
        client.close()

    dispatch_status = bool(dispatch_result.get("ok")) and (
        "poweroff_scheduled" in _display_value(dispatch_result.get("output"), default="")
    )
    payload["dispatch"] = {
        "affected": 1 if dispatch_status else 0,
        "status": dispatch_status,
        "message": (
            "poweroff_scheduled"
            if dispatch_status
            else _display_value(dispatch_result.get("reason"), default="poweroff_dispatch_failed")
        ),
        "commandLabel": _display_value(
            ((payload.get("precheck") or {}) if isinstance(payload.get("precheck"), dict) else {}).get("commandLabel"),
            default="",
        ),
        "result": dispatch_result,
    }
    if not dispatch_status:
        lines.append("• 결과: *요청 실패*")
        lines.append(
            f"• 안내: 종료 예약 명령을 못 보냈어 (`{_display_value(payload['dispatch'].get('message'), default='poweroff_dispatch_failed')}`)"
        )
        return "\n".join(lines), payload

    if on_dispatched is not None:
        on_dispatched(_build_device_update_started_notice(payload))

    wait_result = _wait_for_device_power_off_completion(normalized_device_name)
    payload["wait"] = wait_result
    lines.append("• SSH 응답: 종료 예약 완료")
    if wait_result.get("ok"):
        lines.append("• 결과: *완료*")
        lines.append("• 안내: MDA ping 기준으로 장비 오프라인이 확인됐어")
    else:
        lines.append("• 결과: *확인 필요*")
        lines.append(
            f"• 안내: {_DEVICE_POWER_OFF_WAIT_TIMEOUT_SEC}초 안에 오프라인까지는 못 봤어. "
            f"`{normalized_device_name} 장비 상태`로 다시 확인해"
        )
    return "\n".join(lines), payload


def _query_device_update_status(
    device_name: str,
    *,
    resend_ssh_open: bool = True,
    agent_only: bool = False,
    device_info: dict[str, Any] | None = None,
    unavailable_ssh: dict[str, Any] | None = None,
    safe_automatic: bool = False,
) -> tuple[str, dict[str, Any]]:
    normalized_device_name = str(device_name or "").strip()
    if not normalized_device_name:
        raise ValueError("장비명을 같이 입력해줘. 예: `MB2-C00419 업데이트 상태`")

    nightly = device_info is not None
    if nightly:
        device_info = _merge_device_snapshot(normalized_device_name, {}, device_info)
    device_info = device_info if nightly else _get_mda_device_detail(normalized_device_name)
    if nightly and not bool((device_info or {}).get("isConnected")):
        unavailable_ssh = {"ready": False, "reason": "device_offline"}
    latest_device_version = (
        {} if agent_only or unavailable_ssh is not None
        else _latest_box_version_for_update(safe_automatic=safe_automatic)
    )
    latest_version = _display_value(latest_device_version.get("versionName"), default="")
    # 재전송 제한 호출만 두 runtime 조회가 한 open 예산을 공유한다.
    ssh_open_budget = (
        None if resend_ssh_open else _DeviceSshOpenBudget()
    )
    ssh_options = (
        {}
        if resend_ssh_open
        else {
            "resend_ssh_open": False,
            "ssh_open_budget": ssh_open_budget,
        }
    )
    box_runtime: dict[str, Any] = {}
    if unavailable_ssh is None and not agent_only:
        box_runtime = _read_box_runtime_state(normalized_device_name, **ssh_options)
        if nightly and not (box_runtime.get("ssh") or {}).get("ready"):
            unavailable_ssh = box_runtime.get("ssh") or {"ready": False, "reason": "ssh_not_ready"}
    if unavailable_ssh is not None:
        # 순회의 첫 실패 뒤에는 같은 장비의 SSH 개방과 60초 대기를 반복하지 않는다.
        agent_runtime = {"device": _build_device_snapshot(normalized_device_name, device_info),
                         "ssh": dict(unavailable_ssh), "process": None,
                         "repo": {"available": False, "reason": "ssh_not_ready", "latest": False}}
    else:
        agent_runtime = _read_agent_runtime_state(
            normalized_device_name,
            **({**ssh_options, "recover_stale_ssh": True} if nightly and agent_only else ssh_options),
        )
    if nightly and agent_only and agent_runtime.get("device") is not None:
        device_info = _merge_device_snapshot(normalized_device_name, device_info, agent_runtime["device"])
    agent_gate = _describe_agent_box_update_gate(agent_runtime)
    payload = {
        "route": "device_update_status",
        "source": "mda_graphql+ssh",
        "request": {
            "deviceName": normalized_device_name,
        },
        "device": _build_device_snapshot(normalized_device_name, device_info),
        "latestVersion": latest_version,
        "boxRuntime": box_runtime,
        "agentRuntime": agent_runtime,
        "agentGate": agent_gate,
        "agentOnly": agent_only,
    }
    if safe_automatic:
        payload["safeAutomaticBox"] = True
    return (
        _render_device_update_status_result(
            device_name=normalized_device_name,
            device_info=device_info,
            latest_box_version=latest_version,
            box_runtime=box_runtime,
            agent_runtime=agent_runtime,
        ),
        payload,
    )


def _build_device_update_activity_input(
    *,
    question: str,
    user_id: str,
    user_name: str | None,
    channel_id: str,
    thread_ts: str,
    result_payload: dict[str, Any],
) -> dict[str, Any]:
    route = _display_value(result_payload.get("route"), default="")
    request_payload = result_payload.get("request") if isinstance(result_payload.get("request"), dict) else {}
    device_payload = result_payload.get("device") if isinstance(result_payload.get("device"), dict) else {}
    dispatch_payload = result_payload.get("dispatch") if isinstance(result_payload.get("dispatch"), dict) else {}
    wait_payload = result_payload.get("wait") if isinstance(result_payload.get("wait"), dict) else {}
    device_name = _display_value(
        device_payload.get("deviceName"),
        default=_display_value(request_payload.get("deviceName"), default="미확인"),
    )
    requested_version = _display_value(request_payload.get("requestedVersion"), default="")
    requester_label = str(user_name or user_id or "").strip()
    is_agent_update = route == "device_agent_update"
    is_power_off = route == "device_power_off"

    detail_log = {
        "source": "boxer_slack_device_power" if is_power_off else "boxer_slack_device_update",
        "route": route,
        "question": question,
        "slackUserId": user_id,
        "slackUserName": user_name,
        "slackChannelId": channel_id,
        "slackThreadTs": thread_ts,
        "requestedBySlackUserId": user_id,
        "requestedBySlackUserName": user_name,
        "deviceName": device_name,
        "requestedVersion": requested_version,
        "currentBoxVersion": _display_value(device_payload.get("version"), default=""),
        "dispatchStatus": bool(dispatch_payload.get("status")),
        "dispatchMessage": _display_value(dispatch_payload.get("message"), default=""),
        "waitStatus": _display_value(wait_payload.get("status"), default=""),
        "waitOk": bool(wait_payload.get("ok")),
    }

    action_label = "장비 종료" if is_power_off else "에이전트" if is_agent_update else "박스"
    version_label = requested_version or "latest"
    return {
        "activityType": "agent.stateChange" if is_agent_update else "device.edit",
        "reason": (
            "Boxer Slack 장비 종료 요청 전송"
            if is_power_off
            else f"Boxer Slack {action_label} 업데이트 요청 전송"
        ),
        "description": (
            f"Boxer Slack 장비 종료 요청: 장비명 [{device_name}]"
            f"{f', 요청자 [{requester_label}]' if requester_label else ''}"
            if is_power_off
            else (
                f"Boxer Slack {action_label} 업데이트 요청: 장비명 [{device_name}], "
                f"대상 [{version_label}]"
                f"{f', 요청자 [{requester_label}]' if requester_label else ''}"
            )
        ),
        "detailLog": json.dumps(detail_log, ensure_ascii=False, separators=(",", ":")),
    }
