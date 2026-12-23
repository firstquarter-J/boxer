"""장비에 명령을 보내지 않고 MDA에 보고된 연결 상태만 확인한다."""

from zoneinfo import ZoneInfo

from boxer_company.assistant.agent.result import SkillResult
from boxer_company.config.deployment import (
    get_deployment_profile,
    report_local_datetime,
)
from boxer_company.devices.diagnostics.remote_access_logs import _ssh_error_label
from boxer_company.devices.diagnostics.remote_access_scope import RemoteAccessScopeError
from boxer_company.integrations.mda import (
    _get_mda_device_detail,
    _parse_mda_datetime,
    _reported_ssh_ready,
)


def _local_timestamp(updated_at: str | None, zone: ZoneInfo) -> str | None:
    """갱신 시각은 배포 지역 기준으로 변환하고, 누락되거나 해석할 수 없으면 비워 둔다."""
    updated = _parse_mda_datetime(updated_at)
    return updated.astimezone(zone).strftime("%Y-%m-%d %H:%M:%S") if updated else None


def read_device_connection(device_name: str, location: tuple[str, str] | None) -> SkillResult:
    """MDA를 한 번 읽어 대상이 일치할 때만 앱, 에이전트와 SSH 보고 상태를 반환한다.

    미조회는 상위에서 다른 근거로 보완할 수 있지만 대상 불일치는 진단을 중단해야 한다.
    """
    profile = get_deployment_profile()
    try:
        detail = _get_mda_device_detail(device_name)
    except (OSError, RuntimeError):
        # 공급자 오류 원문이나 요청 주소를 노출하지 않는다. 당일 저장 로그 조회는 가능하다.
        return SkillResult(
            source="MDA", label=device_name, outcome="failed", reason="device_connection_failed",
            notice="MDA 연결 상태를 조회하지 못했어.",
        )
    if not detail:
        return SkillResult(
            source="MDA", label=device_name, outcome="no_evidence", reason="device_not_found",
            notice="MDA에서 해당 장비 정보를 찾지 못했어.",
        )
    # MDA 이름 검색은 부분 일치도 반환한다. 위치로 특정했다면 재설치로 인해
    # DB와 MDA가 다른 진료실을 가리키는 경우도 배제한다.
    if detail.get("deviceName") != device_name or (
        location is not None and (detail.get("hospitalName"), detail.get("roomName")) != location
    ):
        raise RemoteAccessScopeError("설치 정보와 MDA의 장비 정보가 달라. 장비명과 설치 위치를 확인해 줘.")

    # 닫힌 터널에 주소가 남아 있어도 재사용 가능한 접속 정보로 보지 않는다.
    # 정규화된 상태와 오류 분류만 허용하고, 호스트, 포트와 명령이 섞인 원문은 버린다.
    ssh = detail.get("agentSsh") or {}
    return SkillResult(
        source="MDA", label=device_name,
        facts={
            "queriedAt": report_local_datetime(zone=profile.timezone).strftime("%Y-%m-%d %H:%M:%S"),
            "timezone": profile.timezone_label,
            "appConnected": detail.get("deviceIsConnected"),
            "appUpdatedAt": _local_timestamp(detail.get("deviceUpdatedAt"), profile.timezone),
            "agentConnected": detail.get("isConnected"),
            "agentUpdatedAt": _local_timestamp(detail.get("agentUpdatedAt"), profile.timezone),
            "sshReady": _reported_ssh_ready(ssh),
            "sshError": _ssh_error_label(ssh["error"]) if ssh.get("error") else None,
            "sshAttempted": False,
        },
    )
