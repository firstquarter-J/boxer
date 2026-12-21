"""장비에 명령을 보내지 않고 MDA에 보고된 연결 상태만 확인한다."""

from zoneinfo import ZoneInfo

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


def _connection_label(connected: bool | None, updated_at: str | None, zone: ZoneInfo) -> str:
    """조회 시각과 각 상태의 마지막 갱신 시각을 구분하고, 누락된 보고는 미확인으로 남긴다."""
    state = "연결됨" if connected is True else "미연결" if connected is False else "미확인"
    updated = _parse_mda_datetime(updated_at)
    return f"{state} (갱신 {updated.astimezone(zone):%Y-%m-%d %H:%M:%S})" if updated else state


def read_device_connection(device_name: str, location: tuple[str, str] | None) -> str:
    """MDA를 한 번 읽어 대상이 일치할 때만 앱, 에이전트와 SSH 접속 정보를 요약한다.

    미조회는 상위에서 다른 근거로 보완할 수 있지만 대상 불일치는 진단을 중단해야 한다.
    """
    profile = get_deployment_profile()
    detail = _get_mda_device_detail(device_name)
    if not detail:
        raise RuntimeError("device_not_found")
    # MDA 이름 검색은 부분 일치도 반환한다. 위치로 특정했다면 재설치로 인해
    # DB와 MDA가 다른 진료실을 가리키는 경우도 배제한다.
    if detail.get("deviceName") != device_name or (
        location is not None and (detail.get("hospitalName"), detail.get("roomName")) != location
    ):
        raise RemoteAccessScopeError("설치 정보와 MDA의 장비 정보가 달라. 장비명과 설치 위치를 확인해 줘.")

    now = report_local_datetime(zone=profile.timezone)
    app = _connection_label(detail.get("deviceIsConnected"), detail.get("deviceUpdatedAt"), profile.timezone)
    agent = _connection_label(detail.get("isConnected"), detail.get("agentUpdatedAt"), profile.timezone)

    # 닫힌 터널에 주소가 남아 있어도 재사용 가능한 접속 정보로 보지 않는다.
    # 호스트, 포트와 명령이 포함될 수 있는 오류 원문은 모델과 사용자에게 전달하지 않는다.
    ssh = detail.get("agentSsh") or {}
    ready = _reported_ssh_ready(ssh)
    endpoint = {True: "있음", False: "없음 (터널 종료 보고)", None: "미확인"}[ready]
    lines = [
        f"MDA 조회 {now:%Y-%m-%d %H:%M:%S} {profile.timezone_label}",
        f"앱 {app}, 에이전트 {agent}, SSH 접속 정보 {endpoint}",
    ]
    if ssh.get("error"):
        lines.append(f"MDA에 보고된 SSH 오류({_ssh_error_label(ssh['error'])})")
    if detail.get("isConnected") is False:
        lines.append("새 SSH 터널을 열려면 에이전트가 먼저 MDA에 연결돼야 해.")
    elif detail.get("isConnected") is True and not ready:
        lines.append("에이전트는 연결돼 있어. SSH 터널 생성 여부를 확인해야 해.")
    lines.append("실제 SSH 접속은 시도하지 않았어.")
    return "\n".join(lines)
