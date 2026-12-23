"""원격 접속 점검에 당일 저장된 장비 통신 이력을 보탠다."""

import json
from collections.abc import Callable
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError

from boxer.core import settings
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.config import settings as cs
from boxer_company.devices.diagnostics.led_log import _line_timestamp
from boxer_company.integrations.s3 import _fetch_s3_device_log_lines


def _ssh_error_label(error: str) -> str:
    """SSH 명령, 호스트, 계정이 포함될 수 있는 오류를 고정 문구로만 변환한다."""
    message = error.lower()
    for marker, label in (
        ("no space left on device", "저장 공간 또는 inode 부족"),
        ("permission denied", "권한 거부"),
        ("host key verification failed", "호스트 키 검증 실패"),
        ("could not resolve hostname", "호스트 이름 조회 실패"),
        ("connection refused", "연결 거부"),
        ("timed out", "연결 시간 초과"),
        ("no route to host", "호스트에 도달하지 못함"),
        ("포트 생성 실패", "중계 포트 할당 실패"),
        ("reverse shell 프로세스", "터널 프로세스 시작 실패"),
    ):
        if marker in message:
            return label
    return "상세 원인 미확인"


def _saved_ssh_error(message: str) -> str:
    """앱의 설정 스냅샷에서 SSH_ERROR 한 항목만 분류한다. 손상된 행도 통신 분석을 막지 않는다."""
    try:
        configs = json.loads(message.partition("All Configs: ")[2])
    except (ValueError, RecursionError):
        return "미확인"
    if not isinstance(configs, list):
        return "미확인"
    for item in configs:
        if isinstance(item, dict) and "SSH_ERROR" in item:
            error = item["SSH_ERROR"]
            if error is None or error == "":
                return "없음"
            return _ssh_error_label(error) if isinstance(error, str) else "미확인"
    return "미확인"


def _summarize_lines(lines: list[str], day: str) -> dict[str, object]:
    """장비에 기록된 시각을 그대로 쓰고 앱 소켓과 SSH의 관측 결과를 구분한다."""
    last_time = None
    ssh_time = ssh_error = None
    socket_error_time = socket_error = socket_connected = None
    # 일별 파일은 시간순으로 추가된다. 뒷부분부터 찾아 반복되는 설정을 매번 해석하지 않는다.
    for line in reversed(lines):
        stamp = _line_timestamp(line)
        if not stamp or stamp[:10] != day:
            continue
        time = stamp[11:19]
        last_time = last_time or time
        if not line.startswith(" [Endpoint] ", len(stamp)):
            continue
        message = line[len(stamp) + len(" [Endpoint] "):]
        # 에이전트가 공유 DB에 저장한 이전 SSH 오류일 수 있다. 앱이 설정을 기록한
        # 시각은 장애 발생 시각이 아니며 이후 빈 값으로 갱신된 오류는 인용하지 않는다.
        if not ssh_time and message.startswith("info: All Configs: ") and '"SSH_ERROR"' in message:
            ssh_time = time
            ssh_error = _saved_ssh_error(message)
        elif not socket_error and message.startswith("warn: Socket Disconnect"):
            socket_error_time = time
            socket_error = "끊김 (ping 시간 초과)" if "ping timeout" in message else "끊김"
        elif not socket_error and message.startswith((
            "error: Socket Connection Error", "error: Socket reconnection error",
        )):
            socket_error_time = time
            socket_error = "연결 오류"
        elif not socket_error and not socket_connected and message.startswith((
            "info: Socket Connected", "info: Socket reconnected successfully",
        )):
            # 가장 최근 오류보다 뒤에 기록된 연결만 복구 근거가 될 수 있다.
            socket_connected = time
        if ssh_time and socket_error:
            break

    if not last_time:
        return {}
    return {
        "day": day,
        "lastLogTime": last_time,
        "sshSnapshotTime": ssh_time,
        "sshError": ssh_error,
        "socketErrorTime": socket_error_time,
        "socketError": socket_error,
        "socketConnectedTime": socket_connected,
    }


def summarize_remote_access_logs(
    device_name: str, get_s3_client: Callable[[], Any], *, day: str,
) -> SkillResult:
    """대상 한 대의 현지 당일 로그만 읽는다. 조회 실패나 파일 부재를 성공한 조사로 기록하지 않는다."""
    def failed(notice: str) -> SkillResult:
        return SkillResult(
            source="S3", label=device_name, outcome="failed", reason="device_logs_failed", notice=notice,
        )

    if (
        not settings.S3_QUERY_ENABLED
        or not cs.S3_LOG_BUCKET
        or not cs.S3_DEVICE_NAME_PATTERN.fullmatch(device_name)
    ):
        return failed("조회 설정 미확인")
    # 설치 장비 조회 도중 자정을 넘겨도 서버에서 검증한 날짜의 파일을 읽는다.
    try:
        # 통신이 끊기기 직전의 근거가 파일 끝보다 앞에 있을 수 있어 당일 파일 하나만 전체 조회한다.
        log = _fetch_s3_device_log_lines(get_s3_client(), device_name, day, tail_only=False)
    except (BotoCoreError, ClientError, OSError, RuntimeError, ValueError):
        # 공급자 예외에 인증 정보와 요청 주소가 포함될 수 있어 원문을 전달하지 않는다.
        return failed(f"{day} 로그 미확인 (조회 실패)")
    if log.get("lookup_status") == "not_found_or_forbidden":
        return failed(f"{day} 로그 미확인 (파일 부재 또는 접근 제한)")
    lines = log["lines"] if log["found"] else []
    facts = _summarize_lines(lines, day)
    if not facts:
        # 날짜가 다른 행이나 시각이 손상된 행만 있으면 당일 장애 유무를 판단할 수 없다.
        return SkillResult(
            source="S3", label=device_name, outcome="no_evidence",
            notice=f"{day} 장비 로그 시각 미확인" if lines else f"{day} 로그 미수집",
        )
    return SkillResult(source="S3", label=device_name, facts=facts)
