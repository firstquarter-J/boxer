#!/usr/bin/env python3
"""실행 중인 회사 API를 중지하기 전에 요청과 장비 파일을 읽기 전용으로 점검한다."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

# 한국에서 운영자가 확인한 미해결 이력만 구분한다. 기존 배포 기록의
# [seq, identityHash, routeHash, metadataHash]를 다시 해시해 식별값을 남기지 않는다.
_KR_HISTORY = {
    4012: "47d71337c4a786502add11a101935919d8c9e2e259886e968da97e2cc2c5eb82",
    9025: "c0177a62704f91eedd7dd479598a3417a98d49c975e9db9cecc80dc233ef96cb",
    9029: "0dbbf3d22a36a407f8dd23a5c779caa16aa40ccba37350905b1ec1df4334b84b",
}
_LOG = Path("/var/lib/boxer-company-api/request_log.db")
_PROC = Path("/proc")


class ApiRequests(NamedTuple):
    pending_execution: int
    historical_execution: int
    pending_delivery: int
    open_device_files: int

    @property
    def busy(self) -> bool:
        return bool(self.pending_execution or self.open_device_files)


def _digest(value) -> str:
    return hashlib.sha256(json.dumps(value, separators=(",", ":")).encode()).hexdigest()


def _is_historical(row: tuple, started_at: float) -> bool:
    """시작 전 기록이어도 요청 식별자, 경로와 상태 메타데이터가 모두 같아야 한다."""
    seq = row[0]
    return (
        seq in _KR_HISTORY
        and _digest([seq, _digest(row[1:4]), _digest(row[4]), _digest(row[5:])])
        == _KR_HISTORY[seq]
        and datetime.fromisoformat(row[5]).timestamp() < started_at
    )


def _open_device_files(proc: Path) -> int:
    """systemd PrivateTmp 안에서 감사 로그 없이 진행 중인 전송도 검출한다."""
    count = 0
    for fd in (proc / "fd").iterdir():
        try:
            name = os.path.basename(os.readlink(fd))
        except FileNotFoundError:
            # 순회 중 닫힌 FD만 건너뛴다. PID 변경과 조회 권한 오류는 검사 실패다.
            continue
        if name.startswith(("device-file-", "device-upload-")):
            count += 1
    return count


def _pending_rows():
    """읽는 도중 WAL이 새로 생겼거나 DB가 교체되면 유휴로 판단하지 않는다."""
    wal = Path(f"{_LOG}-wal")
    shm = Path(f"{_LOG}-shm")
    journal = Path(f"{_LOG}-journal")
    before = _LOG.stat()
    active = wal.exists()
    if active != shm.exists() or journal.exists():
        raise RuntimeError("request_log_unstable")
    # WAL이 열렸으면 미체크포인트 커밋도 읽는다. 닫힌 DB는 mode=ro만으로도
    # root 소유의 빈 WAL, SHM 파일이 생겨 이후 API 기록을 막을 수 있다.
    uri = _LOG.as_uri() + "?mode=ro" + ("" if active else "&immutable=1")
    with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db:
        yield from db.execute("""
            SELECT seq, workspaceId, channelId, messageId, routeName, createdAtUtc,
                   status, handlerType, routeMode, eventType, replyCount, errorType, metadataJson
            FROM request_log WHERE status IN ('pending_execution', 'pending_delivery')
        """)
    after = _LOG.stat()
    if not os.path.samestat(before, after) or (
        not active and (wal.exists() or journal.exists() or before.st_mtime_ns != after.st_mtime_ns)
    ):
        raise RuntimeError("request_log_changed")


def inspect_api_requests(api_pid: int) -> ApiRequests:
    """배포 대상 PID에서 감사 로그와 열린 파일을 확인한다. 조회 실패 시 중단한다."""
    if api_pid <= 1:
        raise RuntimeError("api_not_running")
    proc = _PROC / str(api_pid)
    # 비활성화 전에 사용하던 DB를 읽어 현재 요청이 없다고 오판하지 않는다.
    env = dict(
        item.split(b"=", 1)
        for item in (proc / "environ").read_bytes().split(b"\0")
        if item.startswith((b"REQUEST_LOG_SQLITE_PATH=", b"REQUEST_LOG_SQLITE_ENABLED=", b"BOXER_COMPANY_COUNTRY="))
    )
    if (
        env.get(b"REQUEST_LOG_SQLITE_PATH") != os.fsencode(_LOG)
        or env.get(b"REQUEST_LOG_SQLITE_ENABLED", b"").lower() not in {b"true", b"1", b"yes", b"on"}
    ):
        raise RuntimeError("request_log_not_active")
    # get_deployment_profile과 동일하게 국가 변수가 없는 기존 한국 서버만 kr로 기본 설정한다.
    kr = env.get(b"BOXER_COMPANY_COUNTRY", b"kr").strip().lower() == b"kr"
    # /proc/PID/stat의 두 번째 필드인 프로세스명에 공백과 괄호가 올 수 있다.
    boot = next(
        int(line.split()[1])
        for line in (_PROC / "stat").read_text().splitlines()
        if line.startswith("btime ")
    )
    ticks = int((proc / "stat").read_text().rsplit(")", 1)[1].split()[19])
    started_at = boot + ticks / os.sysconf("SC_CLK_TCK")

    # 시간 제한 없이 한 번만 순회한다. 실행이 끝나고 전달만 미확인인 건은 따로 센다.
    pending = historical = delivery = 0
    for row in _pending_rows():
        if row[6] == "pending_delivery":
            delivery += 1
        elif kr and _is_historical(row, started_at):
            historical += 1
        else:
            pending += 1
    files = _open_device_files(proc)
    if api_pid != _api_pid():
        raise RuntimeError("api_pid_changed")
    return ApiRequests(pending, historical, delivery, files)


def _api_pid() -> int:
    return int(
        subprocess.check_output(
            ["systemctl", "show", "boxer-company-api", "-p", "MainPID", "--value"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
    )


if __name__ == "__main__":
    try:
        report = inspect_api_requests(_api_pid())
    except Exception:  # noqa: BLE001 - 예외 원문에 포함될 수 있는 경로와 환경값을 SSM에 출력하지 않는다.
        print("api_request_check_failed", file=sys.stderr)
        sys.exit(2)
    print(json.dumps(report._asdict()))
    sys.exit(int(report.busy))
