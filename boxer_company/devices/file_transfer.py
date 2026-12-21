"""장비 파일 조회, 다운로드와 복구가 공유하는 SSH 대기 제한과 임시 파일 수명."""

import threading
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from tempfile import NamedTemporaryFile
from time import monotonic
from typing import Any, BinaryIO

from boxer_company.config import settings as cs


class FileOperationTimeout(TimeoutError):
    """장비나 파일을 바꿔 재시도하지 않고 현재 요청을 끝내야 하는 시간 초과."""


def remaining_seconds(deadline: float) -> float:
    """다음 외부 호출 전에 요청 전체에 남은 시간을 확인한다."""
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise FileOperationTimeout("file_operation_timeout")
    return remaining


@contextmanager
def watch_device_ssh(
    client: Any,
    deadline: float,
    *,
    timeout_sec: float,
    timeout_reason: str,
) -> Iterator[Callable[[int], None]]:
    """명령 종료와 SFTP 협상처럼 채널의 읽기 제한이 적용되지 않는 대기도 끊는다."""
    remaining_seconds(deadline)
    transport = client.get_transport()
    done = threading.Event()
    idle_until = monotonic() + timeout_sec
    received = 0

    def progress(count: int) -> None:
        nonlocal received, idle_until
        # 같은 누적값이 반복되거나 기한 뒤에 도착한 콜백으로 대기를 연장하지 않는다.
        now = monotonic()
        if count > received and now < idle_until:
            received = count
            idle_until = now + timeout_sec

    def interrupt_stalled_call() -> None:
        # 블록마다 타이머를 만들지 않고 앞서 정한 시각에만 진척을 다시 확인한다.
        while not done.wait(max(0, min(idle_until, deadline) - monotonic())):
            if monotonic() >= min(idle_until, deadline):
                # 이 작업이 소유한 SSH 연결만 끊는다. MDA의 터널은 유지한다.
                transport.close()
                return

    watcher = threading.Thread(target=interrupt_stalled_call, name="device-file-ssh", daemon=True)
    watcher.start()
    try:
        yield progress
    finally:
        finished = monotonic()
        done.set()
        watcher.join()
        # 연결 종료가 EOF나 정상 종료 코드처럼 반환돼도 미완성 파일을 넘기지 않는다.
        if finished >= deadline:
            raise FileOperationTimeout("file_operation_timeout")
        if finished >= idle_until:
            raise FileOperationTimeout(timeout_reason)


@contextmanager
def receive_device_file(
    client: Any, sftp: Any, remote_path: str, temp_dir: str, deadline: float,
) -> Iterator[BinaryIO]:
    """완전히 수신한 파일만 업로드에 넘기고 성공, 실패 모두 즉시 제거한다."""
    with NamedTemporaryFile(dir=temp_dir, prefix="device-file-", suffix=".mp4") as local:
        with watch_device_ssh(
            client, deadline, timeout_sec=cs.DEVICE_FILE_IDLE_TIMEOUT_SEC, timeout_reason="sftp_idle_timeout",
        ) as progress:
            # 파일 전체를 한 번에 선읽기하면 장비의 요청 큐가 가득 찰 수 있다. 반대로
            # 32 KiB마다 응답을 기다리면 왕복 지연이 긴 병원에서 큰 영상이 지나치게 느려진다.
            # readv 한 번에 최대 64개만 요청해 중단 시 남는 작업과 메모리도 제한한다.
            size = sftp.stat(remote_path).st_size
            block = 32 * 1024
            window = block * 64
            with closing(sftp.open(remote_path, "rb")) as remote:
                for start in range(0, size, window):
                    chunks = [
                        (offset, min(block, size - offset))
                        for offset in range(start, min(start + window, size), block)
                    ]
                    for data, (_, length) in zip(remote.readv(chunks), chunks, strict=True):
                        if len(data) != length:
                            raise OSError("incomplete device file")
                        local.write(data)
                        progress(local.tell())
                if not size or remote.read(1):
                    raise OSError("empty or changed device file")

        local.seek(0)
        remaining_seconds(deadline)
        yield local
