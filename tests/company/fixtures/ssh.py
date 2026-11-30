"""장비 명령의 정상 응답과 시간 초과 시 스트림 정리를 검증하는 SSH 대역."""


class _FakeSshChannel:
    def __init__(self, exit_status: int) -> None:
        self._exit_status = exit_status
        self.closed = False

    def recv_exit_status(self) -> int:
        return self._exit_status

    def close(self) -> None:
        self.closed = True


class FakeSshStream:
    def __init__(self, text: str, exit_status: int) -> None:
        self._text = text
        self.channel = _FakeSshChannel(exit_status)
        self.closed = False

    def read(self) -> bytes:
        return self._text.encode("utf-8")

    def close(self) -> None:
        self.closed = True


class FakeSshClient:
    def __init__(self, responses: list[dict[str, object]]) -> None:
        self._responses = list(responses)
        self.commands: list[str] = []
        self.closed = False
        self.streams: list[FakeSshStream] = []

    def exec_command(self, command: str, timeout: int | None = None):
        del timeout
        self.commands.append(command)
        response = self._responses.pop(0)
        exit_status = int(response.get("exit_status") or 0)
        stdout = FakeSshStream(str(response.get("stdout") or ""), exit_status)
        stderr = FakeSshStream(str(response.get("stderr") or ""), exit_status)
        self.streams.extend([stdout, stderr])
        return None, stdout, stderr

    def close(self) -> None:
        self.closed = True


class _NeverReadySshChannel:
    def __init__(self) -> None:
        self.closed = False
        self.timeout: int | None = None

    def settimeout(self, timeout: int) -> None:
        self.timeout = timeout

    def exit_status_ready(self) -> bool:
        return False

    def recv_exit_status(self) -> int:
        raise AssertionError("stalled channel should not call recv_exit_status")

    def close(self) -> None:
        self.closed = True


class _NeverReadySshStream:
    def __init__(self) -> None:
        self.channel = _NeverReadySshChannel()
        self.closed = False

    def read(self) -> bytes:
        raise AssertionError("stalled channel should not read output")

    def close(self) -> None:
        self.closed = True


class NeverReadySshClient:
    def __init__(self) -> None:
        self.streams: list[_NeverReadySshStream] = []

    def exec_command(self, command: str, timeout: int | None = None):
        del command, timeout
        stdout = _NeverReadySshStream()
        stderr = _NeverReadySshStream()
        self.streams.extend([stdout, stderr])
        return None, stdout, stderr
