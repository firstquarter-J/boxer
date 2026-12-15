from __future__ import annotations

import os
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company_adapter_slack.api.client import (
    CompanyApiClientSettings,
    CompanyAssistantApiClient,
)

_PROJECT_ROOT = Path(__file__).resolve().parents[3]
_SERVER_FACTORY = (
    "tests.company.fixtures.company_api_server:create_app"
)
_PROGRESS_QUESTION = "12345678910 로그 분석해줘"


@dataclass
class _CompanyApiProcess:
    process: subprocess.Popen[bytes]
    port: int

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        if self.process.poll() is not None:
            return
        self.process.terminate()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)


def _unused_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return int(listener.getsockname()[1])


def _child_environment(
    *,
    token: str,
    port: int,
    progress_release_path: Path,
) -> dict[str, str]:
    # 실제 로컬 .env와 회사 credential을 자식 프로세스에 넘기지 않고
    # fixture 실행에 필요한 최소 환경만 구성한다.
    child_env: dict[str, str] = {
        "BOXER_SKIP_DOTENV": "true",
        "BOXER_TEST_COMPANY_API_TOKEN": token,
        "BOXER_TEST_COMPANY_API_PORT": str(port),
        "PYTHONPATH": str(_PROJECT_ROOT),
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "BOXER_TEST_COMPANY_API_PROGRESS_RELEASE_PATH": str(progress_release_path),
    }
    for key in ("PATH", "LANG", "LC_ALL", "TMPDIR"):
        value = str(os.environ.get(key) or "").strip()
        if value:
            child_env[key] = value
    return child_env


def _wait_until_ready(server: _CompanyApiProcess) -> None:
    deadline = time.monotonic() + 10
    readiness_url = f"{server.base_url}/health/ready"
    while time.monotonic() < deadline:
        if server.process.poll() is not None:
            raise RuntimeError(
                "company_api_fixture_exited_before_readiness"
            )
        try:
            with urlopen(readiness_url, timeout=0.25) as response:
                if response.status == 200:
                    return
        except (OSError, URLError):
            time.sleep(0.05)
    raise RuntimeError("company_api_fixture_readiness_timeout")


@contextmanager
def _running_company_api(
    *,
    token: str,
    progress_release_path: Path,
) -> Iterator[_CompanyApiProcess]:
    port = _unused_loopback_port()
    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            _SERVER_FACTORY,
            "--factory",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "critical",
            "--no-access-log",
        ],
        cwd=_PROJECT_ROOT,
        env=_child_environment(
            token=token,
            port=port,
            progress_release_path=progress_release_path,
        ),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    server = _CompanyApiProcess(process=process, port=port)
    try:
        _wait_until_ready(server)
        yield server
    finally:
        server.stop()


def _settings(
    *,
    base_url: str,
    token: str,
) -> CompanyApiClientSettings:
    return CompanyApiClientSettings(
        base_url=base_url,
        token=token,
        connect_timeout_sec=0.5,
        read_timeout_sec=2.0,
        max_retries=0,
    )


def _request(
    *,
    question: str,
    request_id: str,
) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id=request_id,
        tenant_id="T-PROCESS",
        actor_id="U-PROCESS",
        channel="slack",
        conversation_id="THREAD-PROCESS",
        question=question,
        locale="ko",
        metadata={"channel_id": "C-PROCESS"},
    )


class CompanyApiProcessIntegrationTests(unittest.TestCase):
    def test_progress_partial_crosses_process_before_final_release(
        self,
    ) -> None:
        token = secrets.token_urlsafe(48)
        partial_seen = threading.Event()
        partials: list[CompanyAssistantResult] = []

        with tempfile.TemporaryDirectory() as temp_dir:
            release_path = Path(temp_dir) / "release-final"
            with _running_company_api(
                token=token,
                progress_release_path=release_path,
            ) as server:
                client = CompanyAssistantApiClient(
                    _settings(
                        base_url=server.base_url,
                        token=token,
                    )
                )

                def on_partial(result: CompanyAssistantResult) -> None:
                    partials.append(result)
                    partial_seen.set()

                # 최종 응답을 보류한 동안에도 실제 HTTP 스트림이 중간 진행 상황을 전달해야 한다.
                with ThreadPoolExecutor(max_workers=1) as executor:
                    response = executor.submit(
                        client.answer_with_progress,
                        _request(question=_PROGRESS_QUESTION, request_id="REQ-PROCESS-PROGRESS"),
                        route_group="log",
                        on_partial_result=on_partial,
                    )
                    try:
                        self.assertTrue(partial_seen.wait(3))
                        self.assertFalse(response.done())
                    finally:
                        release_path.touch(exist_ok=True)
                    final = response.result(timeout=5)

        self.assertEqual(len(partials), 1)
        self.assertEqual(partials[0].route, "barcode_log_analysis")
        self.assertEqual(partials[0].messages[0].body, "로그 근거 수집 완료")
        self.assertEqual(final.messages[0].body, "로그 분석 완료")

if __name__ == "__main__":
    unittest.main()
