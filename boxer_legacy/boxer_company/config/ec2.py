"""회사 프로세스가 공통으로 사용하는 EC2 감지와 AWS 환경 검사."""

import os
from collections.abc import Callable, Mapping
from pathlib import Path

_EC2_HINT_FILES: tuple[tuple[Path, tuple[str, ...]], ...] = (
    (Path("/sys/hypervisor/uuid"), ("ec2",)),
    (Path("/sys/devices/virtual/dmi/id/product_uuid"), ("ec2",)),
    (Path("/sys/devices/virtual/dmi/id/product_name"), ("amazon ec2",)),
    (Path("/sys/devices/virtual/dmi/id/board_vendor"), ("amazon ec2",)),
    (Path("/sys/devices/virtual/dmi/id/sys_vendor"), ("amazon ec2",)),
)

_FORBIDDEN_EC2_AWS_ENV_KEYS: tuple[str, ...] = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
)


def read_runtime_hint(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="ignore").strip().lower()
    except OSError:
        return ""


def looks_like_ec2_runtime(read_hint: Callable[[Path], str] = read_runtime_hint) -> bool:
    # 시스템 파일 중 한 곳에서라도 EC2 표시를 확인하면 인스턴스 역할 정책을 적용한다.
    for path, markers in _EC2_HINT_FILES:
        value = read_hint(path)
        if value and any(marker in value for marker in markers):
            return True
    return False


def find_forbidden_ec2_aws_env_keys(
    env: Mapping[str, str | None] | None = None,
) -> list[str]:
    source = os.environ if env is None else env
    return [
        key
        for key in _FORBIDDEN_EC2_AWS_ENV_KEYS
        if str(source.get(key) or "").strip()
    ]
