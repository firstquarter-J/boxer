from collections.abc import Mapping

from boxer_company.config.ec2 import (
    find_forbidden_ec2_aws_env_keys as _find_forbidden_ec2_aws_env_keys,
    looks_like_ec2_runtime,
    read_runtime_hint as _read_runtime_hint,
)


def _looks_like_ec2_runtime() -> bool:
    # 기존 시작 경로에서 교체한 파일 읽기 함수도 공통 EC2 판별에 사용한다.
    return looks_like_ec2_runtime(_read_runtime_hint)


def validate_company_api_runtime_security(
    *,
    env: Mapping[str, str | None] | None = None,
    is_ec2: bool | None = None,
) -> None:
    """EC2에서는 SDK 기본 체인과 인스턴스 역할만 사용하도록 강제한다."""

    runtime_is_ec2 = _looks_like_ec2_runtime() if is_ec2 is None else bool(is_ec2)
    if not runtime_is_ec2:
        return

    forbidden_keys = _find_forbidden_ec2_aws_env_keys(env)
    if forbidden_keys:
        raise RuntimeError(
            "EC2 runtime contains forbidden static AWS credential settings"
        )
