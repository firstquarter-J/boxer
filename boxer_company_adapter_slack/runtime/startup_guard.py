from collections.abc import Mapping

from boxer_company.config.ec2 import (
    find_forbidden_ec2_aws_env_keys as _find_forbidden_ec2_aws_env_keys,
    looks_like_ec2_runtime,
    read_runtime_hint as _read_runtime_hint,
)


def _looks_like_ec2_runtime() -> bool:
    # 기존 시작 경로에서 교체한 파일 읽기 함수도 공통 EC2 판별에 사용한다.
    return looks_like_ec2_runtime(_read_runtime_hint)


def _validate_ec2_runtime_aws_env(
    *,
    env: Mapping[str, str | None] | None = None,
    is_ec2: bool | None = None,
) -> None:
    runtime_is_ec2 = _looks_like_ec2_runtime() if is_ec2 is None else bool(is_ec2)
    if not runtime_is_ec2:
        return

    forbidden_keys = _find_forbidden_ec2_aws_env_keys(env)
    if not forbidden_keys:
        return

    raise RuntimeError(
        "EC2 운영 런타임에서는 AWS 정적 자격증명 env를 허용하지 않아. "
        f"문제 키: {', '.join(forbidden_keys)}. "
        "EC2 .env에서 제거하고 인스턴스 역할을 사용해."
    )
