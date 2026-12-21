from __future__ import annotations

import importlib
import os
from unittest.mock import patch

import pytest

from boxer.observability.request_log import _save_request_log_record
from boxer_company_api.config.runtime_security import (
    validate_company_api_runtime_security,
)
from scripts import check_company_api_requests as guard

_COMPANIONS = (
    ("automation_scheduler", "DAILY_DEVICE_ROUND_AUTO_UPDATE_BOX_FREE", "build_default_automation_cycle_service"),
    ("hpa_change_coordinator_runner", "HPA_CHANGE_REQUEST_ENABLED", "create_hpa_change_coordinator"),
    ("memory_companion", "BOXER_COMPANY_API_MEMORY_ENABLED", "MemoryStore"),
)


@pytest.mark.parametrize("module_name,forbidden_flag,factory_name", _COMPANIONS)
def test_us_companion_rejects_forbidden_feature_before_provider_creation(
    module_name: str, forbidden_flag: str, factory_name: str,
) -> None:
    # API가 503이어도 별도 systemd companion이 금지된 기능을 실행할 수 없어야 한다.
    module = importlib.import_module("boxer_company_api." + module_name)
    environment = {
        "BOXER_SKIP_DOTENV": "true", "BOXER_COMPANY_COUNTRY": "us",
        "AWS_REGION": "us-east-1", "BOXER_COMPANY_TIMEZONE": "America/Los_Angeles",
        forbidden_flag: "true",
    }
    with (
        patch.dict(os.environ, environment, clear=True),
        patch.object(module, "validate_company_api_runtime_security"),
        patch.object(module, factory_name) as factory,
        pytest.raises(ValueError, match="company_deployment_configuration_invalid"),
    ):
        module.main()
    factory.assert_not_called()


def test_ec2_runtime_rejects_static_aws_environment_without_leaking_it():
    with pytest.raises(RuntimeError) as error:
        validate_company_api_runtime_security(env={"AWS_ACCESS_KEY_ID": "must-not-leak"}, is_ec2=True)
    assert "must-not-leak" not in str(error.value)


def test_api_stop_waits_for_old_executions_and_open_device_files(tmp_path, monkeypatch):
    # 운영 DB와 프로세스에 접근하지 않고 같은 요청의 실행 중, 전달 대기 전환을 재현한다.
    log = tmp_path / "request_log.db"
    proc = tmp_path / "42"
    (proc / "fd").mkdir(parents=True)
    (proc / "environ").write_bytes(
        f"REQUEST_LOG_SQLITE_PATH={log}\0REQUEST_LOG_SQLITE_ENABLED=true".encode()
    )
    (proc / "stat").write_text("42 (api) S " + "0 " * 19)
    (tmp_path / "stat").write_text("btime 1800000000\n")
    monkeypatch.setattr(guard, "_PROC", tmp_path)
    monkeypatch.setattr(guard, "_LOG", log)
    monkeypatch.setattr(guard, "_api_pid", lambda: 42)

    request = {
        "createdAtUtc": "2020-01-01T00:00:00+00:00",
        "messageId": "M1", "userId": "U1", "requestText": "test",
    }
    _save_request_log_record({**request, "status": "pending_execution"}, db_path=log)
    assert guard.inspect_api_requests(42).busy
    # 국가 설정이 없는 기존 한국 서버에서도 지문이 일치하는 시작 전 이력만 구분한다.
    with monkeypatch.context() as patch_history:
        patch_history.setattr(guard, "_is_historical", lambda row, started: True)
        history = guard.inspect_api_requests(42)
        assert history.historical_execution == 1 and not history.busy
    _save_request_log_record({**request, "status": "pending_delivery"}, db_path=log)
    result = guard.inspect_api_requests(42)
    assert result.pending_delivery == 1 and not result.busy

    (proc / "fd" / "7").symlink_to(tmp_path / "device-file-test.mp4")
    assert guard.inspect_api_requests(42).busy
