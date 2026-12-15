from __future__ import annotations

import importlib
import os
from unittest.mock import patch

import pytest

from boxer_company_api.config.runtime_security import (
    validate_company_api_runtime_security,
)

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
