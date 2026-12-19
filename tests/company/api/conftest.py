"""운영 지도 API 검증용 웹 호출자."""

import json
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import load_company_api_settings


@pytest.fixture
def web_client():
    # 지도와 대화 모두 운영 설정 검증을 거친다. 미국은 지도 권한만 등록한다.
    def create(country="kr", *, assistant=None, history_path=""):
        token = "x" * 48
        capabilities = ["assistant.dashboard.read"]
        if country == "kr":
            capabilities.append("assistant.turn.read")
        env = {
            "BOXER_COMPANY_COUNTRY": country,
            "AWS_REGION": "us-east-1" if country == "us" else "ap-northeast-2",
            "BOXER_COMPANY_TIMEZONE": "America/Los_Angeles" if country == "us" else "Asia/Seoul",
            "BOXER_COMPANY_API_DASHBOARD_ENABLED": "true",
            "BOXER_COMPANY_API_FLEET_HISTORY_PATH": str(history_path),
            "BOXER_COMPANY_NATURAL_LANGUAGE_READ_ENABLED": "true",
            "BOXER_COMPANY_API_CALLERS_JSON": json.dumps([{
                "callerId": "web", "token": token, "tenantIds": ["T1"], "channels": ["web"],
                "actorIds": ["U1", "U2"], "capabilities": capabilities,
            }]),
        }
        app = create_company_api_app(
            settings=load_company_api_settings(env), assistant_runtime=assistant if assistant is not None else Mock(),
            readiness_probe=lambda: True, hpa_change_coordinator=None,
        )
        return TestClient(app, headers={
            "Authorization": f"Bearer {token}", "X-Boxer-Country": country, "X-Request-ID": "web-test",
        })

    return create
