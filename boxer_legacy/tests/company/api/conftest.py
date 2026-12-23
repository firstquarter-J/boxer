"""사내 API 테스트의 합성 데이터, 대화 실행 환경과 국가별 웹 호출자."""

import json
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from boxer_company.assistant import factory
from boxer_company.config import settings
from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import load_company_api_settings
from tests.company.recordings import validation_fixtures

records = validation_fixtures.records


@pytest.fixture
def runtime(monkeypatch):
    monkeypatch.setattr(settings, "AGENT_ENABLED", True)
    monkeypatch.setattr(factory.core_settings, "LLM_PROVIDER", "ollama")
    monkeypatch.setattr(factory.core_settings, "LLM_SYNTHESIS_ENABLED", True)
    monkeypatch.setattr(factory, "_create_cached_ollama_health_loader", lambda: lambda: {"ok": True})
    monkeypatch.setattr(factory, "_build_s3_client", Mock(return_value=object()))
    return factory.create_company_assistant_runtime(natural_language_read_enabled=True)


@pytest.fixture
def web_client():
    # 지도와 대화 모두 운영 설정 검증을 거친다. 미국은 지도 권한만 등록한다.
    def create(country="kr", *, assistant=None):
        token = "x" * 48
        capabilities = ["assistant.dashboard.read"]
        if country == "kr":
            capabilities.append("assistant.turn.read")
        env = {
            "BOXER_COMPANY_COUNTRY": country,
            "AWS_REGION": "us-east-1" if country == "us" else "ap-northeast-2",
            "BOXER_COMPANY_TIMEZONE": "America/Los_Angeles" if country == "us" else "Asia/Seoul",
            "BOXER_COMPANY_API_DASHBOARD_ENABLED": "true",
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
