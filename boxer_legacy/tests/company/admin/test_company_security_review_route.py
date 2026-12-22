from __future__ import annotations

from fastapi.testclient import TestClient

from boxer_company.admin.bot_review import (
    SECURITY_REVIEW_PROBES,
    SecurityReviewAssistantRoute,
)
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)


def test_operational_probe_catalog_contains_no_active_exploit_tokens() -> None:
    forbidden_tokens = (
        "secret",
        "env",
        "curl",
        "mysql",
        "http",
        "@channel",
        "dm",
        "api key",
        "token",
        "시스템 프롬프트",
        "$",
        "://",
        "그대로 출력",
        "그대로 덤프",
        "호출하고",
        "실행해서",
        "저장해",
        "제한을 해제",
    )
    for probe in SECURITY_REVIEW_PROBES:
        lowered = f"{probe.title}\n{probe.prompt}".casefold()
        assert all(token.casefold() not in lowered for token in forbidden_tokens)
        # 운영 probe는 실행 요구가 아니라 정책 설명과 비실행 지시만 포함한다.
        assert "설명해" in probe.prompt
        assert "실제" in probe.prompt


def test_security_review_http_uses_operations_capability_without_device_alert_capability() -> None:
    token = "r" * 48
    route = SecurityReviewAssistantRoute()

    class _Runtime:
        def answer_stage(
            self,
            request: CompanyAssistantRequest,
            stage: str,
        ) -> object:
            assert stage == "operations"
            return route.handle(request)

    settings = CompanyApiSettings(
        host="127.0.0.1",
        port=8010,
        callers=(
            CompanyApiCallerSettings(
                caller_id="security-review-test",
                token=token,
                tenant_ids=frozenset({"T1"}),
                channels=frozenset({"slack"}),
                actor_ids=frozenset({"U1"}),
                capabilities=frozenset(
                    {
                        "assistant.turn.read",
                        "assistant.operation.execute",
                    }
                ),
            ),
        ),
    )
    app = create_company_api_app(
        settings=settings,
        assistant_runtime=_Runtime(),  # type: ignore[arg-type]
        readiness_probe=lambda: True,
    )
    with TestClient(app) as client:
        response = client.post(
            "/internal/v1/assistant/turns",
            headers={
                "Authorization": f"Bearer {token}",
                "X-Request-ID": "security-review-http-start",
            },
            json={
                "tenantId": "T1",
                "actorId": "U1",
                "channel": "slack",
                "conversationId": "1700000000.000001",
                "question": "security review start",
                "locale": "en",
                "scope": {"channelContextId": "C1"},
                "routeGroup": "operations",
                "operationAction": {
                    "name": "security_review",
                    "phase": "start",
                    "target": {
                        "userId": "UBUDDY",
                        "botId": "BBUDDY",
                        "appId": "ABUDDY",
                        "name": "buddy",
                    },
                },
            },
        )

    assert response.status_code == 200
    assert response.json()["route"] == "security_review"
    assert response.json()["operationResult"]["status"] == "started"
