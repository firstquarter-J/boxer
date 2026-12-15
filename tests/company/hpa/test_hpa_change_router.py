from __future__ import annotations

import hashlib
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from boxer_company_api.config.settings import CompanyApiCallerSettings
from boxer_company_api.hpa.router import (
    HPA_CHANGE_EXECUTE_CAPABILITY,
    create_hpa_change_router,
)
from boxer_company_api.hpa.transport import HpaChangeSubmitInput
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.problems import install_problem_handlers

_TOKEN = "t" * 48


class _Service:
    def __init__(self, *, enabled: bool = True) -> None:
        self.coordinator = type("Coordinator", (), {"enabled": enabled})()
        self.calls: list[str] = []

    def submit(self, request_id: str, _body: Any) -> dict[str, Any]:
        self.calls.append("submit")
        return {"requestId": request_id, "status": "accepted"}

    def pull(self, request_id: str, _body: Any) -> dict[str, Any]:
        self.calls.append("pull")
        return {"requestId": request_id, "deliveries": []}


def _app(
    *,
    capabilities: frozenset[str] = frozenset({HPA_CHANGE_EXECUTE_CAPABILITY}),
    actor_ids: frozenset[str] = frozenset({"U07A5FM5XPD"}),
    enabled: bool = True,
) -> tuple[FastAPI, _Service]:
    registry = CallerRegistry(
        (
            CompanyApiCallerSettings(
                caller_id="slack-prod",
                token=_TOKEN,
                tenant_ids=frozenset({"TWORK"}),
                channels=frozenset({"slack"}),
                actor_ids=actor_ids,
                capabilities=capabilities,
            ),
        )
    )
    service = _Service(enabled=enabled)
    app = FastAPI()
    install_problem_handlers(app)
    app.include_router(
        create_hpa_change_router(
            service=service,  # type: ignore[arg-type]
            caller_registry=registry,
            is_ready=lambda: True,
        )
    )
    return app, service


def _headers(request_id: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {_TOKEN}",
        "X-Request-ID": request_id,
    }


def _submit_payload() -> dict[str, Any]:
    content = "prompt body"
    return {
        "workspaceId": "TWORK",
        "requestKey": "slack:TWORK:C02C08K7YEN:1720580400.000100",
        "channelId": "C02C08K7YEN",
        "threadTs": "1720580000.000001",
        "threadUrl": (
            "https://lifexio.slack.com/archives/C068FVD5V7Y/"
            "p1720580000000001"
        ),
        "eventTs": "1720580400.000100",
        "requesterUserId": "U07A5FM5XPD",
        "initiatorUserId": "U07A5FM5XPD",
        "threadText": "Bonus 프롬프트 변경",
        "attachments": [
            {
                "name": "handoff.txt",
                "content": content,
                "sha256": hashlib.sha256(content.encode()).hexdigest(),
            }
        ],
        "sourceChannelId": "C068FVD5V7Y",
        "sourceMessageTs": "1720580000.000001",
        "selectionMode": "linked_message",
    }


def test_submit_contract_rejects_actor_mismatch_and_repository_override() -> None:
    with pytest.raises(ValidationError):
        HpaChangeSubmitInput.model_validate({**_submit_payload(), "initiatorUserId": "U07DIFFERENT"})
    with pytest.raises(ValidationError):
        HpaChangeSubmitInput.model_validate({**_submit_payload(), "repository": "attacker/repo"})


def test_router_fails_closed_without_capability_or_actor_scope() -> None:
    denied_apps = (
        _app(capabilities=frozenset())[0],
        _app(actor_ids=frozenset({"UOTHER"}))[0],
    )
    statuses: list[int] = []
    for index, app in enumerate(denied_apps):
        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/hpa-change/requests",
                headers=_headers(f"hpa:denied:{index}"),
                json=_submit_payload(),
            )
        statuses.append(response.status_code)

    assert statuses == [403, 403]


def test_router_fails_closed_when_api_coordinator_is_disabled() -> None:
    app, service = _app(enabled=False)

    with TestClient(app) as client:
        response = client.post(
            "/internal/v1/hpa-change/deliveries/pull",
            headers=_headers("hpa:pull:disabled"),
            json={"workspaceId": "TWORK"},
        )

    assert response.status_code == 503
    assert response.json()["code"] == "service_not_ready"
    assert service.calls == []
