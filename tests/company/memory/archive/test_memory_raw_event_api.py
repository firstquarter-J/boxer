"""원문 수집 권한이 없거나 범위가 다를 때 저장과 본문 노출을 차단한다."""

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from boxer_company.memory.contracts import source_revision
from boxer_company.memory.raw_policy import RAW_ONLY_CHANNEL_IDS, RAW_ONLY_TENANT_ID
from boxer_company.memory.store import MemoryStore, initialize_memory_store
from boxer_company_api.config.settings import CompanyApiCallerSettings
from boxer_company_api.memory.router import create_memory_router
from boxer_company_api.memory.service import MemoryService
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.problems import install_problem_handlers

TENANT, CHANNEL = RAW_ONLY_TENANT_ID, min(RAW_ONLY_CHANNEL_IDS)
AUTHOR, STAMP = "UACTOR", "1792100000.000001"
TOKEN = "raw-event-test-" + "x" * 40


@pytest.fixture
def state(tmp_path, monkeypatch):
    from boxer_company.memory import raw_live, raw_source_policy
    monkeypatch.setattr(raw_live, "TEAM_MEMBER_PROFILES", ({"user_id": AUTHOR},))
    monkeypatch.setattr(raw_source_policy, "TEAM_MEMBER_PROFILES", ({"user_id": AUTHOR},))
    store = MemoryStore(initialize_memory_store(tmp_path / "private" / "memory.db"))
    service = MemoryService(store, enabled=True, read_enabled=True, profile_ids=frozenset({AUTHOR}))
    caller = CompanyApiCallerSettings(caller_id="raw-test", token=TOKEN, tenant_ids=frozenset({TENANT}),
        channels=frozenset({"slack"}), actor_ids=frozenset({AUTHOR}), capabilities=frozenset({"assistant.turn.read"}))
    app = FastAPI()
    install_problem_handlers(app)
    app.include_router(create_memory_router(service=service, caller_registry=CallerRegistry([caller])))
    with TestClient(app) as client:
        yield store, client


def payload(stamp=STAMP):
    text = "  오늘 회의에서 일정 이야기를 했어.\n"
    return {"tenantId": TENANT, "channelId": CHANNEL, "actorId": AUTHOR, "messageTs": stamp,
            "eventId": "raw-event-1", "eventTs": stamp, "eventType": "created",
            "source": {"threadTs": stamp, "messageTs": stamp, "authorId": AUTHOR, "authorKind": "human",
                       "text": text, "revisionHash": source_revision(text), "createdAt": stamp,
                       "permalink": f"https://lifexio.slack.com/archives/{CHANNEL}/p{stamp.replace('.', '')}"}}


def post(client, value, *, token=TOKEN):
    return client.post("/internal/v1/memory/sources/raw", json=value,
                       headers={"Authorization": "Bearer " + token, "X-Request-ID": "raw-source-http"})


@pytest.mark.parametrize("change,status,stamp", [
    ("token", 401, STAMP),
    ("actor", 403, "1793458800.000000"),
    ("author", 422, STAMP),
    ("scope", 409, "1793458800.000000"),
    ("before_start", 409, "1790780399.999999"),
])
def test_auth_and_source_scope_fail_closed_without_body_reflection(state, change, status, stamp):
    store, client = state
    value = payload(stamp)
    if change == "actor":
        value["actorId"] = value["source"]["authorId"] = "UOTHER"
    elif change == "author":
        value["source"]["authorId"] = "UOTHER"
    elif change == "scope":
        value["channelId"] = "COTHER"
    result = post(client, value, token="bad" if change == "token" else TOKEN)
    assert result.status_code == status
    assert value["source"]["text"].strip() not in result.text
    with store._connection() as connection:
        assert connection.execute("SELECT count(*) FROM memory_source_texts").fetchone()[0] == 0
