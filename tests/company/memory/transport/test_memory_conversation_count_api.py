"""지원 기간과 저장한 근거에 따라 달라지는 대화 집계 답변."""


import pytest
from fastapi.testclient import TestClient

from boxer_company.memory.store import MemoryStore, initialize_memory_store
from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)
from boxer_company_api.memory.service import MemoryService
from tests.company.memory.test_memory_conversation_count_store import (
    add_item,
    add_source,
)

TENANT, CHANNEL, ACTOR, DD = "T1", "C1", "UA", "UDD"
NOW = "1792650000.000001"
TOKEN = "conversation-count-test-" + "x" * 40


def headers(request_id="stored-count-1"):
    return {"Authorization": "Bearer " + TOKEN, "X-Request-ID": request_id}


def turn(question):
    return {"tenantId": TENANT, "actorId": ACTOR, "channel": "slack",
        "conversationId": NOW, "question": question, "locale": "ko",
        "contextEntries": [], "routeGroup": "freeform", "scope": {"channelContextId": CHANNEL},
        "memoryContext": {"workspaceId": TENANT, "actorId": ACTOR, "channelId": CHANNEL,
                          "threadTs": NOW, "currentMessageTs": NOW, "channelKind": "private_channel",
                          "triggerKind": "app_mention"}}


@pytest.fixture
def state(tmp_path, monkeypatch):
    from boxer_company.team import context as team_chat_context
    monkeypatch.setattr(team_chat_context, "TEAM_MEMBER_PROFILES", (
        {"name": "DD", "aliases": ("dd", "디디"), "user_id": DD},
        {"name": "Hyun", "aliases": ("현",), "user_id": ACTOR},
    ))
    path = tmp_path / "private" / "memory.db"
    initialize_memory_store(path)
    store = MemoryStore(path)
    memory = MemoryService(store, enabled=True, read_enabled=True, profile_ids=frozenset({ACTOR, DD}))

    class Runtime:
        def answer_stage(self, *_args, **_kwargs):
            raise AssertionError("저장 집계와 지원 이전 대화 질문을 모델에 넘기면 안 됨")

        def answer(self, *_args, **_kwargs):
            raise AssertionError("routeGroup을 생략해도 저장 집계와 지원 이전 질문을 모델에 넘기면 안 됨")

    settings = CompanyApiSettings(host="127.0.0.1", port=8010, memory_enabled=True,
        memory_read_enabled=True, memory_state_path=str(path), callers=(CompanyApiCallerSettings(
            caller_id="count-test", token=TOKEN, tenant_ids=frozenset({TENANT}),
            channels=frozenset({"slack"}), actor_ids=frozenset({ACTOR}),
            capabilities=frozenset({"assistant.turn.read"})),))
    app = create_company_api_app(settings=settings, assistant_runtime=Runtime(), readiness_probe=lambda: True,
        memory_service=memory, automation_coordinator=None, automation_delivery_broker=None,
        hpa_change_coordinator=None)
    with TestClient(app) as client:
        yield store, client


def test_before_supported_period_is_rejected_before_counting_or_model_call(state, monkeypatch):
    question = "디디가 2025-12-31~2026-01-02 욕 몇 번 했어?"
    import boxer_company.memory.conversation_count_store as counting
    monkeypatch.setattr(counting, "count_stored_messages", lambda *_args, **_kwargs: pytest.fail("unsupported DB count"))
    _, client = state
    response = client.post("/internal/v1/assistant/turns", headers=headers(), json=turn(question))
    assert response.status_code == 200, response.text
    answer = response.json()
    assert "2026년 1월 1일" in answer["messages"][0]["body"] and answer["usedLlm"] is False
    assert answer["outcome"] == "needs_input"


def test_missing_excerpt_is_unavailable_and_next_query_observes_db_deletion(state):
    question = "디디가 올해 욕 몇 번 했어?"
    store, client = state
    add_source(store, excerpt="", stamp="1792100001.000001")
    first = client.post("/internal/v1/assistant/turns", headers=headers(), json=turn(question)).json()
    assert "확인할 수 없어" in first["messages"][0]["body"] and "0회라는 뜻은 아니야" in first["messages"][0]["body"]
    assert "확인된 욕 표현:" not in first["messages"][0]["body"]
    add_source(store, stamp="1792100002.000001")
    current = client.post("/internal/v1/assistant/turns", headers=headers("after-insert"),
        json=turn(question)).json()
    assert "메시지는 1건" in current["messages"][0]["body"]
    assert "`씨발`" in current["messages"][0]["body"]
    store.source_event(tenant_id=TENANT, channel_id=CHANNEL, message_ts="1792100002.000001",
        event_type="deleted", event_id="delete-stored-message")
    following = client.post("/internal/v1/assistant/turns", headers=headers("after-delete"),
        json=turn(question)).json()
    assert "확인할 수 없어" in following["messages"][0]["body"] and "메시지는 1건" not in following["messages"][0]["body"]
    assert "확인된 욕 표현:" not in following["messages"][0]["body"]


def test_stored_utterance_lookup_renders_chronology_and_supported_topics_without_model(state):
    question = "디디가 올해 한 욕을 날짜와 시간순으로 주제별로"
    # 저장 시각과 삽입 순서 대신 실제 발언 시각으로 정렬하고 연결된 저장 주제만 보여준다.
    store, client = state
    newer = add_source(store, excerpt="씨발 배포가 또 실패했네", stamp="1792100002.000001")
    older = add_source(store, excerpt="존나 야근 중이야", stamp="1792100001.000001")
    add_item(store, newer, name="deploy-context", topic="배포 오류")
    add_item(store, older, name="work-context", topic="야근")
    payload = turn(question)
    payload.pop("routeGroup")
    response = client.post("/internal/v1/assistant/turns", headers=headers(), json=payload)
    assert response.status_code == 200, response.text
    answer = response.json()
    assert answer["route"] == "company_conversation_count" and answer["outcome"] == "answered"
    assert answer["usedLlm"] is False
    body = answer["messages"][0]["body"]
    assert "날짜와 시간순 (KST)" in body and "저장된 주제별" in body
    assert body.index("존나 야근 중이야") < body.index("씨발 배포가 또 실패했네")
    assert "배포 오류" in body and "야근" in body
    assert not answer.get("sources") and "memoryCapture" not in answer
    # 숫자만 묻는 질문의 기존 집계에는 원문 목록을 추가하지 않는다.
    count = client.post("/internal/v1/assistant/turns", headers=headers("numeric-only"),
        json=turn("디디가 올해 욕 몇 번 했어?")).json()
    assert "메시지는 2건" in count["messages"][0]["body"]
    assert "날짜와 시간순" not in count["messages"][0]["body"]
    assert "배포가 또 실패했네" not in count["messages"][0]["body"]
