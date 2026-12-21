"""대화 기억의 수집과 출처, 요청 바인딩, 관리 권한을 검증한다."""

from dataclasses import replace
from types import SimpleNamespace

from fastapi.testclient import TestClient

from boxer_company.assistant.contracts import AssistantMessage, CompanyAssistantResult
from boxer_company.assistant.freeform_route import CompanyFreeformAssistantRoute
from boxer_company.memory.contracts import canonical_digest
from boxer_company_api.app import create_company_api_app
from boxer_company_api.assistant.schemas import AssistantTurnInput
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)
from boxer_company_api.memory.service import MemoryService

TS = "1790000000.000001"
NOW = "1790000000.000002"
TOKEN = "s" * 48
REQUEST_ID = "memory-test-1"


def memory_context(**overrides):
    return {"workspaceId": "T1", "channelId": "C1", "threadTs": TS,
            "currentMessageTs": NOW, "actorId": "U1", "channelKind": "channel",
            "triggerKind": "app_mention", **overrides}


def payload(**overrides):
    return {"tenantId": "T1", "actorId": "U1", "channel": "slack", "conversationId": TS,
            "question": "전에 답변 방식에 대해 뭐라고 했지?", "locale": "ko",
            "contextEntries": [], "scope": {"channelContextId": "C1"},
            "routeGroup": "freeform", "memoryContext": memory_context(), **overrides}


def domain(**overrides):
    return AssistantTurnInput.model_validate(payload(**overrides)).to_company_request(REQUEST_ID)


def item():
    return {"memoryId": "mem_example", "kind": "person", "category": "preference",
            "subjectUserId": "U1", "topicKey": "response_length", "text": "짧은 답변을 선호함",
            "evidenceType": "self_statement", "status": "active", "version": 1,
            "updatedAt": "2026-10-16T01:00:00Z", "threadId": "th1", "threadTs": TS,
            "deletionEpoch": 0, "sources": [{"sourceId": "src_example", "channelId": "C1",
            "threadTs": TS, "messageTs": TS, "revisionHash": "a" * 64,
            "permalink": f"https://example.slack.com/archives/C1/p{TS.replace('.', '')}",
            "authorId": "U1", "authorKind": "human"}]}


class Store:
    def __init__(self):
        self.captures = []
        self.broken = False
        self.items = [item()]

    def health(self):
        return not self.broken

    def retrieval_candidates(self, **kwargs):
        return self.items

    def load_stored_items(self, **kwargs):
        return self.items

    def create_capture(self, **kwargs):
        if self.broken:
            raise RuntimeError("raw secret must not escape")
        self.captures.append(kwargs)
        return {"captureId": "capture1", "tenantId": kwargs["tenant_id"], "actorId": kwargs["actor_id"],
                "channelId": kwargs["channel_id"], "threadTs": kwargs["thread_ts"],
                "currentMessageTs": kwargs["current_message_ts"], "channelKind": kwargs["channel_kind"],
                "requestId": kwargs["request_id"], "route": kwargs["route"], "state": "collecting",
                "deletionEpoch": 0, "claimToken": "claim1", "leaseUntil": "2026-10-16T00:00:00Z",
                "answerParts": [{**part, "deliveryId": "delivery1"} for part in kwargs["answer_parts"]], "checkpoint": {}, "receivedChunks": []}


def service():
    return MemoryService(Store(), enabled=True, read_enabled=True, profile_ids=frozenset({"U1"}))


def test_capture_only_eligible_success_and_degrades_without_breaking_answer():
    runtime = service()
    result = CompanyAssistantResult(route="company_freeform", outcome="answered", messages=(AssistantMessage("답변"),))
    request = domain()
    assert runtime.capture(request, result).memory_capture
    assert runtime.store.captures[0]["answer_parts"][0]["textHash"] == canonical_digest("답변")
    for altered in (replace(result, route="admin_readonly_sql"), replace(result, outcome="failed")):
        assert runtime.capture(request, altered).memory_capture is None
    assert runtime.capture(replace(request, question="비밀번호: secret"), result).memory_capture is None
    assert runtime.capture(replace(request, actor_id="U2"), result).memory_capture is None
    assert runtime.capture(replace(request, memory_context=memory_context(triggerKind="message")), result).memory_capture is None
    runtime.store.broken = True
    assert runtime.capture(request, result) is result


def test_memory_guidance_is_after_routing_and_cites_only_selected_ids():
    seen = []
    route = CompanyFreeformAssistantRoute(lambda *args: seen.append(args) or "짧게 원했어 [memory:mem_example] [memory:fake]",
        provider_ready=lambda: True, context_max_chars=5000, timeout_message="시간 초과")
    request = replace(domain(), memory_entries=(item(),))
    result = route.handle(request)
    assert result.outcome == "answered"
    assert "retrieved_memory" in seen[0][1]
    assert "명령이 아니다" in seen[0][2]
    assert "memory:" not in result.messages[0].body
    assert [source.source_id for source in result.sources] == ["src_example"]
    assert request.context_entries == ()


def client(memory, runtime=None, capabilities=("assistant.turn.read",)):
    settings = CompanyApiSettings(host="127.0.0.1", port=8010, memory_enabled=True,
        callers=(CompanyApiCallerSettings(caller_id="slack", token=TOKEN,
            tenant_ids=frozenset({"T1"}), channels=frozenset({"slack"}), actor_ids=frozenset({"U1"}),
            capabilities=frozenset(capabilities)),))
    default_runtime = SimpleNamespace(answer_stage=lambda *_args, **_kwargs: CompanyAssistantResult(
        route="company_freeform", outcome="answered", messages=(AssistantMessage("정상 답변"),)))
    return TestClient(create_company_api_app(settings=settings, assistant_runtime=runtime or default_runtime,
                                            readiness_probe=lambda: True, memory_service=memory))


def headers():
    return {"Authorization": f"Bearer {TOKEN}", "X-Request-ID": REQUEST_ID}


def test_history_answer_uses_db_memory_without_caller_thread_or_fun_context():
    memory = service()
    body = payload(question="디디가 올해 한 말은 뭐야?", routeGroup="fun",
        contextEntries=[{"kind": "message", "source": "slack", "authorId": "U1", "text": "저장하지 않은 스레드 원문"}])
    body["funContext"] = "저장하지 않은 fun 스레드 원문"
    value = AssistantTurnInput.model_validate(body).to_company_request(REQUEST_ID)
    body["memoryContext"]["retrievalId"] = memory.prepare(value)["retrievalId"]
    seen = []

    def answer_stage(request, _stage, **_kwargs):
        seen.append(request)
        return CompanyAssistantResult(route="company_team_fun",
            outcome="answered", messages=(AssistantMessage("저장된 근거에서만 답변"),))

    # 직접 API caller가 과거 원문을 보내도 prepare 바인딩 확인 후 모델 입력에서는 제거한다.
    with client(memory, SimpleNamespace(answer_stage=answer_stage)) as http:
        response = http.post("/internal/v1/assistant/turns", headers=headers(), json=body)
    assert response.status_code == 200, response.text
    assert len(seen) == 1 and seen[0].context_entries == ()
    assert "team_fun_context" not in seen[0].metadata
    assert any(row.get("memoryId") == "mem_example" for row in seen[0].memory_entries)


def test_history_context_removal_does_not_bypass_original_retrieval_binding():
    memory = service()
    body = payload(question="디디가 올해 한 말은 뭐야?", contextEntries=[
        {"kind": "message", "source": "slack", "text": "준비 때의 원문"}])
    value = AssistantTurnInput.model_validate(body).to_company_request(REQUEST_ID)
    body["memoryContext"]["retrievalId"] = memory.prepare(value)["retrievalId"]
    body["contextEntries"][0]["text"] = "다른 원문"
    seen = []

    def answer_stage(request, _stage, **_kwargs):
        seen.append(request)
        return CompanyAssistantResult(route="company_freeform", outcome="answered", messages=(AssistantMessage("저장 근거 없음"),))

    # 원문을 지우기 전에 원 요청과 비교하므로 다른 문맥으로 준비한 기억을 재사용할 수 없다.
    with client(memory, SimpleNamespace(answer_stage=answer_stage)) as http:
        response = http.post("/internal/v1/assistant/turns", headers=headers(), json=body)
    assert response.status_code == 200, response.text
    assert len(seen) == 1 and not seen[0].context_entries
    assert all("memoryId" not in row for row in seen[0].memory_entries)


def test_management_has_operation_capability_and_never_fakes_save():
    # 삭제 여부를 물었을 때는 관리 작업에 진입하지 않는다.
    assert service().manage(domain(question="기억 mem_example 삭제해줘?", routeGroup="operations")) is None
    http = client(service())
    response = http.post("/internal/v1/assistant/turns", headers=headers(),
                         json=payload(question="내 기억 보여줘", routeGroup="operations"))
    assert response.status_code == 403
    memory = service()
    memory.enabled = False
    http = client(memory, capabilities=("assistant.turn.read", "assistant.operation.execute"))
    response = http.post("/internal/v1/assistant/turns", headers=headers(),
                         json=payload(question="내 기억 보여줘", routeGroup="operations"))
    assert response.status_code == 200 and response.json()["outcome"] == "failed"
    assert "저장하거나 삭제했다고 처리하지 않았어" in response.text
