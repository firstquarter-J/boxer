"""대화 질문의 문맥 한도와 기억 관리 명령의 원문 확인을 검증한다."""

from dataclasses import replace
from unittest.mock import Mock

import pytest

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.memory.contracts import source_revision
from boxer_company_adapter_slack.memory.conversation import SlackConversationMemory

TENANT, ORIGIN = "T19PA3EPL", "CCTX"
PARENT, ANCHOR, CUTOFF = "1792335000.000001", "1792371600.000001", "1792396000.000001"


def memory_request(destination=ORIGIN, **changes):
    request = CompanyAssistantRequest(request_id="context-http-test", tenant_id=TENANT, actor_id="UDOYUN",
        channel="slack", conversation_id=CUTOFF, question="오늘 나래가 한 말 요약해줘", locale="ko-KR",
        metadata={"route_group": "freeform", "channel_id": destination},
        memory_context={"workspaceId": TENANT, "actorId": "UDOYUN", "channelId": destination,
            "channelKind": "private_channel", "threadTs": CUTOFF, "currentMessageTs": CUTOFF, "triggerKind": "app_mention"})
    return replace(request, **changes)


def reference():
    return {"sourceId": "src_narae", "channelId": ORIGIN, "channelKind": "private_channel",
            "threadTs": PARENT, "messageTs": ANCHOR, "revisionHash": source_revision("제가 왜요")}


class PreparedApi:
    def __init__(self, response):
        self.response, self.calls = response, []

    def call(self, path, payload):
        self.calls.append((path, payload))
        return self.response


@pytest.mark.parametrize(
    ("question", "max_entries", "max_chars"),
    [("오늘 한 말 요약해줘", 12, 5_000), ("내 기억 보여줘", 100, 12_000)],
)
def test_memory_retrieval_keeps_the_same_window_as_the_turn(question, max_entries, max_chars):
    api = PreparedApi({"retrievalId": None, "sources": []})
    adapter = SlackConversationMemory(api, is_allowed=lambda *_: True)
    adapter.client = object()
    # 짧은 대화는 최근 항목 수를, 긴 발화는 전체 글자 수를 기준으로 자른다.
    entries = tuple({"source": "slack", "text": str(i)} for i in range(105))
    adapter.prepare(memory_request(question=question, context_entries=entries))
    adapter.prepare(memory_request(question=question, context_entries=(
        *entries, {"source": "slack", "text": "가" * 13_000},
    )))
    (_, short), (_, long) = api.calls
    assert [e["text"] for e in short["contextEntries"]] == [e["text"] for e in entries[-max_entries:]]
    assert [e["text"] for e in long["contextEntries"]] == ["가" * max_chars]


def test_memory_management_keeps_source_revision_verification_even_with_stored_only_marker(monkeypatch):
    api = PreparedApi({"retrievalId": "manage_one", "sources": [reference()], "storedOnly": True})
    adapter = SlackConversationMemory(api, is_allowed=lambda *_: True)
    adapter.client = slack = Mock(spec=["conversations_replies"])
    slack.conversations_replies.return_value = {
        "ok": True, "has_more": False,
        "messages": [{"ts": ANCHOR, "thread_ts": PARENT, "user": "UNARAE", "text": "제가 왜요"}],
    }
    monkeypatch.setattr(adapter, "_bounded_client", lambda _timeout: slack)
    prepared = adapter.prepare(memory_request(question="내 기억 보여줘"))
    assert prepared.memory_context["retrievalId"] == "manage_one"
    assert prepared.memory_context["verifications"] == [{"sourceId": "src_narae",
        "revisionHash": source_revision("제가 왜요"), "status": "verified"}]
    slack.conversations_replies.assert_called_once()
