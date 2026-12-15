from __future__ import annotations

import sqlite3

import pytest

from boxer_company.memory.contracts import (
    MemoryError,
    canonical_digest,
    source_revision,
)
from boxer_company.memory.policy import is_allowed_conversation_source
from boxer_company.memory.presentation import extract_memory_citations, render_memory
from boxer_company.memory.store import MemoryStore, initialize_memory_store


@pytest.fixture
def state(tmp_path):
    clock = [1_800_000_000.0]
    path = tmp_path / "private" / "memory.db"
    initialize_memory_store(path)
    return MemoryStore(path, clock=lambda: clock[0], debounce_seconds=0), clock


def source(text="앞으로 짧게 답해줘", *, ts="1800000000.000001"):
    return {"messageTs": ts, "revisionHash": source_revision(text), "authorId": "U1",
            "authorKind": "human", "text": text, "permalink": f"https://team.slack.com/archives/C1/p{ts.replace('.', '')}",
            "createdAt": ts, "editedAt": ""}


def capture(store, *, request="event1", message="1800000000.000001"):
    return store.create_capture(tenant_id="T1", actor_id="U1", channel_id="C1", thread_ts="1800000000.000001",
                                current_message_ts=message, channel_kind="channel", request_id=request,
                                route="company_freeform")


def upload(store, cap, sources):
    return store.put_chunk(tenant_id=cap["tenantId"], capture_id=cap["captureId"], actor_id=cap["actorId"],
                           claim_token=cap["claimToken"], chunk_no=0, sources=sources, coverage="complete", is_last=True,
                           total_chunks=1, input_digest=canonical_digest([canonical_digest(sources)]))


def candidate(item):
    return {"kind": "person", "category": "preference", "subjectUserId": item["authorId"],
            "topicKey": "response_length", "text": "짧은 답변을 선호함", "evidenceType": "self_statement",
            "sources": [{"sourceId": item["sourceId"], "quote": item["text"], "relation": "supports"}],
            "subjects": [], "action": "add"}


def publish(store, cap=None, sources=None):
    cap = cap or capture(store)
    upload(store, cap, sources or [source()])
    job = store.claim_job("worker")
    identity = {"tenant_id": "T1", "job_id": job["jobId"], "claim_token": job["claimToken"]}
    inputs = store.inputs(**identity)
    for chunk in inputs:
        values = [candidate(item) for item in chunk["sources"]]
        store.stage_candidates(**identity, chunk_no=chunk["chunkNo"], candidates=values)
    store.complete(**identity)


def verified(items):
    return [{"sourceId": ref["sourceId"], "revisionHash": ref["revisionHash"], "status": "verified"}
            for item in items for ref in item["sources"]]


def test_initialization_is_explicit_private_and_rejects_missing_runtime_file(state):
    store, _ = state
    assert store.path.stat().st_mode & 0o777 == 0o600
    store.path.unlink()
    assert not store.health()
    with pytest.raises(MemoryError, match="memory_storage_missing"):
        capture(store)
    assert not store.path.exists()


def test_cross_channel_style_exposes_only_own_canonical_value(state):
    store, _ = state
    private_text = "비공개 프로젝트 오로라 검토 중이야. 짧은 답변을 선호함"
    publish(store, sources=[source(private_text)])
    entries = store.retrieval_candidates("T1", "PUBLIC", "U1", "other-thread", "오늘 얘기해줘")
    assert len(entries) == 1 and entries[0]["styleOnly"] is True
    assert store.load_verified_items(tenant_id="T1", channel_id="PUBLIC", candidates=entries, verified_sources=verified(entries)) == []
    assert store.load_verified_items(tenant_id="T1", channel_id="PUBLIC", actor_id="U2", candidates=entries, verified_sources=verified(entries)) == []
    loaded = store.load_verified_items(tenant_id="T1", channel_id="PUBLIC", actor_id="U1", candidates=entries, verified_sources=verified(entries))
    assert loaded == [{"kind": "personal_style", "topicKey": "response_length", "value": "short"}]
    for supplied in (loaded, entries):
        rendered, selected = render_memory(supplied)
        assert selected == {}
        assert all(token not in rendered for token in ("C1", "slack.com", "오로라", "sourceId", "memoryId", "U1", "sourceTimes"))
    assert extract_memory_citations("답변 [memory:" + entries[0]["memoryId"] + "]", {entries[0]["memoryId"]: entries[0]}) == ("답변", ())
    assert store.retrieval_candidates("T1", "PUBLIC", "U2", "other-thread", "U1 답변 선호", mentioned_user_ids=["U1"]) == []
    assert store.retrieval_candidates("OTHER_TENANT", "PUBLIC", "U1", "other-thread", "답변") == []
    assert store.list_own_memories("T1", "PUBLIC", "U1") == []


def test_delete_cancels_running_job_and_late_capture_chunk(state):
    store, _ = state
    cap = capture(store)
    upload(store, cap, [source()])
    job = store.claim_job("worker")
    store.source_event(tenant_id="T1", channel_id="C1", message_ts="1800000000.000001", event_type="deleted", event_id="delete1")
    with pytest.raises(MemoryError, match="claim_stale"):
        store.complete(tenant_id="T1", job_id=job["jobId"], claim_token=job["claimToken"])
    with pytest.raises(MemoryError):
        upload(store, cap, [source()])
    with sqlite3.connect(store.path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM memory_job_inputs").fetchone()[0] == 0


def test_sensitive_source_never_persisted_and_coverage_stays_partial(state):
    store, _ = state
    cap = capture(store)
    unsafe = [source("password=secret-never-persist")]
    safe = [source("앞으로 결론부터 알려줘", ts="1800000000.000001")]
    store.put_chunk(tenant_id="T1", capture_id=cap["captureId"], actor_id="U1", claim_token=cap["claimToken"], chunk_no=0, sources=unsafe)
    store.put_chunk(tenant_id="T1", capture_id=cap["captureId"], actor_id="U1", claim_token=cap["claimToken"], chunk_no=1, sources=safe, coverage="complete", is_last=True, total_chunks=2, input_digest=canonical_digest([canonical_digest(unsafe), canonical_digest(safe)]))
    with sqlite3.connect(store.path) as connection:
        dump = "\n".join(connection.iterdump())
        assert "secret-never-persist" not in dump
        assert connection.execute("SELECT coverage FROM memory_threads").fetchone()[0] == "partial"


def test_forget_removes_payload_and_prevents_recollection(state):
    store, clock = state
    publish(store)
    memory = store.list_own_memories("T1", "C1", "U1")[0]
    result = store.forget_item(tenant_id="T1", channel_id="C1", actor_id="U1", memory_id=memory["memoryId"], request_id="forget1")
    assert result["durabilityState"] == "pending"
    assert store.list_own_memories("T1", "C1", "U1") == []
    store.mark_deletion_durable(result["id"], 1)
    assert next(event for event in store.deletion_events() if event["id"] == result["id"])["durabilityState"] == "durable"
    clock[0] += 1
    cap = capture(store, request="event2", message="1800000001.000001")
    publish(store, cap, [source("앞으로 짧게 답해줘", ts="1800000001.000001")])
    assert store.list_own_memories("T1", "C1", "U1") == []


def test_other_actor_cannot_forget_memory(state):
    store, _ = state
    publish(store)
    memory = store.list_own_memories("T1", "C1", "U1")[0]
    with pytest.raises(MemoryError, match="own_item_required"):
        store.forget_item(tenant_id="T1", channel_id="C1", actor_id="U2", memory_id=memory["memoryId"], request_id="attack")


@pytest.mark.parametrize("channel,stamp", [
    ("C0621TL2HSB", "1788188400.000001"),
    ("C068FVD5V7Y", "1793458800.000000"),
])
def test_raw_only_channel_blocks_derived_capture_and_preference_regardless_of_period(state, channel, stamp):
    store, _ = state
    arguments = {"tenant_id": "T19PA3EPL", "channel_id": channel, "actor_id": "U1",
                 "thread_ts": stamp, "current_message_ts": stamp, "request_id": "all-period-raw-only"}
    with pytest.raises(MemoryError, match="memory_raw_only_scope"):
        store.create_capture(**arguments, channel_kind="private_channel", route="freeform")
    with pytest.raises(MemoryError, match="memory_raw_only_scope"):
        store.set_own_preference(**arguments, topic_key="response_length", text="짧은 답변 선호", source={})
    with store._connection() as connection:
        for table in ("memory_jobs", "memory_sources", "memory_items"):
            assert connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0


def test_long_unrelated_hangul_remains_an_allowed_conversation_source():
    # 실행 시간 임계값 대신 실제 전체 정책 경로가 무관 본문을 그대로 허용하는지 검사한다.
    text = "가" * 40000
    assert is_allowed_conversation_source(text)
