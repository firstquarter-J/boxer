from __future__ import annotations

import sqlite3
from unittest.mock import patch

import pytest

from boxer_company.memory.contracts import canonical_digest, source_revision
from boxer_company.memory.store import MemoryStore, initialize_memory_store

TENANT = "T19PA3EPL"
HUB = "C068FVD5V7Y"
STAMP = "1800000000.000001"


@pytest.fixture
def store(tmp_path):
    path = tmp_path / "private" / "memory.db"
    initialize_memory_store(path)
    return MemoryStore(path, clock=lambda: 1_800_000_000.0, debounce_seconds=0)


def publish(store, channel, kind="private_channel", *, tenant=TENANT):
    # 읽기 경계는 원문 전환 전의 기억을 검증한다. fixture 생성 때만 이전 쓰기 정책을 사용한다.
    with patch("boxer_company.memory.raw_policy.is_raw_only_channel", return_value=False):
        return _publish_legacy(store, channel, kind, tenant=tenant)


def _publish_legacy(store, channel, kind, *, tenant):
    # 원본 채널 종류와 워크스페이스는 수집 시점의 값을 사용한다.
    text = "내가 안내문 검토를 맡았어"
    cap = store.create_capture(
        tenant_id=tenant, actor_id="UDD", channel_id=channel, thread_ts=STAMP,
        current_message_ts=STAMP, channel_kind=kind, request_id=f"capture-{tenant}-{channel}",
        route="company_freeform",
    )
    sources = [{
        "messageTs": STAMP, "revisionHash": source_revision(text), "authorId": "UDD",
        "authorKind": "human", "text": text, "createdAt": STAMP, "editedAt": "",
        "permalink": f"https://team.slack.com/archives/{channel}/p{STAMP.replace('.', '')}",
    }]
    store.put_chunk(
        tenant_id=tenant, capture_id=cap["captureId"], actor_id="UDD", claim_token=cap["claimToken"],
        chunk_no=0, sources=sources, coverage="complete", is_last=True, total_chunks=1,
        input_digest=canonical_digest([canonical_digest(sources)]),
    )
    job = store.claim_job("worker")
    identity = {"tenant_id": tenant, "job_id": job["jobId"], "claim_token": job["claimToken"]}
    item = store.inputs(**identity)[0]["sources"][0]
    store.stage_candidates(**identity, chunk_no=0, candidates=[{
        "kind": "person", "category": "fact",
        "subjectUserId": "UDD", "topicKey": "안내문 검토",
        "text": "안내문 검토를 맡음",
        "evidenceType": "self_statement", "action": "add", "subjects": [],
        "sources": [{"sourceId": item["sourceId"], "quote": text, "relation": "supports"}],
    }])
    store.complete(**identity)
    return store.list_own_memories(tenant, channel, "UDD")[0]


def candidates(store, destination):
    return store.retrieval_candidates(
        TENANT, destination, "UREADER", "other-thread", "디디가 안내문 검토를 맡았어?", mentioned_user_ids=["UDD"],
    )


def verified(items):
    return [{"sourceId": source["sourceId"], "revisionHash": source["revisionHash"], "status": "verified"}
            for item in items for source in item["sources"]]


def load(store, destination, items):
    return store.load_verified_items(
        tenant_id=TENANT, channel_id=destination, actor_id="UREADER",
        candidates=items, verified_sources=verified(items),
    )


def test_hub_reads_local_and_same_tenant_private_sources_only(store):
    local = publish(store, HUB)
    private = publish(store, "CPRIVATE")
    publish(store, "CPUBLIC", "channel")
    publish(store, "DPRIVATE", "dm")
    publish(store, "GPRIVATE", "group_dm")
    publish(store, "COTHER", tenant="OTHER_TENANT")

    selected = candidates(store, HUB)
    assert {item["memoryId"] for item in selected} == {local["memoryId"], private["memoryId"]}
    assert {item["memoryId"] for item in load(store, HUB, selected)} == {local["memoryId"], private["memoryId"]}
    assert all(source["channelKind"] == "private_channel" for item in selected for source in item["sources"])


def test_source_kind_changes_between_search_and_verification_are_rechecked(store):
    publish(store, "CPRIVATE")
    selected = candidates(store, HUB)
    assert len(selected) == 1
    with sqlite3.connect(store.path) as connection:
        connection.execute("UPDATE memory_threads SET channel_kind='channel' WHERE channel_id='CPRIVATE'")
    assert load(store, HUB, selected) == []
    assert candidates(store, HUB) == []
