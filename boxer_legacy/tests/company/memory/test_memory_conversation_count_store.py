"""실제 기억 SQLite만 읽어 저장 발췌의 범위, 단위와 삭제 경계를 검증한다."""

from __future__ import annotations

import pytest

from boxer_company.memory.contracts import (
    canonical_digest,
    source_identity,
    source_revision,
)
from boxer_company.memory.conversation_count_store import count_stored_messages
from boxer_company.memory.store import MemoryStore, initialize_memory_store

TENANT, CHANNEL, AUTHOR = "T1", "C1", "UDD"
STAMP, CUTOFF = "1792100001.000001", "1792670000.000001"
PERIOD = {"kind": "year", "startTs": "1767193200.000000", "endTs": "1798729200.000000", "cutoffTs": CUTOFF}


@pytest.fixture
def store(tmp_path):
    path = tmp_path / "private" / "memory.db"
    initialize_memory_store(path)
    return MemoryStore(path, clock=lambda: float(CUTOFF), debounce_seconds=0)


def add_source(store, *, excerpt="씨발 피곤하다", tenant=TENANT, channel=CHANNEL, author=AUTHOR,
               stamp=STAMP, edited="", state="current", kind="private_channel", author_kind="human"):
    revision = source_revision(excerpt, edited)
    identity = source_identity(tenant, channel, stamp, revision)
    thread = "thr_" + canonical_digest([tenant, channel])
    with store._connection(write=True) as connection:
        connection.execute("INSERT OR IGNORE INTO memory_threads(id,tenant_id,channel_id,thread_ts,channel_kind) VALUES(?,?,?,?,?)",
                           (thread, tenant, channel, "1760000000.000001", kind))
        connection.execute("INSERT INTO memory_sources(id,tenant_id,channel_id,thread_id,message_ts,revision_hash,author_id,"
                           "author_kind,created_at,edited_at,permalink,excerpt,state,last_verified_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           (identity, tenant, channel, thread, stamp, revision, author, author_kind, stamp, edited,
                            f"https://team.slack.com/archives/{channel}/p{stamp.replace('.', '')}", excerpt, state, float(CUTOFF)))
    return identity


def add_item(store, source_id, *, name, topic):
    with store._connection(write=True) as connection:
        source = connection.execute("SELECT * FROM memory_sources WHERE id=?", (source_id,)).fetchone()
        connection.execute("INSERT INTO memory_items(id,tenant_id,scope_channel_id,origin_thread_id,kind,category,subject_user_id,"
                           "topic_key,text,evidence_type,valid_from,observed_at,updated_at,extractor_version,status,valid_until) "
                           "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           (name, source["tenant_id"], source["channel_id"], source["thread_id"], "person", "fact", source["author_id"],
                            topic, "회의 담당이야", "self_statement", 0, 0, 0, "test", "active", None))
        connection.execute("INSERT INTO memory_item_sources(tenant_id,memory_id,source_id,relation,evidence_span) VALUES(?,?,?,'supports',?)",
                           (source["tenant_id"], name, source_id, source["excerpt"]))


def count(store, *, tenant=TENANT, channel=CHANNEL, period=PERIOD):
    return count_stored_messages(store, tenant_id=tenant, channel_id=channel, author_id=AUTHOR, period=period)


def test_normal_scope_filters_tenant_author_channel_bot_and_noncurrent_sources(store):
    add_source(store)
    add_source(store, excerpt="지랄", tenant="T2")
    add_source(store, excerpt="개새끼", channel="COTHER")
    add_source(store, excerpt="존나", author="UOTHER", stamp="1792100002.000001")
    add_source(store, excerpt="병신", state="superseded", stamp="1792100003.000001")
    add_source(store, excerpt="좆", author_kind="boxer", stamp="1792100004.000001")
    result = count(store)
    assert result["eligibleStoredMessageCount"] == 1 and result["matchedExpressions"] == ["씨발"]
    empty = count(store, channel="CEMPTY")
    assert empty["eligibleStoredMessageCount"] == 0 and empty["matchedExpressions"] == []


def test_fixed_hub_only_extends_to_same_tenant_private_channels(store):
    tenant, hub = "T19PA3EPL", "C068FVD5V7Y"
    add_source(store, tenant=tenant, channel=hub)
    add_source(store, excerpt="존나", tenant=tenant, channel="CPRIVATE")
    add_source(store, excerpt="지랄", tenant=tenant, channel="CPUBLIC", kind="channel")
    add_source(store, excerpt="개새끼", tenant=tenant, channel="D1", kind="dm")
    add_source(store, excerpt="병신", tenant=tenant, channel="G1", kind="group_dm")
    add_source(store, excerpt="좆", tenant="OTHER", channel="CPRIVATE")
    result = count(store, tenant=tenant, channel=hub)
    assert result["eligibleStoredMessageCount"] == 2 and result["channelCount"] == 2
    assert result["matchedExpressions"] == ["씨발", "존나"]
    assert count(store, tenant="OTHER", channel=hub)["eligibleStoredMessageCount"] == 0


def test_period_has_precise_kst_floor_exclusive_end_and_original_question_cutoff(store):
    for stamp in ("1767193199.999999", "1767193200.000000", CUTOFF, "1792670000.000002", "1798729200.000000"):
        add_source(store, stamp=stamp)
    add_source(store, stamp="1792100002.000001", edited="1792670000.000002")
    result = count(store)
    assert result["eligibleStoredMessageCount"] == result["matchedMessageCount"] == 2
    ended = {**PERIOD, "endTs": CUTOFF}
    assert count(store, period=ended)["eligibleStoredMessageCount"] == 1
