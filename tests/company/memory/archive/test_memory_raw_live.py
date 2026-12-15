"""지연된 원문 수정과 삭제의 처리 순서, 백업 복원 시 원문 재노출 방지."""

from __future__ import annotations

import pytest

from boxer_company.memory import raw_live
from boxer_company.memory.contracts import (
    MemoryError,
    source_revision,
)
from boxer_company.memory.raw_policy import RAW_ONLY_TENANT_ID
from boxer_company.memory.store import MemoryStore, initialize_memory_store
from tests.company.memory.test_memory_backup import backup

TENANT, CHANNEL, AUTHOR = RAW_ONLY_TENANT_ID, "C0621TL2HSB", "UTEST1"
MESSAGE, THREAD = "1792100001.000001", "1760000000.000001"
EVENT = "1792100002.000001"
TEXT = "  합성 원문은 공백까지 보존해\n"


@pytest.fixture
def store(tmp_path, monkeypatch):
    from boxer_company.memory import raw_source_policy

    # 외부 권한 파일을 읽지 않고 서버 팀원 목록만 합성 값으로 대체한다.
    monkeypatch.setattr(raw_live, "TEAM_MEMBER_PROFILES", ({"user_id": AUTHOR}, {"user_id": "UTEST2"}))
    monkeypatch.setattr(raw_source_policy, "TEAM_MEMBER_PROFILES", ({"user_id": AUTHOR}, {"user_id": "UTEST2"}))
    return MemoryStore(initialize_memory_store(tmp_path / "private" / "memory.db"), clock=lambda: 1_800_000_000.0)


def source(text=TEXT, *, author=AUTHOR, edited="", thread=THREAD, message=MESSAGE):
    return {"authorId": author, "authorKind": "human", "messageTs": message, "threadTs": thread,
            "text": text, "editedAt": edited, "createdAt": message, "revisionHash": source_revision(text, edited),
            "permalink": "https://offline.slack.com/archives/" + CHANNEL + "/p" + message.replace(".", "")}


def ingest(store, **changes):
    values = {"tenant_id": TENANT, "channel_id": CHANNEL, "message_ts": MESSAGE, "actor_id": AUTHOR,
              "event_id": "event1", "event_ts": EVENT, "event_type": "created", "source": source()}
    return raw_live.ingest_raw_event(store, **{**values, **changes})


def text_rows(store):
    with store._connection() as connection:
        return [row[0] for row in connection.execute("SELECT text FROM memory_source_texts")]


def watermark(store):
    with store._connection() as connection:
        return dict(connection.execute("SELECT * FROM memory_raw_event_states").fetchone())


def test_edit_received_before_creation_preserves_newer_revision(store):
    edited = source("먼저 도착한 수정본", edited="1792100003.000001")
    ingest(store, event_id="edit-first", event_type="changed", event_ts="1792100004.000001", source=edited)
    assert ingest(store)["status"] == "stale"
    assert text_rows(store) == [edited["text"]]


def test_delete_before_creation_blocks_late_original(store):
    deleted = ingest(store, event_id="deleted", event_type="deleted", event_ts="1792100005.000001", source=None, actor_id=None)
    assert deleted["status"] == "deleted" and not deleted["stored"]
    assert ingest(store, event_id="late-new", event_ts="1792100010.000001")["status"] == "stale"
    assert not text_rows(store) and watermark(store)["state"] == "deleted"
    with store._connection() as connection:
        event = connection.execute("SELECT * FROM memory_events WHERE deletion_kind='source'").fetchone()
        assert event["source_message_id"] == MESSAGE and event["durability_state"] == "pending"


def test_actor_or_thread_forgery_cannot_erase_another_authors_body(store):
    ingest(store)
    forged = source("조작한 합성 원문", author="UTEST2", edited="1792100003.000001")
    with pytest.raises(MemoryError, match="identity_conflict"):
        ingest(store, actor_id="UTEST2", event_id="forged-owner", event_type="changed", event_ts="1792100005.000001", source=forged)
    forged = source("다른 스레드", thread="1760000001.000001")
    with pytest.raises(MemoryError, match="identity_conflict"):
        ingest(store, event_id="forged-thread", event_type="changed", event_ts="1792100005.000001", source=forged)
    assert text_rows(store) == [TEXT]


def write(store, message, identity, *, text=TEXT, edited="", event_type="created", event_ts=None):
    item = source(text, message=message, edited=edited)
    return ingest(store, message_ts=message, event_id=identity, event_ts=event_ts or edited or message, event_type=event_type,
        source=item if event_type in {"created", "changed"} else None,
        actor_id=AUTHOR if event_type in {"created", "changed"} else None)


def rows(store, statement):
    with store._connection() as connection:
        return [dict(row) for row in connection.execute(statement)]


def no_derivatives(store):
    for table in ("memory_jobs", "memory_job_inputs", "memory_items", "memory_summaries"):
        assert rows(store, f"SELECT COUNT(*) AS count FROM {table}") == [{"count": 0}]


def test_mixed_month_snapshot_replay_cleanup_preserves_new_body_and_removes_deleted_body(store, tmp_path):
    # 구 snapshot의 본문은 journal로 제거하고 새 snapshot의 일치하는 최신 본문은 보존한다.
    service, _ = backup()
    november, january = "1793458800.000000000", "1798729200.000000000"
    for number, message in enumerate((MESSAGE, november, january)):
        write(store, message, f"created-{number}", text=f"합성 월별 원문 {number}")
    original_provenance = rows(store, "SELECT * FROM memory_raw_imports ORDER BY id")
    old = service.create_snapshot(store)
    write(store, november, "edited-november", text="합성 최신 11월 원문", edited="1798729201.000001", event_type="changed")
    write(store, january, "deleted-january", event_ts="1798729202.000001", event_type="deleted")
    service.flush_deletions(store)
    newest = service.create_snapshot(store)
    for name, snapshot, expected in (("old", old, ["합성 월별 원문 0"]),
            ("new", newest, ["합성 월별 원문 0", "합성 최신 11월 원문"])):
        directory = tmp_path / name
        directory.mkdir(mode=0o700)
        destination = directory / "memory.db"
        service.restore_snapshot(snapshot["key"], destination, store_factory=MemoryStore)
        restored = MemoryStore(destination)
        restored.cleanup(restored=True)
        assert sorted(text_rows(restored)) == sorted(expected)
        restored_provenance = rows(restored, "SELECT * FROM memory_raw_imports")
        assert all(row in restored_provenance for row in original_provenance)
        no_derivatives(restored)
