from __future__ import annotations

import hashlib
import io
import json
import sqlite3
from datetime import UTC, datetime

import pytest

from boxer_company.memory.backup import (
    MemoryBackup,
    MemoryBackupError,
    MemoryBackupSettings,
)
from boxer_company.memory.contracts import (
    canonical_digest,
    source_revision,
)
from boxer_company.memory.store import MemoryStore, initialize_memory_store


class S3Error(Exception):
    def __init__(self, code):
        self.response = {"Error": {"Code": code}}


class FakeS3:
    def __init__(self):
        self.objects = {}
        self.puts = []

    def put_object(self, **kwargs):
        key = kwargs["Key"]
        existing = self.objects.get(key)
        if kwargs.get("IfNoneMatch") == "*" and existing is not None:
            raise S3Error("PreconditionFailed")
        if kwargs.get("IfMatch") is not None and (not existing or existing["ETag"] != kwargs["IfMatch"]):
            raise S3Error("PreconditionFailed")
        self.puts.append(kwargs)
        self.objects[key] = {"data": kwargs["Body"], "ETag": hashlib.sha256(kwargs["Body"]).hexdigest(),
                             "ServerSideEncryption": kwargs["ServerSideEncryption"],
                             "LastModified": datetime.now(UTC)}
        return {}

    def get_object(self, **kwargs):
        if kwargs["Key"] not in self.objects:
            raise S3Error("NoSuchKey")
        obj = self.objects[kwargs["Key"]]
        return {**obj, "Body": io.BytesIO(obj["data"])}


def backup():
    client = FakeS3()
    result = MemoryBackup(MemoryBackupSettings("bucket", "memory", "kms-key"), client=client)
    result.initialize_journal()
    return result, client


def archive_source_text(store, text):
    # 별도 원문도 기존 source와 import의 tenant FK로 묶어 snapshot에 포함한다.
    with store._connection(write=True) as connection:
        source = connection.execute("SELECT * FROM memory_sources WHERE tenant_id='T1' LIMIT 1").fetchone()
        connection.execute("INSERT INTO memory_raw_imports VALUES(?,?,?,?,?,?,?,?,?,?)",
                           ("raw1", "T1", source["channel_id"], source["author_id"], "UOP", source["message_ts"],
                            source["message_ts"], canonical_digest("raw1"), "completed", store._clock()))
        connection.execute("INSERT INTO memory_source_texts VALUES(?,?,?,?,?)",
                           ("T1", source["id"], "raw1", text, store._clock()))


def event(event_id="delete-1"):
    return {"id": event_id, "tenantId": "T", "scopeChannelId": "C", "deletionKind": "subject_topic",
            "subjectId": "U", "topicKeyHash": "topic-hash", "cutoffAt": "2026-10-16T00:00:00+00:00"}


def test_deletion_chain_is_encrypted_idempotent_and_has_no_original_text():
    service, client = backup()
    first = {**event(), "text": "민감한 옛 기억"}
    assert service.append_deletion(first) == 1
    assert service.append_deletion(first) == 1
    assert service.append_deletion(event("delete-2")) == 2
    head, entries = service.verify_journal()
    assert head["sequence"] == 2
    assert entries[1]["previousHash"] == entries[0]["hash"]
    assert all(p["ServerSideEncryption"] == "aws:kms" and p["SSEKMSKeyId"] == "kms-key" for p in client.puts)
    assert "민감한 옛 기억" not in json.dumps(entries, ensure_ascii=False)


def test_corrupt_deletion_chain_is_rejected():
    service, client = backup()
    service.append_deletion(event())
    key = next(k for k in client.objects if "/events/" in k)
    client.objects[key]["data"] = b"{}"
    with pytest.raises(MemoryBackupError):
        service.verify_journal()


def test_real_sqlite_restore_replays_later_forget_without_resurrection(tmp_path):
    tmp_path.chmod(0o700)
    service, _ = backup()
    store = MemoryStore(initialize_memory_store(tmp_path / "original.db"))
    text = "앞으로 짧은 답변을 선호해"
    item = store.set_own_preference(
        tenant_id="T1", channel_id="C1", actor_id="U1", thread_ts="1000.000001", current_message_ts="1000.000001",
        request_id="remember", topic_key="response_length", text="짧은 답변 선호",
        source={"messageTs": "1000.000001", "authorId": "U1", "authorKind": "human", "text": text,
                "revisionHash": source_revision(text), "permalink": "https://test.slack.com/archives/C1/p1000000001"},
    )
    archive_source_text(store, text)
    snapshot = service.create_snapshot(store)
    store.forget_item(tenant_id="T1", channel_id="C1", actor_id="U1", memory_id=item["memoryId"], request_id="forget")
    assert service.flush_deletions(store) == 2
    restored = tmp_path / "restored.db"
    service.restore_snapshot(snapshot["key"], restored, store_factory=MemoryStore)
    restored_store = MemoryStore(restored)
    assert restored_store.list_own_memories("T1", "C1", "U1") == []
    assert restored_store.retrieval_candidates("T1", "C1", "U1", "1000.000001", "선호") == []
    with sqlite3.connect(restored) as db:
        assert db.execute("SELECT COUNT(*) FROM memory_job_inputs").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM memory_sources WHERE excerpt!=''").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM memory_items WHERE text!=''").fetchone()[0] == 0
        assert db.execute("SELECT COUNT(*) FROM memory_source_texts").fetchone()[0] == 0


def test_derived_purge_journal_replays_old_snapshot_without_deleting_raw_or_sources(tmp_path):
    from boxer_company.memory.derived_purge import operator_purge_derived

    tmp_path.chmod(0o700)
    service, _ = backup()
    store = MemoryStore(initialize_memory_store(tmp_path / "original.db"))
    text = "앞으로 짧게 답해줘"
    item = store.set_own_preference(tenant_id="T1", channel_id="C1", actor_id="U1", thread_ts="1000.000001",
        current_message_ts="1000.000001", request_id="remember", topic_key="response_length", text="짧은 답변 선호",
        source={"messageTs": "1000.000001", "authorId": "U1", "authorKind": "human", "text": text,
                "revisionHash": source_revision(text), "permalink": "https://test.slack.com/archives/C1/p1000000001"})
    source_id = item["sources"][0]["sourceId"]
    with store._connection(write=True) as connection:
        connection.execute("INSERT INTO memory_raw_imports VALUES('raw1','T1','C1','U1','UOP','1000.000001','1001.000001',?,'completed',0)", ("a" * 64,))
        connection.execute("INSERT INTO memory_source_texts VALUES('T1',?,'raw1',?,0)", (source_id, text))

    old = service.create_snapshot(store)
    arguments = {"tenant_id": "T1", "channel_ids": ["C1"], "operator_id": "UOP", "request_id": "derived1"}
    assert operator_purge_derived(store, **arguments)["purgedItemCount"] == 1
    assert service.flush_deletions(store) == 2
    target = tmp_path / "restored-derived.db"
    service.restore_snapshot(old["key"], target, store_factory=MemoryStore)
    restored = MemoryStore(target)
    with restored._connection() as connection:
        assert tuple(connection.execute("SELECT text,topic_key,subject_user_id,status FROM memory_items").fetchone()) == ("", "", None, "deleted")
        assert connection.execute("SELECT text FROM memory_source_texts").fetchone()[0] == text
        assert tuple(connection.execute("SELECT excerpt,state FROM memory_sources").fetchone()) == (text, "current")
        assert connection.execute("SELECT COUNT(*) FROM memory_events WHERE deletion_kind='source_redaction'").fetchone()[0] == 0
        assert connection.execute("SELECT COUNT(*) FROM memory_subjects").fetchone()[0] == 0
    assert operator_purge_derived(restored, **arguments)["durability"] == "durable"
    with pytest.raises(Exception, match="memory_derived_request_conflict"):
        operator_purge_derived(restored, **{**arguments, "channel_ids": ["C1", "C2"]})
