"""운영자 원문 적재는 scope 등록 후의 재검증만 받으며 질문 때 저장 자료만 읽는다."""

import pytest

from boxer_company.memory.contracts import (
    MemoryError,
    canonical_digest,
    source_revision,
)
from boxer_company.memory.conversation_count_store import count_stored_messages
from boxer_company.memory.conversation_history import format_conversation_history_answer
from boxer_company.memory.store import MemoryStore, initialize_memory_store
from boxer_company_api.memory.raw_import import import_raw_archive

NOW = 1792670000.0
STAMP = "1792100001.000001"


@pytest.fixture
def store(tmp_path):
    return MemoryStore(initialize_memory_store(tmp_path / "private" / "memory.db"), clock=lambda: NOW)


def document():
    text = "씨발 오늘 회의가 길었어"
    source = {"messageTs": STAMP, "threadTs": STAMP, "createdAt": STAMP, "authorId": "UDD",
              "authorKind": "human", "text": text, "revisionHash": source_revision(text),
              "permalink": "https://team.slack.com/archives/C1/p" + STAMP.replace(".", "")}
    result = {"schemaVersion": 1, "kind": "slack_raw_archive", "importId": "raw_october",
              "tenantId": "T1", "channelId": "C1", "channelKind": "private_channel", "authorId": "UDD",
              "startTs": "1790780400.000000", "cutoffTs": "1792670000.000000", "sources": [source],
              "coverage": "complete", "excludedCounts": {"unsafe": 2}, "verifiedAt": "1792670000.000000"}
    result["manifestDigest"] = canonical_digest({key: result[key] for key in (
        "tenantId", "channelId", "authorId", "startTs", "cutoffTs", "sources")})
    return result


def run(store, payload, *, begin_only=False):
    return import_raw_archive(store, payload, tenant_id="T1", channel_id="C1", author_id="UDD",
                              operator_id="UOP", now=NOW, begin_only=begin_only)


def query(store):
    return count_stored_messages(store, tenant_id="T1", channel_id="C1", author_id="UDD", include_messages=True,
        period={"kind": "year", "startTs": "1767193200.000000", "endTs": "1798729200.000000",
                "cutoffTs": "1792670000.000000"})


def test_raw_archive_reaches_count_and_history_without_summary_or_jobs(store):
    payload = document()
    run(store, payload, begin_only=True)
    result = run(store, payload)
    assert result["storedCount"] == 1 and result["excludedCounts"] == {"unsafe": 2}
    found = query(store)
    assert found["matchedMessageCount"] == found["storedRawMessageCount"] == 1
    assert found["matchedMessages"][0]["excerpt"] == payload["sources"][0]["text"]
    answer = format_conversation_history_answer(found)
    assert "2026-10-16" in answer and "회의가 길었어" in answer and "보존된 원문" in answer
    with store._connection() as connection:
        assert connection.execute("SELECT excerpt FROM memory_sources").fetchone()[0] == ""
        for table in ("memory_jobs", "memory_job_inputs", "memory_items"):
            assert connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0


@pytest.mark.parametrize("change", ["before_registration", "digest"])
def test_publish_requires_original_manifest_and_verification_after_registration(store, change):
    payload = document()
    run(store, payload, begin_only=True)
    if change == "before_registration":
        payload["verifiedAt"] = str(NOW - 1)
    else:
        payload["sources"][0]["text"] += " 변경"
    with pytest.raises(MemoryError):
        run(store, payload)
    with store._connection() as connection:
        assert connection.execute("SELECT count(*) FROM memory_source_texts").fetchone()[0] == 0


def test_raw_revision_tampering_is_not_counted_or_displayed(store):
    payload = document()
    run(store, payload, begin_only=True)
    run(store, payload)
    with store._connection(write=True) as connection:
        connection.execute("UPDATE memory_source_texts SET text='존나 변조된 원문'")
    result = query(store)
    assert result["matchedMessageCount"] == 0 and result["unavailableExcerptMessageCount"] == 1
    assert "변조" not in format_conversation_history_answer(result)
