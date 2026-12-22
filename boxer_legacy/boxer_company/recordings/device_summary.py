"""사용자가 선택한 장비나 병원의 하루 녹화 건수와 마지막 녹화 시각."""

from collections.abc import Sequence
from datetime import date
from typing import TypedDict

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.integrations.box_db import (
    _local_date_to_utc_range,
    _to_local_datetime,
)


class RecordingSummary(TypedDict):
    recordingCount: int
    lastRecordedAt: str | None


def load_recording_summary(device_seqs: Sequence[int], day: date) -> RecordingSummary:
    """서버가 확인한 한 장비 또는 한 병원의 관리 장비만 현지 날짜로 합산한다."""
    if not device_seqs or any(type(seq) is not int or seq <= 0 for seq in device_seqs):
        raise ValueError("invalid device selection")
    if not settings.DB_QUERY_ENABLED:
        raise RuntimeError("DB query is disabled")

    # 시간 인덱스가 없는 국가도 선택한 장비의 deviceSeq 인덱스로 범위를 좁힐 수 있다.
    # 현지 자정 두 개를 각각 UTC로 바꿔 서머타임 전환일을 포함하고, 원본 시각 열은 가공하지 않는다.
    start, end = _local_date_to_utc_range(day.isoformat())
    placeholders = ", ".join("%s" for _ in device_seqs)
    with _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC) as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT COUNT(*) AS recordingCount, MAX(recordedAt) AS lastRecordedAt "
            "FROM recordings WHERE recordedAt >= %s AND recordedAt < %s "
            f"AND deviceSeq IN ({placeholders})",
            (start, end, *device_seqs),
        )
        row = cursor.fetchone()

    # 집계 성공 시 녹화가 없어도 COUNT는 0을 반환한다. 원천 오류는 호출자가 별도로 처리한다.
    if row is None:
        raise RuntimeError("recording summary unavailable")
    last = _to_local_datetime(row["lastRecordedAt"])
    return {"recordingCount": int(row["recordingCount"]), "lastRecordedAt": last.isoformat() if last else None}
