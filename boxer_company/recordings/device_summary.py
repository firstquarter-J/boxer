"""장비 현황과 장비 질문에서 쓰는 녹화 일간 요약."""

from collections.abc import Sequence
from datetime import date, datetime
from typing import TypedDict

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.integrations.box_db import _local_date_to_utc_range, _to_local_datetime


class DeviceRecordingSummary(TypedDict):
    recordingCount: int
    lastRecordedAt: str | None


def device_recording_utc_range(day: date) -> tuple[datetime, datetime]:
    return _local_date_to_utc_range(day.isoformat())


def load_device_recording_summaries(
    device_seqs: Sequence[int], day: date,
) -> dict[int, DeviceRecordingSummary]:
    """확정된 장비 ID의 서버 녹화 행을 현지 날짜 범위로 한 번에 집계한다."""
    ids = tuple(dict.fromkeys(device_seqs))
    if not ids:
        return {}
    if any(type(seq) is not int or seq <= 0 for seq in ids):
        raise ValueError("invalid device sequence")
    if not settings.DB_QUERY_ENABLED:
        raise RuntimeError("DB query is disabled")

    start, end = device_recording_utc_range(day)
    placeholders = ", ".join("%s" for _ in ids)
    # 장비 ID가 없는 녹화는 배정하지 않고, 조회에 성공한 경우에만 0건을 채운다.
    connection = _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT deviceSeq, COUNT(*) AS recordingCount, MAX(recordedAt) AS lastRecordedAt "
                "FROM recordings WHERE recordedAt >= %s AND recordedAt < %s "
                f"AND deviceSeq IN ({placeholders}) GROUP BY deviceSeq",
                (start, end, *ids),
            )
            rows = cursor.fetchall()
    finally:
        connection.close()
    result: dict[int, DeviceRecordingSummary] = {
        seq: {"recordingCount": 0, "lastRecordedAt": None} for seq in ids
    }
    for row in rows:
        last = _to_local_datetime(row["lastRecordedAt"])
        result[int(row["deviceSeq"])] = {
            "recordingCount": int(row["recordingCount"]),
            "lastRecordedAt": last.isoformat() if last else None,
        }
    return result
