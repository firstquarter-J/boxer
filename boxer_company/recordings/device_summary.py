"""장비 현황, 지도와 장비 질문에서 쓰는 녹화 건수 집계."""

from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from typing import TypedDict

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.config.deployment import (
    FLEET_ONLY_COUNTRIES,
    get_deployment_profile,
    localize_wall_datetime,
    report_local_datetime,
)
from boxer_company.integrations.box_db import (
    _local_date_to_utc_range,
    _to_local_datetime,
)


class DeviceRecordingSummary(TypedDict):
    recordingCount: int
    lastRecordedAt: str | None


def _recording_rows(
    device_seqs: Sequence[int], windows: Sequence[tuple[datetime, datetime]], *, include_last: bool,
) -> tuple[tuple[int, ...], list[dict]]:
    ids = tuple(dict.fromkeys(device_seqs))
    if not ids:
        return (), []
    if any(type(seq) is not int or seq <= 0 for seq in ids):
        raise ValueError("invalid device sequence")
    if not settings.DB_QUERY_ENABLED:
        raise RuntimeError("DB query is disabled")

    # UTC 열에 함수를 적용하거나 한 달 전체를 읽지 않고 각 비교일의 구간만 조회한다.
    ranges = " OR ".join("(recordedAt >= %s AND recordedAt < %s)" for _ in windows)
    times = tuple(value for bounds in windows for value in bounds)
    latest = ", MAX(recordedAt) AS lastRecordedAt" if include_last else ""
    placeholders = ", ".join("%s" for _ in ids)
    connection = _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            if get_deployment_profile().country in FLEET_ONLY_COUNTRIES:
                # 현지 스키마에서 deviceSeq만으로 집계하면 관측할 때마다 녹화 이력 전체를 읽는다.
                # 시간 범위로 시작하는 인덱스가 없는 동안은 두 집계 모두 미확인으로 반환한다.
                # 빈 ID 목록으로 반환해야 상위 계층이 장비별 녹화 0건으로 채우지 않는다.
                cursor.execute(
                    "SELECT 1 FROM information_schema.statistics "
                    "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'recordings' "
                    "AND SEQ_IN_INDEX = 1 AND COLUMN_NAME = 'recordedAt' AND IS_VISIBLE = 'YES' LIMIT 1"
                )
                if not cursor.fetchone():
                    return (), []
            cursor.execute(
                f"SELECT deviceSeq, COUNT(*) AS recordingCount{latest} "
                f"FROM recordings WHERE ({ranges}) "
                f"AND deviceSeq IN ({placeholders}) GROUP BY deviceSeq",
                (*times, *ids),
            )
            return ids, cursor.fetchall() or []
    finally:
        connection.close()


def load_device_recording_summaries(
    device_seqs: Sequence[int], day: date,
) -> dict[int, DeviceRecordingSummary]:
    """확정된 장비 ID의 서버 녹화 행을 현지 날짜 범위로 한 번에 집계한다."""
    # 장비 ID가 없는 녹화는 배정하지 않고, 조회에 성공한 경우에만 0건을 채운다.
    ids, rows = _recording_rows(device_seqs, [_local_date_to_utc_range(day.isoformat())], include_last=True)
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


def load_recording_baselines(device_seqs: Sequence[int], now: datetime) -> dict[int, float]:
    """현재 장비별 직전 4주 같은 요일의 현지 자정부터 같은 시각까지 평균 건수."""
    clock = report_local_datetime(now).replace(tzinfo=None)
    windows = []
    for week in range(1, 5):
        previous = clock - timedelta(weeks=week)
        start, _ = _local_date_to_utc_range(previous.date().isoformat())
        # 미국 DST 전환을 가로지를 수 있다. 과거 비교 시각이 모호하거나 없으면
        # 임의 시각의 평균을 만들지 않고 이 지표만 조회 실패로 처리한다.
        end = localize_wall_datetime(previous).astimezone(UTC).replace(tzinfo=None)
        windows.append((start, end))
    ids, rows = _recording_rows(device_seqs, windows, include_last=False)
    counts = {int(row["deviceSeq"]): int(row["recordingCount"]) for row in rows}
    return {seq: counts.get(seq, 0) / len(windows) for seq in ids}
