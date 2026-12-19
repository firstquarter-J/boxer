"""관제에서만 사용하는 장비별 집계. 알림과 업데이트 원문을 웹이나 이력에 넘기지 않는다."""

import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.devices.notifications import (
    _CAPTUREBOARD_CONNECTION_ERROR,
    _SUPPORTED_CODES,
    _parse_event_datetime,
)
from boxer_company.recordings.device_summary import load_recording_baselines

__all__ = ["load_recording_baselines", "load_update_states", "load_weekly_alerts"]


def _rows(sql: str, params: tuple) -> list[dict]:
    if not settings.DB_QUERY_ENABLED:
        raise RuntimeError("DB query is disabled")
    connection = _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall() or []
    finally:
        connection.close()


def load_weekly_alerts(device_seqs: Sequence[int], now: datetime) -> dict[int, dict[str, int]]:
    """최근 168시간의 장비 알림 건수. 알려진 캡처보드와 녹화 코드만 포함한다."""
    if not device_seqs:
        return {}
    # 미국 서머타임 전환과 무관한 경과 시간이며 code, occurredAt 복합 인덱스를 사용한다.
    end = now.astimezone(UTC).replace(tzinfo=None)
    codes = ", ".join("%s" for _ in _SUPPORTED_CODES)
    ids = ", ".join("%s" for _ in device_seqs)
    rows = _rows(
        "SELECT deviceSeq, code, COUNT(*) AS occurrences FROM device_notification "
        f"WHERE code IN ({codes}) AND occurredAt >= %s AND occurredAt <= %s "
        f"AND deviceSeq IN ({ids}) GROUP BY deviceSeq, code",
        (*_SUPPORTED_CODES, end - timedelta(days=7), end, *device_seqs),
    )
    counts: dict[int, dict[str, int]] = {}
    for row in rows:
        group = counts.setdefault(int(row["deviceSeq"]), {})
        kind = "captureboard" if row["code"] == _CAPTUREBOARD_CONNECTION_ERROR else "recording"
        group[kind] = group.get(kind, 0) + int(row["occurrences"])
    return counts


def load_update_states(
    names: Sequence[str], now: datetime, redis: Mapping[str, dict],
) -> dict[str, str]:
    """최근 24시간 내 확인된 장비별 마지막 앱 업데이트 근거만 반환한다."""
    if not names:
        return {}
    now = now.astimezone(UTC)
    end = now.replace(tzinfo=None)
    devices = ", ".join("%s" for _ in names)
    # agent_log에는 시각 인덱스가 보장되지 않는다. 최신 1만 행의 메타데이터로
    # 범위를 제한한다. BoxUpdater가 성공 후에도 빈 결과를 남길 수 있으므로
    # 마지막 요청과 명시적 오류 사이에서만 최신 이벤트를 고른다.
    # 예약 요청은 JSON 문자열이 한 번 더 인코딩되어 있을 수 있다.
    rows = _rows(
        f"""
        SELECT a.deviceName, a.createdAt,
          CASE WHEN a.type IN ('BOX_UPDATE', 'BOX_UPDATE_SCHEDULED')
                  AND JSON_VALID(JSON_UNQUOTE(a.message))
               THEN SUBSTR(JSON_UNQUOTE(JSON_EXTRACT(JSON_UNQUOTE(a.message), '$.version')), 1, 32)
          END AS targetVersion,
          a.type NOT IN ('BOX_UPDATE', 'BOX_UPDATE_SCHEDULED') AS rejected
        FROM agent_log a
        JOIN (
            SELECT MAX(recent.seq) AS seq FROM (
                SELECT seq, deviceName, type, createdAt FROM agent_log ORDER BY seq DESC LIMIT 10000
            ) recent
            LEFT JOIN agent_log r ON r.seq = recent.seq
              AND recent.type IN ('BOX_UPDATE_RESULT', 'BOX_UPDATE_SCHEDULED_RESULT')
            WHERE recent.createdAt >= %s AND recent.createdAt <= %s AND recent.deviceName IN ({devices})
              AND (recent.type IN ('BOX_UPDATE', 'BOX_UPDATE_SCHEDULED', 'RUNBOXUPDATE_ERROR')
                  OR JSON_UNQUOTE(r.message) LIKE 'Invalid version format:%%'
                  OR JSON_UNQUOTE(r.message) LIKE '기존 업데이트 lock이 존재합니다.%%')
            GROUP BY recent.deviceName
        ) latest ON latest.seq = a.seq
        """,
        (end - timedelta(days=1), end, *names),
    )
    states = {}
    for row in rows:
        name = row["deviceName"]
        if row["rejected"]:
            states[name] = "failed"
            continue
        started = _parse_event_datetime(row["createdAt"])
        target = row["targetVersion"]
        if not started or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", target or ""):
            continue
        # 수신만으로 설치 성공을 판정하지 않는다. 수신 이후 연결된 앱이 직접 보고한
        # 대상 버전만 확인하고, 기본 대기 시간 5분이 지난 미응답을 실패로 집계하지 않는다.
        state = redis.get(name, {}).get("deviceState") or {}
        reported = _parse_event_datetime(state.get("updatedAt"))
        if (reported and started < reported <= now and state.get("isConnected") is True
                and state.get("version") == target):
            states[name] = "success"
        elif now - started < timedelta(minutes=5):
            states[name] = "requested"
    return states
