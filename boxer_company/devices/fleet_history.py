"""국가별 지도 관측 시각과 병원별 요약의 변경 구간을 저장한다."""

import json
import os
import sqlite3
import stat
import zlib
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from boxer_company.config.deployment import DEPLOYMENT_COUNTRIES

_SECOND = 1_000_000
_DAY = 86_400 * _SECOND
_MAX_GAP = 120 * _SECOND
_MOVEMENT_WINDOW = 30 * _DAY
_SCHEMA = (
    "CREATE TABLE fleet_scope (country TEXT NOT NULL, tenant TEXT NOT NULL)",
    ("CREATE TABLE observations (stamp INTEGER PRIMARY KEY, iso TEXT NOT NULL, "
     "snapshot TEXT NOT NULL, errors TEXT NOT NULL)"),
    "CREATE TABLE sites (seq INTEGER PRIMARY KEY)",
    ("CREATE TABLE changes (seq INTEGER NOT NULL, since INTEGER NOT NULL, until INTEGER, "
     "payload BLOB NOT NULL, delta INTEGER NOT NULL, PRIMARY KEY (seq, since))"),
    "CREATE UNIQUE INDEX active ON changes(seq) WHERE until IS NULL",
    "CREATE INDEX expired ON changes(until) WHERE until IS NOT NULL",
    "CREATE INDEX movements ON changes(since, seq, delta) WHERE delta != 0",
)


def _stamp(value: datetime) -> int:
    # 미국 서머타임 종료일의 반복되는 현지 시각도 서로 다른 관측이다.
    if value.utcoffset() is None:
        raise ValueError("fleet_history_timezone_required")
    return (value - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(microseconds=1)


def _encode(hospital: dict) -> bytes:
    # 딕셔너리 조립 순서만 바뀐 경우에는 동일한 상태로 취급한다.
    data = json.dumps(hospital, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return zlib.compress(data.encode(), level=1)


def _decode(payload: bytes) -> dict:
    # 손상된 이력은 재생을 중단하되 실시간 지도 수집의 기존 저장 오류 처리 경계를 따른다.
    try:
        return json.loads(zlib.decompress(payload))
    except zlib.error as exc:
        raise ValueError("fleet_history_corrupt") from exc


class FleetHistory:
    """한 파일은 한 국가와 조직에만 할당한다. 운영 DB에는 쓰지 않는다."""

    def __init__(self, path: Path, *, country: str, tenant_id: str) -> None:
        if not path.is_absolute() or country not in DEPLOYMENT_COUNTRIES or not tenant_id.strip():
            raise ValueError("fleet_history_config_invalid")
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        if path.parent.is_symlink() or path.parent.stat().st_mode & 0o022:
            raise ValueError("fleet_history_directory_unsafe")
        try:
            path.touch(mode=0o600, exist_ok=False)
        except FileExistsError:
            pass
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise ValueError("fleet_history_file_unsafe")
        self._uri = path.as_uri() + "?mode=rw"
        self._scope = (country, tenant_id)
        with self._connection(write=True, initialize=True) as db:
            db.commit()
            db.execute("PRAGMA journal_mode=WAL")

    @contextmanager
    def _connection(self, *, write: bool = False, initialize: bool = False) -> Iterator[sqlite3.Connection]:
        # 관측 메타데이터와 병원 집합은 같은 트랜잭션에서 읽는다. 수집과 재생은 병행할 수 있다.
        with closing(sqlite3.connect(self._uri, uri=True)) as db, db:
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            if initialize and not db.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchone():
                for statement in _SCHEMA:
                    db.execute(statement)
                db.execute("INSERT INTO fleet_scope VALUES (?, ?)", self._scope)
            if db.execute("SELECT country, tenant FROM fleet_scope").fetchall() != [self._scope]:
                raise ValueError("fleet_history_scope_mismatch")
            yield db

    def record(self, as_of: datetime, hospitals: list[dict], errors: Sequence[str]) -> None:
        stamp = _stamp(as_of)
        with self._connection(write=True) as db:
            previous = db.execute("SELECT stamp, errors FROM observations ORDER BY stamp DESC LIMIT 1").fetchone()
            if previous and stamp <= previous[0]:
                return
            # 연속한 두 장비 목록이 모두 유효해야 증감을 계산한다. 알림 등 별도 지표의 실패는
            # 관리 대수에 영향을 주지 않으므로 해당 시점의 변경을 누락시키지 않는다.
            continuous = (
                previous is not None and stamp - previous[0] < _MAX_GAP
                and "inventory" not in errors and "inventory" not in json.loads(previous[1])
            )
            db.execute("INSERT INTO observations VALUES (?, ?, ?, ?)",
                       (stamp, as_of.isoformat(), uuid4().hex, json.dumps(list(errors))))
            active = dict(db.execute("SELECT seq, payload FROM changes WHERE until IS NULL"))
            changed = []
            for site in hospitals:
                seq = site["hospitalSeq"]
                payload = _encode(site)
                old = active.get(seq)
                if old == payload:
                    del active[seq]
                    continue
                delta = 0
                if continuous and old:
                    prior = _decode(old)
                    if prior["hospitalName"] == site["hospitalName"]:
                        delta = site["deviceCount"] - prior["deviceCount"]
                changed.append((seq, stamp, payload, delta))

            # 동일한 병원은 기존 구간을 그대로 둔다. 변경 및 명부에서 사라진 병원만 구간을 닫는다.
            db.executemany("UPDATE changes SET until=? WHERE seq=? AND until IS NULL",
                           ((stamp, seq) for seq in active))
            db.executemany("INSERT OR IGNORE INTO sites VALUES (?)", ((row[0],) for row in changed))
            db.executemany("INSERT INTO changes (seq, since, payload, delta) VALUES (?, ?, ?, ?)", changed)

            # 시작 시각이 보존 범위보다 앞서도 첫 관측에서 유효한 구간은 남긴다.
            db.execute("DELETE FROM observations WHERE stamp < ?", (stamp - 90 * _DAY,))
            oldest = db.execute("SELECT MIN(stamp) FROM observations").fetchone()[0]
            # 첫 재생 시점에서도 직전 30일 증감이 필요하다. 그보다 오래된 증감은 현재 유효한
            # 구간에서도 지우고, 이미 끝난 구간은 증감이 남은 경우에만 병원 본문을 비워 보존한다.
            # 재생은 until이 관측 시각보다 뒤인 구간만 읽으므로 빈 본문이 노출되지 않는다.
            db.execute("UPDATE changes SET delta=0 WHERE delta != 0 AND since <= ?", (oldest - _MOVEMENT_WINDOW,))
            db.execute("DELETE FROM changes WHERE until <= ? AND delta=0", (oldest,))
            db.execute("UPDATE changes SET payload=X'' WHERE until <= ? AND length(payload)>0", (oldest,))
            db.execute("DELETE FROM sites WHERE NOT EXISTS (SELECT 1 FROM changes WHERE seq=sites.seq)")

    def bounds(self) -> tuple[str | None, str | None]:
        with self._connection() as db:
            return db.execute(
                "SELECT (SELECT iso FROM observations ORDER BY stamp LIMIT 1), "
                "(SELECT iso FROM observations ORDER BY stamp DESC LIMIT 1)"
            ).fetchone()

    def at(self, at: datetime) -> dict | None:
        stamp = _stamp(at)
        with self._connection() as db:
            sample = db.execute(
                "SELECT stamp, iso, snapshot, errors FROM observations "
                "WHERE stamp <= ? AND stamp > ? ORDER BY stamp DESC LIMIT 1",
                (stamp, stamp - _MAX_GAP),
            ).fetchone()
            if sample is None:
                return None
            # 병원별 인덱스에서 해당 시각 직전 한 행만 가져온다. 전체 변경 이력을 순회하지 않는다.
            rows = db.execute(
                "SELECT payload FROM changes WHERE rowid IN ("
                "SELECT (SELECT rowid FROM changes WHERE seq=sites.seq AND since <= ? "
                "ORDER BY since DESC LIMIT 1) FROM sites) AND (until IS NULL OR until > ?)",
                (sample[0], sample[0]),
            )
            hospitals = [_decode(row[0]) for row in rows]
        # 기존 90일 이력은 그대로 두고 재생할 때만 폐기한 녹화량 지표와 관련 오류를 제외한다.
        for site in hospitals:
            metrics = site.get("metrics")
            if metrics:
                metrics.pop("recordings", None)
                metrics.pop("baseline", None)
        hospitals.sort(key=lambda site: (site["hospitalName"], site["hospitalSeq"]))
        return {
            "country": self._scope[0], "asOf": sample[1], "snapshotId": sample[2],
            "sourceErrors": [key for key in json.loads(sample[3]) if key not in {"recordings", "baseline"}],
            "hospitals": hospitals,
        }

    def summary(self, as_of: datetime) -> dict[int, dict[str, int]]:
        """최근 30일에 실제 대수 변화가 관측된 병원만 반환한다."""
        stamp = _stamp(as_of)
        with self._connection() as db:
            rows = db.execute(
                "SELECT seq, SUM(MAX(delta, 0)), SUM(MAX(-delta, 0)) FROM changes "
                "WHERE delta != 0 AND since > ? AND since <= ? GROUP BY seq",
                (stamp - _MOVEMENT_WINDOW, stamp),
            )
            return {seq: {"added": added, "removed": removed} for seq, added, removed in rows}
