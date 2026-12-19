"""병원별 현장 기록. 운영 DB와 분리하며 연락처, 환자, 자유 입력 본문을 저장하지 않는다."""

import os
import sqlite3
import stat
from datetime import UTC, datetime
from pathlib import Path
from threading import Lock
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from .company_api import CountryHospitals, FleetCountry, WebProblem


class VisitInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    hospitalName: str = Field(min_length=1, max_length=256)
    action: Literal["blocked", "planned", "servicing", "visited", "camera", "led", "scanner", "box", "resolved"]
    revision: int = Field(ge=0, lt=2**63)


class VisitBook:
    """단일 조직의 웹 프로세스에서 조회하는 작업 일지. 데모에서는 메모리만 사용한다."""

    def __init__(self, path: Path | None, workspace: str):
        if path:
            if not path.is_absolute() or path.parent.is_symlink() or path.parent.stat().st_mode & 0o022:
                raise ValueError("현장 기록 경로 권한을 확인해 주세요.")
            try:
                path.touch(mode=0o600, exist_ok=False)
            except FileExistsError:
                pass
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise ValueError("현장 기록 파일 권한을 확인해 주세요.")
        self._lock = Lock()
        self._workspace = workspace
        self._db = sqlite3.connect(path or ":memory:", check_same_thread=False)
        self._db.executescript("""
            CREATE TABLE IF NOT EXISTS visits(
                id INTEGER PRIMARY KEY, workspace TEXT NOT NULL, country TEXT NOT NULL,
                seq INTEGER NOT NULL, name TEXT NOT NULL, action TEXT NOT NULL,
                stamp REAL NOT NULL, actor TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS visits_scope ON visits(workspace,country,seq,name,id);
        """)

    def close(self):
        self._db.close()

    def append(self, country: FleetCountry, seq: int, body: VisitInput, user: str) -> dict:
        scope = (self._workspace, country, seq, body.hospitalName)
        with self._lock, self._db as db:
            # 다른 운영자가 먼저 남긴 기록을 덮거나 같은 폼이 두 번 저장되지 않게 한다.
            db.execute("BEGIN IMMEDIATE")
            revision = db.execute(
                "SELECT MAX(id) FROM visits WHERE workspace=? AND country=? AND seq=? AND name=?", scope
            ).fetchone()[0]
            if body.revision != (revision or 0):
                raise WebProblem(409, "visit_changed", "현장 기록을 새로고침해 주세요.")
            row = db.execute("INSERT INTO visits VALUES (NULL,?,?,?,?,?,?,?)",
                             (*scope, body.action, datetime.now(UTC).timestamp(), user))
            return {"revision": row.lastrowid}

    def attach(self, countries: list[CountryHospitals], at: datetime | None):
        # 명부에서 승인한 현재 응답 병원에만 결합하고 기록자의 계정은 외부로 보내지 않는다.
        with self._lock:
            rows = self._db.execute("""
                SELECT id,country,seq,name,action,stamp FROM visits
                WHERE workspace=? AND stamp<=? ORDER BY id DESC
            """, (self._workspace, (at or datetime.now(UTC)).timestamp())).fetchall()
        hospitals = {(c.country, h.hospitalSeq, h.hospitalName): h for c in countries for h in c.hospitals}
        for key, country, seq, name, action, stamp in rows:
            h = hospitals.get((country, seq, name))
            if h is None:
                continue
            when = datetime.fromtimestamp(stamp, UTC).isoformat()
            if h.work is None:
                h.work = {"revision": key, "events": []}
            if len(h.work["events"]) < 20:
                h.work["events"].append({"action": action, "at": when})
            if action in {"blocked", "planned", "servicing", "resolved"} and "state" not in h.work:
                h.work.update(state=action, since=when)
