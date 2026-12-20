"""국가별 박서의 장비 스냅샷을 병원 단위 관제 자료로 축약한다."""

from __future__ import annotations

import logging
import sqlite3
from collections import Counter
from datetime import UTC, datetime, timedelta

from . import fleet_metrics
from .fleet_history import FleetHistory

_LOG = logging.getLogger(__name__)


class FleetMonitor:
    def __init__(self, history: FleetHistory):
        self.history = history
        self._since: dict[tuple[int, str], str] = {}
        self._offline: dict[tuple[int, str], str] = {}
        self._previous: datetime | None = None
        self._versions: dict[tuple[int, int, str], tuple[str, datetime | None]] = {}
        self.start: str | None = None
        self.end: str | None = None

    def enrich(self, now, hospitals, devices, names, seqs, redis, collect, errors):
        # 녹화 실패는 장비 알림만으로 집계한다. 녹화량은 상세 요청에서만 조회해 관측 이력과 분리한다.
        week = collect("weekly", lambda: fleet_metrics.load_weekly_alerts(seqs, now))
        updates = collect("updates", lambda: fleet_metrics.load_update_states(names, now, redis))

        # 공백 전의 이상을 현재도 계속된 장애로 단정하지 않는다.
        previous, offline, installed = self._since, self._offline, self._versions
        if not self._previous or now.astimezone(UTC) - self._previous >= timedelta(minutes=2):
            previous, offline, installed = {}, {}, {}
        self._previous = now.astimezone(UTC)
        self._since, self._offline, self._versions = {}, {}, {}
        for hospital in hospitals.values():
            ids = hospital.device_seqs
            rows = [devices[seq] for seq in ids]
            key = (hospital.seq, hospital.name)
            if any(row["status"] == "attention" for row in rows):
                self._since[key] = previous.get(key, now.isoformat())
            disconnected = sum(row["reason"] == "연결 끊김 보고" for row in rows)
            if disconnected:
                self._offline[key] = offline.get(key, now.isoformat())
            versions: dict[str, dict] = {}
            for row in rows:
                version = row["version"] or "unknown"
                stats = versions.setdefault(version, {
                    "count": 0, "attention": 0, "unknown": 0, "changed": 0, "afterAlert": 0,
                })
                stats["count"] += 1
                stats["attention"] += int(row["status"] == "attention")
                stats["unknown"] += int(row["status"] == "unknown")
                if version == "unknown" or row["reason"] == "장비명 식별 충돌":
                    continue
                # 같은 병원의 같은 장비에서 버전 전환을 관측한 뒤 새로 발생한 알림만 센다.
                # 최초 관측이나 수집 공백 뒤의 버전은 업데이트 증거로 쓰지 않는다.
                device_key = (hospital.seq, row["deviceSeq"], row["deviceName"])
                prior, changed = installed.get(device_key, (version, None))
                if prior != version:
                    changed = now.astimezone(UTC)
                self._versions[device_key] = (version, changed)
                if changed and now.astimezone(UTC) - changed < timedelta(hours=24):
                    stats["changed"] += 1
                    stats["afterAlert"] += int(any(
                        datetime.fromisoformat(event["occurredAt"]) > changed for event in row["events"]
                    ))
            alerts = Counter()
            for seq in ids:
                alerts.update(week.get(seq, {}))
            ambiguous = any(row["reason"] == "장비명 식별 충돌" for row in rows)
            hospital.metrics = {
                **hospital.metrics,
                "alerts": dict(alerts) if not ambiguous and "weekly" not in errors else None,
                "updates": dict(Counter(updates[row["deviceName"]] for row in rows if row["deviceName"] in updates))
                if not ambiguous and "updates" not in errors else None,
                "versions": versions,
                "disconnected": disconnected,
                "offlineSince": self._offline.get(key),
                "attentionSince": self._since.get(key),
            }

    def persist(self, snapshot) -> None:
        # 저장 장애는 현재 시각 조회를 중단시키지 않는다. 과거 조회는 마지막 기록까지만 제공한다.
        try:
            rows = [item.summary(snapshot.devices) for item in snapshot.hospitals.values()]
            self.history.record(snapshot.as_of, rows, snapshot.errors)
            self.start, self.end = self.history.bounds()
            changes = self.history.summary(snapshot.as_of)
            for hospital in snapshot.hospitals.values():
                if hospital.metrics:
                    hospital.metrics = {**hospital.metrics, **changes.get(hospital.seq, {"added": 0, "removed": 0})}
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
            _LOG.warning("Fleet history unavailable error_type=%s", type(exc).__name__)
            self.end = None
