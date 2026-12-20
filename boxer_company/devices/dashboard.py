"""배포 국가에 고정된 사내 웹의 읽기 전용 장비 현황."""

import json
import logging
import sqlite3
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from threading import Lock
from typing import TYPE_CHECKING, TypeVar
from uuid import uuid4

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.common.formatting import _positive_int
from boxer_company.config.deployment import (
    FLEET_ONLY_COUNTRIES,
    DeploymentProfile,
    get_deployment_profile,
)
from boxer_company.devices.health.event_log import device_health_event_log_path
from boxer_company.devices.health.monitor_cycle import (
    _is_redis_state_stale,
    _parse_datetime,
)
from boxer_company.devices.inventory import load_managed_device_rows
from boxer_company.devices.notifications import (
    _CAPTUREBOARD_CONNECTION_ERROR,
    _SUPPORTED_CODES,
    _parse_event_datetime,
)
from boxer_company.integrations.device_redis import DeviceStateRedisClient

if TYPE_CHECKING:
    from .fleet_monitor import FleetMonitor

_STATUSES = ("attention", "unknown", "healthy")
_STATUS_ORDER = {status: i for i, status in enumerate(_STATUSES)}
_SNAPSHOT_TTL = timedelta(seconds=60)
_INVENTORY_MAX_AGE = timedelta(minutes=5)
_ALERT_WINDOW = timedelta(hours=24)
_PAGE_SIZE = 30
_LOGGER = logging.getLogger(__name__)
_Source = TypeVar("_Source", bound=dict)


class DashboardUnavailable(RuntimeError):
    """관리 대상을 확정할 수 없거나 요청한 집계를 읽지 못한 상태."""


class SnapshotExpired(RuntimeError):
    """직전 화면과 같은 기준으로 더 조회할 수 없는 상태."""


@dataclass(slots=True)
class _Hospital:
    seq: int
    name: str
    lat: float | None
    lng: float | None
    device_seqs: list[int]
    verified_address: str | None
    metrics: dict = field(default_factory=dict)

    def summary(self, devices: Mapping[int, dict]) -> dict:
        counts = Counter(devices[seq]["status"] for seq in self.device_seqs)
        return {
            "hospitalSeq": self.seq,
            "hospitalName": self.name,
            "lat": self.lat,
            "lng": self.lng,
            "locationVerified": self.verified_address is not None,
            "deviceCount": len(self.device_seqs),
            **({"metrics": self.metrics} if self.metrics else {}),
            "counts": {status: counts[status] for status in _STATUSES},
        }


@dataclass(frozen=True, slots=True)
class _Snapshot:
    snapshot_id: str
    as_of: datetime
    source_as_of: dict[str, datetime]
    errors: tuple[str, ...]
    devices: dict[int, dict]
    hospitals: dict[int, _Hospital]

    def inventory_expired(self, now: datetime) -> bool:
        # 실패 후 만든 스냅샷에도 목록을 마지막으로 읽은 시각을 유지한다.
        return now.astimezone(UTC) - self.source_as_of["inventory"] >= _INVENTORY_MAX_AGE

    def metadata(self) -> dict:
        return {
            "snapshotId": self.snapshot_id,
            "asOf": self.as_of.isoformat(),
            "sourceAsOf": {key: value.isoformat() for key, value in self.source_as_of.items()},
            "sourceErrors": self.errors,
        }

    def map_metadata(self, country: str) -> dict:
        return {
            "country": country,
            "snapshotId": self.snapshot_id,
            "asOf": self.as_of.isoformat(),
            "sourceErrors": self.errors,
        }


def _load_recent_notifications(
    device_seqs: Sequence[int], now: datetime,
) -> dict[int, list[dict[str, str]]]:
    if not device_seqs:
        return {}
    # 현지 시계가 앞뒤로 바뀌어도 UTC 저장 시각 기준으로 정확히 24시간을 읽는다.
    end = now.astimezone(UTC).replace(tzinfo=None)
    start = end - _ALERT_WINDOW
    seqs = ", ".join("%s" for _ in device_seqs)
    codes = ", ".join("%s" for _ in _SUPPORTED_CODES)
    connection = _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            # 장비별 최근 발생 시각만 필요하다. 바코드, 상세 원문, 전달 상태는 읽지 않는다.
            cursor.execute(
                "SELECT deviceSeq, code, MAX(occurredAt) AS occurredAt "
                "FROM device_notification WHERE occurredAt >= %s AND occurredAt <= %s "
                f"AND deviceSeq IN ({seqs}) AND code IN ({codes}) GROUP BY deviceSeq, code",
                (start, end, *device_seqs, *_SUPPORTED_CODES),
            )
            rows = cursor.fetchall()
    finally:
        connection.close()
    events: dict[int, list[dict[str, str]]] = defaultdict(list)
    for row in rows:
        event_at = _parse_event_datetime(row["occurredAt"])
        if event_at is not None:
            kind = "captureboard" if row["code"] == _CAPTUREBOARD_CONNECTION_ERROR else "recording"
            events[int(row["deviceSeq"])].append(
                {"kind": kind, "occurredAt": event_at.astimezone(now.tzinfo).isoformat()}
            )
    return events


def _load_recent_led_checks(now: datetime) -> dict[tuple[int, str], str]:
    end = now.astimezone(UTC)
    start = end - _ALERT_WINDOW
    # LED 파일은 현지 날짜로 나뉜다. 서머타임 전환일을 낀 24시간은 1~3개 파일에 걸친다.
    first_day = start.astimezone(now.tzinfo)
    events: dict[tuple[int, str], datetime] = {}
    for offset in range((now.date() - first_day.date()).days + 1):
        day = first_day + timedelta(days=offset)
        try:
            stream = device_health_event_log_path(day).open(encoding="utf-8")
        except FileNotFoundError:
            continue
        with stream:
            for line in stream:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    # 점검 프로세스가 마지막 줄을 기록 중이면 다음 스냅샷에서 읽는다.
                    continue
                if not isinstance(event, dict) or event.get("eventType") != "ssh_verified_abnormal":
                    continue
                labels = event.get("componentLabels")
                ssh = event.get("ssh")
                if (
                    not isinstance(labels, dict) or labels.get("led") != "이상"
                    # 기존 writer는 ready만 채우는 경우에도 실제 SSH LED 판정에
                    # 성공했을 때 이 eventType을 남긴다.
                    or not isinstance(ssh, dict) or ssh.get("ready") is not True
                    or event.get("component") != "led"
                ):
                    continue
                hospital_seq = _positive_int(event.get("hospitalSeq"))
                device_name = str(event.get("deviceName") or "").strip()
                event_at = _parse_event_datetime(event.get("createdAt"))
                if hospital_seq and device_name and event_at is not None and start <= event_at <= end:
                    # 기존 점검 로그의 장비 이름은 병원 ID와 함께 대조한다.
                    key = (hospital_seq, device_name)
                    events[key] = max(events.get(key, start), event_at)
    return {key: stamp.astimezone(now.tzinfo).isoformat() for key, stamp in events.items()}


def _classify(
    state: Mapping, now: datetime, *, has_event: bool, errors: Sequence[str],
) -> tuple[str, str, str | None]:
    device = state.get("deviceState") or {}
    agent = state.get("agentState") or {}
    reported = _parse_datetime(device.get("updatedAt"))
    reported_at = reported.astimezone(now.tzinfo).isoformat() if reported is not None else None
    if "redis" in errors:
        return "unknown", "상태 조회 불가", None
    if reported is None:
        return "unknown", "장비 보고 미확인", None
    # 같은 시간대의 시각끼리 비교하면 가을에 반복되는 한 시간을 구별하지 못한다.
    now_utc = now.astimezone(UTC)
    if reported > now_utc or _is_redis_state_stale(device, now=now_utc):
        return "unknown", "현재 보고 시각 미확인", reported_at
    connection = (device.get("isConnected"), agent.get("isConnected"))
    if any(type(value) is not bool for value in connection):
        return "unknown", "연결 상태 미확인", reported_at
    if "notifications" in errors:
        return "unknown", "최근 이상 조회 불가", reported_at
    status = str(device.get("status") or "").upper()
    if not all(connection) or any(marker in status for marker in ("EXIT", "DISCONNECT", "OFFLINE")):
        return "attention", "연결 끊김 보고", reported_at
    if has_event:
        return "attention", "최근 이상 발생 기록", reported_at
    return "healthy", "장비와 에이전트 연결 확인", reported_at


class DeviceDashboard:
    """조직별 스냅샷을 공유하고 요청이 사용하는 장비를 같은 기준으로 확인한다."""

    def __init__(
        self, tenant_id: str, *, profile: DeploymentProfile | None = None, monitor: "FleetMonitor | None" = None,
    ) -> None:
        self.monitor = monitor
        # 국가와 운영 시간대는 같은 배포 설정에서 가져온다.
        profile = profile or get_deployment_profile()
        self.tenant_id = tenant_id
        self.country = profile.country
        self._zone = profile.timezone
        self._lock = Lock()
        self._history: dict[str, _Snapshot] = {}
        self._current: _Snapshot | None = None
        self._retry_after: datetime | None = None

    def _collect(self, now: datetime) -> _Snapshot:
        try:
            inventory = load_managed_device_rows(include_coordinates=self.country == "kr")
        except Exception as exc:
            _LOGGER.warning("Dashboard inventory unavailable error_type=%s", type(exc).__name__)
            previous = self._current
            if previous is None or previous.inventory_expired(now):
                raise DashboardUnavailable from None
            # 목록 갱신이 실패하면 이전 장비를 참고로만 남기고 현재 상태 판단을 무효화한다.
            devices = {
                seq: {
                    **row,
                    "status": "unknown",
                    "reason": "관리 대상 갱신 실패",
                    "events": [],
                }
                for seq, row in previous.devices.items()
            }
            return _Snapshot(
                uuid4().hex, now, {"inventory": previous.source_as_of["inventory"]},
                ("inventory",), devices,
                {seq: replace(site, metrics={}) for seq, site in previous.hospitals.items()},
            )

        by_name: dict[str, list[dict]] = defaultdict(list)
        for row in inventory:
            name = str(row.get("deviceName") or "").strip()
            if name and _positive_int(row.get("deviceSeq")):
                by_name[name.casefold()].append({**row, "deviceName": name})
        unique = [group[0] for group in by_name.values() if len(group) == 1]
        names = [row["deviceName"] for row in unique]
        seqs = [int(row["deviceSeq"]) for row in unique]
        errors: list[str] = []
        source_as_of = {"inventory": now}

        def collect(key: str, read: Callable[[], _Source]) -> _Source | dict:
            try:
                value = read()
                source_as_of[key] = datetime.now(self._zone)
                return value
            except Exception as exc:
                _LOGGER.warning(
                    "Dashboard source unavailable source=%s error_type=%s", key, type(exc).__name__,
                )
                errors.append(key)
                return {}

        redis = collect(
            "redis", lambda: (
                DeviceStateRedisClient.from_settings().load_device_and_agent_states(names)
                if names else {}
            ),
        )
        redis_as_of = datetime.now(self._zone)
        notifications = collect("notifications", lambda: _load_recent_notifications(seqs, now))
        # 지도 전용 서버에는 LED 점검 프로세스가 없다. 다른 배포에서 남은 로그를 장비와 연결하지 않는다.
        led_checks = {}
        if self.country not in FLEET_ONLY_COUNTRIES:
            led_checks = collect("led", lambda: _load_recent_led_checks(now))
        locations = None
        if self.country == "kr":
            from boxer_company.devices import hospital_locations

            locations = hospital_locations.verified_locations()
        devices = {}
        hospitals: dict[int, _Hospital] = {}
        # 이름이 겹치는 장비는 대표 행만 남기고 개별 상태와 이벤트를 연결하지 않는다.
        for group in by_name.values():
            row = group[0]
            seq = int(row["deviceSeq"])
            name = row["deviceName"]
            hospital_seq = _positive_int(row.get("hospitalSeq"))
            hospital_name = str(row.get("hospitalName") or "").strip() or "미확인"
            if len(group) > 1:
                status, reason, last_reported_at = "unknown", "장비명 식별 충돌", None
                events = []
            else:
                events = list(notifications.get(seq, ()))
                incident = led_checks.get((hospital_seq, name))
                if incident:
                    events.append({"kind": "led", "occurredAt": incident})
                status, reason, last_reported_at = _classify(
                    redis.get(name, {}), redis_as_of, has_event=bool(events), errors=errors,
                )
            devices[seq] = {
                "deviceSeq": seq,
                "deviceName": name,
                "hospitalName": hospital_name,
                "roomName": str(row.get("roomName") or "").strip() or "미확인",
                "version": str(row.get("version") or "").strip() or None,
                "status": status,
                "reason": reason,
                "lastReportedAt": last_reported_at,
                "events": sorted(
                    events, key=lambda event: datetime.fromisoformat(event["occurredAt"]), reverse=True,
                ),
            }
            if hospital_seq:
                # 기존에 대시보드에 포함된 장비만 병원별로 집계한다. 같은 이름의 병원은 ID로 구분한다.
                if hospital_seq not in hospitals:
                    # 병원 번호, 이름, 주소가 검증 때와 같으면 기존 좌표의 유무와 무관하게 박서 자료를 우선한다.
                    lat = lng = address = None
                    if locations is not None:
                        location = locations.get(hospital_locations.review_key(row))
                        if location:
                            (lat, lng), address = location
                        else:
                            lat, lng = hospital_locations.valid_point(
                                row.get("hospitalLat"), row.get("hospitalLng"),
                            ) or (None, None)
                    hospitals[hospital_seq] = _Hospital(hospital_seq, hospital_name, lat, lng, [], address)
                    if self.monitor:
                        region = address or row.get("hospitalCity") or ""
                        hospitals[hospital_seq].metrics = {
                            "region": " ".join(str(region).split()[:2]) or None,
                            "contract": ("free" if row["isPinkBarcode"] is not None else "paid")
                            if "isPinkBarcode" in row else None,
                        }
                hospitals[hospital_seq].device_seqs.append(seq)
        if self.monitor:
            self.monitor.enrich(now, hospitals, devices, names, seqs, redis, collect, errors)
        return _Snapshot(uuid4().hex, now, source_as_of, tuple(errors), devices, hospitals)

    def _snapshot(self, tenant_id: str, snapshot_id: str | None = None) -> _Snapshot:
        if tenant_id != self.tenant_id:
            raise DashboardUnavailable
        with self._lock:
            # 만료와 재시도는 경과 시간, 자정 경계와 화면에 제공할 시각은 운영 시간대 기준이다.
            now_utc = datetime.now(UTC)
            now = now_utc.astimezone(self._zone)
            if self._retry_after is not None and now_utc < self._retry_after:
                raise DashboardUnavailable
            current = self._current
            if (
                current is None or now_utc - current.as_of >= _SNAPSHOT_TTL
                or now.date() != current.as_of.date() or current.inventory_expired(now_utc)
            ):
                try:
                    self._current = current = self._collect(now)
                except DashboardUnavailable:
                    # 장애 시 재호출을 합쳐 DB 연결 시도가 화면 수만큼 늘지 않게 한다.
                    self._retry_after = datetime.now(UTC) + _SNAPSHOT_TTL
                    raise
                self._retry_after = None
                if self.monitor:
                    self.monitor.persist(current)
                # 선택 당시 장비와의 대조는 한국 대화에서만 사용한다.
                if self.country == "kr":
                    self._history = {
                        key: s for key, s in self._history.items()
                        if now_utc - s.as_of < _INVENTORY_MAX_AGE
                    }
                    self._history[current.snapshot_id] = current
            # 장비 페이징과 상세 조회는 같은 화면 기준을 유지한다. 대화는 resolve에서 이력을 대조한다.
            if snapshot_id is not None and snapshot_id != current.snapshot_id:
                raise SnapshotExpired
            return current

    def query(
        self, tenant_id: str, *, search: str, status: str | None, page: int, snapshot_id: str | None,
    ) -> dict:
        snapshot = self._snapshot(tenant_id, snapshot_id)
        tokens = search.casefold().split()
        # 검색 결과 전체를 집계하고 상태 필터에 맞는 행만 정렬한다.
        counts: Counter[str] = Counter()
        filtered = []
        for row in snapshot.devices.values():
            if tokens:
                text = " ".join((row["deviceName"], row["hospitalName"], row["roomName"])).casefold()
                if not all(token in text for token in tokens):
                    continue
            counts[row["status"]] += 1
            if status is None or status == row["status"]:
                filtered.append(row)
        filtered.sort(
            key=lambda row: (
                _STATUS_ORDER[row["status"]], row["hospitalName"], row["deviceName"], row["deviceSeq"],
            ),
        )
        start = (page - 1) * _PAGE_SIZE
        end = start + _PAGE_SIZE
        return {
            **snapshot.metadata(),
            "counts": {status: counts[status] for status in _STATUSES},
            "total": sum(counts.values()),
            "devices": filtered[start:end],
            "nextPage": page + 1 if end < len(filtered) else None,
        }

    def _today_recordings(self, snapshot: _Snapshot, seqs: Sequence[int], *, device: bool) -> dict:
        """상세에서 명시적으로 요청한 대상만 읽는다. 주기 수집과 공유하는 스냅샷은 수정하지 않는다."""
        from pymysql import MySQLError

        from boxer_company.recordings.device_summary import load_recording_summary

        # 목록 재사용 중이거나 장비명이 겹치면 일부 장비만 집계해 0건으로 오인할 수 있다.
        if "inventory" in snapshot.errors or any(snapshot.devices[seq]["reason"] == "장비명 식별 충돌" for seq in seqs):
            raise DashboardUnavailable
        now = datetime.now(self._zone)
        try:
            row = load_recording_summary(seqs, now.date())
        except (MySQLError, OSError, RuntimeError, ValueError) as exc:
            _LOGGER.warning("Recording summary unavailable error_type=%s", type(exc).__name__)
            raise DashboardUnavailable from None
        # 지도에는 병원 합계만 보낸다. 마지막 녹화 시각은 한국 장비 상세 범위로 제한한다.
        result = {"count": row["recordingCount"], "queriedAt": now.isoformat()}
        if device:
            result["lastRecordedAt"] = row["lastRecordedAt"]
        return result

    def detail(
        self, tenant_id: str, device_seq: int, snapshot_id: str | None, *, include_recordings: bool = False,
    ) -> dict | None:
        snapshot = self._snapshot(tenant_id, snapshot_id)
        row = snapshot.devices.get(device_seq)
        if row is None:
            return None
        result = {**snapshot.metadata(), "device": row}
        if include_recordings:
            result["todayRecordings"] = self._today_recordings(snapshot, [device_seq], device=True)
        return result

    def sample(self) -> datetime:
        # 화면 조회와 동일한 잠금, 60초 캐시를 사용한다. 사용자나 세션을 합성하지 않는다.
        return self._snapshot(self.tenant_id).as_of.astimezone(UTC)

    def query_hospitals(self, tenant_id: str, at: datetime | None = None) -> dict | None:
        if at is not None:
            if not self.monitor or tenant_id != self.tenant_id:
                return None
            try:
                value = self.monitor.history.at(at)
                if value:
                    changes = self.monitor.history.summary(datetime.fromisoformat(value["asOf"]))
                    for hospital in value["hospitals"]:
                        if hospital.get("metrics"):
                            hospital["metrics"].update(changes.get(hospital["hospitalSeq"], {"added": 0, "removed": 0}))
                return value
            except (OSError, ValueError, RuntimeError, sqlite3.Error):
                raise DashboardUnavailable from None
        snapshot = self._snapshot(tenant_id)
        hospitals = sorted(snapshot.hospitals.values(), key=lambda hospital: (hospital.name, hospital.seq))
        return {
            **snapshot.map_metadata(self.country),
            "hospitals": [hospital.summary(snapshot.devices) for hospital in hospitals],
            "historyStart": self.monitor.start if self.monitor else None,
            "historyEnd": self.monitor.end if self.monitor else None,
        }

    def hospital_detail(
        self, tenant_id: str, hospital_seq: int, *, include_recordings: bool = False,
    ) -> dict | None:
        snapshot = self._snapshot(tenant_id)
        hospital = snapshot.hospitals.get(hospital_seq)
        if hospital is None:
            return None
        result = {
            **snapshot.map_metadata(self.country),
            "hospital": hospital.summary(snapshot.devices),
            "verifiedAddress": hospital.verified_address,
            "devices": [snapshot.devices[seq] for seq in hospital.device_seqs],
        }
        if include_recordings:
            # 클라이언트가 보낸 ID 목록을 받지 않고 현재 병원의 관리 장비로 범위를 고정한다.
            result["todayRecordings"] = self._today_recordings(snapshot, hospital.device_seqs, device=False)
        return result

    def resolve(self, tenant_id: str, device_seq: int, snapshot_id: str | None = None) -> dict | None:
        """선택 당시의 장비와 현재 관리 대상의 동일성을 검증한다."""
        snapshot = self._snapshot(tenant_id)
        if "inventory" in snapshot.errors:
            raise DashboardUnavailable
        row = snapshot.devices.get(device_seq)
        if row is None or row["reason"] == "장비명 식별 충돌":
            return None
        if snapshot_id is not None:
            with self._lock:
                prior = self._history.get(snapshot_id)
            if prior is None or datetime.now(UTC) - prior.as_of >= _INVENTORY_MAX_AGE:
                raise SnapshotExpired
            match = prior.devices.get(device_seq)
            if match is None or "inventory" in prior.errors or match["reason"] == "장비명 식별 충돌":
                return None
            if any(match[key] != row[key] for key in ("deviceName", "hospitalName", "roomName")):
                return None
        return row
