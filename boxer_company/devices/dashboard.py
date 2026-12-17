"""한국 사내 웹의 읽기 전용 장비 현황."""

import json
import logging
from collections import Counter, defaultdict
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import isclose
from threading import Lock
from typing import TypeVar
from uuid import uuid4
from zoneinfo import ZoneInfo

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.common.formatting import _positive_int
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
from boxer_company.recordings.device_summary import load_device_recording_summaries

_KST = ZoneInfo("Asia/Seoul")
_STATUSES = ("attention", "unknown", "healthy")
_STATUS_ORDER = {status: i for i, status in enumerate(_STATUSES)}
_SNAPSHOT_TTL = timedelta(seconds=60)
_INVENTORY_MAX_AGE = timedelta(minutes=5)
_ALERT_WINDOW = timedelta(hours=24)
_PAGE_SIZE = 30
# 병원 좌표가 입력되지 않은 행에 MMB가 저장하는 기본값이다.
_DEFAULT_HOSPITAL_POINT = (37.498070, 127.036360)
_HOSPITAL_POINT_TOLERANCE = 0.00002
_LOGGER = logging.getLogger(__name__)
_Source = TypeVar("_Source", bound=dict)


class DashboardUnavailable(RuntimeError):
    """장비 목록의 대상 범위를 확정할 수 없는 상태."""


class SnapshotExpired(RuntimeError):
    """직전 화면과 같은 기준으로 더 조회할 수 없는 상태."""


@dataclass(slots=True)
class _Hospital:
    seq: int
    name: str
    lat: float | None
    lng: float | None
    device_seqs: list[int]

    def summary(self, devices: Mapping[int, dict]) -> dict:
        counts = Counter(devices[seq]["status"] for seq in self.device_seqs)
        return {
            "hospitalSeq": self.seq,
            "hospitalName": self.name,
            "lat": self.lat,
            "lng": self.lng,
            "deviceCount": len(self.device_seqs),
            "counts": {status: counts[status] for status in _STATUSES},
        }


@dataclass(frozen=True, slots=True)
class _Snapshot:
    snapshot_id: str
    as_of: datetime
    source_as_of: dict[str, str]
    errors: tuple[str, ...]
    devices: dict[int, dict]
    hospitals: dict[int, _Hospital]

    def metadata(self) -> dict:
        return {
            "snapshotId": self.snapshot_id,
            "asOf": self.as_of.isoformat(),
            "sourceAsOf": self.source_as_of,
            "sourceErrors": self.errors,
            "recordingDate": self.as_of.date().isoformat(),
        }

    def map_metadata(self) -> dict:
        return {
            "country": "kr",
            "snapshotId": self.snapshot_id,
            "asOf": self.as_of.isoformat(),
            "sourceErrors": self.errors,
        }


def _hospital_point(row: Mapping) -> tuple[float | None, float | None]:
    try:
        lat = float(row["hospitalLat"])
        lng = float(row["hospitalLng"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return None, None
    # 마라도, 백령도, 독도를 포함하는 범위 밖 값과 무한대, NaN은 지도에 표시하지 않는다.
    if not (33 <= lat <= 38.7 and 124.5 <= lng <= 132):
        return None, None
    default_lat, default_lng = _DEFAULT_HOSPITAL_POINT
    # DB FLOAT에서 다시 읽은 기본값에도 같은 판정을 적용한다.
    if isclose(lat, default_lat, rel_tol=0, abs_tol=_HOSPITAL_POINT_TOLERANCE) and isclose(
        lng, default_lng, rel_tol=0, abs_tol=_HOSPITAL_POINT_TOLERANCE,
    ):
        return None, None
    return lat, lng


def _load_recent_notifications(
    device_seqs: Sequence[int], now: datetime,
) -> dict[int, list[dict[str, str]]]:
    if not device_seqs:
        return {}
    start = (now - _ALERT_WINDOW).astimezone(UTC).replace(tzinfo=None)
    end = now.astimezone(UTC).replace(tzinfo=None)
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
                {"kind": kind, "occurredAt": event_at.astimezone(_KST).isoformat()}
            )
    return events


def _load_recent_led_checks(now: datetime) -> dict[tuple[int, str], str]:
    start = now - _ALERT_WINDOW
    events: dict[tuple[int, str], str] = {}
    for day in (start, now):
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
                if hospital_seq and device_name and event_at is not None and start <= event_at <= now:
                    # 기존 점검 로그의 장비 이름은 병원 ID와 함께 대조한다.
                    key = (hospital_seq, device_name)
                    stamp = event_at.astimezone(_KST).isoformat()
                    events[key] = max(events.get(key, ""), stamp)
    return events


def _classify(
    state: Mapping, now: datetime, *, has_event: bool, errors: Sequence[str],
) -> tuple[str, str, str | None]:
    device = state.get("deviceState") or {}
    agent = state.get("agentState") or {}
    reported = _parse_datetime(device.get("updatedAt"))
    reported_at = reported.astimezone(_KST).isoformat() if reported is not None else None
    if "redis" in errors:
        return "unknown", "상태 조회 불가", None
    if reported is None:
        return "unknown", "장비 보고 미확인", None
    if reported > now or _is_redis_state_stale(device, now=now):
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

    def __init__(self, tenant_id: str) -> None:
        self.tenant_id = tenant_id
        self._lock = Lock()
        self._history: dict[str, _Snapshot] = {}
        self._current: _Snapshot | None = None
        self._inventory_at: datetime | None = None
        self._retry_after: datetime | None = None

    def _collect(self, now: datetime) -> _Snapshot:
        try:
            inventory = load_managed_device_rows(include_coordinates=True)
            self._inventory_at = now
        except Exception as exc:
            _LOGGER.warning("Dashboard inventory unavailable error_type=%s", type(exc).__name__)
            if self._inventory_at is None or now - self._inventory_at >= _INVENTORY_MAX_AGE:
                raise DashboardUnavailable from None
            # 목록 갱신이 실패하면 이전 장비를 참고로만 남기고 현재 상태 판단을 무효화한다.
            devices = {
                seq: {
                    **row,
                    "status": "unknown",
                    "reason": "관리 대상 갱신 실패",
                    "recordingCount": None,
                    "lastRecordedAt": None,
                }
                for seq, row in (self._current.devices.items() if self._current else ())
            }
            return _Snapshot(
                uuid4().hex, now, {"inventory": self._inventory_at.isoformat()},
                ("inventory",), devices, self._current.hospitals if self._current else {},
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
        source_as_of = {"inventory": now.isoformat()}

        def collect(key: str, read: Callable[[], _Source]) -> _Source | dict:
            try:
                value = read()
                source_as_of[key] = datetime.now(_KST).isoformat()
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
        redis_as_of = datetime.now(_KST)
        notifications = collect("notifications", lambda: _load_recent_notifications(seqs, now))
        led_checks = collect("led", lambda: _load_recent_led_checks(now))
        recordings = collect("recordings", lambda: load_device_recording_summaries(seqs, now.date()))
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
            summary = recordings.get(seq, {})
            devices[seq] = {
                "deviceSeq": seq,
                "deviceName": name,
                "hospitalName": hospital_name,
                "roomName": str(row.get("roomName") or "").strip() or "미확인",
                "version": str(row.get("version") or "").strip() or None,
                "status": status,
                "reason": reason,
                "lastReportedAt": last_reported_at,
                "recordingCount": summary.get("recordingCount"),
                "lastRecordedAt": summary.get("lastRecordedAt"),
                "events": sorted(events, key=lambda event: event["occurredAt"], reverse=True),
            }
            if hospital_seq:
                # 기존에 대시보드에 포함된 장비만 병원별로 집계한다. 같은 이름의 병원은 ID로 구분한다.
                if hospital_seq not in hospitals:
                    lat, lng = _hospital_point(row)
                    hospitals[hospital_seq] = _Hospital(hospital_seq, hospital_name, lat, lng, [])
                hospitals[hospital_seq].device_seqs.append(seq)
        return _Snapshot(uuid4().hex, now, source_as_of, tuple(errors), devices, hospitals)

    def _snapshot(self, tenant_id: str, snapshot_id: str | None = None) -> _Snapshot:
        if tenant_id != self.tenant_id:
            raise DashboardUnavailable
        with self._lock:
            now = datetime.now(_KST)
            if self._retry_after is not None and now < self._retry_after:
                raise DashboardUnavailable
            current = self._current
            if current is None or now - current.as_of >= _SNAPSHOT_TTL or now.date() != current.as_of.date():
                try:
                    self._current = current = self._collect(now)
                except DashboardUnavailable:
                    # 장애 시 재호출을 합쳐 DB 연결 시도가 화면 수만큼 늘지 않게 한다.
                    self._retry_after = datetime.now(_KST) + _SNAPSHOT_TTL
                    raise
                self._retry_after = None
                self._history = {
                    key: s for key, s in self._history.items()
                    if now - s.as_of < _INVENTORY_MAX_AGE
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

    def detail(self, tenant_id: str, device_seq: int, snapshot_id: str | None) -> dict | None:
        snapshot = self._snapshot(tenant_id, snapshot_id)
        row = snapshot.devices.get(device_seq)
        return {**snapshot.metadata(), "device": row} if row is not None else None

    def query_hospitals(self, tenant_id: str) -> dict:
        snapshot = self._snapshot(tenant_id)
        hospitals = sorted(snapshot.hospitals.values(), key=lambda hospital: (hospital.name, hospital.seq))
        return {
            **snapshot.map_metadata(),
            "hospitals": [hospital.summary(snapshot.devices) for hospital in hospitals],
        }

    def hospital_detail(self, tenant_id: str, hospital_seq: int) -> dict | None:
        snapshot = self._snapshot(tenant_id)
        hospital = snapshot.hospitals.get(hospital_seq)
        if hospital is None:
            return None
        return {
            **snapshot.map_metadata(),
            "hospital": hospital.summary(snapshot.devices),
            "devices": [snapshot.devices[seq] for seq in hospital.device_seqs],
        }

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
            if prior is None or datetime.now(_KST) - prior.as_of >= _INVENTORY_MAX_AGE:
                raise SnapshotExpired
            match = prior.devices.get(device_seq)
            if match is None or "inventory" in prior.errors or match["reason"] == "장비명 식별 충돌":
                return None
            if any(match[key] != row[key] for key in ("deviceName", "hospitalName", "roomName")):
                return None
        return row
