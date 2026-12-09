
from boxer_company.config.deployment import get_local_zone, get_timezone_label, report_local_datetime
from collections import Counter
from collections.abc import Callable, Mapping
from datetime import datetime, time, timezone
from typing import Any
from zoneinfo import ZoneInfo

from boxer.core import settings as s
from boxer_company.common.formatting import _display_value, _format_size
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.config import settings as cs
from boxer_company.devices.diagnostics.status import (
    _build_trashcan_storage_summary_from_checks,
    _collect_runtime_checks,
    _run_device_trashcan_cleanup,
)
from boxer_company.devices.update import (
    _agent_installer_release_valid,
    _merge_device_snapshot,
    _describe_agent_box_update_gate,
    _format_agent_installer_retry_at,
    _is_forward_v2_box_update,
    _query_device_update_status,
    _request_device_agent_update,
    _request_device_box_update,
    _request_device_power_off,
    _resolve_agent_runtime_version,
)
from boxer_company.integrations.mda import _get_mda_device_detail

_DAILY_DEVICE_ROUND_TITLE = "마미박스 일일 순회 업데이트"
_DAILY_DEVICE_ROUND_COMPONENT_NAMES = {
    "audio": "오디오",
    "pm2": "pm2",
    "storage": "용량",
    "captureboard": "캡처보드",
    "led": "LED",
}
_DAILY_DEVICE_ROUND_HOSPITAL_SCOPES = {
    "free_barcode",
    "non_free_barcode",
    "all",
}
_DAILY_DEVICE_ROUND_HOSPITAL_ORDERS = {
    "recordings_month_desc",
    "recordings_month_asc",
    "hospital_seq_asc",
}
_DAILY_DEVICE_ROUND_HOSPITAL_SCOPE_LABELS = {
    "free_barcode": "free_barcode_hospitals",
    "non_free_barcode": "non_free_barcode_hospitals",
    "all": "all_active_installed_hospitals",
}
_DailyDeviceRoundProgressCallback = Callable[[str, dict[str, Any]], None]
_AGENT_UPDATE_FAILURE_STATUSES = {"dispatch_failed", "rolled_back", "failed", "rollback_failed", "prepare_failed"}
_BOX_UPDATE_DEFERRAL_DETAILS = {
    "idle_deferred": "최근 유휴 상태 확인 필요",
    "runtime_deferred": "정상 실행 중인 이전 V2 버전 확인 필요",
}


def _daily_device_round_timezone() -> ZoneInfo:
    return get_local_zone()


def _normalize_daily_device_round_hospital_scope(value: Any) -> str:
    normalized = _display_value(value, default="free_barcode").strip().lower().replace("-", "_")
    return normalized if normalized in _DAILY_DEVICE_ROUND_HOSPITAL_SCOPES else "free_barcode"


def _normalize_daily_device_round_hospital_order(value: Any) -> str:
    normalized = _display_value(value, default="recordings_month_asc").strip().lower().replace("-", "_")
    return normalized if normalized in _DAILY_DEVICE_ROUND_HOSPITAL_ORDERS else "recordings_month_asc"


def _daily_device_round_hospital_scope() -> str:
    return _normalize_daily_device_round_hospital_scope(
        getattr(cs, "DAILY_DEVICE_ROUND_HOSPITAL_SCOPE", "free_barcode")
    )


def _daily_device_round_hospital_order() -> str:
    return _normalize_daily_device_round_hospital_order(
        getattr(cs, "DAILY_DEVICE_ROUND_HOSPITAL_ORDER", "recordings_month_asc")
    )


def _daily_device_round_hospital_scope_label(scope: str | None = None) -> str:
    normalized_scope = _normalize_daily_device_round_hospital_scope(scope or _daily_device_round_hospital_scope())
    return _DAILY_DEVICE_ROUND_HOSPITAL_SCOPE_LABELS[normalized_scope]


def _daily_device_round_empty_scope_summary_line(scope: str) -> str:
    normalized_scope = _normalize_daily_device_round_hospital_scope(scope)
    if normalized_scope == "free_barcode":
        return "무료병원 순회 대상이 없어"
    if normalized_scope == "non_free_barcode":
        return "비무료병원 순회 대상이 없어"
    return "점검 대상 병원이 없어"


def _daily_device_round_month_utc_range(now: datetime | None = None) -> tuple[datetime, datetime]:
    local_now = _coerce_daily_device_round_now(now)
    local_tz = _daily_device_round_timezone()
    local_start = datetime.combine(local_now.date().replace(day=1), time.min, tzinfo=local_tz)
    if local_start.month == 12:
        local_end = local_start.replace(year=local_start.year + 1, month=1)
    else:
        local_end = local_start.replace(month=local_start.month + 1)
    return (
        local_start.astimezone(timezone.utc).replace(tzinfo=None),
        local_end.astimezone(timezone.utc).replace(tzinfo=None),
    )


def _coerce_daily_device_round_now(now: datetime | None = None) -> datetime:
    return report_local_datetime(now, zone=_daily_device_round_timezone())


def _coerce_int(value: Any) -> int | None:
    try:
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def _coerce_daily_device_round_hospital_seqs(value: Any) -> list[int]:
    if not isinstance(value, list):
        return []

    items: list[int] = []
    seen: set[int] = set()
    for raw in value:
        hospital_seq = _coerce_int(raw)
        if hospital_seq is None or hospital_seq in seen:
            continue
        items.append(hospital_seq)
        seen.add(hospital_seq)
    return items


def _is_daily_device_round_excluded_hospital_name(hospital_name: Any) -> bool:
    normalized_name = _display_value(hospital_name, default="").strip()
    if not normalized_name:
        return False
    return len(normalized_name) >= 2 and normalized_name[0] in "01234567" and normalized_name[1] == "_"


def _load_daily_device_round_hospital_candidates(
    *,
    hospital_scope: str = "all",
    hospital_order: str = "recordings_month_asc",
    now: datetime | None = None,
) -> list[dict[str, Any]]:
    if not s.DB_HOST or not s.DB_USERNAME or not s.DB_PASSWORD or not s.DB_DATABASE:
        raise RuntimeError("DB 접속 정보(DB_*)가 비어 있어")

    normalized_scope = _normalize_daily_device_round_hospital_scope(hospital_scope)
    normalized_order = _normalize_daily_device_round_hospital_order(hospital_order)
    month_utc_start, month_utc_end = _daily_device_round_month_utc_range(now)
    where_clauses = [
        "d.hospitalSeq IS NOT NULL",
        "COALESCE(d.deviceName, '') <> ''",
        "COALESCE(d.activeFlag, 1) = 1",
        "COALESCE(d.installFlag, 1) = 1",
    ]
    if normalized_scope == "free_barcode":
        # 무료 병원 우선 순회를 위해 MDA 병원 설정의 핑크바코드 적용일을 대상 표식으로 본다.
        where_clauses.append("h.isPinkBarcode IS NOT NULL")
    elif normalized_scope == "non_free_barcode":
        # 무료 병원 업데이트가 끝난 뒤 나머지 병원만 이어서 순회할 수 있게 별도 scope를 둔다.
        where_clauses.append("h.isPinkBarcode IS NULL")
    where_sql = " AND ".join(where_clauses)
    order_sql = (
        "monthlyRecordingCount ASC, d.hospitalSeq ASC"
        if normalized_order == "recordings_month_asc"
        else (
            "d.hospitalSeq ASC"
            if normalized_order == "hospital_seq_asc"
            else "monthlyRecordingCount DESC, d.hospitalSeq ASC"
        )
    )

    connection = _create_db_connection(s.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT "
                "d.hospitalSeq AS hospitalSeq, "
                "h.hospitalName AS hospitalName, "
                "h.isPinkBarcode AS isPinkBarcode, "
                "COALESCE(rm.monthlyRecordingCount, 0) AS monthlyRecordingCount, "
                "COUNT(DISTINCT d.deviceName) AS deviceCount "
                "FROM devices d "
                "INNER JOIN hospitals h ON d.hospitalSeq = h.seq "
                "LEFT JOIN ("
                "SELECT r.hospitalSeq AS hospitalSeq, COUNT(*) AS monthlyRecordingCount "
                "FROM recordings r "
                "WHERE r.recordedAt >= %s "
                "AND r.recordedAt < %s "
                "AND r.hospitalSeq IS NOT NULL "
                "GROUP BY r.hospitalSeq"
                ") rm ON rm.hospitalSeq = d.hospitalSeq "
                f"WHERE {where_sql} "
                "GROUP BY d.hospitalSeq, h.hospitalName, h.isPinkBarcode, rm.monthlyRecordingCount "
                f"ORDER BY {order_sql}",
                (month_utc_start, month_utc_end),
            )
            rows = cursor.fetchall() or []
    finally:
        connection.close()

    items: list[dict[str, Any]] = []
    for row in rows:
        hospital_seq = _coerce_int(row.get("hospitalSeq"))
        if hospital_seq is None:
            continue
        hospital_name = _display_value(row.get("hospitalName"), default="미확인")
        if _is_daily_device_round_excluded_hospital_name(hospital_name):
            continue
        items.append(
            {
                "hospitalSeq": hospital_seq,
                "hospitalName": hospital_name,
                "isPinkBarcode": row.get("isPinkBarcode"),
                "monthlyRecordingCount": int(row.get("monthlyRecordingCount") or 0),
                "deviceCount": int(row.get("deviceCount") or 0),
            }
        )
    return items


def _select_daily_device_round_hospital(
    candidates: list[dict[str, Any]],
    state: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if not candidates:
        return None

    normalized_candidates = [item for item in candidates if _coerce_int(item.get("hospitalSeq")) is not None]
    if not normalized_candidates:
        return None

    state_payload = state if isinstance(state, dict) else {}
    processed_hospital_seqs = set(_coerce_daily_device_round_hospital_seqs(state_payload.get("processedHospitalSeqs")))
    selectable_candidates = [
        item
        for item in normalized_candidates
        if int(item.get("hospitalSeq") or 0) not in processed_hospital_seqs
    ]
    if not selectable_candidates:
        return None

    active_hospital_seq = _coerce_int(state_payload.get("activeHospitalSeq"))
    if active_hospital_seq is not None:
        # 병원 처리 중 재시작되면 진행 중이던 병원부터 다시 이어가도록 active 병원을 우선해.
        for item in selectable_candidates:
            if int(item.get("hospitalSeq") or 0) == active_hospital_seq:
                return item

    next_hospital_seq = _coerce_int(state_payload.get("nextHospitalSeq"))
    if next_hospital_seq is not None:
        for item in selectable_candidates:
            if int(item.get("hospitalSeq") or 0) == next_hospital_seq:
                return item

    last_hospital_seq = _coerce_int(state_payload.get("lastHospitalSeq"))
    if last_hospital_seq is None:
        return selectable_candidates[0]

    last_index = None
    for index, item in enumerate(normalized_candidates):
        if int(item.get("hospitalSeq") or 0) == last_hospital_seq:
            last_index = index
            break
    if last_index is None:
        return selectable_candidates[0]

    for offset in range(1, len(normalized_candidates) + 1):
        candidate = normalized_candidates[(last_index + offset) % len(normalized_candidates)]
        candidate_seq = int(candidate.get("hospitalSeq") or 0)
        if candidate_seq not in processed_hospital_seqs:
            return candidate
    return selectable_candidates[0]


def _resolve_next_daily_device_round_hospital_seq(
    candidates: list[dict[str, Any]],
    current_hospital_seq: int | None,
) -> int | None:
    normalized_candidates = [item for item in candidates if _coerce_int(item.get("hospitalSeq")) is not None]
    if not normalized_candidates:
        return None
    if current_hospital_seq is None:
        return int(normalized_candidates[0]["hospitalSeq"])

    for index, item in enumerate(normalized_candidates):
        if int(item.get("hospitalSeq") or 0) != current_hospital_seq:
            continue
        next_index = (index + 1) % len(normalized_candidates)
        return int(normalized_candidates[next_index]["hospitalSeq"])
    return int(normalized_candidates[0]["hospitalSeq"])


def _load_daily_device_round_devices(hospital_seq: int) -> list[dict[str, Any]]:
    if not s.DB_HOST or not s.DB_USERNAME or not s.DB_PASSWORD or not s.DB_DATABASE:
        raise RuntimeError("DB 접속 정보(DB_*)가 비어 있어")

    connection = _create_db_connection(s.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT "
                "d.seq AS deviceSeq, "
                "d.deviceName AS deviceName, "
                "d.hospitalSeq AS hospitalSeq, "
                "d.hospitalRoomSeq AS hospitalRoomSeq, "
                "h.hospitalName AS hospitalName, "
                "hr.roomName AS roomName "
                "FROM devices d "
                "INNER JOIN hospitals h ON d.hospitalSeq = h.seq "
                "LEFT JOIN hospital_rooms hr ON d.hospitalRoomSeq = hr.seq "
                "WHERE d.hospitalSeq = %s "
                "AND COALESCE(d.deviceName, '') <> '' "
                "AND COALESCE(d.activeFlag, 1) = 1 "
                "AND COALESCE(d.installFlag, 1) = 1 "
                "ORDER BY COALESCE(hr.roomName, '') ASC, d.deviceName ASC, d.seq DESC",
                (int(hospital_seq),),
            )
            rows = cursor.fetchall() or []
    finally:
        connection.close()

    items: list[dict[str, Any]] = []
    seen_device_names: set[str] = set()
    for row in rows:
        device_name = _display_value(row.get("deviceName"), default="")
        if not device_name or device_name in seen_device_names:
            continue
        seen_device_names.add(device_name)
        items.append(
            {
                "deviceSeq": _coerce_int(row.get("deviceSeq")),
                "deviceName": device_name,
                "hospitalSeq": _coerce_int(row.get("hospitalSeq")),
                "hospitalRoomSeq": _coerce_int(row.get("hospitalRoomSeq")),
                "hospitalName": _display_value(row.get("hospitalName"), default="미확인"),
                "roomName": _display_value(row.get("roomName"), default="미확인"),
            }
        )
    return items


def _daily_device_round_status_label(status_payload: dict[str, Any]) -> str:
    ssh_payload = status_payload.get("ssh") if isinstance(status_payload.get("ssh"), dict) else {}
    if not ssh_payload.get("ready"):
        return "점검 불가"
    if status_payload.get("agentOnly"):
        if (status_payload.get("device") or {}).get("isConnected") is False:
            return "확인 필요"
        return "정상" if (status_payload.get("overview", {}).get("pm2") or {}).get("status") == "pass" else "확인 필요"

    overview = status_payload.get("overview") if isinstance(status_payload.get("overview"), dict) else {}
    worst_rank = 0
    for key in ("audio", "pm2", "storage", "captureboard", "led"):
        component = overview.get(key) if isinstance(overview.get(key), dict) else {}
        state = _display_value(component.get("status"), default="check_needed")
        if state == "fail":
            worst_rank = max(worst_rank, 2)
        elif state != "pass":
            worst_rank = max(worst_rank, 1)

    if worst_rank >= 2:
        return "이상"
    if worst_rank == 1:
        return "확인 필요"
    return "정상"


def _format_daily_device_round_component_names(keys: list[str]) -> str:
    return "/".join(
        _DAILY_DEVICE_ROUND_COMPONENT_NAMES.get(key, key)
        for key in keys
        if key
    )


def _build_daily_device_round_priority(status_payload: dict[str, Any]) -> dict[str, Any]:
    maintenance_only = (
        _display_value(status_payload.get("route"), default="")
        in {"daily_device_round_maintenance_probe", "daily_device_round_agent_probe"}
    )
    ssh_payload = status_payload.get("ssh") if isinstance(status_payload.get("ssh"), dict) else {}
    if not ssh_payload.get("ready"):
        return {
            "eligible": False,
            "score": -1,
            "label": "판단 보류",
            # 유지보수 순회에서는 이상 감지가 아니라 실행 가능 여부만 판단해.
            "reason": (
                "네트워크 연결 불가로 업데이트/용량 정리 판단 보류"
                if maintenance_only
                else "네트워크 연결 불가로 이상 징후 판단 보류"
            ),
        }

    if status_payload.get("agentOnly"):
        return {"eligible": True, "score": 0, "label": "정상",
                "reason": "에이전트 전용 순회로 용량 점검 생략"}

    overview = status_payload.get("overview") if isinstance(status_payload.get("overview"), dict) else {}
    failed_keys: list[str] = []
    warning_keys: list[str] = []
    for key in ("audio", "pm2", "storage", "captureboard", "led"):
        component = overview.get(key) if isinstance(overview.get(key), dict) else {}
        state = _display_value(component.get("status"), default="check_needed")
        if state == "fail":
            failed_keys.append(key)
        elif state != "pass":
            warning_keys.append(key)

    failed_set = set(failed_keys)
    warning_set = set(warning_keys)
    if "pm2" in failed_set or "storage" in failed_set or "captureboard" in failed_set or len(failed_keys) >= 2:
        priority_keys = [key for key in ("pm2", "storage", "captureboard", "audio", "led") if key in failed_set] or failed_keys
        return {
            "eligible": True,
            "score": 3,
            "label": "높음",
            "reason": f"{_format_daily_device_round_component_names(priority_keys)} 이상",
        }
    if "audio" in failed_set:
        return {
            "eligible": True,
            "score": 2,
            "label": "중간",
            "reason": "오디오 이상",
        }
    if "pm2" in warning_set or "storage" in warning_set or "captureboard" in warning_set or len(warning_keys) >= 2:
        priority_keys = [
            key
            for key in ("pm2", "storage", "captureboard", "audio", "led")
            if key in warning_set
        ] or warning_keys
        return {
            "eligible": True,
            "score": 2,
            "label": "중간",
            "reason": f"{_format_daily_device_round_component_names(priority_keys)} 확인 필요",
        }
    if failed_keys or warning_keys:
        priority_keys = failed_keys or warning_keys
        suffix = "이상" if failed_keys else "확인 필요"
        return {
            "eligible": True,
            "score": 1,
            "label": "낮음",
            "reason": f"{_format_daily_device_round_component_names(priority_keys)} {suffix}",
        }
    return {
        "eligible": True,
        "score": 0,
        "label": "정상",
        "reason": (
            "업데이트/용량 정리 대상 없음"
            if maintenance_only
            else "원격 점검상 이상 징후 없음"
        ),
    }


def _build_daily_device_round_skipped_component_summary() -> dict[str, str]:
    return {
        "status": "pass",
        "label": "정상",
        "summary": "장비 자체 이벤트와 LED 전용 감시가 이상 알림을 담당해",
    }


def _build_daily_device_round_storage_unavailable_summary(status_payload: dict[str, Any]) -> dict[str, str]:
    ssh_payload = status_payload.get("ssh") if isinstance(status_payload.get("ssh"), dict) else {}
    reason = _display_value(ssh_payload.get("reason"), default="agent_ssh_not_ready")
    return {
        "status": "check_needed",
        "label": "점검 불가",
        "summary": f"SSH 연결 불가로 용량 확인 불가: {reason}",
    }


def _normalize_daily_device_round_maintenance_storage_summary(storage_summary: dict[str, Any]) -> dict[str, Any]:
    normalized = dict(storage_summary if isinstance(storage_summary, dict) else {})
    # 용량 초과는 야간 유지보수 대상이지, 24시간 이상 알림의 "이상"과 섞지 않아.
    if _display_value(normalized.get("status"), default="") == "fail":
        normalized["status"] = "warning"
    if _display_value(normalized.get("label"), default="") == "이상":
        normalized["label"] = "확인 필요"
    if _display_value(normalized.get("diskStatus"), default="") == "fail":
        normalized["diskStatus"] = "warning"
    if _display_value(normalized.get("diskLabel"), default="") == "이상":
        normalized["diskLabel"] = "확인 필요"
    if _display_value(normalized.get("trashcanStatus"), default="") == "fail":
        normalized["trashcanStatus"] = "warning"
    if _display_value(normalized.get("trashcanLabel"), default="") == "이상":
        normalized["trashcanLabel"] = "확인 필요"
    return normalized


def _build_daily_device_round_maintenance_status(
    device_name: str,
    *,
    agent_runtime: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    normalized_device_name = str(device_name or "").strip()
    if not normalized_device_name:
        raise ValueError("장비명이 비어 있어")

    # 야간 순회는 이상 감지와 분리됐으므로 업데이트/용량 정리에 필요한 스토리지 근거만 수집해.
    if agent_runtime is None:
        status_payload, _device_info, checks = _collect_runtime_checks(normalized_device_name, "storage")
    else:
        # 전용 순회와 오프라인 단락은 기존 보고서 구조를 쓰되 미점검을 정상 용량으로 표시하지 않는다.
        status_payload = {"device": agent_runtime.get("device", {}), "ssh": agent_runtime.get("ssh", {}),
                          "agentOnly": True}
        checks = {}
    status_payload["route"] = "daily_device_round_maintenance_probe" if agent_runtime is None else "daily_device_round_agent_probe"
    status_payload["source"] = "mda_graphql+ssh_storage_commands" if agent_runtime is None else "mda_graphql+agent_runtime"
    status_payload["request"] = {
        "deviceName": normalized_device_name,
        "component": "storage" if agent_runtime is None else "agent",
        "purpose": "nightly_update_and_cleanup" if agent_runtime is None else "nightly_agent_update",
    }
    status_payload["checks"] = checks

    ssh_payload = status_payload.get("ssh") if isinstance(status_payload.get("ssh"), dict) else {}
    if agent_runtime is not None and ssh_payload.get("ready"):
        storage_summary = {"status": "pass", "label": "미점검", "diskLabel": "미점검",
                           "trashcanLabel": "미점검", "summary": "에이전트 전용 순회로 용량 점검 생략"}
    elif ssh_payload.get("ready"):
        storage_summary = _normalize_daily_device_round_maintenance_storage_summary(
            _build_trashcan_storage_summary_from_checks(
                checks,
                cleanup_threshold_percent=cs.DAILY_DEVICE_ROUND_TRASHCAN_USAGE_THRESHOLD_PERCENT,
                cleanup_age_days=cs.DAILY_DEVICE_ROUND_TRASHCAN_DELETE_AGE_DAYS,
            )
        )
    else:
        storage_summary = _build_daily_device_round_storage_unavailable_summary(status_payload)

    skipped_summary = _build_daily_device_round_skipped_component_summary()
    if agent_runtime is not None:
        skipped_summary = {"status": "pass", "label": "미점검", "summary": "에이전트 전용 순회로 점검 생략"}
    status_payload["overview"] = {
        "audio": dict(skipped_summary),
        "pm2": dict(skipped_summary),
        "storage": storage_summary,
        "captureboard": dict(skipped_summary),
        "led": dict(skipped_summary),
    }
    if agent_runtime is not None:
        online = (agent_runtime.get("process") or {}).get("status") == "online"
        status_payload["overview"]["pm2"] = {
            "status": "pass" if online else "check_needed", "label": "정상" if online else "확인 필요",
        }

    storage_label = _display_value(storage_summary.get("label"), default="확인 필요")
    storage_detail = _display_value(
        storage_summary.get("trashcanOverviewDetail"),
        default=_display_value(storage_summary.get("overviewDetail"), default=storage_summary.get("summary")),
    )
    status_text = f"*야간 순회 유지보수 점검*\n• 장비: `{normalized_device_name}`\n• 용량: *{storage_label}*"
    if agent_runtime is not None:
        status_text = f"*야간 에이전트 순회 점검*\n• 장비: `{normalized_device_name}`\n• 용량: 점검 생략"
    if storage_detail:
        status_text = f"{status_text} | {storage_detail}"
    return status_text, status_payload


def _build_daily_device_round_update_plan(update_payload: dict[str, Any]) -> dict[str, Any]:
    device_payload = update_payload.get("device") if isinstance(update_payload.get("device"), dict) else {}
    box_runtime = update_payload.get("boxRuntime") if isinstance(update_payload.get("boxRuntime"), dict) else {}
    agent_runtime = update_payload.get("agentRuntime") if isinstance(update_payload.get("agentRuntime"), dict) else {}
    agent_gate = update_payload.get("agentGate") if isinstance(update_payload.get("agentGate"), dict) else {}
    if not agent_gate:
        agent_gate = _describe_agent_box_update_gate(agent_runtime)

    latest_box_version = _display_value(update_payload.get("latestVersion"), default="")
    box_process = box_runtime.get("process") if isinstance(box_runtime.get("process"), dict) else {}
    agent_repo = agent_runtime.get("repo") if isinstance(agent_runtime.get("repo"), dict) else {}
    agent_process = agent_runtime.get("process") if isinstance(agent_runtime.get("process"), dict) else {}
    device_connected = bool(device_payload.get("isConnected"))
    ssh_unavailable = (agent_runtime.get("ssh") or {}).get("ready") is False

    current_box_version = _display_value(
        box_process.get("version"),
        default=_display_value(device_payload.get("version"), default=""),
    )
    current_agent_version = _resolve_agent_runtime_version(agent_runtime)
    agent_repo_available = bool(agent_repo.get("available"))
    agent_repo_latest = bool(agent_repo.get("latest"))
    agent_repo_confirmed_latest = bool(agent_repo_available and agent_repo_latest)
    agent_repo_needs_update = not agent_repo_confirmed_latest
    agent_repo_reason = _display_value(agent_repo.get("reason"), default="")
    target_agent_version = _display_value(agent_repo.get("originPackageVersion"), default="")
    agent_runtime_status = _display_value(agent_process.get("status"), default="").strip().lower()
    agent_box_ready = bool(agent_gate.get("ok"))
    # agent는 항상 origin/main 기준 최신 checkout을 유지해야 한다. 그래서 PM2가 online이고
    # 박스 업데이트 최소 버전을 만족해도, repo 최신 여부가 확인되지 않으면 업데이트 대상으로 둔다.
    agent_healthy = bool(device_connected and not ssh_unavailable and agent_runtime_status == "online" and agent_box_ready)
    agent_latest = bool(agent_healthy and agent_repo_confirmed_latest)
    agent_should_update = bool(device_connected and not ssh_unavailable and (not agent_healthy or agent_repo_needs_update))
    box_already_latest = bool(latest_box_version and current_box_version == latest_box_version)
    box_can_upgrade = not update_payload.get("safeAutomaticBox") or _is_forward_v2_box_update(
        box_process, latest_box_version,
    )
    agent_gate_version = _display_value(agent_gate.get("version"), default="")

    if not device_connected:
        agent_reason = "장비 agent 연결 끊김"
    elif ssh_unavailable:
        agent_reason = "SSH 연결 불가로 에이전트 업데이트 판단 보류"
    elif agent_runtime_status != "online":
        agent_reason = (
            f"에이전트 {current_agent_version} 실행 상태 확인 필요"
            if current_agent_version
            else "에이전트 실행 상태 확인 필요"
        )
    elif agent_gate_version and not agent_box_ready:
        agent_reason = f"에이전트 {agent_gate_version} 업데이트 필요"
    elif not agent_box_ready:
        agent_reason = "에이전트 버전 확인 필요"
    elif not agent_repo_available and agent_repo_reason == "repo_missing":
        agent_reason = "에이전트 repo 없음"
    elif not agent_repo_available:
        agent_reason = "에이전트 repo 최신 확인 불가"
    elif not agent_repo_latest and target_agent_version:
        agent_reason = f"에이전트 {current_agent_version or '미확인'} -> {target_agent_version}"
    elif not agent_repo_latest:
        agent_reason = "에이전트 repo 최신 아님"
    elif agent_healthy:
        agent_reason = "에이전트 정상"
    else:
        agent_reason = "에이전트 상태 확인 필요"

    if not device_connected:
        box_reason = "장비 agent 연결 끊김"
    elif not latest_box_version:
        box_reason = "최신 박스 버전 확인 불가"
    elif box_already_latest:
        box_reason = "박스 최신"
    elif not bool(agent_gate.get("ok")):
        box_reason = _display_value(agent_gate.get("reason"), default="박스 업데이트 선행조건 미충족")
    elif not box_can_upgrade:
        box_reason = _BOX_UPDATE_DEFERRAL_DETAILS["runtime_deferred"]
    else:
        box_reason = f"박스 {current_box_version or '미확인'} -> {latest_box_version}"

    return {
        "agent": {
            "currentVersion": current_agent_version,
            "connected": device_connected,
            "repoAvailable": agent_repo_available,
            "isLatest": agent_latest,
            "isHealthy": agent_healthy,
            "shouldUpdate": agent_should_update,
            "reason": agent_reason,
            "runtimeStatus": _display_value(agent_process.get("status"), default=""),
        },
        "box": {
            "currentVersion": current_box_version,
            "latestVersion": latest_box_version,
            "connected": device_connected,
            "alreadyLatest": box_already_latest,
            "gateOk": bool(agent_gate.get("ok")),
            "shouldUpdate": bool(device_connected and latest_box_version and not box_already_latest and agent_gate.get("ok") and box_can_upgrade),
            "reason": "앱 업데이트 점검 생략" if update_payload.get("agentOnly") else box_reason,
            "runtimeStatus": _display_value(box_process.get("status"), default=""),
        },
    }


def _reuse_daily_agent_update_status(
    update_payload: dict[str, Any], result_payload: dict[str, Any],
) -> dict[str, Any]:
    # 에이전트 작업은 앱을 바꾸지 않는다. 기존 앱 근거와 같은 요청의 최종 런타임을 합친다.
    wait = result_payload.get("wait") or {}
    runtime = wait.get("runtime") or result_payload.get("precheck") or update_payload.get("agentRuntime") or {}
    runtime = dict(runtime)
    receipt = wait.get("installer") or {}
    # 설치 확정과 현재 repo 최신 여부는 서로 다른 근거다. 영수증으로 실제 관측값을 만들지 않는다.
    confirmed = bool(wait.get("ok") and receipt.get("phase") in {"committed", "already_latest"}
                     and _agent_installer_release_valid(receipt))
    dispatch = result_payload.get("dispatch") or {}
    if (dispatch.get("ssh") or {}).get("ready") is False:
        runtime["ssh"] = dict(dispatch["ssh"])
    device = dict(update_payload.get("device") or {})
    device_name = device.get("deviceName") or (runtime.get("device") or {}).get("deviceName")
    for observed in ((result_payload.get("precheck") or {}).get("device"), result_payload.get("device"),
                     (wait.get("runtime") or {}).get("device")):
        if observed is not None:
            device = _merge_device_snapshot(device_name, device, observed)
    return {**update_payload, "device": device, "agentRuntime": runtime, "agentGate": _describe_agent_box_update_gate(runtime),
            "agentUpdateReceipt": receipt if confirmed else {}}


def _build_daily_device_round_action_result(
    *,
    result_text: str,
    result_payload: dict[str, Any],
) -> dict[str, Any]:
    route = _display_value(result_payload.get("route"), default="")
    dispatch_payload = result_payload.get("dispatch") if isinstance(result_payload.get("dispatch"), dict) else {}
    wait_payload = result_payload.get("wait") if isinstance(result_payload.get("wait"), dict) else {}
    status = _display_value(wait_payload.get("status"), default="")
    if not status:
        status = "dispatch_failed" if dispatch_payload and not dispatch_payload.get("status") else "not_requested"
    ok = bool(wait_payload.get("ok")) or status == "already_latest"
    receipt = wait_payload.get("installer") or {}
    confirmed_version = (
        receipt["version"] if ok and receipt.get("phase") in {"committed", "already_latest"}
        and _agent_installer_release_valid(receipt) else ""
    )
    # 설치 완료 폴링도 이미 최신인 요청을 completed로 반환할 수 있다.
    if route == "device_agent_update" and confirmed_version and receipt.get("phase") == "already_latest":
        status = "already_latest"
    action = {
        "route": route,
        "text": result_text,
        "payload": result_payload,
        "dispatchStatus": bool(dispatch_payload.get("status")),
        "status": status,
        "ok": ok,
        "confirmedVersion": confirmed_version,
    }
    if status == "retry_deferred":
        # 보고서가 각 배포의 현지 시각으로 표시하도록 설치기에서 받은 UTC 값을 전달한다.
        action["retryAt"] = receipt.get("retryAt")
    return action


def _daily_device_round_agent_outcome(
    plan: Mapping[str, Any],
    action: Mapping[str, Any] | None,
) -> str:
    # 실행 중인 에이전트도 최신 확인이 필요하다. 설치기 생략 영수증은 설치 성공과 구분한다.
    if action:
        status = _display_value(action.get("status"), default="")
        if action.get("ok") and status == "already_latest":
            return "latest"
        if action.get("ok") and status == "completed":
            return "success"
        if status in _AGENT_UPDATE_FAILURE_STATUSES:
            return "failed"
        if status == "retry_deferred":
            return "pending"
        return "check"
    if plan.get("shouldUpdate"):
        return "pending"
    if plan.get("isLatest"):
        return "latest"
    return "check"


def _describe_daily_device_round_agent_retry(action: Mapping[str, Any]) -> str:
    retry_at = _format_agent_installer_retry_at(action.get("retryAt"))
    return f"재시도 가능 시각 `{retry_at}`" if retry_at else "설치기 재시도 제한 적용"


def _describe_daily_device_round_action(
    action: dict[str, Any] | None,
    *,
    route_kind: str,
    plan: dict[str, Any],
) -> str:
    if route_kind == "agent":
        outcome = _daily_device_round_agent_outcome(plan, action)
        if outcome == "latest":
            return "에이전트 최신"
        if outcome == "success":
            return "에이전트 업데이트 완료"
        if outcome == "failed":
            return "에이전트 업데이트 실패"
        if action and action.get("status") == "retry_deferred":
            return "에이전트 업데이트 보류"
        if outcome == "pending":
            return "에이전트 업데이트 후보"
        if action:
            return "에이전트 업데이트 확인 필요"
        return _display_value(plan.get("reason"), default="에이전트 확인 필요")

    if action:
        status = _display_value(action.get("status"), default="")
        if status in {"completed", "already_latest"} and action.get("ok"):
            return "박스 업데이트 완료"
        if status == "dispatch_failed":
            return "박스 업데이트 실패"
        if status in _BOX_UPDATE_DEFERRAL_DETAILS:
            return "박스 업데이트 보류"
        return "박스 업데이트 확인 필요"

    if plan.get("alreadyLatest"):
        return "박스 최신"
    if plan.get("shouldUpdate"):
        return "박스 업데이트 후보"
    return _display_value(plan.get("reason"), default="박스 확인 필요")


def _describe_daily_device_round_power_summary(
    device_result: dict[str, Any],
) -> tuple[str, str, str]:
    action = device_result.get("powerAction") if isinstance(device_result.get("powerAction"), dict) else None
    if not action:
        return "", "", ""

    status = _display_value(action.get("status"), default="")
    payload = action.get("payload") if isinstance(action.get("payload"), dict) else {}
    if status == "already_offline" and action.get("ok"):
        return "latest", "종료 불필요", "이미 오프라인"
    if status == "completed" and action.get("ok"):
        return "success", "종료 완료", "MDA ping 오프라인 확인"
    if status == "dispatch_failed":
        dispatch_payload = payload.get("dispatch") if isinstance(payload.get("dispatch"), dict) else {}
        return "failed", "종료 실패", _display_value(dispatch_payload.get("message"), default="종료 실패")
    return "check", "확인 필요", "전원 종료 재확인 필요"


def _describe_daily_device_round_power_action(
    action: dict[str, Any] | None,
) -> str:
    if not action:
        return "장비 종료 미실행"
    status = _display_value(action.get("status"), default="")
    if status == "already_offline" and action.get("ok"):
        return "장비 종료 생략"
    if status == "completed" and action.get("ok"):
        return "장비 종료 완료"
    if status == "dispatch_failed":
        return "장비 종료 실패"
    return "장비 종료 확인 필요"


def _format_daily_device_round_hospital_label(
    hospital_name: str | None,
    hospital_seq: int | None,
) -> str:
    name = _display_value(hospital_name, default="미선정")
    if hospital_seq is None:
        return name
    return f"#{hospital_seq} {name}"


def _build_daily_device_round_title_text(report_summary: dict[str, Any]) -> str:
    hospital_seq = _coerce_int(report_summary.get("hospitalSeq"))
    if hospital_seq is None:
        return _DAILY_DEVICE_ROUND_TITLE
    return (
        f"{_DAILY_DEVICE_ROUND_TITLE} | "
        f"{_format_daily_device_round_hospital_label(report_summary.get('hospitalName'), hospital_seq)}"
    )


def _build_daily_device_round_hospital_heading_text(
    hospital_name: str | None,
    hospital_seq: int | None,
) -> str:
    return f"*{_format_daily_device_round_hospital_label(hospital_name, hospital_seq)}*"


def _describe_daily_device_round_route_summary(
    device_result: dict[str, Any],
    *,
    route_kind: str,
) -> tuple[str, str, str]:
    if route_kind == "box" and device_result.get("agentOnly") is True:
        return "skipped", "", ""

    final_plan = device_result.get("finalPlan") if isinstance(device_result.get("finalPlan"), dict) else {}
    plan = final_plan.get(route_kind) if isinstance(final_plan.get(route_kind), dict) else {}
    action = device_result.get(f"{route_kind}Action") if isinstance(device_result.get(f"{route_kind}Action"), dict) else None
    current_version = _display_value(plan.get("currentVersion"), default="")
    latest_version = _display_value(plan.get("latestVersion"), default="")
    action_payload = action.get("payload") if isinstance((action or {}).get("payload"), dict) else {}

    previous_version = ""
    if route_kind == "agent":
        precheck_runtime = action_payload.get("precheck") if isinstance(action_payload.get("precheck"), dict) else {}
        precheck_process = precheck_runtime.get("process") if isinstance(precheck_runtime.get("process"), dict) else {}
        precheck_repo = precheck_runtime.get("repo") if isinstance(precheck_runtime.get("repo"), dict) else {}
        previous_version = _display_value(
            precheck_repo.get("packageVersion"),
            default=_display_value(precheck_process.get("version"), default=""),
        )
    else:
        precheck_runtime = action_payload.get("precheck") if isinstance(action_payload.get("precheck"), dict) else {}
        precheck_process = precheck_runtime.get("process") if isinstance(precheck_runtime.get("process"), dict) else {}
        device_payload = action_payload.get("device") if isinstance(action_payload.get("device"), dict) else {}
        previous_version = _display_value(
            precheck_process.get("version"),
            default=_display_value(device_payload.get("version"), default=""),
        )

    if route_kind == "agent":
        outcome = _daily_device_round_agent_outcome(plan, action)
        confirmed_version = (action or {}).get("confirmedVersion")
        version = f"버전 `{current_version or '미확인'}`"
        reason = _display_value(plan.get("reason"), default="에이전트 상태 확인 필요")
        if outcome == "latest":
            detail = f"설치기 확인 버전 `{confirmed_version}`" if confirmed_version else version
            return outcome, "업데이트 불필요", detail
        if outcome == "success":
            if confirmed_version:
                return outcome, "업데이트 완료", f"설치 확정 버전 `{confirmed_version}`"
            if previous_version and current_version and previous_version != current_version:
                return outcome, "업데이트 완료", f"`{previous_version}` -> `{current_version}`"
            return outcome, "업데이트 완료", version
        if outcome == "failed":
            detail = "업데이트 요청 실패" if action and action.get("status") == "dispatch_failed" else "설치기에서 업데이트 실패 확인"
            return outcome, "업데이트 실패", f"{version} | {detail}"
        if action and action.get("status") == "retry_deferred":
            return outcome, "업데이트 보류", _describe_daily_device_round_agent_retry(action)
        if outcome == "pending":
            return outcome, "업데이트 필요", reason
        if action:
            return outcome, "확인 필요", f"{version} | 설치 완료 여부 확인 필요"
        if device_result.get("agentOnly") is True and device_result.get("overallLabel") == "점검 불가":
            return outcome, "점검 불가", reason
        return outcome, "확인 필요", reason

    if action:
        status = _display_value(action.get("status"), default="")
        if status in {"completed", "already_latest"} and action.get("ok"):
            final_version = current_version or latest_version
            if previous_version and final_version and previous_version != final_version:
                return "success", "업데이트 완료", f"`{previous_version}` -> `{final_version}`"
            return "success", "업데이트 완료", f"버전 `{final_version or '미확인'}`"
        if status == "dispatch_failed":
            return "failed", "업데이트 실패", _display_value(plan.get("reason"), default="업데이트 실패")
        if status in _BOX_UPDATE_DEFERRAL_DETAILS:
            return "pending", "업데이트 보류", _BOX_UPDATE_DEFERRAL_DETAILS[status]
        return "check", "확인 필요", _display_value(plan.get("reason"), default="업데이트 확인 필요")
    if plan.get("alreadyLatest"):
        return "latest", "업데이트 불필요", f"버전 `{current_version or latest_version or '미확인'}`"
    if plan.get("shouldUpdate"):
        return "pending", "업데이트 필요", _display_value(plan.get("reason"), default="업데이트 후보")
    return "check", "확인 필요", _display_value(plan.get("reason"), default="상태 확인 필요")


def _format_daily_device_round_update_badge(status_kind: str, label: str) -> str:
    icon_map = {
        "success": "🟢",
        "latest": "⚪",
        "pending": "🟠",
        "failed": "🔴",
        "check": "🟡",
    }
    icon = icon_map.get(_display_value(status_kind, default=""), "🟡")
    return f"{icon} *{_display_value(label, default='확인 필요')}*"


def _format_daily_device_round_status_badge(label: str) -> str:
    normalized = _display_value(label, default="확인 필요")
    icon_map = {
        "정상": "🟢",
        "확인 필요": "🟠",
        "이상": "🔴",
        "점검 불가": "⚫",
    }
    return f"{icon_map.get(normalized, '🟡')} *{normalized}*"


def _format_daily_device_round_percent(value: Any) -> str:
    try:
        numeric = float(value)
    except (TypeError, ValueError):
        return "미확인"

    if numeric.is_integer():
        return f"{int(numeric)}%"
    return f"{numeric:.1f}%"


def _build_daily_device_round_summary_lines(
    report_summary: dict[str, Any],
) -> list[str]:
    device_results = report_summary.get("deviceResults") or []
    agent_results = [item for item in device_results if isinstance(item, dict) and item.get("agentOnly") is True]
    if agent_results:
        # 전용 순회에서는 장비 상태 대신 에이전트 결과를 같은 판정으로 집계한다.
        # 재시도 보류 장비도 상세 행과 같은 보류 항목으로 합계에 포함한다.
        counts = Counter(
            _describe_daily_device_round_route_summary(item, route_kind="agent")[1]
            for item in agent_results
        )
        return [
            f"• 에이전트 {label} `{counts[label]}대`"
            for label in ("업데이트 불필요", "업데이트 완료", "업데이트 실패", "업데이트 보류", "업데이트 필요", "확인 필요", "점검 불가")
            if counts[label]
        ]

    status_counts = report_summary.get("statusCounts") if isinstance(report_summary.get("statusCounts"), dict) else {}
    update_counts = report_summary.get("updateCounts") if isinstance(report_summary.get("updateCounts"), dict) else {}
    cleanup_counts = report_summary.get("cleanupCounts") if isinstance(report_summary.get("cleanupCounts"), dict) else {}
    power_counts = report_summary.get("powerCounts") if isinstance(report_summary.get("powerCounts"), dict) else {}

    lines: list[str] = []
    check_needed_count = int(status_counts.get("확인 필요") or 0)
    failed_count = int(status_counts.get("이상") or 0)
    unavailable_count = int(status_counts.get("점검 불가") or 0)
    if check_needed_count:
        lines.append(f"• 🟠 확인 필요 `{check_needed_count}`")
    if failed_count:
        lines.append(f"• 🔴 이상 `{failed_count}`")
    if unavailable_count:
        lines.append(f"• ⚫ 점검 불가 `{unavailable_count}`")
    if not lines:
        lines.append("• 🟢 확인/작업 장비 없음")

    agent_updated = int(update_counts.get("agentUpdated") or 0)
    agent_failed = int(update_counts.get("agentUpdateFailed") or 0)
    box_updated = int(update_counts.get("boxUpdated") or 0)
    box_failed = int(update_counts.get("boxUpdateFailed") or 0)
    agent_candidates = int(update_counts.get("agentCandidates") or 0)
    box_candidates = int(update_counts.get("boxCandidates") or 0)
    agent_pending = max(0, agent_candidates - agent_updated - agent_failed)
    box_pending = max(0, box_candidates - box_updated - box_failed)

    if agent_pending or agent_updated or agent_failed:
        parts = []
        if agent_pending:
            parts.append(f"대상 `{agent_pending}`")
        if agent_updated:
            parts.append(f"성공 `{agent_updated}`")
        if agent_failed:
            parts.append(f"실패 `{agent_failed}`")
        lines.append("• 에이전트 업데이트 " + " / ".join(parts))
    if box_pending or box_updated or box_failed:
        parts = []
        if box_pending:
            parts.append(f"대상 `{box_pending}`")
        if box_updated:
            parts.append(f"성공 `{box_updated}`")
        if box_failed:
            parts.append(f"실패 `{box_failed}`")
        lines.append("• 박스 업데이트 " + " / ".join(parts))

    cleanup_candidates = int(cleanup_counts.get("candidates") or 0)
    cleanup_executed = int(cleanup_counts.get("executed") or 0)
    cleanup_failed = int(cleanup_counts.get("failed") or 0)
    cleanup_pending = max(0, cleanup_candidates - cleanup_executed - cleanup_failed)
    if cleanup_pending or cleanup_executed or cleanup_failed:
        parts = []
        if cleanup_pending:
            parts.append(f"대상 `{cleanup_pending}`")
        if cleanup_executed:
            parts.append(f"실행 `{cleanup_executed}`")
        if cleanup_failed:
            parts.append(f"실패 `{cleanup_failed}`")
        lines.append("• 🧹 디스크 정리 " + " / ".join(parts))

    power_requested = int(power_counts.get("requested") or 0)
    power_completed = int(power_counts.get("poweredOff") or 0)
    power_already_offline = int(power_counts.get("alreadyOffline") or 0)
    power_failed = int(power_counts.get("powerOffFailed") or 0)
    power_pending = max(0, power_requested - power_completed - power_already_offline - power_failed)
    if power_pending or power_completed or power_already_offline or power_failed:
        parts = []
        if power_completed:
            parts.append(f"완료 `{power_completed}`")
        if power_already_offline:
            parts.append(f"생략 `{power_already_offline}`")
        if power_pending:
            parts.append(f"확인 필요 `{power_pending}`")
        if power_failed:
            parts.append(f"실패 `{power_failed}`")
        lines.append("• ⏻ 장비 종료 " + " / ".join(parts))

    return lines


def _build_daily_device_round_summary_rich_text_block(
    report_summary: dict[str, Any],
) -> dict[str, Any]:
    summary_items = []
    for line in _build_daily_device_round_summary_lines(report_summary):
        text = line[2:] if line.startswith("• ") else line
        summary_items.append(
            {
                "type": "rich_text_section",
                "elements": [
                    {
                        "type": "text",
                        "text": text,
                    }
                ],
            }
        )

    return {
        "type": "rich_text",
        "elements": [
            {
                "type": "rich_text_list",
                "style": "bullet",
                "elements": summary_items,
            },
        ],
    }


def _is_daily_device_round_ssh_unavailable(device_result: dict[str, Any]) -> bool:
    status_payload = device_result.get("statusPayload") if isinstance(device_result.get("statusPayload"), dict) else {}
    ssh_payload = status_payload.get("ssh") if isinstance(status_payload.get("ssh"), dict) else {}
    return bool(ssh_payload) and not bool(ssh_payload.get("ready"))


def _is_daily_device_round_cleanup_actionable(device_result: dict[str, Any]) -> bool:
    if device_result.get("agentOnly") is True:
        return False
    cleanup = device_result.get("trashcanCleanup") if isinstance(device_result.get("trashcanCleanup"), dict) else {}
    if cleanup.get("required") or cleanup.get("executed"):
        return True
    status = _display_value(cleanup.get("status"), default="")
    if status in {"failed", "unavailable", "candidate", "completed"}:
        return True
    label = _display_value(cleanup.get("label"), default="")
    return label in {"실패", "실행 불가", "대상", "성공"}


def _is_daily_device_round_route_actionable(
    device_result: dict[str, Any],
    *,
    route_kind: str,
) -> bool:
    status_kind, _, _ = _describe_daily_device_round_route_summary(
        device_result,
        route_kind=route_kind,
    )
    if status_kind in {"latest", "skipped"}:
        return False
    if status_kind in {"success", "pending", "failed", "check"}:
        return True
    return bool(
        device_result.get(f"{route_kind}Action")
        if isinstance(device_result.get(f"{route_kind}Action"), dict)
        else False
    )


def _is_daily_device_round_actionable_device(device_result: dict[str, Any]) -> bool:
    overall_label = _display_value(device_result.get("overallLabel"), default="확인 필요")
    if overall_label != "정상":
        return True
    if _is_daily_device_round_cleanup_actionable(device_result):
        return True
    if _is_daily_device_round_route_actionable(device_result, route_kind="agent"):
        return True
    if _is_daily_device_round_route_actionable(device_result, route_kind="box"):
        return True
    if isinstance(device_result.get("powerAction"), dict):
        return True
    return False


def _collect_daily_device_round_report_devices(
    device_results: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    # 에이전트 전용 보고서는 최신 장비도 버전과 점검 결과를 보여준다.
    return [
        item
        for item in device_results
        if isinstance(item, dict) and (
            item.get("agentOnly") is True or _is_daily_device_round_actionable_device(item)
        )
    ]


def _describe_daily_device_round_trashcan_cleanup(
    device_result: dict[str, Any],
) -> tuple[str, str]:
    cleanup = device_result.get("trashcanCleanup") if isinstance(device_result.get("trashcanCleanup"), dict) else {}
    return (
        _display_value(cleanup.get("label"), default="미확인"),
        _display_value(cleanup.get("detail"), default="정리 정보가 없어"),
    )


def _build_daily_device_round_storage_details(status_payload: dict[str, Any]) -> dict[str, str]:
    overview = status_payload.get("overview") if isinstance(status_payload.get("overview"), dict) else {}
    storage = overview.get("storage") if isinstance(overview.get("storage"), dict) else {}
    base_label = _display_value(storage.get("label"), default="확인 필요")
    return {
        "diskLabel": _display_value(storage.get("diskLabel"), default=base_label),
        "diskDetail": _display_value(storage.get("diskOverviewDetail"), default=""),
        "trashcanLabel": _display_value(storage.get("trashcanLabel"), default=base_label),
        "trashcanDetail": _display_value(
            storage.get("trashcanOverviewDetail"),
            default=_display_value(storage.get("overviewDetail"), default=""),
        ),
    }


def _build_daily_device_round_component_issue_text(
    device_result: dict[str, Any],
    *,
    component_key: str,
) -> str:
    status_payload = device_result.get("statusPayload") if isinstance(device_result.get("statusPayload"), dict) else {}
    overview = status_payload.get("overview") if isinstance(status_payload.get("overview"), dict) else {}
    component_payload = overview.get(component_key) if isinstance(overview.get(component_key), dict) else {}
    summary = _display_value(component_payload.get("summary"), default="")
    if component_key == "storage" and summary:
        detail_parts: list[str] = []
        directory_share_percent = component_payload.get("directorySharePercent")
        if directory_share_percent is not None:
            detail_parts.append(f"현재 `{_format_daily_device_round_percent(directory_share_percent)}`")
        directory_size_bytes = int(component_payload.get("directorySizeBytes") or 0)
        if directory_size_bytes > 0:
            detail_parts.append(f"폴더 `{_format_size(directory_size_bytes)}`")
        cleanup_age_days = max(
            1,
            int(component_payload.get("cleanupAgeDays") or cs.DAILY_DEVICE_ROUND_TRASHCAN_DELETE_AGE_DAYS),
        )
        expired_file_count = int(component_payload.get("expiredFileCount") or 0)
        if expired_file_count > 0:
            detail_parts.append(f"`{cleanup_age_days}일` 초과 `{expired_file_count:,}개`")
        if detail_parts:
            return f"{summary} | {' / '.join(detail_parts)}"
    if summary:
        return summary
    overview_detail = _display_value(component_payload.get("overviewDetail"), default="")
    if overview_detail:
        return overview_detail
    component_labels = device_result.get("componentLabels") if isinstance(device_result.get("componentLabels"), dict) else {}
    label = _display_value(component_labels.get(component_key), default="")
    if label and label != "정상":
        return f"{_DAILY_DEVICE_ROUND_COMPONENT_NAMES.get(component_key, component_key)} {label}"
    return ""


def _build_daily_device_round_issue_summary(device_result: dict[str, Any]) -> str:
    component_labels = device_result.get("componentLabels") if isinstance(device_result.get("componentLabels"), dict) else {}
    issues: list[str] = []
    for key in ("audio", "pm2", "storage", "captureboard", "led"):
        label = _display_value(component_labels.get(key), default="")
        if not label or label in {"정상", "미점검"}:
            continue
        issue_text = _build_daily_device_round_component_issue_text(
            device_result,
            component_key=key,
        )
        if issue_text:
            issues.append(issue_text)

    if issues:
        return " / ".join(issues)

    overall_label = _display_value(device_result.get("overallLabel"), default="확인 필요")
    if overall_label != "정상":
        return _display_value(device_result.get("priorityReason"), default="")
    return ""


def _build_daily_device_round_detail_label(device_result: dict[str, Any]) -> str:
    status_payload = device_result.get("statusPayload") if isinstance(device_result.get("statusPayload"), dict) else {}
    if _display_value(status_payload.get("route"), default="") == "daily_device_round_maintenance_probe":
        return "확인"
    return "이슈"


def _build_daily_device_round_device_line(device_result: dict[str, Any]) -> str:
    overall_label = _display_value(device_result.get("overallLabel"), default="확인 필요")
    agent_status_kind, agent_status_label, agent_detail = _describe_daily_device_round_route_summary(
        device_result,
        route_kind="agent",
    )
    room_name = _display_value(device_result.get("roomName"), default="")
    device_name = _display_value(device_result.get("deviceName"), default="미확인")
    header_parts: list[str] = []
    if room_name and room_name != "미확인":
        header_parts.append(f"*{room_name}*")
    header_parts.append(f"*{device_name}*")
    header = f"• {'  |  '.join(header_parts)}"

    # 전체 장비 상태 대신 이번 순회로 확인한 에이전트 결과만 표시한다.
    if device_result.get("agentOnly") is True:
        agent_badge = _format_daily_device_round_update_badge(agent_status_kind, agent_status_label)
        return f"{header}\n  *에이전트 업데이트*  {agent_badge} | {agent_detail}"

    header += f"  |  {_format_daily_device_round_status_badge(overall_label)}"
    if _is_daily_device_round_ssh_unavailable(device_result):
        return "\n".join(
            [
                header,
                "  *안내*  ⚫ *장비 종료 또는 네트워크 연결 불가로 점검 불가*",
            ]
        )

    issue_summary = _build_daily_device_round_issue_summary(device_result)
    detail_label = _build_daily_device_round_detail_label(device_result)
    lines = [header]
    if issue_summary:
        lines.append(f"  *{detail_label}*  {issue_summary}")
    elif overall_label != "정상":
        lines.append(
            f"  *{detail_label}*  {_display_value(device_result.get('priorityReason'), default='상세 확인 필요')}"
        )
    if _is_daily_device_round_cleanup_actionable(device_result):
        cleanup_status, cleanup_detail = _describe_daily_device_round_trashcan_cleanup(device_result)
        lines.append(f"  *디스크 정리*  *{cleanup_status}* | {cleanup_detail}")
    if _is_daily_device_round_route_actionable(device_result, route_kind="agent"):
        lines.append(
            f"  *에이전트 업데이트*  {_format_daily_device_round_update_badge(agent_status_kind, agent_status_label)} | {agent_detail}"
        )
    if _is_daily_device_round_route_actionable(device_result, route_kind="box"):
        box_status_kind, box_status_label, box_detail = _describe_daily_device_round_route_summary(
            device_result, route_kind="box",
        )
        lines.append(
            f"  *박스 업데이트*  {_format_daily_device_round_update_badge(box_status_kind, box_status_label)} | {box_detail}"
        )
    power_status_kind, power_status_label, power_detail = _describe_daily_device_round_power_summary(device_result)
    if power_status_kind:
        lines.append(
            f"  *장비 종료*  {_format_daily_device_round_update_badge(power_status_kind, power_status_label)} | {power_detail}"
        )
    return "\n".join(lines)


def _run_daily_device_round_for_device(
    device_name: str,
    *,
    auto_update_agent: bool = False,
    auto_update_box: bool = False,
    safe_automatic_box: bool = False,
    auto_cleanup_trashcan: bool = False,
    auto_power_off: bool = False,
) -> dict[str, Any]:
    device_info = _get_mda_device_detail(device_name) or {}
    # 미국 전용 버전 선택 조건을 계획과 업데이트 요청에 동일하게 적용한다.
    box_options = {"safe_automatic": True} if safe_automatic_box else {}
    agent_only = auto_update_agent and not (auto_update_box or auto_cleanup_trashcan or auto_power_off)
    if agent_only or not device_info.get("isConnected"):
        update_status_text, update_status_payload = _query_device_update_status(
            device_name, agent_only=agent_only, device_info=device_info,
        )
        status_text, status_payload = _build_daily_device_round_maintenance_status(
            device_name, agent_runtime=update_status_payload.get("agentRuntime") or {},
        )
    else:
        status_text, status_payload = _build_daily_device_round_maintenance_status(device_name)
    # 전용 순회에서 조회하지 않은 용량을 정리 실패로 해석하지 않는다.
    trashcan_cleanup = {}
    if not agent_only:
        trashcan_cleanup = _run_device_trashcan_cleanup(
            status_payload,
            execute=auto_cleanup_trashcan,
            cleanup_threshold_percent=cs.DAILY_DEVICE_ROUND_TRASHCAN_USAGE_THRESHOLD_PERCENT,
            cleanup_age_days=cs.DAILY_DEVICE_ROUND_TRASHCAN_DELETE_AGE_DAYS,
        )
    if trashcan_cleanup.get("executed"):
        status_text, status_payload = _build_daily_device_round_maintenance_status(device_name)

    if not agent_only and device_info.get("isConnected"):
        update_status_text, update_status_payload = _query_device_update_status(
            device_name, device_info=device_info,
            unavailable_ssh=None if (status_payload.get("ssh") or {}).get("ready") else status_payload.get("ssh") or {"ready": False},
            **box_options,
        )
    initial_update_status_text = update_status_text
    initial_plan = _build_daily_device_round_update_plan(update_status_payload)

    agent_action = None
    if auto_update_agent and initial_plan["agent"]["shouldUpdate"]:
        agent_text, agent_payload = _request_device_agent_update(
            f"{device_name} 에이전트 업데이트",
            device_name=device_name,
            prechecked_runtime=update_status_payload.get("agentRuntime"),
        )
        dispatch = agent_payload.get("dispatch") or {}
        if dispatch and (dispatch.get("ssh") or {}).get("ready") is not False:
            agent_action = _build_daily_device_round_action_result(result_text=agent_text, result_payload=agent_payload)
        if agent_only:
            update_status_payload = _reuse_daily_agent_update_status(update_status_payload, agent_payload)
            update_status_text = agent_text
            status_text, status_payload = _build_daily_device_round_maintenance_status(
                device_name, agent_runtime={**update_status_payload["agentRuntime"], "device": update_status_payload["device"]},
            )
        else:
            update_status_text, update_status_payload = _query_device_update_status(device_name, **box_options)

    box_plan = _build_daily_device_round_update_plan(update_status_payload)
    box_action = None
    if auto_update_box and box_plan["box"]["shouldUpdate"]:
        box_text, box_payload = _request_device_box_update(
            f"{device_name} 장비 업데이트",
            device_name=device_name,
            require_fresh_idle=True,
            **box_options,
        )
        box_action = _build_daily_device_round_action_result(
            result_text=box_text,
            result_payload=box_payload,
        )
        if box_action["status"] not in _BOX_UPDATE_DEFERRAL_DETAILS:
            update_status_text, update_status_payload = _query_device_update_status(device_name, **box_options)

    power_action = None
    if auto_power_off:
        # 점검/업데이트 결과를 다 모은 뒤 마지막에만 종료를 걸어야 리포트 근거가 흔들리지 않아.
        power_text, power_payload = _request_device_power_off(
            f"{device_name} 장비 종료",
            device_name=device_name,
        )
        power_action = _build_daily_device_round_action_result(
            result_text=power_text,
            result_payload=power_payload,
        )

    final_plan = _build_daily_device_round_update_plan(update_status_payload)
    overview = status_payload.get("overview") if isinstance(status_payload.get("overview"), dict) else {}
    device_payload = update_status_payload.get("device") if isinstance(update_status_payload.get("device"), dict) else {}
    component_labels = {
        "audio": _display_value(((overview.get("audio") or {}) if isinstance(overview.get("audio"), dict) else {}).get("label"), default="확인 필요"),
        "pm2": _display_value(((overview.get("pm2") or {}) if isinstance(overview.get("pm2"), dict) else {}).get("label"), default="확인 필요"),
        "storage": _display_value(((overview.get("storage") or {}) if isinstance(overview.get("storage"), dict) else {}).get("label"), default="확인 필요"),
        "captureboard": _display_value(((overview.get("captureboard") or {}) if isinstance(overview.get("captureboard"), dict) else {}).get("label"), default="확인 필요"),
        "led": _display_value(((overview.get("led") or {}) if isinstance(overview.get("led"), dict) else {}).get("label"), default="확인 필요"),
    }
    storage_details = _build_daily_device_round_storage_details(status_payload)
    priority = _build_daily_device_round_priority(status_payload)

    return {
        "agentOnly": agent_only,
        "deviceName": _display_value(device_payload.get("deviceName"), default=device_name),
        "hospitalName": _display_value(device_payload.get("hospitalName"), default="미확인"),
        "roomName": _display_value(device_payload.get("roomName"), default="미확인"),
        "overallLabel": _daily_device_round_status_label(status_payload),
        "priorityEligible": bool(priority.get("eligible")),
        "priorityScore": int(priority.get("score") or 0),
        "priorityLabel": _display_value(priority.get("label"), default="판단 보류"),
        "priorityReason": _display_value(priority.get("reason"), default="네트워크 연결 불가로 업데이트/용량 정리 판단 보류"),
        "componentLabels": component_labels,
        "storageDetails": storage_details,
        "statusText": status_text,
        "statusPayload": status_payload,
        "trashcanCleanup": trashcan_cleanup,
        "initialUpdateStatusText": initial_update_status_text,
        "initialPlan": initial_plan,
        "finalUpdateStatusText": update_status_text,
        "finalUpdateStatusPayload": update_status_payload,
        "finalPlan": final_plan,
        "agentAction": agent_action,
        "boxAction": box_action,
        "powerAction": power_action,
        "agentActionText": _describe_daily_device_round_action(
            agent_action,
            route_kind="agent",
            plan=final_plan["agent"],
        ),
        "boxActionText": _describe_daily_device_round_action(
            box_action,
            route_kind="box",
            plan=final_plan["box"],
        ),
        "powerActionText": _describe_daily_device_round_power_action(power_action),
    }


def _build_daily_device_round_error_result(
    device_context: dict[str, Any],
    exc: Exception,
    *,
    agent_only: bool = False,
) -> dict[str, Any]:
    # 장비별 처리 예외도 야간 유지보수 실패로 분류해서 이상 감지 문구와 섞이지 않게 해.
    priority = _build_daily_device_round_priority({"route": "daily_device_round_maintenance_probe"})
    return {
        "agentOnly": agent_only,
        "deviceName": _display_value(device_context.get("deviceName"), default="미확인"),
        "hospitalName": _display_value(device_context.get("hospitalName"), default="미확인"),
        "roomName": _display_value(device_context.get("roomName"), default="미확인"),
        "overallLabel": "점검 불가",
        "priorityEligible": bool(priority.get("eligible")),
        "priorityScore": int(priority.get("score") or 0),
        "priorityLabel": _display_value(priority.get("label"), default="판단 보류"),
        "priorityReason": _display_value(priority.get("reason"), default="네트워크 연결 불가로 업데이트/용량 정리 판단 보류"),
        "componentLabels": {
            "audio": "점검 불가",
            "pm2": "점검 불가",
            "storage": "점검 불가",
            "captureboard": "점검 불가",
            "led": "점검 불가",
        },
        "storageDetails": {
            "diskLabel": "점검 불가",
            "diskDetail": "",
            "trashcanLabel": "점검 불가",
            "trashcanDetail": "",
        },
        "trashcanCleanup": {
            "status": "unavailable",
            "label": "실행 불가",
            "detail": "점검 실패로 정리 판단을 못 했어",
        },
        "statusText": f"점검 실패: {type(exc).__name__}",
        "statusPayload": {},
        "initialUpdateStatusText": "",
        "initialPlan": {
            "agent": {"shouldUpdate": False, "isLatest": False, "reason": "점검 실패"},
            "box": {"shouldUpdate": False, "alreadyLatest": False, "reason": "점검 실패"},
        },
        "finalUpdateStatusText": "",
        "finalUpdateStatusPayload": {},
        "finalPlan": {
            "agent": {"shouldUpdate": False, "isLatest": False, "reason": "점검 실패"},
            "box": {"shouldUpdate": False, "alreadyLatest": False, "reason": "점검 실패"},
        },
        "agentAction": None,
        "boxAction": None,
        "powerAction": None,
        "agentActionText": "에이전트 점검 실패",
        "boxActionText": "박스 점검 실패",
        "powerActionText": "장비 종료 점검 실패",
        "error": f"{type(exc).__name__}: {exc}",
    }


def _build_daily_device_round_summary(
    *,
    now: datetime | None = None,
    state: dict[str, Any] | None = None,
    auto_update_agent: bool = False,
    auto_update_box_free: bool = False,
    auto_update_box_paid: bool = False,
    auto_update_box_all: bool = False,
    auto_cleanup_trashcan: bool = False,
    auto_power_off: bool = False,
    progress_callback: _DailyDeviceRoundProgressCallback | None = None,
) -> dict[str, Any]:
    local_now = _coerce_daily_device_round_now(now)
    # 미국의 통합 앱 업데이트는 이전 무료병원 기본 범위에 묶이지 않는다.
    hospital_scope = "all" if auto_update_box_all else _daily_device_round_hospital_scope()
    hospital_scope_label = _daily_device_round_hospital_scope_label(hospital_scope)
    hospital_order = _daily_device_round_hospital_order()
    candidates = _load_daily_device_round_hospital_candidates(
        hospital_scope=hospital_scope,
        hospital_order=hospital_order,
        now=local_now,
    )
    state_payload = state if isinstance(state, dict) else {}
    processed_hospital_seqs = _coerce_daily_device_round_hospital_seqs(state_payload.get("processedHospitalSeqs"))
    candidate_hospital_seqs = {
        hospital_seq
        for hospital_seq in (
            _coerce_int(item.get("hospitalSeq"))
            for item in candidates
        )
        if hospital_seq is not None
    }
    processed_candidate_count = sum(
        1
        for hospital_seq in processed_hospital_seqs
        if hospital_seq in candidate_hospital_seqs
    )
    hospital = _select_daily_device_round_hospital(candidates, state=state)
    if hospital is None:
        return {
            "runDate": local_now.date().isoformat(),
            "startedAt": local_now.isoformat(),
            "finishedAt": local_now.isoformat(),
            "hospitalSeq": None,
            "hospitalName": "미선정",
            "deviceCount": 0,
            "autoUpdateAgent": bool(auto_update_agent),
            "autoUpdateBox": bool(auto_update_box_all or auto_update_box_free or auto_update_box_paid),
            "autoUpdateBoxFree": bool(auto_update_box_free),
            "autoUpdateBoxPaid": bool(auto_update_box_paid),
            "autoUpdateBoxAll": bool(auto_update_box_all),
            "hospitalScope": hospital_scope,
            "hospitalCandidateScope": hospital_scope_label,
            "hospitalOrder": hospital_order,
            "autoCleanupTrashCan": bool(auto_cleanup_trashcan),
            "autoPowerOff": bool(auto_power_off),
            "statusCounts": {
                "정상": 0,
                "확인 필요": 0,
                "이상": 0,
                "점검 불가": 0,
            },
            "updateCounts": {
                "agentCandidates": 0,
                "agentUpdated": 0,
                "agentUpdateFailed": 0,
                "boxCandidates": 0,
                "boxUpdated": 0,
                "boxUpdateFailed": 0,
            },
            "cleanupCounts": {
                "candidates": 0,
                "executed": 0,
                "failed": 0,
            },
            "powerCounts": {
                "requested": 0,
                "poweredOff": 0,
                "alreadyOffline": 0,
                "powerOffFailed": 0,
            },
            "deviceResults": [],
            "nextHospitalSeq": None,
            "candidateHospitalCount": len(candidate_hospital_seqs),
            "processedCandidateCount": processed_candidate_count,
            "summaryLine": (
                "이번 순회에서 처리할 병원을 모두 끝냈어"
                if candidate_hospital_seqs and processed_candidate_count >= len(candidate_hospital_seqs)
                else _daily_device_round_empty_scope_summary_line(hospital_scope)
            ),
        }

    # 통합 옵션은 핑크바코드와 무관하게 적용한다. 한국 앱 업데이트와
    # 휴지통 정리, 전원 차단은 기존 병원 분류를 계속 사용한다.
    hospital_is_free_barcode = hospital.get("isPinkBarcode") is not None
    auto_update_box = bool(
        auto_update_box_all
        or (auto_update_box_free if hospital_is_free_barcode else auto_update_box_paid)
    )
    hospital_auto_cleanup_trashcan = bool(
        auto_cleanup_trashcan and hospital_is_free_barcode
    )
    hospital_auto_power_off = bool(auto_power_off and hospital_is_free_barcode)
    agent_only = auto_update_agent and not (auto_update_box or hospital_auto_cleanup_trashcan or hospital_auto_power_off)

    devices = _load_daily_device_round_devices(int(hospital["hospitalSeq"]))
    if progress_callback is not None:
        # 장비별 원격 점검/업데이트 대기 전에 현재 병원을 먼저 알려서
        # 리포터가 제목을 선발송하고 진행 상태를 저장할 수 있게 해.
        progress_callback(
            "hospital_started",
            {
                "hospitalSeq": int(hospital["hospitalSeq"]),
                "hospitalName": _display_value(hospital.get("hospitalName"), default="미확인"),
                "deviceCount": len(devices),
                "startedAt": local_now.isoformat(),
            },
        )
    device_results: list[dict[str, Any]] = []
    for index, device in enumerate(devices, start=1):
        if progress_callback is not None:
            progress_callback(
                "device_started",
                {
                    "hospitalSeq": int(hospital["hospitalSeq"]),
                    "hospitalName": _display_value(hospital.get("hospitalName"), default="미확인"),
                    "deviceCount": len(devices),
                    "deviceIndex": index,
                    "deviceName": _display_value(device.get("deviceName"), default=""),
                    "updatedAt": _coerce_daily_device_round_now(now).isoformat(),
                },
            )
        try:
            device_results.append(
                _run_daily_device_round_for_device(
                    _display_value(device.get("deviceName"), default=""),
                    auto_update_agent=auto_update_agent,
                    auto_update_box=auto_update_box,
                    **({"safe_automatic_box": True} if auto_update_box_all else {}),
                    auto_cleanup_trashcan=hospital_auto_cleanup_trashcan,
                    auto_power_off=hospital_auto_power_off,
                )
            )
        except Exception as exc:
            device_results.append(_build_daily_device_round_error_result(device, exc, agent_only=agent_only))

    finished_at = _coerce_daily_device_round_now(now)
    status_counts = {
        "정상": 0,
        "확인 필요": 0,
        "이상": 0,
        "점검 불가": 0,
    }
    update_counts = {
        "agentCandidates": 0,
        "agentUpdated": 0,
        "agentUpdateFailed": 0,
        "boxCandidates": 0,
        "boxUpdated": 0,
        "boxUpdateFailed": 0,
    }
    cleanup_counts = {
        "candidates": 0,
        "executed": 0,
        "failed": 0,
    }
    power_counts = {
        "requested": 0,
        "poweredOff": 0,
        "alreadyOffline": 0,
        "powerOffFailed": 0,
    }
    for item in device_results:
        label = _display_value(item.get("overallLabel"), default="점검 불가")
        status_counts[label if label in status_counts else "점검 불가"] += 1

        initial_plan = item.get("initialPlan") if isinstance(item.get("initialPlan"), dict) else {}
        final_plan = item.get("finalPlan") if isinstance(item.get("finalPlan"), dict) else {}
        initial_agent_plan = initial_plan.get("agent") if isinstance(initial_plan.get("agent"), dict) else {}
        agent_action = item.get("agentAction") if isinstance(item.get("agentAction"), dict) else {}
        agent_outcome = _daily_device_round_agent_outcome(initial_agent_plan, agent_action)
        # 재시도 보류는 기존 업데이트 대상에 남는다. 성공과 실패 건수는 이번 회차의 시도 결과로 집계한다.
        if initial_agent_plan.get("shouldUpdate") and agent_outcome != "latest":
            update_counts["agentCandidates"] += 1
        if bool(((initial_plan.get("box") or {}) if isinstance(initial_plan.get("box"), dict) else {}).get("shouldUpdate")) or bool(
            ((final_plan.get("box") or {}) if isinstance(final_plan.get("box"), dict) else {}).get("shouldUpdate")
        ):
            update_counts["boxCandidates"] += 1

        box_action = item.get("boxAction") if isinstance(item.get("boxAction"), dict) else {}
        if agent_outcome == "success":
            update_counts["agentUpdated"] += 1
        elif agent_outcome == "failed":
            update_counts["agentUpdateFailed"] += 1
        if box_action:
            if box_action.get("ok"):
                update_counts["boxUpdated"] += 1
            elif box_action.get("status") not in _BOX_UPDATE_DEFERRAL_DETAILS:
                update_counts["boxUpdateFailed"] += 1

        cleanup = item.get("trashcanCleanup") if isinstance(item.get("trashcanCleanup"), dict) else {}
        if cleanup.get("required"):
            cleanup_counts["candidates"] += 1
        if cleanup.get("executed"):
            cleanup_counts["executed"] += 1
        elif _display_value(cleanup.get("status"), default="") == "failed":
            cleanup_counts["failed"] += 1

        power_action = item.get("powerAction") if isinstance(item.get("powerAction"), dict) else {}
        power_status = _display_value(power_action.get("status"), default="")
        if power_action:
            power_counts["requested"] += 1
            if power_status == "already_offline" and power_action.get("ok"):
                power_counts["alreadyOffline"] += 1
            elif power_action.get("ok"):
                power_counts["poweredOff"] += 1
            else:
                power_counts["powerOffFailed"] += 1

    next_hospital_seq = _resolve_next_daily_device_round_hospital_seq(
        candidates,
        _coerce_int(hospital.get("hospitalSeq")),
    )
    return {
        "runDate": local_now.date().isoformat(),
        "startedAt": local_now.isoformat(),
        "finishedAt": finished_at.isoformat(),
        "hospitalSeq": int(hospital["hospitalSeq"]),
        "hospitalName": _display_value(hospital.get("hospitalName"), default="미확인"),
        "deviceCount": len(device_results),
        "scheduledDeviceCount": int(hospital.get("deviceCount") or len(device_results)),
        "autoUpdateAgent": bool(auto_update_agent),
        # autoUpdateBox는 이번 병원에 적용된 값이고, Free/Paid/All은 원래 설정이다.
        "autoUpdateBox": bool(auto_update_box),
        "autoUpdateBoxFree": bool(auto_update_box_free),
        "autoUpdateBoxPaid": bool(auto_update_box_paid),
        "autoUpdateBoxAll": bool(auto_update_box_all),
        "hospitalFreeBarcode": bool(hospital_is_free_barcode),
        "hospitalScope": hospital_scope,
        "hospitalCandidateScope": hospital_scope_label,
        "hospitalOrder": hospital_order,
        "autoCleanupTrashCan": bool(hospital_auto_cleanup_trashcan),
        "autoPowerOff": bool(hospital_auto_power_off),
        "statusCounts": status_counts,
        "updateCounts": update_counts,
        "cleanupCounts": cleanup_counts,
        "powerCounts": power_counts,
        "deviceResults": device_results,
        "nextHospitalSeq": next_hospital_seq,
        "candidateHospitalCount": len(candidate_hospital_seqs),
        # 여러 날짜에 걸친 순회에서는 과거 처리 병원이 현재 대상에서 빠질
        # 수 있으므로 현재 후보와 겹치는 병원만 완료 판정에 센다.
        "processedCandidateCount": processed_candidate_count + 1,
        "summaryLine": (
            f"정상 {status_counts['정상']} / 확인 필요 {status_counts['확인 필요']} / "
            f"이상 {status_counts['이상']} / 점검 불가 {status_counts['점검 불가']}"
        ),
    }


def _format_daily_device_round_report(
    report_summary: dict[str, Any],
    *,
    now: datetime | None = None,
    include_title: bool = True,
) -> str:
    local_now = _coerce_daily_device_round_now(now)
    hospital_seq = _coerce_int(report_summary.get("hospitalSeq"))
    device_results = report_summary.get("deviceResults") if isinstance(report_summary.get("deviceResults"), list) else []
    report_devices = _collect_daily_device_round_report_devices(device_results)

    lines: list[str] = []
    if include_title:
        lines.append(f"*{_build_daily_device_round_title_text(report_summary)}*")

    lines.extend(
        [
            _build_daily_device_round_hospital_heading_text(
                report_summary.get("hospitalName"),
                hospital_seq,
            ),
            f"• 실행: `{local_now:%Y-%m-%d %H:%M:%S} {get_timezone_label()}`",
            (
                f"• 장비: `{int(report_summary.get('deviceCount') or 0)}대` "
                f"(후보 `{int(report_summary.get('scheduledDeviceCount') or 0)}대`)"
            ),
        ]
    )

    if hospital_seq is None:
        lines.append(f"• 결과: {_display_value(report_summary.get('summaryLine'), default='점검 대상 병원이 없어')}")
        return "\n".join(lines)

    lines.extend(_build_daily_device_round_summary_lines(report_summary))

    if not report_devices:
        lines.append("• 결과: 확인하거나 작업한 장비가 없어")
        return "\n".join(lines)

    lines.append("")
    heading = "에이전트 점검 결과" if any(item.get("agentOnly") is True for item in report_devices) else "확인/작업 장비"
    lines.append(f"*{heading}*")
    for index, item in enumerate(report_devices):
        if index > 0:
            lines.append("")
        lines.append(_build_daily_device_round_device_line(item))

    return "\n".join(lines)


def _build_daily_device_round_blocks(
    report_summary: dict[str, Any],
    *,
    now: datetime | None = None,
    include_header: bool = True,
) -> list[dict[str, Any]]:
    local_now = _coerce_daily_device_round_now(now)
    hospital_seq = _coerce_int(report_summary.get("hospitalSeq"))
    hospital_name = _display_value(report_summary.get("hospitalName"), default="미선정")
    device_results = report_summary.get("deviceResults") if isinstance(report_summary.get("deviceResults"), list) else []
    report_devices = _collect_daily_device_round_report_devices(device_results)

    blocks: list[dict[str, Any]] = []
    if include_header:
        blocks.append(
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": _build_daily_device_round_title_text(report_summary),
                },
            }
        )

    hospital_label = _format_daily_device_round_hospital_label(hospital_name, hospital_seq)
    if hospital_seq is not None:
        blocks.append(
            {
                "type": "header",
                "text": {
                    "type": "plain_text",
                    "text": hospital_label,
                },
            }
        )
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": f"발송 `{local_now:%Y-%m-%d %H:%M:%S} {get_timezone_label()}` | 장비 `{int(report_summary.get('deviceCount') or 0)}대`",
                    }
                ],
            }
        )
    else:
        blocks.append(
            {
                "type": "context",
                "elements": [
                    {
                        "type": "mrkdwn",
                        "text": (
                            f"병원 *{hospital_label}* | 발송 `{local_now:%Y-%m-%d %H:%M:%S} {get_timezone_label()}` | "
                            f"장비 `{int(report_summary.get('deviceCount') or 0)}대`"
                        ),
                    }
                ],
            }
        )

    if hospital_seq is None:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*결과*\n{_display_value(report_summary.get('summaryLine'), default='점검 대상 병원이 없어')}",
                },
            }
        )
        return blocks

    blocks.append(_build_daily_device_round_summary_rich_text_block(report_summary))

    if not report_devices:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": "*결과*\n확인하거나 작업한 장비가 없어",
                },
            }
        )
        return blocks

    blocks.append({"type": "divider"})
    for item in report_devices:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": _build_daily_device_round_device_line(item),
                },
            }
        )
    return blocks
