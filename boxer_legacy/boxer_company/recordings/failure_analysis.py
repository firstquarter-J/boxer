from __future__ import annotations

import re
from collections import Counter
from pathlib import Path
from typing import Any

from boxer.core.utils import _truncate_text
from boxer_company.common.formatting import _display_value
from boxer_company.config import settings as cs
from boxer_company.config.deployment import get_deployment_profile

_NETWORK_ERROR_HINTS = (
    "couldn't renew jwt",
    "send status: failed",
    "sendcurrentframesnapbase64",
    "sendscreenshotbase64",
    "senddailylog",
    "getaddrinfo eai_again",
    # 로그의 국가별 서비스 host도 같은 네트워크 오류 범주로 판정한다.
    *get_deployment_profile().network_service_hosts,
    "couldn't be sent",
    "throttling:",
)

_SNAPSHOT_PATHS = {
    "v2.11.300": lambda: cs.MOMMYBOX_REF_V211300_PATH,
    "legacy": lambda: cs.MOMMYBOX_REF_LEGACY_PATH,
}

_LEGACY_DEVICE_HINTS = (
    "구버전 장비",
    "legacy",
)

SESSION_CHOICE_LIMIT = 4
_SESSION_LAST_HINTS = ("마지막 세션", "최근 세션", "최신 세션")
_SESSION_FIRST_HINTS = ("첫 세션", "첫번째 세션", "첫 번째 세션")
_SESSION_INDEX_PATTERNS = (
    re.compile(r"세션\s*([1-9]\d*)"),
    re.compile(r"([1-9]\d*)\s*번째\s*세션"),
    re.compile(r"([1-9]\d*)\s*번\s*세션"),
)

_TAG_CODE_TARGETS: dict[str, list[dict[str, Any]]] = {
    "ffmpeg_error": [
        {
            "ref": "v2.11.300",
            "path": "lib/Recorder/index.js",
            "reason": "Recorder의 녹화 시작/종료와 ffmpeg 실행 흐름",
            "patterns": ["Started recording", "Spawned RECORDING ffmpeg", "finishRecording"],
        },
        {
            "ref": "v2.11.300",
            "path": "lib/Recorder/MediaProcessor.js",
            "reason": "녹화 모니터링과 RecordingMonitor 연동 흐름",
            "patterns": ["RecordingMonitor", "startRecordingMonitoring", "stopRecordingMonitoring"],
        },
        {
            "ref": "legacy",
            "path": "lib/Recorder/index.js",
            "reason": "legacy Recorder의 ffmpeg 실행/종료 흐름",
            "patterns": ["Started recording", "Spawned RECORDING ffmpeg", "finishRecording"],
        },
    ],
    "ffmpeg_timestamp_error": [
        {
            "ref": "v2.11.300",
            "path": "lib/Recorder/RecordingMonitor.js",
            "reason": "파일 증가율 저하와 녹화 이상 감지 로직",
            "patterns": ["stalled", "Low growth rate", "critical"],
        },
        {
            "ref": "legacy",
            "path": "lib/Recorder/index.js",
            "reason": "legacy 녹화 흐름에서 ffmpeg 실행과 파일 생성 연결부",
            "patterns": ["Spawned RECORDING ffmpeg", "Started recording"],
        },
    ],
    "restart_detected": [
        {
            "ref": "v2.11.300",
            "path": "app.js",
            "reason": "녹화 종료/마감 처리 흐름",
            "patterns": ["finishRecording", "recording_stopped", "stopRecording"],
        },
        {
            "ref": "legacy",
            "path": "app.js",
            "reason": "legacy finishRecording 처리 흐름",
            "patterns": ["finishRecording", "recording_stopped", "stopRecording"],
        },
    ],
    "db_row_missing": [
        {
            "ref": "v2.11.300",
            "path": "lib/SqliteStorage/index.js",
            "reason": "녹화 row 생성/마감 저장 흐름",
            "patterns": ["addRecording", "finishRecording"],
        },
        {
            "ref": "legacy",
            "path": "lib/LokiStorage/index.js",
            "reason": "legacy 녹화 row 생성/마감 저장 흐름",
            "patterns": ["addRecording", "finishRecording"],
        },
    ],
    "upload_network_error": [
        {
            "ref": "v2.11.300",
            "path": "lib/Uploader/index.js",
            "reason": "업로드 실패/재시도 처리 흐름",
            "patterns": ["throttling", "upload", "send"],
        },
        {
            "ref": "v2.11.300",
            "path": "lib/EndpointClient/index.js",
            "reason": "상태 전송과 스크린샷 전송 흐름",
            "patterns": ["sendScreenShotBase64", "sendDailyLog", "reverseShell"],
        },
        {
            "ref": "legacy",
            "path": "lib/Uploader/index.js",
            "reason": "legacy 업로드 처리 흐름",
            "patterns": ["throttling", "upload", "send"],
        },
        {
            "ref": "legacy",
            "path": "lib/EndpointClient/index.js",
            "reason": "legacy 상태 전송/스크린샷 전송 흐름",
            "patterns": ["sendScreenShotBase64", "reverseShell"],
        },
    ],
}


def _normalized_log_text(value: Any) -> str:
    """오류 그룹의 구성요소, 시그니처와 메시지를 같은 기준으로 비교한다."""
    return str(value or "").strip().lower()


def _iter_error_groups(record: dict[str, Any]) -> list[dict[str, Any]]:
    groups = record.get("errorGroups") if isinstance(record.get("errorGroups"), list) else []
    return [group for group in groups if isinstance(group, dict)]


def _is_ffmpeg_related_group(group: dict[str, Any]) -> bool:
    component = _normalized_log_text(group.get("component"))
    signature = _normalized_log_text(group.get("signature"))
    combined = " ".join(part for part in (component, signature) if part)
    if "ffmpeg" in combined:
        return True
    if component in {"recorder", "recordingmonitor", "mediaprocessor"}:
        return any(
            token in combined
            for token in (
                "startrecording",
                "start recording",
                "generatethumbnail",
                "recording ffmpeg",
                "spawned recording",
                "killed with signal",
                "sigterm",
            )
        )
    return False


def _is_ffmpeg_sigterm_group(group: dict[str, Any]) -> bool:
    component = _normalized_log_text(group.get("component"))
    signature = _normalized_log_text(group.get("signature"))
    combined = " ".join(part for part in (component, signature) if part)
    if not _is_ffmpeg_related_group(group) and component not in {"recorder", "ffmpeg"}:
        return False
    return any(token in combined for token in ("signal sigterm", "killed with signal", "sigterm"))


def _is_ffmpeg_timestamp_group(group: dict[str, Any]) -> bool:
    signature = _normalized_log_text(group.get("signature"))
    tokens = ("invalid dropping", "non-monotonous dts", "dts ", "pts ", "timestamp")
    return any(token in signature for token in tokens)


def _is_recording_stall_group(group: dict[str, Any]) -> bool:
    signature = _normalized_log_text(group.get("signature"))
    tokens = ("recording may be stalled", "recording critically stalled", "stalled")
    return any(token in signature for token in tokens)


def _is_device_busy_group(group: dict[str, Any]) -> bool:
    signature = _normalized_log_text(group.get("signature"))
    tokens = ("device or resource busy", "/dev/video0", "no such file or directory", "videodevice : error")
    return any(token in signature for token in tokens)


def _score_error_group_priority(group: dict[str, Any]) -> int:
    if _is_ffmpeg_sigterm_group(group):
        return 600
    if _is_recording_stall_group(group):
        return 560
    if _is_ffmpeg_timestamp_group(group):
        return 540
    if _is_device_busy_group(group):
        return 520
    if _is_ffmpeg_related_group(group):
        return 500
    if _is_network_side_effect_group(group):
        return 300
    return 100


def _get_top_error_group(record: dict[str, Any]) -> dict[str, Any]:
    groups = _iter_error_groups(record)
    if not groups:
        return {}
    return max(
        groups,
        key=lambda group: (
            _score_error_group_priority(group),
            int(group.get("count") or 0),
            -len(_normalized_log_text(group.get("component"))),
            -len(_normalized_log_text(group.get("signature"))),
        ),
    )


def _is_network_side_effect_group(group: dict[str, Any]) -> bool:
    component = _normalized_log_text(group.get("component"))
    signature = _normalized_log_text(group.get("signature"))
    if component not in {"endpoint", "endpointclient", "uploader"}:
        return False
    return any(token in signature for token in _NETWORK_ERROR_HINTS)


def _record_has_all_network_side_effect_errors(record: dict[str, Any]) -> bool:
    groups = _iter_error_groups(record)
    if not groups:
        return False
    return all(_is_network_side_effect_group(group) for group in groups)


def _record_has_uploader_network_error(record: dict[str, Any]) -> bool:
    for group in _iter_error_groups(record):
        if _normalized_log_text(group.get("component")) != "uploader":
            continue
        if any(token in _normalized_log_text(group.get("signature")) for token in _NETWORK_ERROR_HINTS):
            return True
    return False


def _record_has_ffmpeg_sigterm_error(record: dict[str, Any]) -> bool:
    first_ffmpeg = record.get("firstFfmpegError")
    candidates: list[str] = []
    if isinstance(first_ffmpeg, dict):
        candidates.append(_normalized_log_text(first_ffmpeg.get("message")))
        candidates.append(_normalized_log_text(first_ffmpeg.get("raw")))
    if any(token in candidate for candidate in candidates for token in ("signal sigterm", "killed with signal", "sigterm")):
        return True
    return any(_is_ffmpeg_sigterm_group(group) for group in _iter_error_groups(record))


def _record_has_ffmpeg_error(record: dict[str, Any]) -> bool:
    first_ffmpeg = record.get("firstFfmpegError")
    if isinstance(first_ffmpeg, dict) and first_ffmpeg:
        return True
    for group in _iter_error_groups(record):
        if _is_ffmpeg_related_group(group):
            return True
    return False


def _record_has_ffmpeg_timestamp_error(record: dict[str, Any]) -> bool:
    candidates: list[str] = []
    first_ffmpeg = record.get("firstFfmpegError")
    if isinstance(first_ffmpeg, dict):
        candidates.append(_normalized_log_text(first_ffmpeg.get("message")))
        candidates.append(_normalized_log_text(first_ffmpeg.get("raw")))
    for group in _iter_error_groups(record):
        candidates.append(_normalized_log_text(group.get("signature")))

    tokens = ("invalid dropping", "non-monotonous dts", "dts ", "pts ", "timestamp")
    return any(any(token in candidate for token in tokens) for candidate in candidates)


def _record_has_recording_stall_error(record: dict[str, Any]) -> bool:
    return any(_is_recording_stall_group(group) for group in _iter_error_groups(record))


def _record_has_device_busy_error(record: dict[str, Any]) -> bool:
    for group in _iter_error_groups(record):
        if _is_device_busy_group(group):
            return True
    return False


def _record_has_high_post_stop_anomaly(record: dict[str, Any]) -> bool:
    diagnostics = record.get("sessionDiagnostics") if isinstance(record.get("sessionDiagnostics"), list) else []
    return any(isinstance(item, dict) and str(item.get("severity") or "") == "high" for item in diagnostics)


def _record_has_suspect_post_stop_anomaly(record: dict[str, Any]) -> bool:
    diagnostics = record.get("sessionDiagnostics") if isinstance(record.get("sessionDiagnostics"), list) else []
    return any(isinstance(item, dict) and str(item.get("severity") or "") == "suspect" for item in diagnostics)


def _scoped_recording_count(record: dict[str, Any]) -> tuple[bool, int | None]:
    """세션 기준인지와 판정에 사용할 영상 수를 반환한다. 날짜 전체 건수는 따로 보존한다."""
    details = record.get("sessionDetails") or ()
    if len(details) == 1:
        # 같은 시각의 영상이 여럿이면 매칭 미확인이다. 확인한 0건과 구분한다.
        detail = details[0]
        count = None if detail.get("recordingsMatchAmbiguous") else detail.get("sessionRecordingsCount")
        return True, count
    return False, int(record.get("recordingsOnDateCount") or 0)


def _classify_record(record: dict[str, Any]) -> list[str]:
    tags: set[str] = set()
    sessions = record.get("sessions") if isinstance(record.get("sessions"), dict) else {}
    _, recording_count = _scoped_recording_count(record)
    canceled_count = int(sessions.get("canceledCount") or 0)
    stop_missing_count = int(sessions.get("stopMissingCount") or 0)

    if bool(record.get("restartDetected")):
        tags.add("restart_detected")
    if canceled_count > 0 or bool(record.get("preRecordingStopDetected")):
        tags.add("pre_recording_stop")
    if stop_missing_count > 0 or (
        int(sessions.get("abnormalCount") or 0) > 0
        and canceled_count <= 0
    ):
        tags.add("stop_missing")
    if recording_count is not None:
        tags.add("db_row_present" if recording_count > 0 else "db_row_missing")

    if _record_has_all_network_side_effect_errors(record):
        tags.add("status_network_error")
        if _record_has_uploader_network_error(record):
            tags.add("upload_network_error")

    if _record_has_ffmpeg_sigterm_error(record):
        tags.add("ffmpeg_sigterm")
    if _record_has_ffmpeg_error(record):
        tags.add("ffmpeg_error")
    if _record_has_ffmpeg_timestamp_error(record):
        tags.add("ffmpeg_timestamp_error")
    if _record_has_recording_stall_error(record):
        tags.add("recording_stalled")
    if _record_has_device_busy_error(record):
        tags.add("device_busy")
    if _record_has_high_post_stop_anomaly(record):
        tags.add("finish_anomaly")
    elif _record_has_suspect_post_stop_anomaly(record):
        tags.add("finish_delay")

    return sorted(tags)


def _resolve_snapshot_path(ref: str) -> Path | None:
    resolver = _SNAPSHOT_PATHS.get(ref)
    if resolver is None:
        return None
    raw_path = str(resolver() or "").strip()
    if not raw_path:
        return None
    path = Path(raw_path)
    if not path.exists():
        return None
    return path


def _select_code_reference_ref(question: str) -> str:
    text = (question or "").strip()
    lowered = text.lower()
    if any(hint in text or hint in lowered for hint in _LEGACY_DEVICE_HINTS):
        return "legacy"
    return "v2.11.300"


def _code_reference_topics(question: str, tags: Counter[str]) -> list[str]:
    """해당 장비 버전의 코드에서 확인한 항목만 돌려준다. 경로와 코드 원문은 모델에 보내지 않는다."""
    ref = _select_code_reference_ref(question)
    base = _resolve_snapshot_path(ref)
    if base is None:
        return []

    topics = []
    seen = set()
    for tag in tags:
        for target in _TAG_CODE_TARGETS.get(tag, ()):
            if target["ref"] != ref or target["path"] in seen:
                continue
            try:
                code = (base / target["path"]).read_text(encoding="utf-8", errors="ignore").lower()
            except OSError:
                # 참고 코드가 없어도 운영 기록 자체는 유효하다.
                continue
            if any(pattern.lower() in code for pattern in target["patterns"]):
                seen.add(target["path"])
                topics.append(target["reason"])
    return topics


def _build_compact_record(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "deviceName": _display_value(record.get("deviceName"), default="미확인"),
        "hospitalName": _display_value(record.get("hospitalName"), default="미확인"),
        "roomName": _display_value(record.get("roomName"), default="미확인"),
        "date": _display_value(record.get("date"), default="미확인"),
        "recordingsOnDateCount": int(record.get("recordingsOnDateCount") or 0),
        "sessions": record.get("sessions") or {},
        "restartDetected": bool(record.get("restartDetected")),
        "restartEvents": record.get("restartEvents") or [],
        "firstSessionStartTime": _display_value(record.get("firstSessionStartTime"), default="미확인"),
        "lastSessionStopTime": _display_value(record.get("lastSessionStopTime"), default="미확인"),
        "firstFfmpegError": record.get("firstFfmpegError") or {},
        "sessionDiagnostics": record.get("sessionDiagnostics") or [],
        "errorGroups": (record.get("errorGroups") or [])[:6],
        "scanEventCount": int(record.get("scanEventCount") or 0),
        "errorLineCount": int(record.get("errorLineCount") or 0),
        "sessionDetails": record.get("sessionDetails") or [],
        "classificationTags": _classify_record(record),
    }


def _extract_session_selector(text: str) -> tuple[str, int | None] | None:
    content = (text or "").strip()
    if not content:
        return None
    lowered = content.lower()
    if any(hint in content or hint in lowered for hint in _SESSION_LAST_HINTS):
        return ("last", None)
    if any(hint in content or hint in lowered for hint in _SESSION_FIRST_HINTS):
        return ("index", 1)
    for pattern in _SESSION_INDEX_PATTERNS:
        matched = pattern.search(content)
        if matched:
            return ("index", int(matched.group(1)))
    return None


def _build_session_candidates(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    for record_index, record in enumerate(records):
        if not isinstance(record, dict):
            continue
        session_details = record.get("sessionDetails") if isinstance(record.get("sessionDetails"), list) else []
        for session_detail in session_details:
            if not isinstance(session_detail, dict):
                continue
            candidates.append(
                {
                    "recordIndex": record_index,
                    "sessionDetail": session_detail,
                }
            )
    return candidates


def _clone_record_for_session(record: dict[str, Any], session_detail: dict[str, Any]) -> dict[str, Any]:
    """실패 원인 분석과 로그 상세 표시에서 동일한 세션의 상태와 오류를 판정한다."""
    cloned = record.copy()
    normal_closed = bool(session_detail.get("normalClosed"))
    diagnostic = session_detail.get("sessionDiagnostic") if isinstance(session_detail.get("sessionDiagnostic"), dict) else {}
    cloned["sessions"] = {
        "sessionCount": 1,
        "normalCount": 1 if normal_closed else 0,
        "abnormalCount": 0 if normal_closed else 1,
        "canceledCount": int(bool(session_detail.get("preRecordingStopDetected"))),
    }
    cloned["restartDetected"] = bool(session_detail.get("restartDetected"))
    # 세션 선택 후에도 모션 감지 단계에서 취소한 기록을 종료 스캔 누락과 구분한다.
    cloned["preRecordingStopDetected"] = bool(session_detail.get("preRecordingStopDetected"))
    cloned["restartEvents"] = []
    cloned["firstSessionStartTime"] = _display_value(session_detail.get("startTime"), default="미확인")
    cloned["lastSessionStopTime"] = _display_value(session_detail.get("stopTime"), default="미확인")
    cloned["scanEventCount"] = int(session_detail.get("scanEventCount") or 0)
    cloned["errorLineCount"] = int(session_detail.get("errorLineCount") or 0)
    cloned["errorGroups"] = list(session_detail.get("errorGroups") or [])
    cloned["firstFfmpegError"] = dict(session_detail.get("firstFfmpegError") or {})
    cloned["sessionDiagnostics"] = [diagnostic] if diagnostic else []
    cloned["sessionDetails"] = [session_detail]
    cloned["classificationTags"] = _classify_record(cloned)
    return cloned


def _build_recording_failure_session_scope_request_message(
    barcode: str,
    request_date: str,
    records: list[dict[str, Any]],
    location: str,
) -> str:
    lines = [
        "*녹화 실패 원인 분석*",
        f"• 바코드: `{_display_value(barcode, default='미확인')}`",
    ]
    if request_date:
        lines.append(f"• 날짜: `{request_date}`")
        lines.append("• 아래 목록에서 분석할 세션 번호 하나를 골라 바코드와 날짜를 함께 적어줘.")
        prefix = " ".join(part for part in (barcode, request_date, location) if part)
        lines.append(f"• 예시 `{prefix} 세션 1 녹화 실패 원인 분석`")
    else:
        # 여러 날을 한꺼번에 조회한 순번은 하루로 좁힌 뒤 달라질 수 있다.
        lines.append("• 먼저 분석할 날짜 하루를 지정해줘. 같은 날 세션이 여러 개면 번호를 안내할게.")
        lines.append(f"• 예시 `{barcode} YYYY-MM-DD 녹화 실패 원인 분석`")

    candidate_index = 1
    for record in records:
        if not isinstance(record, dict):
            continue
        device_name = _display_value(record.get("deviceName"), default="미확인")
        hospital_name = _display_value(record.get("hospitalName"), default="미확인")
        room_name = _display_value(record.get("roomName"), default="미확인")
        for session_detail in (record.get("sessionDetails") or []):
            if not isinstance(session_detail, dict):
                continue
            start_time = _display_value(session_detail.get("startTime"), default="시간미상")
            stop_time = _display_value(session_detail.get("stopTime"), default="미확인")
            result_text = _display_value(
                session_detail.get("videoStatus") or session_detail.get("recordingResult"),
                default="미확인",
            )
            label = f"세션 {candidate_index}" if request_date else _display_value(record.get("date"), default="날짜 미확인")
            lines.append(
                f"- {label}: `{start_time}` ~ `{stop_time}` / `{device_name}` / `{hospital_name}` `{room_name}` / `{result_text}`"
            )
            candidate_index += 1
            if candidate_index > SESSION_CHOICE_LIMIT:
                return "\n".join(lines)
    return "\n".join(lines)


def _narrow_recording_failure_analysis_evidence(
    evidence_payload: dict[str, Any],
    selector: tuple[str, int | None] | None,
    *,
    location: str,
) -> tuple[dict[str, Any] | None, str | None]:
    """서버가 이번에 조회한 목록 안에서만 선택한다. 잘못된 순번을 첫 세션으로 대체하지 않는다."""
    records = evidence_payload["records"]
    candidates = _build_session_candidates(records)
    if not candidates:
        if selector is not None:
            return None, "지정한 세션을 찾지 못했어. 바코드와 날짜를 다시 확인해줘."
        return evidence_payload, None

    # 구버전 직접 요청만 마지막 세션을 지정할 수 있다. 에이전트의 번호는 안내한 상한 안에 있다.
    if selector is None:
        index = 1 if len(candidates) == 1 else None
    else:
        mode, number = selector
        index = len(candidates) if mode == "last" else number
    if not index or not 1 <= index <= len(candidates):
        request = evidence_payload["request"]
        return None, _build_recording_failure_session_scope_request_message(
            _display_value(request.get("barcode"), default=""),
            _display_value(request.get("date"), default=""),
            records,
            location,
        )

    selected = candidates[index - 1]
    record = _clone_record_for_session(records[selected["recordIndex"]], selected["sessionDetail"])
    return {**evidence_payload, "records": [record], "selectedSessionNumber": index if selector else None}, None


def _build_recording_failure_analysis_evidence(
    *,
    summary_payload: dict[str, Any] | None,
) -> dict[str, Any]:
    """세션 선택과 상세 표시용 자료다. 선택 전 전체 집계와 원문 질문은 복사하지 않는다."""
    payload = summary_payload or {}
    request = payload.get("request") or {}
    return {
        "request": {"barcode": request.get("barcode"), "date": request.get("date")},
        "records": [
            _build_compact_record(record)
            for record in (payload.get("records") or [])[:SESSION_CHOICE_LIMIT] if isinstance(record, dict)
        ],
    }


def _describe_end_state(record: dict[str, Any]) -> str:
    sessions = record.get("sessions") if isinstance(record.get("sessions"), dict) else {}
    if bool(record.get("restartDetected")):
        return "마미박스 비정상 종료"
    canceled_count = int(sessions.get("canceledCount") or 0)
    if canceled_count > 0:
        return f"녹화 취소 세션 `{canceled_count}건`"
    abnormal_count = int(sessions.get("abnormalCount") or 0)
    if abnormal_count > 0:
        return f"비정상 종료 세션 `{abnormal_count}건`"
    return "정상 종료"


def _describe_recording_outcome(record: dict[str, Any]) -> str:
    tags = set(record.get("classificationTags") or [])
    if "restart_detected" in tags:
        return "정상 녹화 실패로 판단"
    if "pre_recording_stop" in tags:
        return "정상 녹화 실패로 판단"
    _, recording_count = _scoped_recording_count(record)
    if recording_count is None:
        return "세션과 DB 영상의 일치 여부 확인 필요"
    if recording_count == 0 and (
        "ffmpeg_error" in tags or "recording_stalled" in tags or "finish_anomaly" in tags
    ):
        return "녹화 & 업로드 실패로 판단"
    if "finish_anomaly" in tags:
        return "영상 손상 가능성 높음"
    if "stop_missing" in tags:
        return "정상 녹화 실패 가능성 높음"
    if "ffmpeg_error" in tags:
        return "영상 손상 가능성 의심"
    if "upload_network_error" in tags and recording_count == 0:
        return "영상 업로드 실패 가능성 높음"
    if "status_network_error" in tags and recording_count > 0:
        return "정상 녹화로 판단 (통신 오류 별도)"
    if recording_count > 0:
        return "정상 녹화로 판단"
    return "추가 확인 필요"


def log_analysis_facts(
    payload: dict[str, Any] | None,
    *,
    failure_question: str | None = None,
) -> dict[str, object]:
    """서버가 확정한 범위의 건수와 진단 분류만 모은다. 원문, 식별자와 코드 조각은 보내지 않는다."""
    records = (payload or {}).get("records")
    if not records:
        # 장비 매핑 누락, 로그 부재와 실제 조회 0건은 기존 안내에서 구분한다.
        return {}

    # 세션을 좁힌 뒤에도 원래 summary는 전체 조회 범위다. 선택된 기록에서 다시 집계한다.
    totals: Counter[str] = Counter()
    findings: Counter[str] = Counter()
    for record in records:
        sessions = record.get("sessions") or {}
        totals["sessionCount"] += int(sessions.get("sessionCount") or 0)
        totals["abnormalSessionCount"] += int(sessions.get("abnormalCount") or 0)
        totals["scanEventCount"] += int(record.get("scanEventCount") or 0)
        totals["errorLineCount"] += int(record.get("errorLineCount") or 0)
        if record.get("validationBlock") or record.get("blockingContextCount"):
            findings["validation_block"] += 1
        elif sessions.get("sessionCount"):
            # 로그 안의 자유 텍스트나 외부에서 전달된 태그를 신뢰하지 않는다.
            findings.update(_classify_record(record))

    facts: dict[str, object] = {**totals, "logCountByFinding": dict(findings)}
    # 같은 날 다른 세션의 DB 행을 이 세션의 성공 근거로 해석하지 않도록
    # 단일 로그, 단일 세션에서만 기존 서버 판정을 덧붙인다.
    if len(records) == 1 and totals["sessionCount"] == 1:
        record = records[0]
        facts["recordingsOnDateCount"] = int(record.get("recordingsOnDateCount") or 0)
        is_session, recording_count = _scoped_recording_count(record)
        if is_session:
            facts["sessionRecordingsCount"] = recording_count
        facts["assessment"] = _describe_recording_outcome({**record, "classificationTags": list(findings)})
    if payload and (number := payload.get("selectedSessionNumber")):
        facts["selectedSessionNumber"] = int(number)
    if failure_question and (topics := _code_reference_topics(failure_question, findings)):
        facts["codeReferenceTopics"] = topics
    return facts


def _build_cause_line(record: dict[str, Any]) -> str:
    tags = set(record.get("classificationTags") or [])
    top_group = _get_top_error_group(record)
    top_component = _display_value(top_group.get("component"), default="미확인")
    top_signature = _display_value(top_group.get("signature"), default="미확인")
    top_count = int(top_group.get("count") or 0)
    is_session, recording_count = _scoped_recording_count(record)
    scope = "세션" if is_session else "날짜"
    has_stall = "recording_stalled" in tags
    has_ffmpeg_sigterm = "ffmpeg_sigterm" in tags

    if "restart_detected" in tags:
        return "세션 중 장비 재시작이 확인돼 정상 녹화 실패로 판단해"
    if "pre_recording_stop" in tags:
        return "모션 감지 종료 전에 종료 스캔돼 본 녹화 시작 전 녹화 취소로 끝났어"
    if recording_count is None:
        return "녹화 시각만으로 이 세션의 DB 영상을 특정할 수 없어"
    if recording_count == 0 and ("ffmpeg_error" in tags or has_stall or "finish_anomaly" in tags):
        if has_stall and "ffmpeg_error" in tags:
            return f"녹화 중 파일 증가율 저하(stall)와 ffmpeg 종료가 함께 확인됐고 {scope} 기준 DB 영상 기록이 없어 녹화 & 업로드 실패로 판단해. 캡처보드 이상 또는 캡처보드 연결 불량을 우선 의심해"
        if has_stall:
            return f"녹화 중 파일 증가율 저하(stall)가 반복됐고 {scope} 기준 DB 영상 기록이 없어 녹화 & 업로드 실패로 판단해. 캡처보드 이상 또는 캡처보드 연결 불량을 우선 의심해"
        if has_ffmpeg_sigterm:
            return f"ffmpeg가 SIGTERM으로 종료됐고 {scope} 기준 DB 영상 기록이 없어 녹화 & 업로드 실패로 판단해"
        return f"ffmpeg 오류가 확인됐고 {scope} 기준 DB 영상 기록이 없어 녹화 & 업로드 실패로 판단해"
    if "finish_anomaly" in tags:
        return "초기 ffmpeg 오류보다 종료 처리 지연과 종료 후 장치 오류가 더 뚜렷해서 실제 영상 손상 가능성이 높아"
    if "status_network_error" in tags and "ffmpeg_error" not in tags:
        if recording_count > 0:
            return f"JWT/상태 전송/업로드 통신 오류가 있었지만 {scope} 기준 DB 영상 기록이 확인돼 녹화 실패 원인이라기보다 네트워크/DNS 통신 이상으로 봐야 해"
        return f"업로드/상태 전송 통신 오류가 반복됐고 {scope} 기준 DB 영상 기록이 없어 업로드 실패 가능성을 의심해야 해"
    if "ffmpeg_timestamp_error" in tags:
        return "ffmpeg DTS/타임스탬프 이상이 확인돼 캡처보드 연결 불량 또는 캡처보드 고장을 우선 의심해"
    if has_ffmpeg_sigterm:
        return "ffmpeg가 SIGTERM으로 종료돼 녹화 흐름이 끊겼고 캡처보드/영상 입력 계열을 우선 점검해야 해"
    if "ffmpeg_error" in tags:
        return "ffmpeg 오류가 확인돼 영상 손상 가능성을 의심해야 하고 캡처보드 이상을 우선 점검해야 해"
    if "stop_missing" in tags:
        return "종료 스캔이 없는 세션이 있어 정상 녹화 실패 가능성이 높아"
    if top_signature != "미확인" and top_count >= 2:
        return f"`{top_component}`에서 `{top_signature}` 오류가 반복돼 녹화 실패 가능성이 높아"
    if top_signature != "미확인":
        return f"`{top_component}`에서 `{top_signature}` 오류가 확인돼 원인 점검이 필요해"
    return "운영 근거상 명확한 실패 원인을 추가 확인해야 해"


def _build_impact_line(record: dict[str, Any]) -> str:
    date_label = _display_value(record.get("date"), default="미확인")
    hospital_name = _display_value(record.get("hospitalName"), default="미확인")
    room_name = _display_value(record.get("roomName"), default="미확인")
    device_name = _display_value(record.get("deviceName"), default="미확인")
    error_line_count = int(record.get("errorLineCount") or 0)
    outcome = _describe_recording_outcome(record)
    return (
        f"`{date_label}` `{hospital_name}` `{room_name}` 장비 `{device_name}`에서 "
        f"종료 상태는 `{_describe_end_state(record)}`이고, 녹화 결과는 `{outcome}`야"
        f" (error 라인 `{error_line_count}줄`)")


def _build_operational_evidence_lines(record: dict[str, Any]) -> list[str]:
    lines: list[str] = []
    if bool(record.get("restartDetected")):
        restart_events = record.get("restartEvents") if isinstance(record.get("restartEvents"), list) else []
        first_restart = restart_events[0] if restart_events and isinstance(restart_events[0], dict) else {}
        restart_time = _display_value(first_restart.get("timeLabel") or first_restart.get("time"), default="시간미상")
        lines.append(f"- `{restart_time}` 장비 재시작 감지 (`Mommybox Starting...`)")

    first_ffmpeg_error = record.get("firstFfmpegError") if isinstance(record.get("firstFfmpegError"), dict) else {}
    if first_ffmpeg_error:
        ffmpeg_time = _display_value(first_ffmpeg_error.get("timeLabel"), default="시간미상")
        session_start = _display_value(first_ffmpeg_error.get("sessionStartTime"), default="미확인")
        elapsed = _display_value(first_ffmpeg_error.get("elapsedFromSessionStart"), default="")
        parts = [f"첫 ffmpeg 오류 `{ffmpeg_time}`"]
        if session_start != "미확인":
            parts.append(f"세션 시작 `{session_start}`")
        if elapsed:
            parts.append(f"시작 후 `{elapsed}`")
        lines.append(f"- {', '.join(parts)}")

    diagnostics = record.get("sessionDiagnostics") if isinstance(record.get("sessionDiagnostics"), list) else []
    for item in diagnostics:
        if not isinstance(item, dict):
            continue
        if str(item.get("severity") or "") != "high":
            continue
        detail = _display_value(item.get("displayText"), default="")
        if detail:
            lines.append(f"- 종료 후 처리 이상: {detail}")
            break

    top_group = _get_top_error_group(record)
    top_signature = _display_value(top_group.get("signature"), default="미확인")
    top_component = _display_value(top_group.get("component"), default="미확인")
    top_count = int(top_group.get("count") or 0)
    if top_signature != "미확인" and top_count > 0:
        lines.append(f"- `{top_component}` `{top_signature}` `{top_count}회`")

    recordings_on_date_count = int(record.get("recordingsOnDateCount") or 0)
    evidence = f"- 날짜 기준 DB 영상 기록 `{recordings_on_date_count}개`"
    is_session, recording_count = _scoped_recording_count(record)
    if is_session:
        evidence += ", 해당 세션 " + ("매칭 미확인" if recording_count is None else f"`{recording_count}개`")
    lines.append(evidence)
    return lines[:4]


def _build_action_lines(record: dict[str, Any]) -> list[str]:
    tags = set(record.get("classificationTags") or [])
    actions: list[str] = []
    if "recording_stalled" in tags or "ffmpeg_timestamp_error" in tags or "ffmpeg_error" in tags or "device_busy" in tags:
        actions.append("- 캡처보드 케이블 체결 상태와 입력 신호를 가장 먼저 점검")
    if "recording_stalled" in tags:
        actions.append("- 장비 저장 경로 쓰기 상태와 파일 증가율 저하 원인을 먼저 확인")
    if "restart_detected" in tags:
        actions.append("- 전원 차단/전원 버튼 오입력 여부 확인")
    if "upload_network_error" in tags or "status_network_error" in tags:
        actions.append("- 장비 네트워크 상태와 DNS 해석(getaddrinfo EAI_AGAIN) 여부 확인")
    top_group = _get_top_error_group(record)
    top_component = _display_value(top_group.get("component"), default="")
    if top_component:
        actions.append(f"- `{top_component}` 관련 장치/프로세스 상태 확인")
    if "ffmpeg_error" in tags:
        actions.append("- ffmpeg 프로세스 상태와 영상 입력 장치 점유 여부 확인")
    return actions[:3] or ["- 동일 시각 장비 상태와 관련 프로세스 로그 확인"]


def _build_confidence(record: dict[str, Any]) -> str:
    tags = set(record.get("classificationTags") or [])
    top_count = int(_get_top_error_group(record).get("count") or 0)
    if "restart_detected" in tags or "finish_anomaly" in tags:
        return "높음"
    if top_count >= 2 or "ffmpeg_timestamp_error" in tags:
        return "중간"
    return "중간"


def _render_recording_failure_analysis(evidence_payload: dict[str, Any]) -> str:
    request = evidence_payload.get("request") if isinstance(evidence_payload, dict) else {}
    records = evidence_payload.get("records") if isinstance(evidence_payload, dict) else []
    barcode = _display_value((request or {}).get("barcode"), default="미확인")
    request_date = _display_value((request or {}).get("date"), default="미확인")

    lines = [
        "*녹화 실패 원인 분석*",
        f"• 바코드: `{barcode}`",
    ]
    if request_date != "미확인":
        lines.append(f"• 날짜: `{request_date}`")

    if number := evidence_payload.get("selectedSessionNumber"):
        lines.append(f"• 선택한 세션 {number}")

    if not isinstance(records, list) or not records:
        lines.append("• 핵심 원인: 해당 범위에서 실패 원인을 판단할 운영 근거를 찾지 못했어")
        lines.append("• 운영 근거: 세션 또는 에러 라인 확인 필요")
        lines.append("• 영향: 추가 확인 필요")
        lines.append("• 권장 조치:")
        lines.append("- 바코드/날짜/병원/병실 범위를 다시 확인해줘")
        lines.append("• 확실도: 낮음")
        return "\n".join(lines)

    primary = records[0] if isinstance(records[0], dict) else {}
    lines.extend(
        [
            f"• 장비: `{_display_value(primary.get('deviceName'), default='미확인')}`",
            f"• 병원: `{_display_value(primary.get('hospitalName'), default='미확인')}`",
            f"• 병실: `{_display_value(primary.get('roomName'), default='미확인')}`",
            f"• 종료 상태: `{_describe_end_state(primary)}`",
            f"• 녹화 결과: `{_describe_recording_outcome(primary)}`",
            f"• 핵심 원인: {_build_cause_line(primary)}",
            "• 운영 근거:",
        ]
    )
    lines.extend(_build_operational_evidence_lines(primary))
    lines.append(f"• 영향: {_build_impact_line(primary)}")
    lines.append("• 권장 조치:")
    lines.extend(_build_action_lines(primary))
    lines.append(f"• 확실도: `{_build_confidence(primary)}`")
    return _truncate_text("\n".join(lines), 5000)
