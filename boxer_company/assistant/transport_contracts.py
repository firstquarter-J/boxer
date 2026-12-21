"""회사 API와 슬랙이 실행 서비스 없이 공유하는 요청과 응답의 형식, 한도와 검증 규칙."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Any, Literal, Mapping
from urllib.parse import parse_qsl, urlsplit

from boxer_company.assistant.routing.request_failure import (
    REQUEST_FAILURE_DIAGNOSIS_ROUTE,
)

# Slack이 보낼 수 있는 요청과 API가 받을 수 있는 요청의 한도는 같다.
# 검증과 권한 판정은 각 경계에서 독립적으로 실행한다.
AssistantRouteGroup = Literal[
    "question",
    "notion",
    "device",
    "device_detail",
    "failure",
    "log",
    "structured",
    "barcode",
    "knowledge",
    "natural_language_read",
    "freeform",
    "health",
    "fun",
    "operations",
]
MAX_CONTEXT_ENTRIES = 12
MAX_CONTEXT_CHARS = 5_000
MAX_OPERATION_CONTEXT_ENTRIES = 100
MAX_OPERATION_CONTEXT_CHARS = 12_000
MAX_QUESTION_CHARS = 40_000
MAX_RESPONSE_BYTES = 1_048_576
MAX_RESPONSE_MESSAGES = 8
MAX_RESPONSE_SOURCES = 20
MAX_PRIVATE_LINK_URI_CHARS = 16_384
MAX_MESSAGE_CHARS = 30_000

# API는 Pydantic 필드에 같은 제약을 적용하고, 슬랙은 전송 전에 정규식으로 검사한다.
IDENTIFIER_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,255}$"
LOCALE_PATTERN = r"^[A-Za-z]{2,3}(?:-[A-Za-z0-9]{2,8})*$"
SLACK_CHANNEL_ID_PATTERN = r"^[CDG][A-Z0-9]{1,20}$"
SLACK_MESSAGE_TS_PATTERN = r"^\d{1,20}(?:\.\d{1,9})?$"
SAFE_ERROR_TYPE_PATTERN = r"^[A-Za-z][A-Za-z0-9_.]{0,159}$"

AGENT_READ_ROUTE = "agent_read"
BARCODE_RECORDING_INVESTIGATION_ROUTE = "barcode_recording_investigation"
# 기존 routeGroup은 유지하되, 구버전 API가 이 표식을 모르면 요청 전체를 거부한다.
AGENT_ROUTE_GROUPS = {
    AGENT_READ_ROUTE: "natural_language_read",
    BARCODE_RECORDING_INVESTIGATION_ROUTE: "operations",
}

DEVICE_LOG_UPLOAD_ROUTE = "device_log_upload"
DEVICE_FILE_LOOKUP_ROUTE = "device_file_lookup"
DEVICE_FILE_DOWNLOAD_ROUTE = "device_file_download"
DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE = (
    "device_file_download_barcode_required"
)
DEVICE_FILE_RECOVERY_ROUTE = "device_file_recovery"
DEVICE_FILE_DOWNLOAD_DELIVERY_ACTION = "device_file_download_delivery"
TRUSTED_MDA_RECOVERY_SCOPE_METADATA_KEY = "trusted_mda_recovery_scope"

DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION = (
    "device_diagnostic_followup_probe"
)
DEVICE_OPERATION_DELIVERY_ACTION = "device_operation_delivery"
# 장비 명령과 전달 확인은 대상 이름을 같은 형식으로 주고받는다. 전달 확인에
# 담을 수 없는 이름은 실제 장비에 명령을 보내기 전에 거절한다.
DEVICE_OPERATION_TARGET_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,159}")
DEVICE_SCANNER_ABI_PATCH_ROUTE = "device_scanner_abi_patch"

DEVICE_HEALTH_ALERT_SMS_ACTION = "device_health_alert_contact_hospital"
DEVICE_HEALTH_ALERT_VOICE_ACTION = "device_health_alert_device_voice_guide"
DEVICE_HEALTH_ALERT_MARK_DONE_ACTION = "device_health_alert_mark_done"
DEVICE_HEALTH_ALERT_UI_RECEIPT_ACTION = "device_health_alert_ui_receipt"
DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE = "device_health_alert_sms_prepare"
DEVICE_HEALTH_ALERT_SMS_ROUTE = "device_health_alert_sms"
DEVICE_HEALTH_ALERT_VOICE_ROUTE = "device_health_alert_voice_guide"
DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE = "device_health_alert_mark_done"
DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE = "device_health_alert_ui_receipt"
# request ID prefix가 구/신 API 사이의 wire capability 역할을 해 두 서버를
# 순차 배포하는 동안에도 구 mark-done 응답 계약을 깨지 않는다.
DEVICE_HEALTH_ALERT_ACK_REQUEST_ID_PREFIX = (
    "slack-device-alert-ack-v1-"
)

HPA_CHANGE_POLICY_ALLOWED_CHANNEL_IDS = frozenset(
    {"C02C08K7YEN", "C068FVD5V7Y"}
)

# 진행 중이거나 저장된 구 작업도 결과를 전달할 수 있도록 이전 PR 주소를 함께 허용한다.
_HPA_CHANGE_PR_URL_PATTERN = re.compile(
    r"https://github\.com/mmtalk-app/"
    r"(?:mmb-x|mmb-hospital-admin-server|mmb-hospital-admin-client)/pull/[0-9]+/?"
)


_SENSITIVE_SOURCE_PARAMETER_EXACT_NAMES = frozenset(
    {"auth", "key", "sig"}
)
_SENSITIVE_SOURCE_PARAMETER_MARKERS = (
    "accesskey",
    "apikey",
    "authorization",
    "credential",
    "secret",
    "signature",
    "token",
)


def context_limits(route_group: AssistantRouteGroup | None) -> tuple[int, int]:
    # 스레드 학습이 포함된 operations는 더 긴 문맥을 허용한다.
    if route_group == "operations":
        return MAX_OPERATION_CONTEXT_ENTRIES, MAX_OPERATION_CONTEXT_CHARS
    return MAX_CONTEXT_ENTRIES, MAX_CONTEXT_CHARS


def is_valid_log_date(value: str) -> bool:
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        return False
    return True


def is_valid_context_timestamp(value: str) -> bool:
    # ISO 시각 외에 슬랙의 메시지 타임스탬프도 문맥 생성 시각으로 허용한다.
    if len(value) > 64:
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return bool(re.fullmatch(SLACK_MESSAGE_TS_PATTERN, value))
    return True


def validate_slack_audit_permalink(
    value: str,
    *,
    channel_id: str,
    message_ts: str,
    thread_ts: str,
) -> str:
    """감사 기록의 링크가 지정한 슬랙 채널, 메시지, 스레드와 일치하는지 확인한다."""

    normalized = value.strip()
    if not normalized or len(normalized) > 2_048:
        raise ValueError("Slack permalink is invalid")
    try:
        parsed = urlsplit(normalized)
        port = parsed.port
    except ValueError as exc:
        raise ValueError("Slack permalink is invalid") from exc
    hostname = str(parsed.hostname or "").casefold()
    matched_path = re.fullmatch(
        rf"/archives/({re.escape(channel_id)})/p(\d+)/?",
        parsed.path,
    )
    if (
        parsed.scheme != "https"
        or not hostname.endswith(".slack.com")
        or parsed.username is not None
        or parsed.password is not None
        or port not in {None, 443}
        or matched_path is None
        or matched_path.group(2) != message_ts.replace(".", "")
        or parsed.fragment
    ):
        raise ValueError("Slack permalink is invalid")

    query_pairs = parse_qsl(parsed.query, keep_blank_values=True)
    query_keys = [key for key, _item in query_pairs]
    if (
        len(query_keys) != len(set(query_keys))
        or any(key not in {"thread_ts", "cid"} for key in query_keys)
    ):
        raise ValueError("Slack permalink query is invalid")
    query = dict(query_pairs)
    if query.get("cid", channel_id) != channel_id:
        raise ValueError("Slack permalink channel is invalid")
    if query.get("thread_ts", thread_ts) != thread_ts:
        raise ValueError("Slack permalink thread is invalid")
    return normalized


def is_safe_private_link_uri(value: object) -> bool:
    # 요청자에게만 보내는 다운로드 링크는 서명 쿼리를 보존한다.
    if (
        not isinstance(value, str)
        or not value
        or len(value) > MAX_PRIVATE_LINK_URI_CHARS
        or any(
            character.isspace() or ord(character) < 32
            for character in value
        )
        or any(character in value for character in "<>|")
    ):
        return False
    try:
        parsed = urlsplit(value)
    except ValueError:
        return False
    return bool(
        parsed.scheme.lower() == "https"
        and parsed.hostname
        and parsed.username is None
        and parsed.password is None
    )


def is_safe_source_uri(value: object) -> bool:
    # 대화에 표시할 출처에서 서명과 인증 정보가 포함된 주소를 제외한다.
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 2_048
        or "\r" in value
        or "\n" in value
    ):
        return False
    parsed = urlsplit(value)
    return bool(
        parsed.scheme.lower() == "https"
        and parsed.hostname
        and parsed.username is None
        and parsed.password is None
        and not _contains_sensitive_source_parameter(parsed.query)
        and not _contains_sensitive_source_parameter(parsed.fragment)
    )


def _contains_sensitive_source_parameter(raw_parameters: str) -> bool:
    # 일반 앵커 뒤에 쿼리 형태의 인증 정보가 붙는 경우도 검사한다.
    candidates = [raw_parameters]
    if "?" in raw_parameters:
        candidates.append(raw_parameters.split("?", 1)[1])

    for candidate in candidates:
        for key, _value in parse_qsl(candidate, keep_blank_values=True):
            normalized_key = re.sub(r"[^a-z0-9]", "", key.strip().lower())
            if (
                normalized_key in _SENSITIVE_SOURCE_PARAMETER_EXACT_NAMES
                or any(
                    marker in normalized_key
                    for marker in _SENSITIVE_SOURCE_PARAMETER_MARKERS
                )
            ):
                return True
    return False


def is_hpa_change_pr_url(url: str) -> bool:
    return _HPA_CHANGE_PR_URL_PATTERN.fullmatch(url) is not None


_BARCODE_PATTERN = re.compile(r"(?<!\d)(\d{11})(?!\d)")
_DEVICE_NAME_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{2,}$")
_SEARCH_INTENT_TOKENS = (
    "노션",
    "워크보드",
    "워크 보드",
    "work board",
    "회사 문서",
    "사내 문서",
)
_QUERY_NOISE_PATTERNS = (
    re.compile(r"work\s*board(?:에서|으로|로|의)?", re.IGNORECASE),
    re.compile(r"워크\s*보드(?:에서|으로|로|의)?"),
    re.compile(r"(?:회사|사내)\s*노션(?:에서|으로|로|의)?"),
    re.compile(r"노션(?:에서|으로|로|의)?"),
    re.compile(r"(?:회사|사내)\s*문서(?:에서|으로|로|의)?"),
)
_QUERY_REQUEST_WORDS = re.compile(
    r"(?:관련\s*)?(?:문서|페이지)(?:를|을)?|"
    r"찾아\s*줘|찾아줘|찾아|검색해\s*줘|검색해줘|검색|"
    r"조회해\s*줘|조회해줘|조회|보여\s*줘|보여줘|알려\s*줘|알려줘|"
    r"요약해\s*줘|요약해줘|정리해\s*줘|정리해줘|답변해\s*줘|답변해줘|"
    r"답해\s*줘|답해줘|설명해\s*줘|설명해줘|내용(?:을|은|이)?|"
    r"뭐야|무엇(?:인지|이야)?|어떻게(?:\s*해|\s*해야\s*해)?|왜|좀"
)


class HpaChangePollState(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    REVIEW_READY = "review_ready"
    NEEDS_CLARIFICATION = "needs_clarification"
    PR_OPENED = "pr_opened"
    NO_CHANGE_NEEDED = "no_change_needed"
    FAILED = "failed"


@dataclass(frozen=True, repr=False)
class HpaChangePollResult:
    """Slack renderer가 소비하는 provider 중립 poll snapshot이다."""

    task_id: str
    state: HpaChangePollState
    job: Any
    result: dict[str, Any]
    pr_urls: tuple[str, ...]


def _looks_like_company_notion_search(question: str) -> bool:
    normalized = re.sub(r"\s+", " ", str(question or "").strip().lower())
    return bool(normalized) and any(
        token in normalized for token in _SEARCH_INTENT_TOKENS
    )


def _extract_company_notion_search_query(question: str) -> str:
    query = str(question or "").strip()
    for pattern in _QUERY_NOISE_PATTERNS:
        query = pattern.sub(" ", query)
    query = _QUERY_REQUEST_WORDS.sub(" ", query)
    query = re.sub(r"[?？!！.,:;~]+", " ", query)
    return re.sub(r"\s+", " ", query).strip()[:120]


def _is_device_scanner_abi_patch_intent(question: str) -> bool:
    """실행 승인이 아니라 다른 mutation을 막는 넓은 intent 경계다."""

    normalized = re.sub(r"<@[^>]+>", " ", str(question or ""))
    lowered = " ".join(normalized.split()).casefold()
    has_scanner = any(
        hint in lowered for hint in ("스캐너", "scanner", "node-hid")
    )
    has_patch = any(
        hint in lowered
        for hint in (
            "abi",
            "패치",
            "patch",
            "복구",
            "호환",
            "적용",
            "조치",
            "수정",
            "repair",
            "fix",
        )
    )
    return has_scanner and has_patch


def scanner_patch_target(question: str) -> str | None:
    """슬랙과 API, 패치 실행부가 같은 형식으로 한 장비의 명시적 명령만 승인한다."""
    # 슬랙에서 봇 멘션을 제거한 뒤다. 남은 다른 사용자 멘션이나 인용을 명령으로 해석하지 않는다.
    match = re.fullmatch(
        r"(MB2-[A-Z0-9]+)\s+스캐너\s+패치[.!]?",
        question.strip(),
        re.IGNORECASE,
    )
    if not match or not DEVICE_OPERATION_TARGET_PATTERN.fullmatch(match.group(1)):
        return None
    return match.group(1).upper()


def build_trusted_mda_recovery_scope_metadata(
    *,
    barcode: str,
    log_date: str,
    device_context: Mapping[str, Any],
) -> dict[str, Any]:
    scope = _normalize_trusted_mda_recovery_scope(
        {
            "barcode": barcode,
            "logDate": log_date,
            "deviceName": device_context.get("deviceName"),
            "hospitalName": device_context.get("hospitalName"),
            "roomName": device_context.get("roomName"),
        }
    )
    if scope is None:
        raise ValueError("trusted MDA recovery scope is invalid")
    return {TRUSTED_MDA_RECOVERY_SCOPE_METADATA_KEY: scope}


def company_operation_route_names() -> frozenset[str]:
    """Slack 응답 검증과 API dispatcher가 공유하는 operation allowlist다."""

    return frozenset(
        {
            "conversation_memory_manage",
            "security_review",
            "daily_auto_update_control",
            # 영상 파일 재검사도 API operations의 공통 권한과 전송 계약을 사용한다.
            "recording_media_diagnosis",
            DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE,
            DEVICE_HEALTH_ALERT_SMS_ROUTE,
            DEVICE_HEALTH_ALERT_VOICE_ROUTE,
            DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
            DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE,
            "thread_playbook_learning",
            "app_user_baby_selection_analysis",
            "app_user_lookup",
            "recording_streaming_restore",
            "barcode_pink_classification_reason",
            "barcode_validation_status",
            BARCODE_RECORDING_INVESTIGATION_ROUTE,
            "admin_s3_ultrasound",
            "admin_s3_device_log",
            "admin_request_log",
            REQUEST_FAILURE_DIAGNOSIS_ROUTE,
            "admin_readonly_sql",
            DEVICE_LOG_UPLOAD_ROUTE,
            DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE,
            DEVICE_FILE_LOOKUP_ROUTE,
            DEVICE_FILE_DOWNLOAD_ROUTE,
            DEVICE_FILE_RECOVERY_ROUTE,
            "device_voice_catalog",
            "device_voice_change",
            "device_diagnostic_snapshot",
            "device_diagnostic_analysis",
            "device_diagnostic_followup",
            "device_update_status",
            "device_box_update",
            "device_agent_update",
            "device_power_off",
            DEVICE_SCANNER_ABI_PATCH_ROUTE,
            DEVICE_OPERATION_DELIVERY_ACTION,
            "device_audio_probe",
            "device_remote_access_probe",
            "device_memory_patch",
            "device_pm2_probe",
            "device_captureboard_probe",
            "device_led_probe",
            "device_status_probe",
        }
    )


def _normalize_trusted_mda_recovery_scope(
    raw_scope: Mapping[str, Any],
) -> dict[str, str] | None:
    barcode = str(raw_scope.get("barcode") or "").strip()
    log_date = str(raw_scope.get("logDate") or "").strip()
    device_name = str(raw_scope.get("deviceName") or "").strip()
    hospital_name = " ".join(
        str(raw_scope.get("hospitalName") or "").split()
    ).strip()
    room_name = " ".join(
        str(raw_scope.get("roomName") or "").split()
    ).strip()
    if not is_valid_log_date(log_date):
        return None
    if not _BARCODE_PATTERN.fullmatch(barcode):
        return None
    if len(device_name) > 64 or not _DEVICE_NAME_PATTERN.fullmatch(device_name):
        return None
    if not all(
        1 <= len(value) <= 200 and value.isprintable()
        for value in (hospital_name, room_name)
    ):
        return None
    return {
        "barcode": barcode,
        "logDate": log_date,
        "deviceName": device_name,
        "hospitalName": hospital_name,
        "roomName": room_name,
    }


__all__ = [
    "AGENT_READ_ROUTE",
    "AGENT_ROUTE_GROUPS",
    "BARCODE_RECORDING_INVESTIGATION_ROUTE",
    "DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION",
    "DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE",
    "DEVICE_FILE_DOWNLOAD_DELIVERY_ACTION",
    "DEVICE_FILE_DOWNLOAD_ROUTE",
    "DEVICE_FILE_LOOKUP_ROUTE",
    "DEVICE_FILE_RECOVERY_ROUTE",
    "DEVICE_HEALTH_ALERT_ACK_REQUEST_ID_PREFIX",
    "DEVICE_HEALTH_ALERT_MARK_DONE_ACTION",
    "DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE",
    "DEVICE_HEALTH_ALERT_SMS_ACTION",
    "DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE",
    "DEVICE_HEALTH_ALERT_SMS_ROUTE",
    "DEVICE_HEALTH_ALERT_UI_RECEIPT_ACTION",
    "DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE",
    "DEVICE_HEALTH_ALERT_VOICE_ACTION",
    "DEVICE_HEALTH_ALERT_VOICE_ROUTE",
    "DEVICE_LOG_UPLOAD_ROUTE",
    "DEVICE_OPERATION_DELIVERY_ACTION",
    "DEVICE_OPERATION_TARGET_PATTERN",
    "DEVICE_SCANNER_ABI_PATCH_ROUTE",
    "HPA_CHANGE_POLICY_ALLOWED_CHANNEL_IDS",
    "IDENTIFIER_PATTERN",
    "LOCALE_PATTERN",
    "MAX_CONTEXT_CHARS",
    "MAX_CONTEXT_ENTRIES",
    "MAX_MESSAGE_CHARS",
    "MAX_OPERATION_CONTEXT_CHARS",
    "MAX_OPERATION_CONTEXT_ENTRIES",
    "MAX_PRIVATE_LINK_URI_CHARS",
    "MAX_QUESTION_CHARS",
    "MAX_RESPONSE_BYTES",
    "MAX_RESPONSE_MESSAGES",
    "MAX_RESPONSE_SOURCES",
    "SAFE_ERROR_TYPE_PATTERN",
    "SLACK_CHANNEL_ID_PATTERN",
    "SLACK_MESSAGE_TS_PATTERN",
    "TRUSTED_MDA_RECOVERY_SCOPE_METADATA_KEY",
    "AssistantRouteGroup",
    "HpaChangePollResult",
    "HpaChangePollState",
    "_extract_company_notion_search_query",
    "_is_device_scanner_abi_patch_intent",
    "_looks_like_company_notion_search",
    "build_trusted_mda_recovery_scope_metadata",
    "company_operation_route_names",
    "context_limits",
    "is_hpa_change_pr_url",
    "is_safe_private_link_uri",
    "is_safe_source_uri",
    "is_valid_context_timestamp",
    "is_valid_log_date",
    "scanner_patch_target",
    "validate_slack_audit_permalink",
]
