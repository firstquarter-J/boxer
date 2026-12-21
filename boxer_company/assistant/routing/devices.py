"""장비 read/mutation operation의 provider-free 분류 정본이다."""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any

from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_TOKEN_PATTERN,
    _LEADING_DEVICE_NAME,
    COMMAND_SUFFIX,
    _extract_device_name_scope,
    _extract_log_date_with_presence,
    _normalize_device_question,
    _normalize_spaces,
)
from boxer_company.assistant.routing.common import (
    CompanyOperationRequestContract as CompanyAssistantRequest,
)
from boxer_company.assistant.transport_contracts import (
    DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION,
    DEVICE_OPERATION_DELIVERY_ACTION,
    DEVICE_OPERATION_TARGET_PATTERN,
    DEVICE_SCANNER_ABI_PATCH_ROUTE,
    _is_device_scanner_abi_patch_intent,
    scanner_patch_target,
)

_DEVICE_AUDIO_HINTS = (
    "소리",
    "오디오",
    "사운드",
    "스피커",
    "음량",
    "볼륨",
    "mute",
    "muted",
)


_DEVICE_AUDIO_PROBE_HINTS = (
    "점검",
    "체크",
    "확인",
    "테스트",
    "진단",
    "출력",
    "재생",
    "무음",
    "안나와",
    "안 나와",
    "안들려",
    "안 들려",
    "문제",
)


_LEADING_DEVICE_COMMAND_PATTERN = re.compile(_LEADING_DEVICE_NAME + r"(.+)$", re.IGNORECASE)


def _has_device_audio_hint(text: str) -> bool:
    normalized = str(text or "").strip()
    lowered = normalized.lower()
    has_audio = any(token in normalized or token in lowered for token in _DEVICE_AUDIO_HINTS)
    has_probe = any(token in normalized or token in lowered for token in _DEVICE_AUDIO_PROBE_HINTS)
    return bool(has_audio and has_probe)


def _extract_device_name_for_audio_probe(question: str) -> str | None:
    normalized = _normalize_device_question(question)
    extracted = _extract_device_name_scope(normalized)
    if extracted and _has_device_audio_hint(normalized):
        return extracted

    matched = _LEADING_DEVICE_COMMAND_PATTERN.search(normalized)
    if not matched:
        return None

    candidate = " ".join(str(matched.group(1) or "").split()).strip()
    remainder = " ".join(str(matched.group(2) or "").split()).strip()
    if not candidate or not _has_device_audio_hint(remainder):
        return None
    return candidate


def _is_device_audio_probe_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_audio_probe(normalized) or "").strip()
    if not resolved_device_name:
        return False
    return _has_device_audio_hint(normalized)


_DEVICE_DIAGNOSTIC_START_HINTS = (
    "진단 시작",
    "진단시작",
)


_DEVICE_DIAGNOSTIC_LIVE_FOLLOWUP_HINTS = (
    "왜",
    "원인",
    "로그",
    "log",
    "앱",
    "app",
    "pm2",
    "시스템",
    "system",
    "os",
    "journal",
    "꺼졌",
    "꺼짐",
    "종료",
    "전원",
    "재시작",
    "재부팅",
    "크래시",
    "에러",
    "오류",
    "실패",
    "메모리",
    "memory",
    "디스크",
    "disk",
)


_DEVICE_DIAGNOSTIC_APP_LOG_HINTS = (
    "왜",
    "원인",
    "로그",
    "log",
    "앱",
    "app",
    "pm2",
    "재시작",
    "크래시",
    "에러",
    "오류",
    "실패",
)


_DEVICE_DIAGNOSTIC_SYSTEM_LOG_HINTS = (
    "시스템",
    "system",
    "os",
    "journal",
    "꺼졌",
    "꺼짐",
    "종료",
    "전원",
    "재부팅",
    "크래시",
)


_DEVICE_DIAGNOSTIC_MEMORY_HINTS = ("메모리", "memory", "oom", "out of memory")


_DEVICE_DIAGNOSTIC_DISK_HINTS = ("디스크", "disk", "용량", "저장공간")


# 네트워크 이름만 있는 점검 질문도 기존 장비명 parser 안에서 진단으로 보낸다.
_DEVICE_DIAGNOSTIC_NETWORK_HINTS = (
    "네트워크",
    "network",
    "인터넷",
    "유선",
    "무선",
    "랜선",
    "랜케이블",
    "와이파이",
    "와이 파이",
    "wifi",
    "wi-fi",
    "wi fi",
    "이더넷",
    "ethernet",
    "통신",
)
_DEVICE_DIAGNOSTIC_LAN_PATTERN = re.compile(r"(?<![a-z가-힣])(?:랜|lan|wlan)(?![a-z가-힣])", re.IGNORECASE)


# 일반 원인 분석에서도 앱 오류만 보고 회선 장애를 놓치지 않도록 함께 확인한다.
_DEVICE_DIAGNOSTIC_CAUSE_HINTS = (
    "왜",
    "원인",
    "꺼졌",
    "꺼짐",
    "종료",
    "전원",
    "재시작",
    "재부팅",
    "크래시",
    "에러",
    "오류",
    "실패",
)
_DEVICE_DIAGNOSTIC_NETWORK_COMMAND_KEYS = (
    "network_state",
    "network_link_history",
    "network_app_history",
)


def _has_device_diagnostic_start_hint(question: str) -> bool:
    normalized = _normalize_device_question(question)
    return any(hint in normalized for hint in _DEVICE_DIAGNOSTIC_START_HINTS)


def _extract_device_name_for_diagnostic_start(question: str) -> str | None:
    normalized = _normalize_device_question(question)
    extracted = _extract_device_name_scope(normalized)
    if extracted and _has_device_diagnostic_start_hint(normalized):
        return extracted

    matched = _LEADING_DEVICE_COMMAND_PATTERN.search(normalized)
    if not matched:
        return None

    candidate = " ".join(str(matched.group(1) or "").split()).strip()
    remainder = " ".join(str(matched.group(2) or "").split()).strip()
    if not candidate or not _has_device_diagnostic_start_hint(remainder):
        return None
    return candidate


def _is_device_diagnostic_start_request(question: str, device_name: str | None = None) -> bool:
    resolved_device_name = str(device_name or _extract_device_name_for_diagnostic_start(question) or "").strip()
    return bool(resolved_device_name and _has_device_diagnostic_start_hint(question))


def _extract_device_name_for_diagnostic_freeform(question: str) -> str | None:
    device_name = _extract_device_name_scope(_normalize_device_question(question))
    if not device_name:
        return None
    if not _select_device_diagnostic_followup_command_keys(question):
        return None
    return device_name


def _is_device_diagnostic_freeform_request(question: str, device_name: str | None = None) -> bool:
    resolved_device_name = str(device_name or _extract_device_name_for_diagnostic_freeform(question) or "").strip()
    return bool(resolved_device_name and _select_device_diagnostic_followup_command_keys(question))


def _has_any_device_diagnostic_hint(question: str, hints: tuple[str, ...]) -> bool:
    text = _normalize_device_question(question)
    lowered = text.lower()
    return any(hint in text or hint in lowered for hint in hints)


def _has_device_diagnostic_network_hint(question: str) -> bool:
    text = _normalize_device_question(question)
    return _has_any_device_diagnostic_hint(text, _DEVICE_DIAGNOSTIC_NETWORK_HINTS) or bool(
        _DEVICE_DIAGNOSTIC_LAN_PATTERN.search(text)
    )


def _select_device_diagnostic_followup_command_keys(question: str) -> list[str]:
    has_network_hint = _has_device_diagnostic_network_hint(question)
    if not has_network_hint and not _has_any_device_diagnostic_hint(question, _DEVICE_DIAGNOSTIC_LIVE_FOLLOWUP_HINTS):
        return []

    selected: list[str] = ["pm2_jlist"]
    # 네트워크만 물어도 앱의 실패/복구 시각과 시스템 링크 이력을 함께 대조한다.
    if has_network_hint or _has_any_device_diagnostic_hint(question, _DEVICE_DIAGNOSTIC_APP_LOG_HINTS):
        selected.extend(["pm2_describe_box", "pm2_describe_agent", "pm2_logs_box", "pm2_logs_agent", "app_recent_logs"])
    if _has_any_device_diagnostic_hint(question, _DEVICE_DIAGNOSTIC_SYSTEM_LOG_HINTS):
        selected.extend(["reboot_history", "system_journal_recent", "kernel_oom"])
    if _has_any_device_diagnostic_hint(question, _DEVICE_DIAGNOSTIC_MEMORY_HINTS):
        selected.extend(["memory", "kernel_oom"])
    if _has_any_device_diagnostic_hint(question, _DEVICE_DIAGNOSTIC_DISK_HINTS):
        selected.append("disk")
    if has_network_hint or _has_any_device_diagnostic_hint(question, _DEVICE_DIAGNOSTIC_CAUSE_HINTS):
        selected.extend(_DEVICE_DIAGNOSTIC_NETWORK_COMMAND_KEYS)

    deduped: list[str] = []
    for key in selected:
        if key not in deduped:
            deduped.append(key)
    return deduped


_DEVICE_LED_LOG_HINTS = ("led", "엘이디")


_DEVICE_LOG_HINTS = ("로그", "log")


_DEVICE_LED_LOG_INVESTIGATION_HINTS = (
    "이상",
    "문제",
    "조사",
    "분석",
    "확인",
    "찾아",
    "있을까",
    "있나",
    "있어",
    "원인",
    "전원오프",
    "전원 오프",
    "오프상태",
)


def _extract_led_log_date(question: str) -> tuple[str, bool]:
    """분류와 실제 로그 조회 모두 장비 번호(MB2-1218)를 날짜로 해석하지 않는다."""
    return _extract_log_date_with_presence(_DEVICE_NAME_TOKEN_PATTERN.sub(" ", question))


def _is_device_led_log_analysis_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_spaces(question).lower()
    if not normalized:
        return False
    resolved_device_name = str(device_name or _extract_device_name_scope(question) or "").strip()
    if not resolved_device_name:
        return False
    has_led_hint = any(hint in normalized for hint in _DEVICE_LED_LOG_HINTS)
    has_log_hint = any(hint in normalized for hint in _DEVICE_LOG_HINTS)
    has_investigation_hint = any(hint in normalized for hint in _DEVICE_LED_LOG_INVESTIGATION_HINTS)
    try:
        _, has_requested_date = _extract_led_log_date(question)
    except ValueError:
        has_requested_date = False
    return bool(has_led_hint and (has_log_hint or (has_requested_date and has_investigation_hint)))


_DEVICE_STATUS_HINTS = (
    "장비 상태",
    "장비 연결 상태",
    "장비연결상태",
    "연결 상태",
    "연결상태",
    "상태 점검",
    "장비 점검",
    "전체 상태",
    "종합 상태",
    "health check",
    "healthcheck",
    "헬스 체크",
    "헬스체크",
)


_DEVICE_PM2_HINTS = ("pm2",)


_DEVICE_MEMORY_PATCH_HINTS = (
    "메모리 패치",
    "메모리패치",
    "memory patch",
)


_DEVICE_MEMORY_PATCH_BLOCKING_HINTS = (
    "방법",
    "어떻게",
    "확인 방법",
    "문제 확인",
    "가이드",
    "설명",
    "뭐야",
    "무엇",
    "왜",
)


_DEVICE_CAPTUREBOARD_HINTS = (
    "캡처보드",
    "캡쳐보드",
    "captureboard",
    "capture board",
)


_DEVICE_LED_HINTS = ("led", "엘이디")


_DEVICE_REMOTE_ACCESS_HINTS = (
    "ssh",
    "원격 접속",
    "원격접속",
    "원격 연결",
    "원격연결",
    "원격 진단",
    "원격진단",
    "원격 접근",
    "원격접근",
    "방화벽",
)


_DEVICE_REMOTE_ACCESS_ACTION_HINTS = (
    "ping",
    "핑",
    "확인",
    "점검",
    "체크",
    "테스트",
)


_DEVICE_REMOTE_ACCESS_FAILURE_HINTS = (
    "안 돼",
    "안되",
    "안 돼서",
    "안돼서",
    "안 됨",
    "안됨",
    "불가",
    "실패",
    "막혀",
    "닫혀",
    "접속 안",
    "연결 안",
    "안 열",
    "안열",
    "못 붙",
    "못붙",
)


_DEVICE_LED_PATTERN_EXPLAIN_HINTS = (
    "증상",
    "패턴",
    "의미",
    "뜻",
    "무슨 상태",
    "어떤 상태",
    "어떨 때",
    "언제",
    "왜",
    "원인",
    "나타나",
    "나와",
    "설명",
)


_DEVICE_LED_COLOR_HINTS = (
    "초록불",
    "녹색불",
    "빨간불",
    "적색불",
    "파란불",
    "청색불",
    "초록",
    "녹색",
    "빨강",
    "빨간",
    "적색",
    "파랑",
    "파란",
    "청색",
    "깜빡",
    "깜빡이",
    "blink",
)


_DEVICE_STATUS_ALL_HINTS = (
    *_DEVICE_STATUS_HINTS,
    *_DEVICE_PM2_HINTS,
    *_DEVICE_MEMORY_PATCH_HINTS,
    *_DEVICE_CAPTUREBOARD_HINTS,
    *_DEVICE_LED_HINTS,
)


def _contains_hint(text: str, hints: tuple[str, ...]) -> bool:
    normalized = str(text or "").strip()
    lowered = normalized.lower()
    return any(hint in normalized or hint in lowered for hint in hints)


def _extract_device_name_for_status_probe(question: str) -> str | None:
    normalized = _normalize_device_question(question)
    extracted = _extract_device_name_scope(normalized)
    if extracted and _contains_hint(normalized, _DEVICE_STATUS_ALL_HINTS):
        return extracted

    matched = _LEADING_DEVICE_COMMAND_PATTERN.search(normalized)
    if not matched:
        return None

    candidate = " ".join(str(matched.group(1) or "").split()).strip()
    remainder = " ".join(str(matched.group(2) or "").split()).strip()
    if not candidate or not _contains_hint(remainder, _DEVICE_STATUS_ALL_HINTS):
        return None
    return candidate


def _extract_device_name_for_remote_access_probe(question: str) -> str | None:
    normalized = _normalize_device_question(question)
    extracted = _extract_device_name_scope(normalized)
    if extracted and _contains_hint(normalized, _DEVICE_REMOTE_ACCESS_HINTS):
        return extracted

    matched = _LEADING_DEVICE_COMMAND_PATTERN.search(normalized)
    if not matched:
        return None

    candidate = " ".join(str(matched.group(1) or "").split()).strip()
    remainder = " ".join(str(matched.group(2) or "").split()).strip()
    if not candidate or not _contains_hint(remainder, _DEVICE_REMOTE_ACCESS_HINTS):
        return None
    return candidate


def _is_device_pm2_probe_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_status_probe(normalized) or "").strip()
    return bool(resolved_device_name and _contains_hint(normalized, _DEVICE_PM2_HINTS))


def _is_device_memory_patch_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(
        device_name or _extract_device_name_scope(normalized) or _extract_device_name_for_status_probe(normalized) or ""
    ).strip()
    if not resolved_device_name or not _contains_hint(normalized, _DEVICE_MEMORY_PATCH_HINTS):
        return False
    return not _contains_hint(normalized, _DEVICE_MEMORY_PATCH_BLOCKING_HINTS)


def _is_device_captureboard_probe_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_status_probe(normalized) or "").strip()
    return bool(resolved_device_name and _contains_hint(normalized, _DEVICE_CAPTUREBOARD_HINTS))


def _is_device_led_probe_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_status_probe(normalized) or "").strip()
    return bool(resolved_device_name and _contains_hint(normalized, _DEVICE_LED_HINTS))


def _is_device_led_pattern_help_request(question: str) -> bool:
    normalized = _normalize_device_question(question)
    if not normalized:
        return False
    has_led_context = _contains_hint(normalized, _DEVICE_LED_HINTS) or _contains_hint(normalized, _DEVICE_LED_COLOR_HINTS)
    if not has_led_context:
        return False
    return _contains_hint(normalized, _DEVICE_LED_PATTERN_EXPLAIN_HINTS)


def _is_device_remote_access_probe_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_remote_access_probe(normalized) or "").strip()
    if not resolved_device_name:
        return False
    if not _contains_hint(normalized, _DEVICE_REMOTE_ACCESS_HINTS):
        # '핑크바코드'와 ping 장애 설명은 제외하고 장비명 + ping 단축 명령만 받는다.
        return _contains_hint(normalized, ("ping", "핑")) and is_explicit_device_command(
            question, "device_remote_access_probe",
        )
    return _contains_hint(normalized, _DEVICE_REMOTE_ACCESS_ACTION_HINTS) or _contains_hint(
        normalized,
        _DEVICE_REMOTE_ACCESS_FAILURE_HINTS,
    )


def _is_device_status_probe_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_status_probe(normalized) or "").strip()
    if not resolved_device_name:
        return False
    if (
        _is_device_pm2_probe_request(normalized, resolved_device_name)
        or _is_device_captureboard_probe_request(normalized, resolved_device_name)
        or _is_device_led_probe_request(normalized, resolved_device_name)
    ):
        return False
    return _contains_hint(normalized, _DEVICE_STATUS_HINTS)


_UPDATE_HINTS = (
    "업데이트",
    "update",
    "upgrade",
    "패치",
)


_UPDATE_STATUS_HINTS = (
    "상태",
    "현황",
    "확인",
    "체크",
)


_GENERIC_DEVICE_HINTS = (
    "장비",
    "device",
)


_BOX_UPDATE_HINTS = (
    "박스",
    "box",
    "mommybox-v2",
    "momybox-v2",
    "mommybox",
    "momybox",
)


_AGENT_UPDATE_HINTS = (
    "에이전트",
    "agent",
    "mommybox-v2-agent",
    "momybox-v2-agent",
    "mommybox-agent",
    "momybox-agent",
)


_POWER_HINTS = (
    "전원",
    "power",
)


_POWER_OFF_HINTS = (
    "장비 종료",
    "장비종료",
    "전원 종료",
    "전원종료",
    "전원 꺼",
    "전원꺼",
    "전원 끄기",
    "전원 꺼줘",
    "꺼버려",
    "power off",
    "poweroff",
    "shutdown",
)


def _split_device_command(question: str) -> tuple[str | None, str]:
    """장비명은 원문 대소문자를 보존하고 명령만 소문자로 맞춘다. 복수 대상은 거부한다."""
    text = _normalize_spaces(question)
    target = _DEVICE_NAME_TOKEN_PATTERN.search(text)
    if not target or _DEVICE_NAME_TOKEN_PATTERN.search(text, target.end()):
        return None, ""
    # 장비명이 문장 한가운데 있는 경우 앞뒤를 이어 붙여 새 명령을 만들지 않는다.
    before = text[:target.start()].strip()
    after = text[target.end():].strip()
    if before in {"", "장비명", "장비명:", "장비명="}:
        return target.group(1), after.lower()
    if after:
        return None, ""
    return target.group(1), before.lower()


# 전달 완료 영수증을 받는 세 작업만 이 목록을 공유한다.
DEVICE_CHANGE_COMMANDS = {
    "device_power_off": r"(?:장비\s*종료|(?:장비\s*)?전원(?:을)?\s*(?:종료|끄기|꺼(?:버려)?)|power\s*off|shutdown)",
    "device_box_update": r"(?:장비|(?:마미)?박스|box|mommybox(?:-v2)?|device)\s*(?:업데이트|패치|update|upgrade)",
    "device_agent_update": r"(?:에이전트|agent|mommybox(?:-v2)?-agent)\s*(?:업데이트|패치|update|upgrade)",
}


# SSH를 여는 조회도 명시적 작업이다. 후보를 넓게 찾는 힌트와 달리 명령 전체를 확인한다.
# 네트워크 진단과 상태 점검만 날짜별 로그를 읽는다. 현재 상태만 수집하는 진단에
# 과거 날짜가 붙으면 조회 조건을 버리고 SSH를 열지 않도록 명령에서 제외한다.
_OPTIONAL_DAY = r"(?:(?:오늘|어제|그제|\d{4}-\d{2}-\d{2})\s+)?"
_OPTIONAL_TODAY = r"(?:오늘\s+)?"
_CHECK = r"(?:확인|점검|테스트|체크)"
_COMPONENT_PROBE = rf"\s*(?:상태(?:\s*{_CHECK})?|{_CHECK})"
_DEVICE_COMMAND_PATTERNS = {
    **DEVICE_CHANGE_COMMANDS,
    "device_voice_change": (
        r"(?:장비\s*)?(?:(?:기존\s+)?(?:귀여운|진지한)\s+)?음성(?:으로|을)?\s*"
        r"(?:바꿔|변경|설정|적용|전환)"
    ),
    "device_memory_patch": r"(?:pm2\s*)?(?:메모리\s*패치|memory patch)",
    "device_diagnostic_analysis": (
        rf"(?:{_OPTIONAL_DAY}네트워크|{_OPTIONAL_TODAY}(?:앱|시스템|메모리|디스크))\s*진단"
    ),
    "device_diagnostic_snapshot": _OPTIONAL_TODAY + r"진단\s*시작",
    "device_status_probe": _OPTIONAL_DAY + r"(?:" + "|".join(_DEVICE_STATUS_HINTS) + r")(?:\s*확인)?",
    "device_update_status": (
        r"(?:(?:장비|박스|에이전트)\s*)?(?:업데이트|update)\s*"
        r"(?:(?:상태|현황)(?:\s*확인)?|확인|체크)"
    ),
    "device_audio_probe": rf"(?:장비\s*)?(?:소리|오디오|사운드|스피커|음량|볼륨)(?:\s*출력)?\s*{_CHECK}",
    "device_remote_access_probe": (
        rf"(?:(?:원격\s*(?:접속|연결)|ssh(?:\s*연결)?)\s*)?(?:ping|핑)(?:\s*{_CHECK})?"
        rf"|(?:원격 접속|ssh 연결)\s*{_CHECK}"
    ),
    "device_pm2_probe": r"pm2" + _COMPONENT_PROBE,
    "device_captureboard_probe": r"(?:캡[처쳐]보드|capture\s*board)" + _COMPONENT_PROBE,
    "device_led_probe": r"(?:led|엘이디)" + _COMPONENT_PROBE,
}
DEVICE_COMMANDS = frozenset(_DEVICE_COMMAND_PATTERNS) | {DEVICE_SCANNER_ABI_PATCH_ROUTE}
_DEVICE_COMMAND = re.compile(
    "(?:" + "|".join(f"(?P<{route}>{pattern})" for route, pattern in _DEVICE_COMMAND_PATTERNS.items())
    + ")" + COMMAND_SUFFIX
)


def _parse_device_command(question: str) -> tuple[str, str] | None:
    """분류, 실행과 전달 확인이 같은 문법으로 단일 작업과 대상을 확인한다."""
    device, command = _split_device_command(question)
    if not device or not DEVICE_OPERATION_TARGET_PATTERN.fullmatch(device):
        return None
    match = _DEVICE_COMMAND.fullmatch(command)
    if not match or not match.lastgroup:
        return None
    return match.lastgroup, device


def device_command_target(question: str, operation: str) -> str | None:
    """단일 장비와 명령이 모두 일치해야 실행부와 영수증 검사에 정확한 대상을 넘긴다."""
    if operation == DEVICE_SCANNER_ABI_PATCH_ROUTE:
        return scanner_patch_target(question)
    parsed = _parse_device_command(question)
    return parsed[1] if parsed and parsed[0] == operation else None


def is_explicit_device_command(question: str, operation: str) -> bool:
    return device_command_target(question, operation) is not None


def _extract_device_name_for_update(question: str) -> str | None:
    normalized = _normalize_device_question(question)
    extracted = _extract_device_name_scope(normalized)
    if extracted and _contains_hint(normalized, _UPDATE_HINTS + _UPDATE_STATUS_HINTS):
        return extracted

    matched = _LEADING_DEVICE_COMMAND_PATTERN.search(normalized)
    if not matched:
        return None

    candidate = " ".join(str(matched.group(1) or "").split()).strip()
    remainder = " ".join(str(matched.group(2) or "").split()).strip()
    if not candidate or not _contains_hint(remainder, _UPDATE_HINTS + _UPDATE_STATUS_HINTS):
        return None
    return candidate


def _is_device_update_status_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_update(normalized) or "").strip()
    if not resolved_device_name:
        return False
    return _contains_hint(normalized, _UPDATE_HINTS) and _contains_hint(normalized, _UPDATE_STATUS_HINTS)


def _is_device_agent_update_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_update(normalized) or "").strip()
    if not resolved_device_name or _is_device_update_status_request(normalized, resolved_device_name):
        return False
    return _contains_hint(normalized, _UPDATE_HINTS) and _contains_hint(normalized, _AGENT_UPDATE_HINTS)


def _is_device_box_update_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    resolved_device_name = str(device_name or _extract_device_name_for_update(normalized) or "").strip()
    if not resolved_device_name or _is_device_update_status_request(normalized, resolved_device_name):
        return False
    if _contains_hint(normalized, _AGENT_UPDATE_HINTS):
        return False
    return _contains_hint(normalized, _UPDATE_HINTS) and (
        _contains_hint(normalized, _BOX_UPDATE_HINTS)
        or _contains_hint(normalized, _GENERIC_DEVICE_HINTS)
    )


def _is_device_power_off_request(question: str, device_name: str | None = None) -> bool:
    normalized = _normalize_device_question(question)
    matched = _LEADING_DEVICE_COMMAND_PATTERN.search(normalized)
    leading_device_name = " ".join(str(matched.group(1) or "").split()).strip() if matched else ""
    resolved_device_name = str(
        device_name
        or _extract_device_name_scope(normalized)
        or leading_device_name
        or _extract_device_name_for_update(normalized)
        or ""
    ).strip()
    if not resolved_device_name:
        return False
    if (
        _is_device_update_status_request(normalized, resolved_device_name)
        or _is_device_agent_update_request(normalized, resolved_device_name)
        or _is_device_box_update_request(normalized, resolved_device_name)
    ):
        return False
    if _contains_hint(normalized, _POWER_OFF_HINTS):
        return True
    return _contains_hint(normalized, _POWER_HINTS) and (
        "꺼" in normalized
        or "끄" in normalized
        or "종료" in normalized
        or "off" in normalized.lower()
    )


_DEVICE_VOICE_CHANGE_HINTS = ("바꿔", "바꾸", "변경", "설정", "적용", "전환")


# 음성 목록은 장비명 없이 조회하지만 MDA 설정값까지 노출하는 전용 작업이다.
# 명령 전체를 확인해 목록이 언급된 설명 요청, 인용이나 취소는 일반 질문으로 남긴다.
_DEVICE_VOICE_CATALOG_COMMAND = re.compile(
    r"(?:장비\s*)?(?:지원\s*음성(?:\s*목록)?|음성\s*(?:(?:세트\s*)?(?:목록|종류)"
    r"|선택지|스캔\s*명령어?|명령어))(?:을|를)?(?:\s*(?:조회|확인|알려|보여))?"
    + COMMAND_SUFFIX
)


def _is_device_voice_change_request(question: str) -> bool:
    text = " ".join(str(question or "").split())
    return "음성" in text and any(hint in text for hint in _DEVICE_VOICE_CHANGE_HINTS)


def _is_device_voice_catalog_request(question: str) -> bool:
    return _DEVICE_VOICE_CATALOG_COMMAND.fullmatch(_normalize_spaces(question)) is not None


def match_device_read_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """외부 조회 없이 API 전환 가능한 장비 read-only route만 고른다."""

    question = request.question
    device_name = _resolve_device_name(request)
    # 실제 장비 접속이 필요한 진단·상태 probe는 이 matcher에 넣지 않는다.
    if _is_device_led_log_analysis_request(
        question,
        device_name=device_name,
    ):
        return "device_led_log_analysis"
    if _is_device_led_pattern_help_request(question):
        return "device_led_pattern_guide"
    return None


def _resolve_device_name(request: CompanyAssistantRequest) -> str:
    metadata_name = (
        request.metadata.get("device_name")
        or request.metadata.get("deviceName")
    )
    return str(
        metadata_name or _extract_device_name_scope(request.question) or ""
    ).strip()


_OPERATIONS_ROUTE_GROUP = "operations"


def match_device_operation_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """operations stage에서 기존 Slack matcher 결과를 그대로 반환한다."""

    return match_device_operation_candidate_route(request)


def match_device_operation_candidate_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """안내 질문도 포함해 guard가 선점할 operation 후보만 분류한다."""

    route_group = str(
        request.metadata.get("route_group") or ""
    ).strip()
    if route_group != _OPERATIONS_ROUTE_GROUP:
        return None

    operation_action = request.metadata.get("operation_action")
    if _has_device_operation_delivery_action(operation_action):
        # 전달 receipt가 변조됐더라도 자연어 update matcher로 다시 내려가
        # 장비 명령을 재실행하지 않는다. 상세 형식은 handler에서 fail-closed한다.
        return DEVICE_OPERATION_DELIVERY_ACTION
    if operation_action is not None:
        # 다른 버튼이나 전달 확인의 본문에는 과거 장비 명령이 남아 있을 수 있다.
        if operation_action == {"name": DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION}:
            return "device_diagnostic_followup"
        return None

    question = request.question
    if _is_device_scanner_abi_patch_intent(question):
        # 다른 장비 mutation과 섞인 문장도 일부 실행하지 않도록 가장 먼저
        # 전용 route에 격리하고 exact parser에서 전체 문장을 거부한다.
        return DEVICE_SCANNER_ABI_PATCH_ROUTE
    # 완결된 명령에 포함된 '장비명'과 '패치' 같은 단어가 다른 작업의 힌트가
    # 되거나 이전 진단 결과가 새 장비 지시를 덮어쓰지 않도록 먼저 확정한다.
    if parsed := _parse_device_command(question):
        return parsed[0]
    if _is_device_voice_catalog_request(question):
        return "device_voice_catalog"
    structured_device_name = _extract_device_name_scope(question)
    diagnostic_device_name = (
        _extract_device_name_for_diagnostic_start(question)
        or structured_device_name
    )
    update_device_name = (
        _extract_device_name_for_update(question) or structured_device_name
    )
    audio_device_name = (
        _extract_device_name_for_audio_probe(question)
        or structured_device_name
    )
    remote_access_device_name = (
        _extract_device_name_for_remote_access_probe(question)
        or structured_device_name
    )
    status_device_name = (
        _extract_device_name_for_status_probe(question)
        or structured_device_name
    )

    if _is_device_voice_change_request(question):
        # 기존 Slack은 음성 변경을 LED read assistant보다 먼저 처리했다.
        # 혼합 문장도 local mutation으로 새지 않고 operations가 소유한다.
        return "device_voice_change"

    # 기존 read-only LED 로그/패턴 안내를 live component probe가 선점하면
    # S3 근거와 가이드 대신 장비 SSH를 실행하므로 명시적으로 넘긴다.
    if _is_device_led_log_analysis_request(
        question,
        device_name=structured_device_name,
    ) or _is_device_led_pattern_help_request(question):
        return None

    # 구체적인 mutation과 component probe를 generic 상태보다 먼저 판정한다.
    if _has_device_diagnostic_start_hint(question) and not (
        diagnostic_device_name
    ):
        # Slack 로컬도 진단 의도만 있으면 route가 장비명 보강 안내를 맡았다.
        return "device_diagnostic_snapshot"
    if _is_device_diagnostic_start_request(
        question,
        device_name=diagnostic_device_name,
    ):
        return "device_diagnostic_snapshot"
    if _is_device_update_status_request(
        question,
        device_name=update_device_name,
    ):
        return "device_update_status"
    if _is_device_box_update_request(
        question,
        device_name=update_device_name,
    ):
        return "device_box_update"
    if _is_device_agent_update_request(
        question,
        device_name=update_device_name,
    ):
        return "device_agent_update"
    if _is_device_power_off_request(
        question,
        device_name=update_device_name,
    ):
        # 기존 Slack은 업데이트 뒤, audio/status probe보다 전원 종료를
        # 먼저 판정했다. 혼합 문장도 같은 장비 명령을 고른다.
        return "device_power_off"
    if _is_device_audio_probe_request(
        question,
        device_name=audio_device_name,
    ):
        return "device_audio_probe"
    if _is_device_remote_access_probe_request(
        question,
        device_name=remote_access_device_name,
    ):
        return "device_remote_access_probe"
    if _is_device_memory_patch_request(
        question,
        device_name=status_device_name,
    ):
        return "device_memory_patch"
    if _is_device_pm2_probe_request(
        question,
        device_name=status_device_name,
    ):
        return "device_pm2_probe"
    if _is_device_captureboard_probe_request(
        question,
        device_name=status_device_name,
    ):
        return "device_captureboard_probe"
    if _is_device_led_probe_request(
        question,
        device_name=status_device_name,
    ):
        return "device_led_probe"
    # 명시 네트워크의 연결 상태는 generic 상태 요약 대신 이력 분석으로 보낸다.
    # 위의 PM2/캡처보드/LED 전용 probe와 아래의 기존 진단 thread 우선순위는 유지한다.
    if not _has_device_diagnostic_network_hint(question) and _is_device_status_probe_request(
        question,
        device_name=status_device_name,
    ):
        return "device_status_probe"
    if _is_device_diagnostic_followup_request(request):
        # 기존 Slack도 명시 장비 operation을 모두 판정한 뒤 저장된 진단
        # snapshot을 일반 thread 후속 질문의 근거로 사용했다.
        return "device_diagnostic_followup"
    if (
        _is_device_diagnostic_freeform_request(
            question,
            device_name=(
                _extract_device_name_for_diagnostic_freeform(question)
                or structured_device_name
            ),
        )
    ):
        return "device_diagnostic_analysis"
    return None


def _has_device_operation_delivery_action(value: Any) -> bool:
    """동일 이름의 malformed action도 자연어 mutation보다 먼저 격리한다."""

    return bool(
        isinstance(value, Mapping)
        and value.get("name") == DEVICE_OPERATION_DELIVERY_ACTION
    )


def _is_device_diagnostic_followup_request(
    request: CompanyAssistantRequest,
) -> bool:
    if not str(request.question or "").strip():
        return False
    # Slack 로컬은 thread key에 저장된 snapshot이 있으면 요청자 구분 없이
    # 후속 질문에 재사용했다. API matcher도 전달된 thread 시작 문맥만 본다.
    return any(
        _has_device_diagnostic_start_hint(str(entry.get("text") or ""))
        for entry in request.context_entries
        if isinstance(entry, dict)
    )
