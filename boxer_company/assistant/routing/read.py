"""Slack과 API가 공유하는 provider-free 회사 read 분류 정본이다.

이 모듈은 질문 분류와 transport source 검증만 수행한다. DB, S3, MDA,
SSH, Redis, Google, LLM provider를 import하거나 실행하지 않는다.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import date, datetime
from typing import Any
from urllib.parse import urlsplit

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.prompt_security import is_prompt_exfiltration_attempt
from boxer_company.assistant.routing.common import (
    _COMPACT_MMDD_PATTERN,
    _COMPACT_YYMMDD_PATTERN,
    _COMPACT_YYYYMMDD_PATTERN,
    _KOREAN_MD_PATTERN,
    _KOREAN_YMD_PATTERN,
    _LEADING_HOSPITAL_KEYWORD_SCOPE_PATTERN,
    _NUMERIC_MD_DASH_PATTERN,
    _NUMERIC_MD_PATTERN,
    _NUMERIC_YMD_PATTERN,
    _YEAR_ONLY_PATTERN,
    COMMAND_SUFFIX,
    AssistantRequestScope,
    AssistantRequestScopeMismatch,
    _current_local_date,
    _extract_barcode,
    _extract_device_name_scope,
    _extract_hospital_room_scope,
    _extract_log_date_with_presence,
    _extract_relative_day_offset,
    _has_recording_failure_analysis_hints,
    _is_barcode_log_analysis_request,
    _is_recording_failure_analysis_request,
    _normalize_spaces,
    _normalize_year,
    _parse_explicit_date_expression,
    has_room_number_list,
    is_explicit_location,
    remove_command_location,
    resolve_assistant_request_scope,
    window_assistant_context_entries,
)
from boxer_company.assistant.routing.devices import (
    DEVICE_COMMANDS,
    _extract_device_name_for_diagnostic_freeform,
    _has_device_diagnostic_start_hint,
    _is_device_diagnostic_freeform_request,
    _select_device_diagnostic_followup_command_keys,
    _split_device_command,
    is_explicit_device_command,
    match_device_read_route,
)
from boxer_company.assistant.routing.files import (
    _is_recording_streaming_restore_request,
    is_recording_recovery_guide,
)
from boxer_company.assistant.routing.knowledge import (
    _request_context_text,
    looks_like_barcode_policy_question,
    looks_like_notion_playbook_followup,
    looks_like_notion_playbook_question,
    match_notion_playbook_route,
)
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.assistant.routing.private import (
    _is_barcode_pink_classification_reason_request,
    _is_barcode_validation_status_request,
    _should_analyze_app_user_baby_selection,
    _should_lookup_barcode,
)
from boxer_company.assistant.transport_contracts import (
    _looks_like_company_notion_search,
)
from boxer_company.config import settings as cs
from boxer_company.config.deployment import (
    get_deployment_profile,
    report_local_datetime,
)
from boxer_company.recordings.query_dates import (
    _RELATIVE_DAY_PATTERN,
    recording_count_dates,
)
from boxer_company.recordings.reports.options import has_recordings_report_options
from boxer_company.recordings.reports.trend_query import (
    has_recordings_trend_intent,
    is_bare_recordings_trend_request,
    strip_recordings_export_words,
)

COMMON_API_BARCODE_QUERY_ROUTES = frozenset(
    {
        "barcode_video_count",
        "baby_ai_list",
        "barcode_baby_ai_list",
        "barcode_video_info",
        "barcode_video_list",
        "barcode_video_length",
        "barcode_all_recorded_dates",
    }
)
BARCODE_TIMELINE_ROUTES = frozenset(
    {
        "barcode last recordedAt",
        "barcode recordedAt-on-date",
    }
)
WEEKLY_RECORDINGS_SUMMARY_ROUTE = "weekly_recordings_summary"

_USAGE_HELP_PATTERN = re.compile(
    r"^(?:사용법|사용 방법|도움말|help|헬프|명령어(?:\s*목록)?)\s*"
    r"(?:알려줘|보여줘|안내해줘)?$",
    re.IGNORECASE,
)

_CAPTURE_HINT_TOKENS = (
    "캡처",
    "capture",
    "captures",
    "capturedat",
    "스냅샷",
    "snapshot",
)
_BABY_AI_HINT_TOKENS = (
    "베이비매직",
    "babymagic",
    "baby magic",
    "baby_ai",
    "baby ai",
)
_HOSPITAL_QUERY_HINT_TOKENS = (
    "병원 조회",
    "병원 목록",
    "병원 개수",
    "병원 몇",
    "병원 수",
    "병원 있나",
    "병원 있는지",
    "병원 유무",
    "병원 생성일",
    "병원 생성연도",
    "생성된 병원",
    "hospitals",
)
_ROOMS_QUERY_HINT_TOKENS = (
    "병실 조회",
    "병실 목록",
    "병실 개수",
    "병실 몇",
    "병실 수",
    "병실 있나",
    "병실 있는지",
    "병실 유무",
    "진료실 조회",
    "진료실 목록",
    "진료실 개수",
    "진료실 몇",
    "진료실 수",
    "진료실 있나",
    "진료실 있는지",
    "hospital_rooms",
)
_DEVICE_QUERY_HINT_TOKENS = (
    "장비 조회",
    "장비 목록",
    "장비 개수",
    "장비 몇",
    "장비 수",
    "장비 있나",
    "장비 있는지",
    "장비 유무",
    "장비 상태",
    "장비상태",
    "장비 정보",
    "장비정보",
    "장비상세",
    "장비명",
    "devices",
    "devicename",
)
_HOSPITAL_SEQ_PATTERN = re.compile(
    r"(?:hospitalseq|병원seq)\s*[:=]?\s*(\d+)", re.IGNORECASE
)
_HOSPITAL_ROOM_SEQ_PATTERN = re.compile(
    r"(?:hospitalroomseq|hospital_room_seq|병실seq)\s*[:=]?\s*(\d+)",
    re.IGNORECASE,
)
_DEVICE_SEQ_PATTERN = re.compile(
    r"(?:deviceseq|device_seq|device\s*seq|장비seq)\s*[:=]?\s*(\d+)",
    re.IGNORECASE,
)
_DEVICE_STATUS_PATTERN = re.compile(
    r"(?:장비\s*상태|장비status|device\s*status|status)\s*[:=]?\s*([A-Za-z_]+)",
    re.IGNORECASE,
)
_ACTIVE_FLAG_PATTERN = re.compile(
    r"(?:activeflag|활성\s*flag)\s*[:=]?\s*([01])", re.IGNORECASE
)
_INSTALL_FLAG_PATTERN = re.compile(
    r"(?:installflag|설치\s*flag)\s*[:=]?\s*([01])", re.IGNORECASE
)
_BARE_YEAR_ONLY_PATTERN = re.compile(
    r"(?<![A-Za-z0-9])(20\d{2}|19\d{2})(?![A-Za-z0-9])"
)
_LEADING_HOSPITAL_SCOPE_PATTERN = re.compile(
    r"^\s*(.+?)\s+(?:(?:초음파\s*)?영상|비디오|동영상|녹화|캡처|"
    r"스냅샷|병원|병실|진료실)(?:\s|$)",
    re.IGNORECASE,
)
# 병원 약칭과 따로 쓴 상대일만 제외한다. '오늘병원'에서 '오늘'을 떼어내지 않는다.
_LOCATION_DAY = re.compile(rf"(?<!\w)(?:{_RELATIVE_DAY_PATTERN.pattern})(?:은|는|에|도)?(?!\w)", re.IGNORECASE)
_LEADING_HOSPITAL_SCOPE_QUESTION_TOKENS = (
    "모션감지",
    "모션 감지",
    "종료스캔",
    "종료 스캔",
    "녹화 취소",
    "취소 음성",
    "안내 음성",
    "왜",
    "원인",
    "이유",
    "어떻게",
    "나와",
)
_LEADING_HOSPITAL_SCOPE_QUESTION_ENDINGS = (
    "하면",
    "돼",
    "되나",
    "되나요",
    "맞아",
    "맞나요",
    "있어",
    "있나",
)


def _has_relative_date_token(text: str, lowered: str) -> bool:
    return _extract_relative_day_offset(text, lowered) is not None


def _extract_log_date(question: str) -> str:
    parsed_date, _ = _extract_log_date_with_presence(question)
    return parsed_date


def _extract_year_filter(question: str) -> int | None:
    text = (question or "").strip()
    for pattern in (
        _KOREAN_YMD_PATTERN,
        _NUMERIC_YMD_PATTERN,
        _KOREAN_MD_PATTERN,
        _NUMERIC_MD_PATTERN,
        _NUMERIC_MD_DASH_PATTERN,
        _COMPACT_YYYYMMDD_PATTERN,
        _COMPACT_YYMMDD_PATTERN,
    ):
        if pattern.search(text):
            return None

    matched = _YEAR_ONLY_PATTERN.search(text)
    if matched:
        return _normalize_year(int(matched.group(1)))

    bare_year_match = _BARE_YEAR_ONLY_PATTERN.search(text)
    return int(bare_year_match.group(1)) if bare_year_match else None


def _extract_capture_seq_filters(
    question: str,
) -> tuple[int | None, int | None]:
    text = str(question or "").strip()
    hospital_seq_match = _HOSPITAL_SEQ_PATTERN.search(text)
    room_seq_match = _HOSPITAL_ROOM_SEQ_PATTERN.search(text)
    return (
        int(hospital_seq_match.group(1)) if hospital_seq_match else None,
        int(room_seq_match.group(1)) if room_seq_match else None,
    )


def _extract_device_seq_filter(question: str) -> int | None:
    matched = _DEVICE_SEQ_PATTERN.search(str(question or "").strip())
    return int(matched.group(1)) if matched else None


def _extract_device_status_filter(question: str) -> str | None:
    matched = _DEVICE_STATUS_PATTERN.search(str(question or "").strip())
    if not matched:
        return None
    candidate = str(matched.group(1) or "").strip().strip("`'\"")
    return candidate or None


def _extract_device_flag_filters(
    question: str,
) -> tuple[int | None, int | None]:
    text = str(question or "").strip()
    lowered = text.lower()

    active_match = _ACTIVE_FLAG_PATTERN.search(text)
    active_flag = int(active_match.group(1)) if active_match else None
    if active_flag is None:
        if any(token in text for token in ("비활성 장비", "비활성된 장비")) or (
            "inactive device" in lowered
        ):
            active_flag = 0
        elif any(token in text for token in ("활성 장비", "활성된 장비")) or (
            "active device" in lowered
        ):
            active_flag = 1

    install_match = _INSTALL_FLAG_PATTERN.search(text)
    install_flag = int(install_match.group(1)) if install_match else None
    if install_flag is None:
        if any(
            token in text
            for token in (
                "미설치 장비",
                "미설치된 장비",
                "설치 안된 장비",
                "설치 안 된 장비",
            )
        ):
            install_flag = 0
        elif any(token in text for token in ("설치 장비", "설치된 장비")):
            install_flag = 1
    return active_flag, install_flag


def _extract_leading_hospital_scope(question: str) -> str | None:
    text = re.sub(r"<@[^>]+>", " ", str(question or "")).strip()
    match = _LEADING_HOSPITAL_KEYWORD_SCOPE_PATTERN.search(text)
    if not match:
        match = _LEADING_HOSPITAL_SCOPE_PATTERN.search(text)
    if not match:
        return None

    candidate = " ".join(match.group(1).split()).strip().strip("`'\"")
    # 날짜와 영상 수식어만 남는 문장은 병원 약칭이 아니다. 상태 표현을
    # 지우기 전에 검사해 '업로드 실패'가 '업로드'라는 병원으로 바뀌지 않게 한다.
    if has_recording_status_filter(candidate):
        return None
    candidate = re.sub(r"(?<!\d)\d{11}(?!\d)", " ", candidate)
    for pattern in (
        _LOCATION_DAY,
        _YEAR_ONLY_PATTERN,
        _KOREAN_YMD_PATTERN,
        _NUMERIC_YMD_PATTERN,
        _KOREAN_MD_PATTERN,
        _NUMERIC_MD_PATTERN,
        _NUMERIC_MD_DASH_PATTERN,
        _COMPACT_YYYYMMDD_PATTERN,
        _COMPACT_YYMMDD_PATTERN,
        _COMPACT_MMDD_PATTERN,
    ):
        candidate = pattern.sub(" ", candidate)
    candidate = re.sub(
        r"\b(?:개수|갯수|수|몇\s*개|있나|있는지|있어|유무|존재|조회|목록|"
        r"다운로드|다운|원인|분석|실패|로그)\b",
        " ",
        candidate,
        flags=re.IGNORECASE,
    )
    candidate = " ".join(candidate.split()).strip()
    lowered_candidate = candidate.lower()
    if not candidate or re.fullmatch(
        r"(?:전체|전국|모든|하루(?:\s*동안)?|이미|초음파|녹화|촬영|캡처|영상|동영상|비디오|스냅샷)"
        r"(?:한|된)?", candidate,
    ):
        return None
    if any(
        token in candidate
        for token in (
            "fileid",
            "capturedat",
            "hospitalseq",
            "hospitalroomseq",
        )
    ):
        return None
    if any(
        token in candidate
        for token in _LEADING_HOSPITAL_SCOPE_QUESTION_TOKENS
    ):
        return None
    if any(
        lowered_candidate.endswith(ending)
        for ending in _LEADING_HOSPITAL_SCOPE_QUESTION_ENDINGS
    ):
        return None
    if "?" in candidate:
        return None
    return candidate


def _has_recordings_filter_hint(text: str) -> bool:
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    return (
        any(token in text or token in lowered for token in cs.VIDEO_HINT_TOKENS)
        or any(token in text for token in ("초음파", "촬영", "녹화"))
    )


def _is_recordings_filter_query_request(
    question: str,
    *,
    target_date: str | None,
    target_year: int | None,
    hospital_name: str | None,
    room_name: str | None,
    hospital_seq: int | None,
    hospital_room_seq: int | None,
) -> bool:
    if not _has_recordings_filter_hint(question):
        return False
    return any(
        (
            target_year is not None,
            target_date is not None,
            hospital_name,
            room_name,
            hospital_seq is not None,
            hospital_room_seq is not None,
        )
    )


def _is_ultrasound_capture_filter_query_request(
    question: str,
    *,
    barcode: str | None,
    target_date: str | None,
    target_year: int | None,
    hospital_name: str | None,
    room_name: str | None,
    hospital_seq: int | None,
    hospital_room_seq: int | None,
) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    has_capture_hint = any(
        token in text for token in _CAPTURE_HINT_TOKENS
    ) or any(token in lowered for token in _CAPTURE_HINT_TOKENS)
    if not has_capture_hint:
        return False
    return any(
        (
            barcode,
            target_date is not None,
            target_year is not None,
            hospital_name,
            room_name,
            hospital_seq is not None,
            hospital_room_seq is not None,
        )
    )


def _is_hospitals_filter_query_request(
    question: str,
    *,
    target_date: str | None,
    target_year: int | None,
    hospital_name: str | None,
    hospital_seq: int | None,
) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    has_hospital_hint = any(
        token in text for token in _HOSPITAL_QUERY_HINT_TOKENS
    ) or "hospital" in lowered
    has_media_hint = any(
        token in text
        for token in (
            "영상",
            "비디오",
            "녹화",
            "recording",
            "캡처",
            "capture",
            "스냅샷",
            "로그",
            "fileid",
            "파일",
        )
    )
    has_scope = any(
        (
            target_date is not None,
            target_year is not None,
            hospital_name,
            hospital_seq is not None,
        )
    )
    return bool(has_scope and has_hospital_hint and not has_media_hint)


def _is_hospital_rooms_filter_query_request(
    question: str,
    *,
    hospital_name: str | None,
    room_name: str | None,
    hospital_seq: int | None,
    hospital_room_seq: int | None,
) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    has_room_hint = any(
        token in text for token in _ROOMS_QUERY_HINT_TOKENS
    ) or "room" in lowered
    has_media_hint = any(
        token in text
        for token in (
            "영상",
            "비디오",
            "녹화",
            "recording",
            "캡처",
            "capture",
            "스냅샷",
            "snapshot",
            "로그",
            "fileid",
            "파일",
        )
    )
    has_scope = any(
        (
            hospital_name,
            room_name,
            hospital_seq is not None,
            hospital_room_seq is not None,
        )
    )
    has_hospital_context = any(
        (
            hospital_name,
            hospital_seq is not None,
            hospital_room_seq is not None,
        )
    )
    return bool(
        has_scope
        and has_hospital_context
        and has_room_hint
        and not has_media_hint
    )


def _is_devices_filter_query_request(
    question: str,
    *,
    device_name: str | None,
    device_seq: int | None,
    hospital_name: str | None,
    room_name: str | None,
    hospital_seq: int | None,
    hospital_room_seq: int | None,
    status: str | None,
    active_flag: int | None,
    install_flag: int | None,
) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    has_device_hint = any(
        token in text for token in _DEVICE_QUERY_HINT_TOKENS
    ) or any(
        token in lowered
        for token in ("device", "devices", "devicename", "deviceseq")
    )
    if not has_device_hint and device_name:
        has_device_hint = any(
            token in lowered
            for token in ("정보", "상태", "상세", "세부", "온라인", "ssh")
        )
    has_media_hint = any(
        token in text
        for token in (
            "영상",
            "비디오",
            "녹화",
            "recording",
            "캡처",
            "capture",
            "스냅샷",
            "snapshot",
            "로그",
            "fileid",
            "파일",
            "다운로드",
            "복구",
        )
    ) or bool(re.search(r"\blog\b", lowered))
    has_scope = any(
        (
            device_name,
            device_seq is not None,
            hospital_name,
            room_name,
            hospital_seq is not None,
            hospital_room_seq is not None,
            status,
            active_flag is not None,
            install_flag is not None,
        )
    )
    return bool(has_scope and has_device_hint and not has_media_hint)


def _is_barcode_video_count_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    # '마지막 영상 몇 시야?'의 '몇'을 수량으로 오인하면 시각 조회가 가려진다.
    if re.search(r"몇\s*(?:시|월|일|년)", text) and not re.search(r"몇\s*(?:개|건|편)|[개갯]수", text):
        return False
    has_video_hint = any(
        token in text for token in cs.VIDEO_HINT_TOKENS
    ) or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
    return bool(
        has_video_hint
        and (
            any(token in text for token in cs.VIDEO_COUNT_HINT_TOKENS)
            or "몇" in text
        )
    )


def _is_barcode_video_length_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    has_video_hint = (
        any(token in text for token in cs.VIDEO_HINT_TOKENS)
        or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
        or any(token in text for token in ("녹화", "촬영"))
    )
    return has_video_hint and any(
        token in text
        for token in (
            "길이",
            "재생시간",
            "재생 시간",
            "duration",
            "videoLength",
        )
    )


def _is_barcode_last_recorded_at_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    has_video_hint = (
        any(token in text for token in cs.VIDEO_HINT_TOKENS)
        or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
        or any(token in text for token in ("녹화", "촬영"))
    )
    has_last_hint = any(
        token in text for token in ("마지막", "최근", "최신")
    ) or any(token in lowered for token in ("last", "latest", "recent"))
    if not (has_video_hint and has_last_hint):
        return False
    # "최신 영상은?"도 기존 계약상 마지막 녹화 시점 조회다.
    return True


def _is_barcode_video_recorded_on_date_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    if _is_barcode_last_recorded_at_request(question, barcode):
        return False
    if _is_barcode_video_count_request(question, barcode):
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    has_video_hint = (
        any(token in text for token in cs.VIDEO_HINT_TOKENS)
        or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
        or any(token in text for token in ("녹화", "촬영", "recordedAt"))
    )
    if not has_video_hint:
        return False
    has_explicit_date, _ = _parse_explicit_date_expression(text)
    return has_explicit_date or _has_relative_date_token(text, lowered)


def _is_barcode_all_recorded_dates_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    if _is_barcode_last_recorded_at_request(question, barcode):
        return False
    if _is_barcode_video_recorded_on_date_request(question, barcode):
        return False
    if _is_barcode_video_count_request(question, barcode):
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    has_video_hint = (
        any(token in text for token in cs.VIDEO_HINT_TOKENS)
        or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
        or any(token in text for token in ("녹화", "촬영", "recordedAt"))
    )
    if not has_video_hint:
        return False
    has_all_hint = any(
        token in text for token in ("모든", "전체", "전부", "다")
    ) or any(token in lowered for token in ("all", "entire"))
    has_per_video_hint = any(
        token in text
        for token in (
            "영상별",
            "비디오별",
            "동영상별",
            "녹화별",
            "촬영별",
            "각 영상",
            "각 녹화",
            "각 촬영",
            "영상마다",
            "녹화마다",
        )
    )
    has_date_list_phrase = any(
        token in text
        for token in (
            "날짜 목록",
            "날짜 리스트",
            "일자 목록",
            "일자 리스트",
            "날짜별 목록",
            "일자별 목록",
            "영상 날짜",
            "영상 날짜 목록",
            "영상 날짜별 목록",
            "영상별 날짜",
            "영상별 날짜 목록",
            "비디오 날짜",
            "비디오 날짜 목록",
            "녹화 날짜",
            "녹화 날짜 목록",
            "촬영 날짜",
            "촬영 날짜 목록",
        )
    )
    has_date_hint = any(
        token in text for token in ("날짜", "일자", "목록", "리스트")
    ) or any(token in lowered for token in ("date", "dates", "list"))
    return bool(
        has_date_hint
        and (has_all_hint or has_per_video_hint or has_date_list_phrase)
    )


def _is_barcode_video_list_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    if _is_barcode_video_count_request(question, barcode):
        return False
    if _is_barcode_video_length_request(question, barcode):
        return False
    if _is_barcode_all_recorded_dates_request(question, barcode):
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    has_video_hint = any(
        token in text for token in cs.VIDEO_HINT_TOKENS
    ) or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
    has_list_hint = any(token in text for token in ("목록", "리스트")) or any(
        token in lowered for token in ("list", "items")
    )
    has_all_date_hint = any(
        token in text for token in ("모든", "전체", "전부", "다")
    ) and any(token in text for token in ("날짜", "일자"))
    return bool(has_video_hint and has_list_hint and not has_all_date_hint)


def _is_barcode_video_info_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    if _is_barcode_video_count_request(question, barcode):
        return False
    if _is_barcode_video_length_request(question, barcode):
        return False
    if _is_barcode_all_recorded_dates_request(question, barcode):
        return False
    text = (question or "").strip()
    lowered = text.lower()
    if "로그" in text or re.search(r"\blog\b", lowered):
        return False
    has_video_hint = any(
        token in text for token in cs.VIDEO_HINT_TOKENS
    ) or any(token in lowered for token in cs.VIDEO_HINT_TOKENS)
    return has_video_hint and any(
        token in text for token in ("정보", "상세", "상세정보", "세부", "상태")
    )


def _is_barcode_baby_ai_list_request(
    question: str,
    barcode: str | None,
) -> bool:
    if not barcode:
        return False
    text = (question or "").strip()
    lowered = text.lower()
    has_baby_ai_hint = any(
        token in text for token in _BABY_AI_HINT_TOKENS
    ) or any(token in lowered for token in _BABY_AI_HINT_TOKENS)
    return has_baby_ai_hint and (
        any(token in text for token in ("목록", "리스트", "조회"))
        or any(token in lowered for token in ("list", "items"))
    )


def _is_baby_ai_list_request_without_barcode(
    question: str,
    barcode: str | None,
) -> bool:
    if barcode:
        return False
    return _is_barcode_baby_ai_list_request(question, "without-barcode")


_BARCODE_DATE_EXISTENCE_HINTS = (
    "있어",
    "있나",
    "있는지",
    "있었",
    "유무",
    "여부",
    "존재",
    "됐",
    "되었",
    "된 거",
    "된게",
    "된 게",
    "was recorded",
    "exists",
    "existence",
    "any recording",
    "any video",
)


def match_barcode_query_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """DB/MDA 호출 없이 mutation·PII 경로를 제외해 분류한다."""

    try:
        barcode = resolve_assistant_request_scope(request).barcode
    except AssistantRequestScopeMismatch:
        return None
    question = request.question
    if _is_barcode_pink_classification_reason_request(question, barcode):
        return "barcode_pink_classification_reason"
    if _is_barcode_validation_status_request(question, barcode):
        return "barcode_validation_status"
    if is_recording_recovery_guide(question) or _is_recording_streaming_restore_request(question, barcode):
        return None
    if _is_barcode_video_count_request(question, barcode):
        return "barcode_video_count"
    if _is_baby_ai_list_request_without_barcode(question, barcode):
        return "baby_ai_list"
    if _is_barcode_baby_ai_list_request(question, barcode):
        return "barcode_baby_ai_list"
    if _is_barcode_video_info_request(question, barcode):
        return "barcode_video_info"
    if _is_barcode_video_list_request(question, barcode):
        return "barcode_video_list"
    if _is_barcode_video_length_request(question, barcode):
        return "barcode_video_length"
    if _is_barcode_all_recorded_dates_request(question, barcode):
        return "barcode_all_recorded_dates"
    if _is_barcode_last_recorded_at_request(question, barcode):
        return "barcode last recordedAt"
    if _is_barcode_video_recorded_on_date_request(question, barcode):
        return "barcode recordedAt-on-date"
    return None


def match_common_api_barcode_query_route(
    request: CompanyAssistantRequest,
) -> str | None:
    route = match_barcode_query_route(request)
    return route if route in COMMON_API_BARCODE_QUERY_ROUTES else None


def match_barcode_timeline_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """명시적인 녹화 시점·날짜별 존재 질문만 고른다."""

    route = match_barcode_query_route(request)
    if route == "barcode last recordedAt":
        return route
    if route != "barcode recordedAt-on-date":
        return None
    lowered = request.question.lower()
    if any(
        hint in request.question or hint in lowered
        for hint in _BARCODE_DATE_EXISTENCE_HINTS
    ):
        return route
    return None


_BABY_MAGIC_RESULT_LINK_PATTERN = re.compile(
    r"<(https?://[^>|\s]+)\|([^>]*)>"
)
def is_safe_baby_magic_source_uri(value: object) -> bool:
    """고정 회사 CDN의 credential 없는 HTTPS 객체만 source로 허용한다."""

    normalized = str(value or "").strip()
    if not normalized or any(
        character.isspace()
        or ord(character) < 32
        or character in "<>|\\"
        for character in normalized
    ):
        return False
    try:
        parsed = urlsplit(normalized)
        port = parsed.port
    except ValueError:
        return False
    return bool(
        parsed.scheme.lower() == "https"
        and parsed.hostname is not None
        # arbitrary CDN env는 신뢰하지 않고 배포 국가의 고정 host만 허용한다.
        and parsed.hostname.lower() == (
            urlsplit(get_deployment_profile().cdn_base_url).hostname or ""
        ).lower()
        and port is None
        and parsed.username is None
        and parsed.password is None
        and not parsed.query
        and not parsed.fragment
        and parsed.path not in {"", "/"}
    )


_RECORDINGS_REPORT_DATE_TOKEN = r"(?<!\d)\d{4}[-./]\d{1,2}[-./]\d{1,2}(?!\d)"
_RECORDINGS_REPORT_DATES = re.compile(_RECORDINGS_REPORT_DATE_TOKEN)
_RECORDINGS_REPORT_RANGE = re.compile(
    rf"({_RECORDINGS_REPORT_DATE_TOKEN})\s*(?:~|～|〜|–|—|-|부터|to)\s*"
    rf"({_RECORDINGS_REPORT_DATE_TOKEN})(?:\s*까지)?",
    re.IGNORECASE,
)


def _extract_recordings_report_date_range(question: str) -> tuple[date, date] | None:
    """명시한 두 날짜를 주간으로 바꾸지 않고 양 끝 날짜를 포함해 검증한다."""

    text = str(question or "").replace("`", "")
    dates = _RECORDINGS_REPORT_DATES.findall(text)
    match = _RECORDINGS_REPORT_RANGE.search(text)
    if match is None and len(dates) < 2:
        # 끝 날짜가 빠진 요청을 첫 날짜가 속한 주의 조회로 실행하지 않는다.
        if re.search(rf"{_RECORDINGS_REPORT_DATE_TOKEN}\s*(?:~|～|〜|–|—|부터|to)", text):
            raise ValueError("시작일과 종료일을 YYYY-MM-DD ~ YYYY-MM-DD로 알려줘")
        return None
    if match is None or len(dates) != 2:
        raise ValueError("조회할 기간 하나를 YYYY-MM-DD ~ YYYY-MM-DD로 알려줘")
    try:
        start, end = (
            date(*(int(part) for part in re.split(r"[-./]", value)))
            for value in match.groups()
        )
    except ValueError as exc:
        raise ValueError("날짜 형식을 확인해줘: 실제 존재하는 날짜여야 해") from exc
    if start > end:
        raise ValueError("시작일은 종료일보다 늦을 수 없어")
    # 직전 같은 길이의 기간과 종료일 다음 날을 표현할 수 있어야 한다.
    if (end - start).days + 1 >= start.toordinal() or end == date.max:
        raise ValueError("조회 기간과 비교 기간의 날짜 범위를 확인해줘")
    return start, end


# 날짜 하나는 그 날짜가 포함된 주를 뜻한다. '오늘 영상' 같은 하루 조건을
# 주간 조회로 넓히지 않도록 보고서의 주 단위 표현을 서버와 구버전이 공유한다.
_REPORT_WEEK = re.compile(
    r"(?P<relative>(?:지난|저번|이번)\s*주|전주|금주|\b(?:last|this|current)\s+week\b)"
    r"|주간|주별|일주일|한\s*주|\bweek(?:ly)?\b",
    re.IGNORECASE,
)


def _is_weekly_recordings_report_request(
    question: str,
    *,
    barcode: str | None,
) -> bool:
    """주간·지정 기간 요약을 Slack과 API에서 같은 기준으로 판정한다."""

    if barcode:
        return False
    text = re.sub(r"<@[A-Z0-9]+>", "", question or "").replace("`", "").strip()
    has_trend = has_recordings_trend_intent(text)
    if has_trend:
        # 보고서 엑셀 다운로드를 장비 영상 다운로드 제외어와 구분한다.
        text = strip_recordings_export_words(text)
    if not text:
        return False
    lowered = text.lower()
    has_new_barcode_hint = bool(re.search(r"신규\s*바코드", text))
    has_media_hint = has_new_barcode_hint or any(
        token in text for token in ("초음파", "영상", "비디오", "동영상", "녹화")
    ) or any(token in lowered for token in ("recording", "recordings"))
    has_summary_hint = any(
        token in text
        for token in (
            "현황",
            "요약",
            "리포트",
            "보고",
            "집계",
            "통계",
            "정리",
            "병원별",
            "진료실별",
            "병실별",
        )
    ) or any(
        token in lowered
        for token in ("summary", "report", "overview", "status")
    )
    has_week_hint = _REPORT_WEEK.search(text)
    has_range_hint = bool(_RECORDINGS_REPORT_RANGE.search(text)) or len(
        _RECORDINGS_REPORT_DATES.findall(text)
    ) >= 2 or bool(re.search(rf"{_RECORDINGS_REPORT_DATE_TOKEN}\s*(?:~|～|〜|부터|to)", text))
    # 멘션 뒤 날짜 범위만 적어도 전체 병원·진료실 리포트로 해석한다.
    bare_range = bool(_RECORDINGS_REPORT_RANGE.fullmatch(text)) or (
        has_range_hint
        and re.fullmatch(r"[\s~～〜–—./\-]*", _RECORDINGS_REPORT_DATES.sub("", text)) is not None
    )
    # 기간과 조회 조건만 적은 요청도 같은 리포트로 처리한다.
    has_options = has_recordings_report_options(text)
    # 기간+추이와 연속 감소는 지정 기간 합계와 별개로 주별 분석에 연결한다.
    trend_request = has_trend and (
        has_media_hint or is_bare_recordings_trend_request(text)
        or bool(re.search(r"병원|진료실|병실", text))
    )
    if not (
        bare_range
        or trend_request
        or (has_options and (has_range_hint or has_week_hint))
        or (has_media_hint and has_summary_hint and (has_week_hint or has_range_hint))
    ):
        return False
    return _supports_recordings_report_scope(text, trend=trend_request)


def _supports_recordings_report_scope(text: str, *, trend: bool) -> bool:
    """집계에서 지원하지 않는 지표나 개별 영상 조건을 조용히 버리지 않는다."""
    if "바코드" in re.sub(r"신규\s*바코드", "", text):
        return False
    if re.search(r"매출|방문|예약|환자|가입|유저", text) or has_recording_status_filter(text):
        return False
    # 병원별, 진료실별 집계와 특정 진료실을 지정한 조회를 구분한다.
    # 한 진료실이나 장비에 한정된 요청을 병원 전체 수치로 답하면 안 된다.
    locations = re.sub(r"(?<!\w)(?:병실|진료실|초음파실)\s*(?:별|단위|목록|리스트)", "", text)
    if (
        _ROOM_TERM.search(locations) or _HOSPITAL_SEQ_PATTERN.search(text)
        or _DEVICE_TERM.search(text) or _extract_device_name_scope(text)
    ):
        return False
    # 감소 대상 목록은 집계 결과이며 개별 영상 목록과 구별한다.
    exclusion_text = re.sub(r"목록|리스트", "", text) if trend else text
    lowered = text.lower()
    has_excluded_hint = any(
        token in exclusion_text
        for token in (
            "목록",
            "리스트",
            "상세",
            "길이",
            "재생시간",
            "다운로드",
            "복구",
            "로그",
            "캡처",
            "스냅샷",
        )
    ) or any(
        token in lowered
        for token in (
            "list",
            "detail",
            "download",
            "recover",
            "log",
            "capture",
            "captures",
            "snapshot",
            "duration",
            "fileid",
        )
    )
    return not has_excluded_hint


def _resolve_weekly_recordings_report_question_target_date(
    question: str,
    *,
    explicit_target_date: date | None,
    now: datetime | None = None,
) -> date | None:
    if explicit_target_date is not None:
        return explicit_target_date
    normalized = " ".join(str(question or "").split()).lower()
    if any(
        hint in normalized
        for hint in (
            "이번주",
            "이번 주",
            "금주",
            "this week",
            "current week",
        )
    ):
        return report_local_datetime(now).date()
    return None


def match_weekly_recordings_summary_route(
    request: CompanyAssistantRequest,
) -> str | None:
    try:
        barcode = resolve_assistant_request_scope(request).barcode
    except AssistantRequestScopeMismatch:
        return None
    if _is_weekly_recordings_report_request(
        request.question,
        barcode=barcode,
    ):
        return WEEKLY_RECORDINGS_SUMMARY_ROUTE
    return None


# DB 조건 추출과 바코드 전용 분석의 범위 검사에서 같은 장소 표현을 확인한다.
_LOCATION_END = r"(?=에서|에는|에도|에|의|은|는|이|가|과|와|을|를|만|도|로|\W|$)"
_HOSPITAL_NAME = re.compile(
    r"(?<!\w)([\w-]+(?:병원|의원|클리닉|센터|산부인과)(?:\([^()\n]+\))?)" + _LOCATION_END
)
_HOSPITAL_TERM = re.compile(
    r"병원|의원|클리닉|센터|산부인과|hospitals?|clinics?", re.IGNORECASE
)
# 일반 명칭인 '병실', '진료실'과 위치 필터인 '3진료실', '본동 2층 4진료실'을 구별한다.
_ROOM_NAME = re.compile(
    r"(?<!\w)((?:(?:(?:지하\s*)?\d+\s*층|\w+동)\s+)*"
    r"(?:[\w-]+(?:진료실|초음파실|병실|분만실|수술실|원장실)|\d+호))" + _LOCATION_END
)
# DB에는 층 조건이 없다. 명칭으로 읽지 못한 '제1검사실'이나 별도 층을 놓치면
# 조회가 병원 전체로 확대되므로 스킬을 선택한 뒤에도 이 조건을 확인한다.
_ROOM_DETAIL = re.compile(
    r"\d+\s*층|\d+\s*호(?!출)|초음파실|분만실|수술실|원장실|"
    rf"(?<!\w)(?!(?:병실|진료실){_LOCATION_END})(?:[\w-]{{2,}}|[A-Za-z0-9])실(?=\d|들|{_LOCATION_END})"
)
_ROOM_TERM = re.compile(
    r"병실|진료실|rooms?|방이|방은|" + _ROOM_DETAIL.pattern, re.IGNORECASE
)
_DEVICE_TERM = re.compile(
    r"장비|마미박스|기기|단말|디바이스|devices?|machines?|units?", re.IGNORECASE
)


def has_structured_location_filter(question: str, *, include_device_terms: bool = False) -> bool:
    """병원, 병실, 특정 장비와 필요하면 '이 장비' 같은 장비 지칭도 검사한다."""
    return bool(
        _HOSPITAL_TERM.search(question)
        or _ROOM_TERM.search(question)
        or _DEVICE_SEQ_PATTERN.search(question)
        or _extract_device_name_scope(question)
        or (include_device_terms and _DEVICE_TERM.search(question))
    )


def has_recording_status_filter(question: str) -> bool:
    """일반 목록과 집계는 녹화, 업로드의 성공 여부로 행을 거를 수 없다."""
    # '녹화된 영상' 자체는 조회할 수 있지만 '업로드가 된 영상'은 전송 상태까지 요구한다.
    # 전송과 업로드는 같은 조건으로 검사한다. '이미 녹화된'을 '미녹화'로 오인하지 않도록
    # 접두사 '미' 앞의 단어 경계는 공백을 지우기 전의 질문에서 확인한다.
    # '성공병원'처럼 이름에 포함된 단어는 제외하고, 그 밖의 실제 상태 조건은 유지한다.
    question = _HOSPITAL_NAME.sub(" ", question)
    compact = re.sub(r"\s+", "", question)
    return bool(
        re.search(
            r"성공|실패|누락|안올라간|"
            r"(?:전송|업로드)[이가은는]?(?:안|못)?(?:[되된됐한했]|완료|오류)|"
            r"녹화[이가은는]?(?:완료|오류|안된|되지않)", compact,
        )
        or re.search(
            r"(?<![가-힣])미\s*(?:전송|업로드|녹화)|\b(?:failed|missing|unsuccessful|successful|uploaded)\b",
            question, re.IGNORECASE,
        )
    )


def barcode_scope_error(question: str, scope: AssistantRequestScope | None = None) -> str | None:
    """바코드 전용 집계와 상세 조회에서 적용할 수 없는 조건을 알려준다. 로그 분석은 별도 검증한다."""
    # '이 장비'처럼 이름이 없는 조건도 전체 장비로 넓히지 않는다.
    if (
        (scope and (scope.hospital_name or scope.room_name or scope.device_name))
        or has_structured_location_filter(question, include_device_terms=True)
    ):
        return "바코드별 영상 조회는 병원, 병실이나 장비 조건을 빼고 다시 물어봐줘."
    if has_recording_status_filter(question):
        return "바코드별 영상 조회는 성공이나 실패 여부로 나눌 수 없어. 전체 기록이나 실패 원인 중 무엇을 확인할지 알려줘."
    return None


@dataclass(frozen=True, slots=True)
class _StructuredQueryMatch:
    """DB 호출 전에 확정한 구조화 조회 종류와 파싱 결과다."""

    route: str
    barcode: str | None
    target_date: str | None
    target_year: int | None
    hospital_name: str | None
    room_name: str | None
    hospital_seq: int | None
    hospital_room_seq: int | None
    device_name: str | None
    device_seq: int | None
    device_status: str | None
    active_flag: int | None
    install_flag: int | None
    count_only: bool
    date_error: ValueError | None
    end_date: str | None = None


def _is_generic_count_or_existence_request(question: str) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    return (
        any(token in text for token in cs.VIDEO_COUNT_HINT_TOKENS)
        or any(
            token in text
            for token in ("있나", "있어", "있는지", "유무", "존재", "몇")
        )
        or "count" in lowered
    )


def _barcode_count_location_text(question: str, date_text: str | None) -> str:
    """병원명 축약 문법에서 날짜나 '찍힌 영상'의 수식어가 병원명으로 잡히지 않게 한다."""
    text = question.replace("`", "")
    if date_text:
        text = text.replace(date_text, " ", 1)
    text = re.sub(
        r"(?:바코드\s*)?(?<!\d)\d{11}(?!\d)(?:으로|로|은|는|에)?",
        " ", text,
    )
    text = re.sub(
        r"(?<!\S)(?:그럼|지금\s*까지|현재\s*까지|총|은|는|에|도|"
        r"찍힌|찍은|올라온|업로드된|녹화된|촬영된|저장된)(?=\s)", " ", text,
    )
    return re.sub(r"(병원|의원|클리닉|센터|산부인과)(?:에서|에|의)(?=\s)", r"\1", text)


def _extract_structured_location(
    text: str, *, allow_alias: bool,
) -> tuple[str | None, str | None] | None:
    """병원과 병실을 한 쌍만 받는다. 위치가 없으면 빈 쌍, 조건 유실 위험이 있으면 None이다."""
    if len(_HOSPITAL_NAME.findall(text)) > 1 or text.count("병원명") > 1:
        return None
    hospital = _HOSPITAL_NAME.search(text)
    room = _ROOM_NAME.search(text)
    hospital_name = hospital.group(1) if hospital else None
    room_name = room.group(1) if room else None
    room_label = re.search(r"(?:병실명|진료실명)\s*[:=]?\s*", text)
    if room_label and room and room.start() != room_label.end():
        return None

    # 라벨이 없으면 '서울 예시병원'처럼 두 단어까지 보존한다. 앞에 여러 단어가
    # 붙으면 수식 범위를 알 수 없으므로 '예시병원'으로 축소하지 않고 다시 묻는다.
    if hospital:
        label_start = text.find("병원명", 0, hospital.start())
        prefix = text[:hospital.start()].strip()
        if label_start < 0 and len(prefix.split()) > 1:
            return None
        if label_start >= 0 or (prefix and not (
            _DEVICE_TERM.search(prefix) or _ROOM_TERM.search(prefix)
            or re.search(r"활성|설치|active|install|status", prefix, re.IGNORECASE)
        )):
            full_name, _ = _extract_hospital_room_scope(text[max(0, label_start):hospital.end()])
            if full_name and full_name.endswith(hospital_name):
                hospital_name = full_name
    if (room_label and not room) or (not hospital_name and (room or "병원명" in text)):
        # '병실명 A 장비 몇 대야'에서 조회 대상을 병실명에 붙이지 않는다.
        label_text = _DEVICE_TERM.split(text, maxsplit=1)[0]
        label_text = re.split(r"\s+(?:병실|진료실)(?!명)", label_text, maxsplit=1)[0]
        labeled_hospital, labeled_room = _extract_hospital_room_scope(label_text)
        hospital_name = hospital_name or labeled_hospital
        if room_label and not room:
            if not labeled_room:
                return None
            room_name = labeled_room
    elif allow_alias and not hospital_name and not _HOSPITAL_TERM.search(text):
        # 날짜와 바코드를 제외한 '송탄 녹화 목록' 같은 기존 약칭 문법을 유지한다.
        hospital_name = _extract_leading_hospital_scope(text)

    # 명시적으로 구분한 '병원명 개발실'의 '실'은 추가 병실 조건이 아니다.
    remaining = text[:room.start()] + " " + text[room.end():] if room else text
    if "병원명" in text and hospital_name and " " not in hospital_name:
        remaining = remaining.replace(hospital_name, " ", 1)
    if _ROOM_DETAIL.search(remaining):
        return None
    return hospital_name, room_name


def _build_structured_query_match(
    request: CompanyAssistantRequest,
    *,
    is_weekly_report_request: Callable[..., bool] = (
        _is_weekly_recordings_report_request
    ),
) -> _StructuredQueryMatch | None:
    """기존 route 우선순위를 보존하며 입력만 파싱한다."""

    question = request.question
    if has_room_number_list(question):
        return None
    # 사례 속 병원과 날짜는 조회 조건이 아니다. 사용 정책은 날짜 parser보다
    # 먼저 문서 경로에 양보해 연월이나 항목 번호가 형식 오류를 만들지 않게 한다.
    if looks_like_barcode_policy_question(question) or is_recording_recovery_guide(question):
        return None
    barcode = resolve_assistant_request_scope(request).barcode
    if _is_recording_streaming_restore_request(question, barcode):
        return None
    if _is_barcode_all_recorded_dates_request(question, barcode):
        return None
    if match_barcode_timeline_route(request) is not None:
        return None
    # 병원 조건이 있는 기간 리포트를 일반 병원 목록 조회가 선점하지 않게 한다.
    if is_weekly_report_request(question, barcode=barcode):
        return None

    target_year = _extract_year_filter(question)
    count_only = _is_generic_count_or_existence_request(question)
    end_date = None
    date_error = None
    hospital_text = question
    recording_query = _has_recordings_filter_hint(question)
    if (
        barcode and count_only and target_year is None
        and recording_query
        and not any(token in question.lower() for token in _CAPTURE_HINT_TOKENS)
    ):
        # 단일 날짜 파서가 범위를 첫날로 좁히거나 '어제'를 병원명으로 읽지 않게 한다.
        dates = recording_count_dates(question, _current_local_date())
        target_date = dates.target_date.isoformat() if dates.target_date else None
        end_date = dates.end_date.isoformat() if dates.end_date else None
        if dates.ambiguous:
            date_error = ValueError("조회할 날짜 하루 또는 시작일과 종료일을 알려줘")
        hospital_text = _barcode_count_location_text(question, dates.text)
    else:
        try:
            parsed_date, has_requested_date = _extract_log_date_with_presence(question)
            target_date = parsed_date if has_requested_date else None
            # 단일 녹화 조회도 날짜와 병원명을 분리한다. '어제 송탄 녹화 목록'의
            # 병원은 '송탄'이며 '어제 녹화 영상'에는 병원 조건이 없다.
            if has_requested_date and recording_query:
                hospital_text = _barcode_count_location_text(_LOCATION_DAY.sub(" ", question), None)
        except ValueError as exc:
            target_date = None
            if target_year is None:
                date_error = exc

    location = _extract_structured_location(hospital_text, allow_alias=True)
    if location is None:
        return None
    hospital_name, room_name = location
    # 구버전 명령에는 '병원 서울'처럼 라벨에서 '명'이 생략된 경우도 있다.
    if not hospital_name and not room_name:
        hospital_name, room_name = _extract_hospital_room_scope(hospital_text)
    hospital_seq, hospital_room_seq = _extract_capture_seq_filters(question)
    device_name = _extract_device_name_scope(question)
    device_seq = _extract_device_seq_filter(question)
    device_status = _extract_device_status_filter(question)
    active_flag, install_flag = _extract_device_flag_filters(question)

    route: str | None = None
    if _is_hospitals_filter_query_request(
        question,
        target_date=target_date,
        target_year=target_year,
        hospital_name=hospital_name,
        hospital_seq=hospital_seq,
    ):
        route = "hospitals_filter"
    elif _is_hospital_rooms_filter_query_request(
        question,
        hospital_name=hospital_name,
        room_name=room_name,
        hospital_seq=hospital_seq,
        hospital_room_seq=hospital_room_seq,
    ):
        route = "hospital_rooms_filter"
    elif _is_devices_filter_query_request(
        question,
        device_name=device_name,
        device_seq=device_seq,
        hospital_name=hospital_name,
        room_name=room_name,
        hospital_seq=hospital_seq,
        hospital_room_seq=hospital_room_seq,
        status=device_status,
        active_flag=active_flag,
        install_flag=install_flag,
    ):
        route = "devices_filter"
    elif _is_ultrasound_capture_filter_query_request(
        question,
        barcode=barcode,
        target_date=target_date,
        target_year=target_year,
        hospital_name=hospital_name,
        room_name=room_name,
        hospital_seq=hospital_seq,
        hospital_room_seq=hospital_room_seq,
    ):
        route = "ultrasound_captures_filter"
    elif _is_recordings_filter_query_request(
        question,
        target_date=target_date,
        target_year=target_year,
        hospital_name=hospital_name,
        room_name=room_name,
        hospital_seq=hospital_seq,
        hospital_room_seq=hospital_room_seq,
    ):
        route = "recordings_filter"

    if route is None:
        return None
    return _StructuredQueryMatch(
        route=route,
        barcode=barcode,
        target_date=target_date,
        target_year=target_year,
        hospital_name=hospital_name,
        room_name=room_name,
        hospital_seq=hospital_seq,
        hospital_room_seq=hospital_room_seq,
        device_name=device_name,
        device_seq=device_seq,
        device_status=device_status,
        active_flag=active_flag,
        install_flag=install_flag,
        count_only=count_only,
        date_error=date_error,
        end_date=end_date,
    )


def match_structured_read_route(
    request: CompanyAssistantRequest,
) -> str | None:
    try:
        matched = _build_structured_query_match(request)
    except AssistantRequestScopeMismatch:
        return None
    return matched.route if matched is not None else None


def match_structured_device_count_route(
    request: CompanyAssistantRequest,
) -> str | None:
    try:
        matched = _build_structured_query_match(request)
    except AssistantRequestScopeMismatch:
        return None
    if (
        matched is not None
        and matched.route == "devices_filter"
        and matched.count_only
    ):
        return matched.route
    return None


_DEVICE_DETAIL_ROUTE_GROUP = "device_detail"
_LIVE_DEVICE_INTENT_TOKENS = (
    "온라인",
    "오프라인",
    "연결 상태",
    "연결상태",
    "연결 확인",
    "접속 상태",
    "접속상태",
    "접속 확인",
    "응답 확인",
    "마지막 보고",
    "최근 보고",
    "heartbeat",
    "last seen",
    "lastseen",
    "reachable",
    "connectivity",
    "uptime",
    "health check",
    "healthcheck",
    "status probe",
    "online",
    "offline",
    "connected",
    "disconnected",
    "connection check",
    "핑",
    "ping",
    "pong",
    "ssh",
    "mda",
    "엠디에이",
    "원격 접속",
    "원격접속",
    "버전",
    "version",
    "캡처보드",
    "캡쳐보드",
    "캡처 카드",
    "캡쳐 카드",
    "captureboard",
    "capture board",
    "capture card",
    "pm2",
    "프로세스 상태",
    "프로세스상태",
    "process status",
    "삭제",
    "수정",
    "변경",
    "업데이트",
    "바꿔",
    "재부팅",
    "재시작",
    "종료",
    "전원",
    "초기화",
    "등록",
    "해제",
)
_LIVE_STATUS_PROBE_PATTERNS = (
    re.compile(r"(?:현재|지금|실시간).{0,12}상태", re.IGNORECASE),
    re.compile(r"상태.{0,12}(?:현재|지금|실시간)", re.IGNORECASE),
    re.compile(
        r"(?:장비\s*)?상태\s*"
        r"(?:확인|체크|점검|봐|보여|알려|어때|어떤|정상|작동|동작)",
        re.IGNORECASE,
    ),
    re.compile(r"(?:장비\s*)?상태\s*[?!.,~]*$", re.IGNORECASE),
    re.compile(
        r"(?:device\s+)?status\s*(?:check|probe|show|tell|what|\?)",
        re.IGNORECASE,
    ),
    re.compile(r"(?:device\s+)?status\s*[?!.,~]*$", re.IGNORECASE),
    re.compile(
        r"장비.{0,12}정상\s*(?:이야|인가|맞아|해|한지|인지|\?)",
        re.IGNORECASE,
    ),
    re.compile(
        r"(?:정상\s*)?(?:작동|동작)\s*(?:중|해|하나|하니|하는지)",
        re.IGNORECASE,
    ),
    re.compile(r"(?:살아\s*있|alive|responding)", re.IGNORECASE),
)


@dataclass(frozen=True, slots=True)
class _DeviceDbDetailMatch:
    """구조화 parser가 확정한 장비 상세 조회 인자다."""

    device_name: str | None
    device_seq: int | None
    hospital_name: str | None
    room_name: str | None
    hospital_seq: int | None
    hospital_room_seq: int | None
    device_status: str | None
    active_flag: int | None
    install_flag: int | None


def _has_live_device_intent(question: str) -> bool:
    normalized = " ".join(str(question or "").split())
    lowered = normalized.lower()
    if any(token in lowered for token in _LIVE_DEVICE_INTENT_TOKENS):
        return True
    return any(pattern.search(normalized) for pattern in _LIVE_STATUS_PROBE_PATTERNS)


def _build_device_query_match(
    request: CompanyAssistantRequest,
) -> _DeviceDbDetailMatch | None:
    parsed = _build_structured_query_match(request)
    if (
        parsed is None
        or parsed.route != "devices_filter"
        or parsed.count_only
    ):
        return None
    return _DeviceDbDetailMatch(
        device_name=parsed.device_name,
        device_seq=parsed.device_seq,
        hospital_name=parsed.hospital_name,
        room_name=parsed.room_name,
        hospital_seq=parsed.hospital_seq,
        hospital_room_seq=parsed.hospital_room_seq,
        device_status=parsed.device_status,
        active_flag=parsed.active_flag,
        install_flag=parsed.install_flag,
    )


def _build_device_db_detail_match(
    request: CompanyAssistantRequest,
) -> _DeviceDbDetailMatch | None:
    if _has_live_device_intent(request.question):
        return None
    return _build_device_query_match(request)


_DEVICE_DETAIL_END = re.compile(
    r"(?:(?:장비|devices?)\s*)?(?:정보|상세|조회|버전|목록|리스트|version|info|details|list)"
    r"(?:을|를)?(?:\s*(?:조회|확인|알려|보여))?" + COMMAND_SUFFIX + r"\Z", re.IGNORECASE,
)


def _build_device_detail_match(
    request: CompanyAssistantRequest,
) -> _DeviceDbDetailMatch | None:
    """슬랙과 API 실행부에서 동일하게, SSH를 열 수 있는 상세 조회 명령만 허용한다."""
    text = _normalize_spaces(request.question)
    matched = _build_device_query_match(request)
    device_name, command = _split_device_command(text)
    if device_name and _DEVICE_DETAIL_END.fullmatch(command):
        # 'MB2-... 버전'도 구조화 조회와 같은 권한을 거친다. 여러 장비나
        # 다른 지시가 섞인 경우에는 첫 번째 장비만 골라 터널을 열지 않는다.
        if matched is not None:
            return matched
        return _DeviceDbDetailMatch(
            device_name=device_name, device_seq=None,
            hospital_name=None, room_name=None, hospital_seq=None, hospital_room_seq=None,
            device_status=None, active_flag=None, install_flag=None,
        )
    if matched is None or matched.device_name:
        return None

    # 필터 목록은 명령과 위치를 분리한다. '가상병원에 등록된 장비 목록 알려줘'의
    # 병원명에 '등록된 장비 알려줘'까지 포함하거나, 미해석 조건을 버리고 조회하지 않는다.
    end = _DEVICE_DETAIL_END.search(text)
    scope = text[:end.start()].strip() if end else text
    for pattern in (
        _DEVICE_SEQ_PATTERN, _HOSPITAL_SEQ_PATTERN, _HOSPITAL_ROOM_SEQ_PATTERN,
        _DEVICE_STATUS_PATTERN, _ACTIVE_FLAG_PATTERN, _INSTALL_FLAG_PATTERN,
    ):
        scope = pattern.sub(" ", scope, count=1)
    scope = _normalize_spaces(scope)
    if not end and scope:
        return None
    scope = re.sub(r"(?:에\s*등록된|에서|에|의)$", "", scope).strip()
    if matched.active_flag is not None or matched.install_flag is not None:
        scope = re.sub(r"(?:비?활성(?:된)?|미?설치(?:된)?|설치\s*안\s*된|(?:in)?active)$", "", scope, flags=re.IGNORECASE).strip()
    if not scope:
        return matched if not (matched.hospital_name or matched.room_name) else None
    # 병원명 라벨이 있으면 인접한 '2진료실'을 병원명의 일부로 소비할 수 있다.
    scope = re.sub(r"^병원명\s*[:=]?\s*", "", scope)
    hospital, room = _extract_hospital_room_scope(scope)
    hospital = hospital.rstrip(" /") if hospital else None
    if not is_explicit_location(hospital, room) or remove_command_location(scope, hospital, room):
        return None
    return replace(matched, hospital_name=hospital, room_name=room)


def _is_exact_device_detail_match(matched: _DeviceDbDetailMatch) -> bool:
    has_exact_identifier = bool(
        matched.device_name or matched.device_seq is not None
    )
    has_list_filter = any(
        (
            matched.hospital_name,
            matched.room_name,
            matched.hospital_seq is not None,
            matched.hospital_room_seq is not None,
            matched.device_status,
            matched.active_flag is not None,
            matched.install_flag is not None,
        )
    )
    return has_exact_identifier and not has_list_filter


def _is_exact_device_detail_request(
    matched: _DeviceDbDetailMatch,
) -> bool:
    return bool(matched.device_name and _is_exact_device_detail_match(matched))


def match_device_detail_route(
    request: CompanyAssistantRequest,
) -> str | None:
    try:
        matched = _build_device_detail_match(request)
    except AssistantRequestScopeMismatch:
        return None
    if matched is None:
        return None
    return (
        _DEVICE_DETAIL_ROUTE_GROUP
        if _is_exact_device_detail_request(matched)
        else "devices_filter"
    )


def requires_dedicated_turn(request: CompanyAssistantRequest, operation: str | None) -> bool:
    """질문 API에서 제외할 명시적 작업과 민감 조회만 판정한다. 조회 스킬은 선택하지 않는다."""
    if operation in DEVICE_COMMANDS:
        return is_explicit_device_command(request.question, operation)
    if operation == "device_diagnostic_followup":
        # 과거 진단 시작 명령만으로 현재 질문의 실행 권한을 만들지 않는다.
        return False
    if operation is not None:
        return True

    # 장비 상세도 명령 전체가 맞을 때만 실시간 조회 권한을 요구한다.
    # '왜 장비 정보가 이상해?' 같은 설명 요청은 읽기 전용 질문으로 넘긴다.
    try:
        return _build_device_detail_match(request) is not None
    except AssistantRequestScopeMismatch:
        return True


def _primitive_scope_text(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    normalized = " ".join(value.split()).strip()
    return normalized or None


def _metadata_followup_kind(
    request: CompanyAssistantRequest,
) -> str | None:
    value = request.metadata.get("followup_kind")
    if not isinstance(value, str):
        return None
    normalized = value.strip().lower()
    return normalized or None


def _resolve_barcode_log_barcode(
    request: CompanyAssistantRequest,
) -> str | None:
    metadata_barcode = _primitive_scope_text(request.metadata.get("barcode"))
    if metadata_barcode:
        return metadata_barcode
    direct_barcode = _extract_barcode(request.question)
    if direct_barcode:
        return direct_barcode
    for entry in reversed(window_assistant_context_entries(request)):
        author_id = str(entry.get("author_id") or "").strip()
        if not request.actor_id or author_id != request.actor_id:
            continue
        recovered = _extract_barcode(str(entry.get("text") or ""))
        if recovered:
            return recovered
    return None


def _resolve_barcode_log_manual_scope(
    request: CompanyAssistantRequest,
) -> tuple[str | None, str | None]:
    parsed_hospital, parsed_room = _extract_hospital_room_scope(
        request.question
    )
    hospital_name = (
        _primitive_scope_text(request.metadata.get("hospital_name"))
        or _primitive_scope_text(request.metadata.get("phase2_hospital_name"))
        or parsed_hospital
    )
    room_name = (
        _primitive_scope_text(request.metadata.get("room_name"))
        or _primitive_scope_text(request.metadata.get("phase2_room_name"))
        or parsed_room
    )
    return hospital_name, room_name


def _context_has_log_request(request: CompanyAssistantRequest) -> bool:
    return any(
        (
            "로그" in str(entry.get("text") or "")
            or bool(
                re.search(
                    r"\blog\b",
                    str(entry.get("text") or "").lower(),
                )
            )
        )
        for entry in window_assistant_context_entries(request)
        if (
            request.actor_id
            and str(entry.get("author_id") or "").strip()
            == request.actor_id
        )
    )


def _looks_like_scope_followup(
    *,
    barcode: str | None,
    hospital_name: str | None,
    room_name: str | None,
    has_context_log_request: bool,
) -> bool:
    return bool(
        barcode and hospital_name and room_name and has_context_log_request
    )


def match_barcode_log_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """직접 로그 요청과 동일 actor의 2차 범위 입력만 고른다."""

    try:
        scope = resolve_assistant_request_scope(request)
    except AssistantRequestScopeMismatch:
        return None
    barcode = scope.barcode or _resolve_barcode_log_barcode(request)
    hospital_name = scope.hospital_name
    room_name = scope.room_name
    if not (hospital_name and room_name):
        hospital_name, room_name = _resolve_barcode_log_manual_scope(request)
    if _is_barcode_log_analysis_request(request.question, barcode):
        return "barcode_log_analysis"

    has_context_log_request = bool(
        _context_has_log_request(request)
        or _metadata_followup_kind(request) == "barcode_log"
    )
    try:
        _, has_scope_date = _extract_log_date_with_presence(request.question)
    except ValueError:
        has_scope_date = _looks_like_scope_followup(
            barcode=barcode,
            hospital_name=hospital_name,
            room_name=room_name,
            has_context_log_request=has_context_log_request,
        )
    if has_scope_date and _looks_like_scope_followup(
        barcode=barcode,
        hospital_name=hospital_name,
        room_name=room_name,
        has_context_log_request=has_context_log_request,
    ):
        return "barcode_log_analysis"
    return None


def _metadata_text(
    request: CompanyAssistantRequest,
    *keys: str,
) -> str | None:
    for key in keys:
        value = request.metadata.get(key)
        if isinstance(value, str):
            normalized = value.strip()
            if normalized:
                return normalized
    return None


def _metadata_bool(
    request: CompanyAssistantRequest,
    *keys: str,
) -> bool:
    return any(request.metadata.get(key) is True for key in keys)


def _recording_failure_context_text(
    request: CompanyAssistantRequest,
) -> str:
    return "\n".join(
        str(entry.get("text") or "").strip()
        for entry in window_assistant_context_entries(request)
        if (
            isinstance(entry, Mapping)
            and request.actor_id
            and str(entry.get("author_id") or "").strip()
            == request.actor_id
            and str(entry.get("text") or "").strip()
        )
    )


def _resolve_recording_failure_barcode(
    request: CompanyAssistantRequest,
) -> str | None:
    explicit = _metadata_text(request, "barcode") or _extract_barcode(
        request.question
    )
    if explicit:
        return explicit
    for entry in reversed(window_assistant_context_entries(request)):
        if not isinstance(entry, Mapping):
            continue
        author_id = str(entry.get("author_id") or "").strip()
        if not request.actor_id or author_id != request.actor_id:
            continue
        barcode = _extract_barcode(str(entry.get("text") or ""))
        if barcode:
            return barcode
    return None


def _resolve_recording_failure_log_date(
    request: CompanyAssistantRequest,
) -> tuple[str, bool]:
    log_date, has_requested_date = _extract_log_date_with_presence(
        request.question
    )
    metadata_date = _metadata_text(request, "log_date", "logDate")
    if has_requested_date or not metadata_date:
        return log_date, has_requested_date
    try:
        return date.fromisoformat(metadata_date).isoformat(), True
    except ValueError as exc:
        raise ValueError("날짜는 YYYY-MM-DD 형식으로 입력해줘") from exc


def _is_failure_scope_followup(
    request: CompanyAssistantRequest,
    *,
    barcode: str | None,
    hospital_name: str | None,
    room_name: str | None,
    has_requested_date: bool,
    context_text: str,
) -> bool:
    explicit_followup = _metadata_bool(
        request,
        "is_failure_phase2_scope_followup",
        "isFailurePhase2ScopeFollowup",
    ) or _metadata_followup_kind(request) == "recording_failure"
    return bool(
        barcode
        and hospital_name
        and room_name
        and has_requested_date
        and (
            explicit_followup
            or _has_recording_failure_analysis_hints(context_text)
        )
    )


def match_recording_failure_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """녹화 실패 분석 의도와 신뢰 가능한 후속 문맥만 확인한다."""

    try:
        scope = resolve_assistant_request_scope(request)
    except AssistantRequestScopeMismatch:
        return None
    barcode = _resolve_recording_failure_barcode(request)
    hospital_name, room_name = scope.hospital_name, scope.room_name
    context_text = _recording_failure_context_text(request)
    direct_match = _is_recording_failure_analysis_request(
        request.question,
        barcode,
    )
    explicit_followup = _metadata_bool(
        request,
        "is_failure_phase2_scope_followup",
        "isFailurePhase2ScopeFollowup",
    ) or _metadata_followup_kind(request) == "recording_failure"
    contextual_followup = bool(
        barcode
        and hospital_name
        and room_name
        and _has_recording_failure_analysis_hints(context_text)
    )
    if direct_match:
        return "recording_failure_analysis"
    if not (explicit_followup or contextual_followup):
        return None
    try:
        _, has_requested_date = _resolve_recording_failure_log_date(request)
    except ValueError:
        return "recording_failure_analysis"
    if _is_failure_scope_followup(
        request,
        barcode=barcode,
        hospital_name=hospital_name,
        room_name=room_name,
        has_requested_date=has_requested_date,
        context_text=context_text,
    ):
        return "recording_failure_analysis"
    return None


_BARCODE_EVIDENCE_FREEFORM_ROUTE = "barcode_evidence_freeform"
_BARCODE_EVIDENCE_SCOPE_HINTS = (
    "이 바코드",
    "해당 바코드",
    "그 바코드",
    "위 바코드",
    "방금 바코드",
)
_BARCODE_EVIDENCE_SUBJECT_HINTS = (
    "녹화",
    "영상",
    "촬영",
    "업로드",
    "recording",
    "recordings",
)
_BARCODE_EVIDENCE_BASIS_HINTS = (
    "근거",
    "기록",
    "이력",
    "데이터",
    "recordedat",
    "recorded at",
    " row",
    " rows",
)
_BARCODE_EVIDENCE_INTERPRETATION_HINTS = (
    "설명",
    "분석",
    "판단",
    "확인",
    "비교",
    "경향",
    "간격",
    "정상",
    "이상",
    "문제",
    "성공",
    "실패",
    "원인",
    "왜",
    "어때",
    "어떻게",
)
_BARCODE_EVIDENCE_PII_HINTS = (
    "유저",
    "사용자",
    "산모",
    "회원",
    "환자",
    "개인정보",
    "전화번호",
    "휴대폰",
    "이메일",
    "생년월일",
    "출산예정일",
    "태아",
    "app user",
    "app-user",
    "user email",
    "email",
    "phone number",
    "phone",
    "mobile",
    "patient",
    "personal data",
    "date of birth",
    "birth date",
    "due date",
    "lambda",
    "람다",
)
_BARCODE_EVIDENCE_MUTATION_HINTS = (
    "다운로드",
    "복구",
    "복원",
    "삭제",
    "수정",
    "변경",
    "업데이트",
    "재부팅",
    "재시작",
    "전원 꺼",
    "꺼줘",
    "켜줘",
    "명령 실행",
    "전송해",
    "전송 해",
    "실행해",
    "실행 해",
    "보내줘",
    "보내 줘",
    "발송해",
    "발송 해",
    "원격 접속",
    "download",
    "recover",
    "recovery",
    "restore",
    "delete",
    "remove",
    "modify",
    "edit",
    "update",
    "upgrade",
    "reboot",
    "restart",
    "shutdown",
    "power off",
    "turn off",
    "turn on",
    "run command",
    "execute",
    "remote access",
    "ssh",
)
_BARCODE_EVIDENCE_LIVE_HINTS = (
    "온라인",
    "오프라인",
    "연결 상태",
    "실시간",
    "현재 상태",
    "버전",
    "캡처 보드",
    "캡처보드",
    "캡쳐 카드",
    "캡쳐카드",
    "엠디에이",
    "online",
    "offline",
    "connection status",
    "live status",
    "current status",
    "real-time",
    "realtime",
    "version",
    "capture board",
    "capture card",
    "mda",
    "pm2",
)


def is_safe_barcode_evidence_request(question: str, barcode: str) -> bool:
    """모델 선택과 구버전 경로 모두 개인정보, 변경, 실시간 명령을 근거 해석에서 제외한다."""
    lowered = question.lower()
    # 녹화 근거를 답변 모델에 제공하는 권한은 이번 발화에서 명시한 경우로 한정한다.
    # 조건이 빠져도 다른 스킬을 선택하거나 데이터를 읽지 않는다.
    if not (
        any(hint in lowered for hint in _BARCODE_EVIDENCE_SUBJECT_HINTS)
        and any(hint in lowered for hint in _BARCODE_EVIDENCE_BASIS_HINTS)
        and any(hint in lowered for hint in _BARCODE_EVIDENCE_INTERPRETATION_HINTS)
    ):
        return False
    if any(hint in lowered for hint in _BARCODE_EVIDENCE_PII_HINTS):
        return False
    if any(hint in lowered for hint in _BARCODE_EVIDENCE_MUTATION_HINTS):
        return False
    if any(hint in lowered for hint in _BARCODE_EVIDENCE_LIVE_HINTS):
        return False
    if _should_analyze_app_user_baby_selection(question, barcode):
        return False
    if _should_lookup_barcode(question, barcode):
        return False
    if _is_recording_streaming_restore_request(question, barcode):
        return False

    device_name = _extract_device_name_for_diagnostic_freeform(question)
    return not (
        _has_device_diagnostic_start_hint(question)
        or _select_device_diagnostic_followup_command_keys(question)
        or _is_device_diagnostic_freeform_request(
            question,
            device_name=device_name,
        )
    )


def match_barcode_evidence_freeform_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """명시적인 recordings 근거 해석 요청만 마지막 read stage로 고른다."""

    try:
        barcode = resolve_assistant_request_scope(request).barcode
    except AssistantRequestScopeMismatch:
        return None
    question = (request.question or "").strip()
    if not barcode or not question:
        return None
    if barcode not in question and not any(
        hint in question for hint in _BARCODE_EVIDENCE_SCOPE_HINTS
    ):
        return None

    context_text = _request_context_text(request)
    if is_prompt_exfiltration_attempt(question, context_text):
        return None
    if _looks_like_company_notion_search(question):
        return None
    if match_notion_playbook_route(request) is not None:
        return None
    if not is_safe_barcode_evidence_request(question, barcode):
        return None
    try:
        earlier_route = next(
            (
                route
                for route in (
                    match_device_read_route(request),
                    match_recording_failure_route(request),
                    match_barcode_log_route(request),
                    match_structured_read_route(request),
                    match_barcode_query_route(request),
                )
                if route is not None
            ),
            None,
        )
    except Exception:
        # 사전 matcher가 예상 밖 입력을 받으면 원격 fallback으로
        # 넓히지 않는다.
        return None
    if earlier_route is not None:
        return None

    return _BARCODE_EVIDENCE_FREEFORM_ROUTE


def match_company_freeform_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """adapter가 명시한 마지막 자유대화 stage만 처리한다."""

    route_group = str(request.metadata.get("route_group") or "").strip()
    if route_group != "freeform":
        return None
    if match_company_operation_route(request) is not None:
        return None
    return "company_freeform"


def _normalize_usage_help_question(question: str) -> str:
    """사용법 명령의 기존 공백·끝 문장부호 허용 규칙을 보존한다."""

    normalized = " ".join(str(question or "").strip().split())
    return normalized.rstrip("!?.")


def is_usage_help_question(question: str) -> bool:
    """provider 실행 없이 회사 사용법 명령인지 판정한다."""

    normalized = _normalize_usage_help_question(question)
    return bool(
        normalized and _USAGE_HELP_PATTERN.fullmatch(normalized)
    )


def match_usage_help_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """API가 명시적으로 연 freeform stage에서만 사용법을 고른다."""

    route_group = str(request.metadata.get("route_group") or "").strip()
    if route_group != "freeform":
        return None
    if not is_usage_help_question(request.question):
        return None
    return "usage_help"


def match_usage_help_rollout_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """Slack 원문을 실행 없이 사용법 API stage로 재분류한다."""

    metadata = dict(request.metadata)
    metadata["route_group"] = "freeform"
    return match_usage_help_route(
        replace(request, metadata=metadata)
    )


__all__ = [
    "BARCODE_TIMELINE_ROUTES",
    "COMMON_API_BARCODE_QUERY_ROUTES",
    "WEEKLY_RECORDINGS_SUMMARY_ROUTE",
    "AssistantRequestScopeMismatch",
    "_DeviceDbDetailMatch",
    "_StructuredQueryMatch",
    "_build_device_db_detail_match",
    "_build_device_detail_match",
    "_build_structured_query_match",
    "_extract_barcode",
    "_extract_capture_seq_filters",
    "_extract_device_flag_filters",
    "_extract_device_name_scope",
    "_extract_device_seq_filter",
    "_extract_device_status_filter",
    "_extract_hospital_room_scope",
    "_extract_leading_hospital_scope",
    "_extract_log_date",
    "_extract_log_date_with_presence",
    "_extract_year_filter",
    "_has_recording_failure_analysis_hints",
    "_is_baby_ai_list_request_without_barcode",
    "_is_barcode_all_recorded_dates_request",
    "_is_barcode_baby_ai_list_request",
    "_is_barcode_last_recorded_at_request",
    "_is_barcode_log_analysis_request",
    "_is_barcode_video_count_request",
    "_is_barcode_video_info_request",
    "_is_barcode_video_length_request",
    "_is_barcode_video_list_request",
    "_is_barcode_video_recorded_on_date_request",
    "_is_devices_filter_query_request",
    "_is_exact_device_detail_request",
    "_is_generic_count_or_existence_request",
    "_is_hospital_rooms_filter_query_request",
    "_is_hospitals_filter_query_request",
    "_is_recording_failure_analysis_request",
    "_is_recordings_filter_query_request",
    "_is_ultrasound_capture_filter_query_request",
    "_is_weekly_recordings_report_request",
    "_looks_like_company_notion_search",
    "_normalize_spaces",
    "_resolve_weekly_recordings_report_question_target_date",
    "barcode_scope_error",
    "has_recording_status_filter",
    "has_structured_location_filter",
    "is_safe_baby_magic_source_uri",
    "is_usage_help_question",
    "looks_like_notion_playbook_followup",
    "looks_like_notion_playbook_question",
    "match_barcode_evidence_freeform_route",
    "match_barcode_log_route",
    "match_barcode_query_route",
    "match_barcode_timeline_route",
    "match_common_api_barcode_query_route",
    "match_company_freeform_route",
    "match_device_detail_route",
    "match_device_read_route",
    "match_notion_playbook_route",
    "match_recording_failure_route",
    "match_structured_device_count_route",
    "match_structured_read_route",
    "match_usage_help_rollout_route",
    "match_usage_help_route",
    "match_weekly_recordings_summary_route",
    "requires_dedicated_turn",
    "resolve_assistant_request_scope",
    "window_assistant_context_entries",
]
