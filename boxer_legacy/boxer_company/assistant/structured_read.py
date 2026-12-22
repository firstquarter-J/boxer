"""자연어 분류가 고른 조회 종류에 원문에서 확인한 DB 조건만 적용한다."""

from __future__ import annotations

import re
from typing import Literal, get_args

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_TOKEN_PATTERN,
    _current_local_date,
    _extract_device_name_scope,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.routing.read import (
    _DEVICE_SEQ_PATTERN,
    _DEVICE_STATUS_PATTERN,
    _HOSPITAL_ROOM_SEQ_PATTERN,
    _HOSPITAL_SEQ_PATTERN,
    _HOSPITAL_TERM,
    _ROOM_TERM,
    _extract_capture_seq_filters,
    _extract_device_flag_filters,
    _extract_device_seq_filter,
    _extract_device_status_filter,
    _extract_year_filter,
    _has_live_device_intent,
    _StructuredQueryMatch,
)
from boxer_company.assistant.structured_route import StructuredAssistantRoute
from boxer_company.recordings.query_dates import _date_candidate

StructuredReadIntent = Literal[
    "hospital_count",
    "hospital_list",
    "room_count",
    "room_list",
    "device_count",
]
STRUCTURED_READ_INTENTS = get_args(StructuredReadIntent)
_SCOPE_PROMPTS = {
    "hospital": "확인할 병원명이나 병원 등록 날짜, 연도 중 하나를 알려줘.",
    "room": "병실을 확인할 병원명이나 병원 번호 하나를 알려줘.",
    "device": "장비 수를 확인할 병원명이나 설치, 활성 조건을 알려줘.",
}

# 기존 명령의 구분자 대신 이름 뒤에 조사가 붙는 질문도 원문에서 범위를 확정한다.
# "병원은 몇 곳"과 "진료실이 어디"처럼 종류만 언급한 말은 이름으로 쓰지 않는다.
_HOSPITAL_NAME = re.compile(
    r"(?<!\w)([\w-]+(?:병원|의원|클리닉|센터|산부인과))"
    r"(?=에서|에는|에도|에|의|은|는|이|가|과|와|을|를|\W|$)"
)
_ROOM_NAME = re.compile(
    r"(?<!\w)((?:\d+\s*층\s*)?(?:[\w-]+(?:진료실|초음파실|병실)|\d+호))"
    r"(?=에서|에는|에도|에|의|은|는|이|가|과|와|을|를|\W|$)"
)
_DEVICE = re.compile(
    r"장비|마미박스|기기|단말|devices?|machines?|units?", re.IGNORECASE
)
_UNSUPPORTED = re.compile(
    r"유료|무료|제외|빼고|지역|고장|오류|장애|폐업|계약|최근|비율|접속|연결|지난달|이번 달|"
    r"녹화|영상|촬영|캡처|파일|로그|다운로드|복구|복원|꺼줘|켜줘|껐다|"
    r"\b(?:paid|free|except|exclude|recent|recordings?|videos?|logs?|files?)\b",
    re.IGNORECASE,
)
_ID_PATTERNS = (
    _HOSPITAL_SEQ_PATTERN,
    _HOSPITAL_ROOM_SEQ_PATTERN,
    _DEVICE_SEQ_PATTERN,
    _DEVICE_NAME_TOKEN_PATTERN,
)
_ACTIVATION = re.compile(r"활성|active", re.IGNORECASE)
_INSTALLATION = re.compile(r"설치|install", re.IGNORECASE)


def _matches_metadata(
    request: CompanyAssistantRequest, hospital: str | None, room: str | None
) -> bool:
    # 원문의 조사 등을 정리한 뒤에도 전달받은 범위를 무시하거나 넓히지 않는다.
    for key, expected in (
        ("hospital_name", hospital),
        ("hospitalName", hospital),
        ("phase2_hospital_name", hospital),
        ("phase2HospitalName", hospital),
        ("room_name", room),
        ("roomName", room),
        ("phase2_room_name", room),
        ("phase2RoomName", room),
    ):
        if request.metadata.get(key) and request.metadata[key] != expected:
            return False
    return True


def _device_flags(question: str) -> tuple[int | None, int | None] | None:
    # status=ACTIVE와 activeFlag는 별도 열이다. 상태 값은 활성 조건을 추출하기 전에 제외한다.
    text = _DEVICE_STATUS_PATTERN.sub(" ", question)
    if len(_ACTIVATION.findall(text)) > 1 or len(_INSTALLATION.findall(text)) > 1:
        return None
    normalized = re.sub(r"마미박스|기기|단말", "장비", text)
    normalized = re.sub(r"활성화된", "활성된", normalized)
    normalized = re.sub(
        r"\bnot\s+active\b", "inactive", normalized, flags=re.IGNORECASE
    )
    normalized = re.sub(r"설치(?:되어|돼)\s*있", "설치된 장비", normalized)
    normalized = re.sub(
        r"\b(?:not installed|uninstalled)\b",
        "미설치 장비",
        normalized,
        flags=re.IGNORECASE,
    )
    normalized = re.sub(
        r"\binstalled\b", "설치된 장비", normalized, flags=re.IGNORECASE
    )
    active, installed = _extract_device_flag_filters(normalized)
    if (_ACTIVATION.search(text) and active is None) or (
        _INSTALLATION.search(text) and installed is None
    ):
        return None
    return active, installed


def _match(
    request: CompanyAssistantRequest, intent: StructuredReadIntent
) -> _StructuredQueryMatch | None:
    # 모델이 범위나 식별자를 생성할 수 없다. 대화에만 있는 이전 대상도 자동 적용하지 않는다.
    question = request.question
    scope = resolve_assistant_request_scope(request)
    if scope.barcode or _UNSUPPORTED.search(question):
        return None
    for pattern in (*_ID_PATTERNS, _HOSPITAL_NAME, _ROOM_NAME, _DEVICE_STATUS_PATTERN):
        if len(pattern.findall(question)) > 1:
            return None
    hospital = _HOSPITAL_NAME.search(question)
    room = _ROOM_NAME.search(question)
    hospital_name = hospital.group(1) if hospital else None
    room_name = room.group(1) if room else None
    hospital_seq, room_seq = _extract_capture_seq_filters(question)
    device_name = _extract_device_name_scope(question)
    device_seq = _extract_device_seq_filter(question)
    status = _extract_device_status_filter(question)
    flags = _device_flags(question)
    if flags is None:
        return None
    active_flag, install_flag = flags
    # DB가 이름보다 번호를 우선하므로 두 조건이 함께 오면 임의로 하나를 택하지 않는다.
    if (hospital_name and hospital_seq is not None) or (
        room_name and room_seq is not None
    ):
        return None
    if scope.device_name != device_name or not _matches_metadata(
        request, hospital_name, room_name
    ):
        return None

    # 4자리 병원/장비 번호를 월일이나 연도로 해석하지 않는다.
    date_text = question
    for pattern in _ID_PATTERNS:
        date_text = pattern.sub(" ", date_text)
    year = _extract_year_filter(date_text)
    if year is not None:
        date_text = re.sub(rf"(?<!\d){year}(?:년도?)?(?!\d)", " ", date_text, count=1)
    day = _date_candidate(date_text, _current_local_date())
    if day.ambiguous or (day.target_date and year is not None):
        return None
    filtered_by_date = day.target_date is not None or year is not None
    has_hospital = bool(hospital_name or hospital_seq is not None)
    has_room = bool(room_name or room_seq is not None)
    has_device = any(
        value is not None
        for value in (device_name, device_seq, status, active_flag, install_flag)
    )
    if intent == "device_count":
        if (
            not _DEVICE.search(question)
            or _has_live_device_intent(question)
            or filtered_by_date
            or not (has_hospital or has_room or has_device)
            or (
                _HOSPITAL_TERM.search(question)
                and not has_hospital
                and room_seq is None
            )
            or (_ROOM_TERM.search(question) and not has_room)
            or (status is None and re.search(r"상태|status", question, re.IGNORECASE))
        ):
            return None
        route = "devices_filter"
    elif has_device or _DEVICE.search(question):
        return None
    elif intent in ("room_count", "room_list"):
        if (
            not _ROOM_TERM.search(question)
            or filtered_by_date
            or not (has_hospital or room_seq is not None)
            or (not has_room and re.search(r"초음파실|분만실|수술실|원장실", question))
        ):
            return None
        route = "hospital_rooms_filter"
    elif intent in ("hospital_count", "hospital_list"):
        if (
            not _HOSPITAL_TERM.search(question)
            or has_room
            or _ROOM_TERM.search(question)
            or not (has_hospital or filtered_by_date)
        ):
            return None
        route = "hospitals_filter"
    else:
        return None
    return _StructuredQueryMatch(
        route=route,
        barcode=None,
        hospital_name=hospital_name,
        hospital_seq=hospital_seq,
        room_name=room_name,
        hospital_room_seq=room_seq,
        device_name=device_name,
        device_seq=device_seq,
        device_status=status,
        active_flag=active_flag,
        install_flag=install_flag,
        target_date=day.target_date.isoformat() if day.target_date else None,
        target_year=year,
        date_error=None,
        count_only=intent.endswith("_count"),
    )


def answer_structured_read(
    request: CompanyAssistantRequest,
    intent: StructuredReadIntent,
    route: StructuredAssistantRoute,
) -> CompanyAssistantResult | None:
    matched = _match(request, intent)
    if matched is None:
        return build_message_result(
            route="natural_language_read",
            outcome="needs_input",
            body=_SCOPE_PROMPTS[intent.partition("_")[0]],
            fallback_reason="unsupported_structured_scope",
        )
    return route.answer_matched(request, matched)
