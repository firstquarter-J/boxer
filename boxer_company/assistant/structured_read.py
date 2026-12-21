"""자연어 분류가 고른 조회 종류에 원문에서 확인한 DB 조건만 적용한다."""

from __future__ import annotations

import re

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_TOKEN_PATTERN,
    _YEAR_ONLY_PATTERN,
    _current_local_date,
    _extract_device_name_scope,
    has_room_number_list,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.routing.read import (
    _DEVICE_SEQ_PATTERN,
    _DEVICE_STATUS_PATTERN,
    _DEVICE_TERM,
    _HOSPITAL_ROOM_SEQ_PATTERN,
    _HOSPITAL_SEQ_PATTERN,
    _HOSPITAL_TERM,
    _ROOM_TERM,
    _barcode_count_location_text,
    _extract_capture_seq_filters,
    _extract_device_flag_filters,
    _extract_device_seq_filter,
    _extract_device_status_filter,
    _extract_structured_location,
    _extract_year_filter,
    _has_live_device_intent,
    _StructuredQueryMatch,
    has_recording_status_filter,
)
from boxer_company.config.settings import BARCODE_PATTERN
from boxer_company.recordings.query_dates import _date_candidate

STRUCTURED_SCOPE_PROMPTS = {
    "hospital": "확인할 병원명이나 병원 등록 날짜, 연도 중 하나를 알려줘.",
    "room": "병실을 확인할 병원명이나 병원 번호 하나를 알려줘.",
    "device": "장비 수를 확인할 병원명이나 설치, 활성 조건을 알려줘.",
    "recording": "녹화 조회는 장비 조건 없이 병원, 진료실, 날짜 하루 또는 연도를 알려줘.",
    "capture": "캡처 조회는 장비 조건 없이 바코드, 병원, 진료실, 날짜 하루 또는 연도를 알려줘.",
}
_MEDIA_ROUTES = {
    "recording_search": "recordings_filter",
    "recording_count": "recordings_filter",
    "capture_search": "ultrasound_captures_filter",
    "capture_count": "ultrasound_captures_filter",
}

_UNSUPPORTED = re.compile(
    r"유료|무료|제외|빼고|지역|고장|오류|장애|폐업|계약|최근|비율|접속|연결|지난달|이번 달|"
    r"파일|로그|다운로드|복구|복원|꺼줘|켜줘|껐다|"
    r"\b(?:paid|free|except|exclude|recent|logs?|files?)\b",
    re.IGNORECASE,
)
_MEDIA_FILTER = re.compile(r"녹화|영상|촬영|캡처|\b(?:recordings?|videos?|captures?)\b", re.IGNORECASE)
# DB에 전달할 수 없는 조건이나 불완전한 식별자가 남으면 날짜만으로 대상을 넓히지 않는다.
_UNSUPPORTED_MEDIA_FILTER = re.compile(
    r"상반기|하반기|분기|상태|status|(?<!\w)MB\d+-|\d{9,}", re.IGNORECASE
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
    # '설치돼 있지 않은'을 긍정형 '설치돼 있'까지만 바꾸면 반대 집합을 센다.
    normalized = re.sub(
        r"설치(?:되어|돼)\s*있(지\s*(?:않|못))?",
        lambda match: "미설치 장비" if match[1] else "설치된 장비",
        normalized,
    )
    # 능동형과 피동형의 설치 조건을 같은 DB 필터로 읽는다. 이중 부정은 추측하지 않는다.
    installation = re.search(r"(?<!\w)(미|(?:안|못)\s*)?설치\s*(?:(안|못)\s*)?[한된]\s*장비", normalized)
    if installation:
        if installation[1] and installation[2]:
            return None
        flag = "미설치 장비" if installation[1] or installation[2] else "설치된 장비"
        normalized = normalized[:installation.start()] + flag + normalized[installation.end():]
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


def build_selected_query_match(
    request: CompanyAssistantRequest, skill: str,
) -> _StructuredQueryMatch | None:
    """선택한 스킬이 실제로 적용할 수 있는 조건만 허용한다. 누락이나 충돌 시 조회하지 않는다."""
    # 모델이 범위나 식별자를 생성할 수 없다. 대화에만 있는 이전 대상도 자동 적용하지 않는다.
    question = request.question
    scope = resolve_assistant_request_scope(request)
    if _UNSUPPORTED.search(question) or has_room_number_list(question):
        return None
    media_route = _MEDIA_ROUTES.get(skill)
    if not media_route and (scope.barcode or _MEDIA_FILTER.search(question)):
        return None
    for pattern in (*_ID_PATTERNS, _DEVICE_STATUS_PATTERN):
        if len(pattern.findall(question)) > 1:
            return None

    # 4자리 병원, 장비 번호를 월일이나 연도로 해석하지 않는다.
    date_text = question
    for pattern in _ID_PATTERNS:
        date_text = pattern.sub(" ", date_text)
    year = _extract_year_filter(date_text)
    if year is not None:
        # 연도별 조회를 지원하는 경로에서만 '26년' 같은 원래 표기까지 제거한다.
        date_text, removed = _YEAR_ONLY_PATTERN.subn(" ", date_text, count=1)
        if not removed:
            date_text = re.sub(rf"(?<![\d./-]){year}(?:\s*년도?)?(?![\d./-])", " ", date_text, count=1)
    day = _date_candidate(date_text, _current_local_date())
    if day.ambiguous or (day.target_date and year is not None):
        return None

    # '어제 2진료실'은 날짜와 병실만, '예시 2진료실'은 병원 약칭까지 유지한다.
    location_text = _barcode_count_location_text(date_text, day.text)
    location = _extract_structured_location(location_text, allow_alias=bool(media_route))
    if location is None:
        return None
    hospital_name, room_name = location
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

    filtered_by_date = day.target_date is not None or year is not None
    has_hospital = bool(hospital_name or hospital_seq is not None)
    has_room = bool(room_name or room_seq is not None)
    room_text = date_text.replace(hospital_name, " ", 1) if hospital_name else date_text
    has_device = any(
        value is not None
        for value in (device_name, device_seq, status, active_flag, install_flag)
    )
    if skill == "device_count":
        if (
            _has_live_device_intent(question)
            or filtered_by_date
            or not (has_hospital or has_room or has_device)
            or (
                _HOSPITAL_TERM.search(question)
                and not has_hospital
                and room_seq is None
            )
            or (_ROOM_TERM.search(room_text) and not has_room)
            or (status is None and re.search(r"상태|status", question, re.IGNORECASE))
        ):
            return None
        route = "devices_filter"
    elif has_device or _DEVICE_TERM.search(question):
        return None
    elif media_route:
        # 두 DB 조회는 장비, 복수 바코드, 날짜 범위를 지원하지 않는다. 장소나 바코드가
        # 불명확하면 날짜만 남겨 전체 병원의 기록으로 확장하지 않는다.
        barcodes = set(BARCODE_PATTERN.findall(question))
        if (
            len(barcodes) > 1
            or _UNSUPPORTED_MEDIA_FILTER.search(location_text)
            or has_recording_status_filter(question)
            or (scope.barcode and scope.barcode not in barcodes)
            or (not barcodes and re.search(r"바코드|barcode", question, re.IGNORECASE))
            or (_HOSPITAL_TERM.search(date_text) and not has_hospital)
            or (_ROOM_TERM.search(room_text) and not has_room)
            or not (has_hospital or has_room or filtered_by_date or (barcodes and skill.startswith("capture_")))
        ):
            return None
        route = media_route
    elif skill in ("room_count", "room_list"):
        if filtered_by_date or not (has_hospital or room_seq is not None):
            return None
        route = "hospital_rooms_filter"
    elif skill in ("hospital_count", "hospital_list"):
        if (
            has_room
            or _ROOM_TERM.search(room_text)
            or not (has_hospital or filtered_by_date)
        ):
            return None
        route = "hospitals_filter"
    else:
        return None
    return _StructuredQueryMatch(
        route=route,
        barcode=scope.barcode,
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
        # 목록은 바코드와 파일 정보도 반환하므로 집계 스킬은 DB에서 개수만 구한다.
        count_only=skill.endswith("_count"),
    )
