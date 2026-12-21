"""원격 접속 조회 대상은 현재 질문 또는 슬랙 원글의 설치 위치로만 확정한다."""

import re

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.natural_language_read import _clean_message
from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_LABEL,
    _DEVICE_NAME_SCOPE_PATTERN,
    _DEVICE_NAME_TOKEN_PATTERN,
    _extract_barcode,
    _normalize_device_question,
    has_room_number_list,
)
from boxer_company.assistant.routing.files import (
    _HOSPITAL_HINT_TOKENS,
    _ROOM_HINT_TOKENS,
    _extract_hospital_room_scope_for_log_upload,
)


class RemoteAccessScopeError(ValueError):
    """대상을 확정할 수 없을 때만 사용자에게 전달할 안내다."""


_HOSPITAL = re.compile("|".join(_HOSPITAL_HINT_TOKENS))
_ROOM = re.compile("|".join((*_ROOM_HINT_TOKENS, "원장실", r"(?<!\d)\d+\s*(?:호|번\s*방)")))
_REQUEST_DEVICE = "장비 한 대를 특정할 수 없어. 장비명이나 병원명과 진료실을 알려줘."


def split_device_name(text: str) -> tuple[str | None, str]:
    """장비명이 하나면 정규화한 이름과 나머지 조회 조건을 반환하고, 잘린 이름이나 복수 후보는 거부한다."""
    # 모델과 같은 본문을 사용한다. 참고 링크에 들어 있는 전혀 다른 장비 번호로
    # 설치 위치를 덮어쓰거나 잘못 적은 장비명을 무시하고 원글로 돌아가지 않는다.
    text = _normalize_device_question(_clean_message(text))
    if not text:
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    # 공통 단일 장비 파서는 첫 값만 고른다. 라벨의 잘못된 값도 놓치지 않고
    # 검증해 잘못 입력한 장비 대신 원글의 장비를 점검하지 않게 한다.
    names = {name.upper() for name in _DEVICE_NAME_TOKEN_PATTERN.findall(text)}
    names.update(name.upper() for name in _DEVICE_NAME_SCOPE_PATTERN.findall(text))
    device = next(iter(names), None)
    if len(names) > 1 or (
        device and (len(device) > 32 or not _DEVICE_NAME_TOKEN_PATTERN.fullmatch(device))
    ):
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    # 정상 장비명을 걷어낸 뒤에도 '장비명: mommybox-v2'처럼 값이 유효하지 않은
    # 라벨이나 잘린 번호가 남으면 원글의 다른 장비로 넘어가지 않는다.
    text = _DEVICE_NAME_TOKEN_PATTERN.sub(" ", _DEVICE_NAME_SCOPE_PATTERN.sub(" ", text))
    if re.search(rf"(?:^|[\s)]){_DEVICE_NAME_LABEL}(?=[:=\s]|$)", text, re.IGNORECASE) or re.search(
        r"(?<![A-Za-z0-9])MB\d+(?:-|[\s_]*[A-Z]\d+)", text, re.IGNORECASE
    ):
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    return device, text


def parse_device_target(text: str) -> tuple[str | None, tuple[str, str] | None]:
    """한 메시지에서만 대상을 읽는다. 불완전한 위치나 복수 후보를 다른 메시지로 보충하지 않는다."""
    device, text = split_device_name(text)
    # '이 진료실'은 원글 지칭이지만 '3진료실'은 새 범위다. 위치가 있으면
    # 공통 파서가 첫 병실만 고르기 전에 병원과 병실이 하나씩인지 확인한다.
    text = re.sub(r"(?<!\w)(?:이|그|해당|위)\s*(?:진료실|병실|초음파실|병원)(?!명)", "", text)
    text, labels = re.subn(r"(?<!\w)(?:병원명|병실명|진료실명)\s*[:=]?\s*", "", text)
    hospitals, rooms = _HOSPITAL.findall(text), _ROOM.findall(text)
    if not hospitals and not rooms:
        # '병실명 12'처럼 새 위치의 일부만 있거나 바코드만 있으면 원글의 장비로 대체하지 않는다.
        if labels or (not device and _extract_barcode(text)):
            raise RemoteAccessScopeError(_REQUEST_DEVICE)
        return device, None
    if len(hospitals) != 1 or len(rooms) != 1 or has_room_number_list(text):
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    hospital, room = _extract_hospital_room_scope_for_log_upload(text)
    if not hospital or not room:
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    # '2진료실에서 SSH가 안 돼'처럼 병실에 붙은 조사는 DB의 정확 일치 대상에서 뺀다.
    room = re.sub(r"(?<=실)(?:에서|에도|에는|에|은|는|이|가|의|을|를)$", "", room)
    return device, (hospital, room)


def _thread_target(request: CompanyAssistantRequest) -> tuple[str | None, tuple[str, str]]:
    """슬랙 원글의 위치만 DB 대조 후보로 쓴다. 댓글이나 원글의 장비명만으로는 조회할 수 없다."""
    roots = [
        entry["text"] for entry in request.context_entries
        if request.channel == "slack" and request.conversation_id
        and entry.get("source") == "slack" and entry.get("kind") == "message"
        and entry.get("created_at") == request.conversation_id
    ]
    if len(roots) != 1:
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    device, location = parse_device_target(roots[0])
    if not location:
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    return device, location


def has_thread_device_location(request: CompanyAssistantRequest) -> bool:
    """도구 선택 전에는 DB를 조회하지 않고 원글에 병원과 병실이 있는지만 알린다."""
    try:
        _thread_target(request)
    except RemoteAccessScopeError:
        return False
    return True


def resolve_remote_access_target(
    request: CompanyAssistantRequest,
) -> tuple[str, tuple[str, str] | None]:
    """본문의 장비명은 바로 사용하고, 위치도 있으면 현재 설치 장비와 일치할 때만 반환한다."""
    device, location = parse_device_target(request.question)
    if not location:
        if device:
            return device, None
        device, location = _thread_target(request)
    target = _lookup_installed_device(*location)
    if device and target.upper() != device:
        raise RemoteAccessScopeError("입력한 장비명과 현재 설치 장비가 달라. 점검할 장비명을 확인해 줘.")
    return target, location


def _lookup_installed_device(hospital: str, room: str) -> str:
    """동명 병원과 복수 장비를 구분하기 위해 정확히 일치하는 설치 장비를 최대 두 대 읽는다."""
    if not settings.DB_QUERY_ENABLED:
        raise RuntimeError("device lookup disabled")
    connection = _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            # 녹화 이력용 부분 일치는 이전 설치 장비까지 포함한다. 현재 병원에 속한
            # 활성 병실과 장비만 한 번에 대조하고, 병실 번호가 같은 다른 병원은 제외한다.
            cursor.execute(
                "SELECT d.deviceName FROM hospitals h "
                "JOIN hospital_rooms hr ON hr.hospitalSeq = h.seq "
                "JOIN devices d ON d.hospitalSeq = h.seq AND d.hospitalRoomSeq = hr.seq "
                "WHERE h.hospitalName = %s AND hr.roomName = %s "
                "AND h.activeFlag = 1 AND h.deletedAt IS NULL AND hr.activeFlag = 1 "
                "AND d.activeFlag = 1 AND d.installFlag = 1 AND d.deletedAt IS NULL "
                "AND d.deviceName <> '' "
                "LIMIT 2",
                (hospital, room),
            )
            rows = cursor.fetchall()
    finally:
        connection.close()
    if not rows:
        raise RemoteAccessScopeError("해당 병원과 진료실에 일치하는 활성 설치 장비가 없어. 장비명을 알려줘.")
    if len(rows) > 1:
        raise RemoteAccessScopeError("해당 병원과 진료실에 장비가 여러 대야. 점검할 장비명을 알려줘.")
    name = rows[0]["deviceName"]
    if not _DEVICE_NAME_TOKEN_PATTERN.fullmatch(name):
        raise RemoteAccessScopeError(_REQUEST_DEVICE)
    return name
