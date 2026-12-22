"""장비 파일·로그·streaming operation의 provider-free 분류 정본이다."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime

from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_SCOPE_PATTERN,
    _DEVICE_NAME_TOKEN_PATTERN,
    _SCOPE_COUNT_QUERY_SUFFIX_PATTERN,
    COMMAND_SUFFIX,
    _extract_hospital_room_scope,
    _extract_log_date_with_presence,
    _is_log_date_field,
    _normalize_device_question,
    is_ambiguous_device_name,
    is_explicit_location,
    remove_command_location,
    request_metadata_scope,
    same_actor_messages,
)
from boxer_company.assistant.routing.common import (
    CompanyOperationRequestContract as CompanyAssistantRequest,
)
from boxer_company.assistant.routing.common import (
    company_settings as cs,
)
from boxer_company.assistant.transport_contracts import (
    DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE,
    DEVICE_FILE_DOWNLOAD_DELIVERY_ACTION,
    DEVICE_FILE_DOWNLOAD_ROUTE,
    DEVICE_FILE_LOOKUP_ROUTE,
    DEVICE_FILE_RECOVERY_ROUTE,
    DEVICE_LOG_UPLOAD_ROUTE,
)
from boxer_company.config.deployment import get_local_zone

_YEAR_MONTH_PATTERN = re.compile(
    r"(20\d{2})\s*(?:"
    r"년\s*(0?[1-9]|1[0-2])(?:\s*월(?!\s*(?:[0-3]?\d\s*일|\d))|(?!\s*(?:월|일|[0-3]?\d\s*일|\d)))"
    r"|[-./]\s*(0?[1-9]|1[0-2])(?!\s*(?:[-./]\s*\d{1,2}|\d))"
    r")"
)


_COMPACT_YEAR_MONTH_PATTERN = re.compile(r"(?<!\d)(20\d{2})(0[1-9]|1[0-2])(?!\d)")


_BARCODE_FIELD = re.compile(r"(?:바코드\s*[:=]?\s*)?" + cs.BARCODE_PATTERN.pattern)

# 일별 장비 파일 복구와 월별 스트리밍 복원은 같은 표현을 쓴다. 영상 종류,
# 작업 하나와 월만 받을 수 있게 해 일자나 부정문 일부가 복원 요청이 되지 않도록 한다.
_STREAMING_RESTORE_COMMAND = re.compile(
    r"(?:스트리밍\s*종료\s*)?(?:(?:초음파\s*)?(?:동?영상|녹화)|recordings?|ultrasound)(?:을|를)?\s*"
    r"(?:스트리밍\s*종료\s*)?(?:복원|복구|원복|블라인드(?:를|을)?\s*해제|숨김(?:을|를)?\s*해제|"
    r"unblind|reveal|(?:공개|노출)\s*(?:처리|전환|시켜|해))" + COMMAND_SUFFIX + r"\Z",
    re.IGNORECASE,
)


_RECOVERY_GUIDE = re.compile(
    r"(?:복구|복원)\s*(?:하는\s*법|(?:하는\s*)?(?:방법|절차|가이드|매뉴얼)|하려면\s*어떻게)"
    r"|어떻게\s*(?:복구|복원)\s*(?:하|해|할)"
    r"|\bhow\s+(?:to|do I|can I)\s+(?:recover|restore)\b",
    re.IGNORECASE,
)


def is_recording_recovery_guide(question: str) -> bool:
    # 바코드가 본문이나 스레드에 있어도 절차를 물은 것만으로 파일 복구를 시작하지 않는다.
    return bool(_RECOVERY_GUIDE.search(question))


def _is_recording_streaming_restore_request(question: str, barcode: str | None) -> bool:
    text = question.strip()
    if not barcode or barcode not in text or not (command := _STREAMING_RESTORE_COMMAND.search(text)):
        return False
    # 월을 생략한 단독 명령은 기존 실행부에서 연월을 다시 묻는다.
    period = _BARCODE_FIELD.sub(" ", text[:command.start()], count=1).strip()
    return not period or bool(_YEAR_MONTH_PATTERN.fullmatch(period) or _COMPACT_YEAR_MONTH_PATTERN.fullmatch(period))


def _extract_recording_streaming_restore_month(question: str) -> tuple[int, int]:
    normalized = question or ""
    year_month_match = _YEAR_MONTH_PATTERN.search(normalized)
    if year_month_match:
        month_text = year_month_match.group(2) or year_month_match.group(3)
        return int(year_month_match.group(1)), int(month_text)

    compact_match = _COMPACT_YEAR_MONTH_PATTERN.search(normalized)
    if compact_match:
        return int(compact_match.group(1)), int(compact_match.group(2))

    raise ValueError("복원할 연도와 월을 같이 입력해줘. 예: `35033165423 2024년 4월 영상 복원`")


# 명령 끝까지 소비하고 앞부분은 별도로 대상과 날짜만 허용한다. "영상다운 방법",
# "영상다운하지마", "복구 말고 영상다운" 중 어느 것도 파일 작업을 시작할 수 없다.
_FILE_MEDIA = r"(?:(?:장비(?:에)?|디바이스|로컬)\s*)?(?:(?:이|초음파)\s*)?(?:동?영상(?:\s*파일)?|파일)(?:을|를)?"
_FILE_COMMAND = re.compile(
    rf"(?:(?P<download>{_FILE_MEDIA}\s*(?:다운(?:로드)?|꺼내|받아|내려받아)|다운로드|받아\s*줘|내려받아)"
    rf"|(?P<recovery>(?:{_FILE_MEDIA}\s*)?복구)"
    r"|(?P<file_id>(?:파일|file)\s*(?:id|아이디)(?:\s*(?:확인|조회|알려|보여))?)"
    r"|(?P<log>(?:장비\s*)?로그(?:를)?\s*(?:업로드(?:\s*(?:확인|요청))?|올려|요청)"
    r"|(?:check\s+)?log\s+(?:re)?upload|(?:re)?upload\s+log)"
    r"|(?P<lookup>파일\s*확인|(?:(?:장비(?:에)?|디바이스|로컬)\s*)?남은\s*(?:영상|파일)(?:\s*목록)?"
    r"|(?:장비(?:에)?|디바이스|로컬)\s*(?:영상|파일)(?:\s*(?:목록|조회|확인))?"
    rf"|{_FILE_MEDIA}\s*(?:이|가)?\s*(?:있(?:나|어|는지)|존재(?:\s*여부)?)(?:\s*(?:확인|알려))?\??))"
    + COMMAND_SUFFIX + r"\Z",
    re.IGNORECASE,
)


_HOSPITAL_HINT_TOKENS = ("병원", "의원", "클리닉", "센터")


_ROOM_HINT_TOKENS = ("진료실", "병실", "초음파실", "분만실", "수술실", "상담실")


def _clean_log_upload_scope_value(value: str) -> str:
    normalized = " ".join(str(value or "").split()).strip().strip("`'\"")
    normalized = re.sub(r"(?<!\d)\d{11}(?!\d)", "", normalized)
    normalized = re.sub(
        r"\b(?:로그|업로드|확인해줘|확인해|확인|해줘|해주세요|부탁|요청|장비|마미박스|전원|운영)\b",
        " ",
        normalized,
        flags=re.IGNORECASE,
    )
    normalized = re.sub(r"\b(?:today|check|upload|request|log|device)\b", " ", normalized, flags=re.IGNORECASE)
    normalized = re.sub(r"(?<!\d)(20\d{2}|19\d{2})[-./]\d{1,2}[-./]\d{1,2}(?!\d)", " ", normalized)
    normalized = re.sub(r"(?<!\d)\d{1,2}\s*월\s*\d{1,2}\s*일(?!\d)", " ", normalized)
    normalized = re.sub(r"[/:|]+$", "", normalized)
    return " ".join(normalized.split()).strip(" /")


def _looks_like_hospital_name(value: str) -> bool:
    normalized = _clean_log_upload_scope_value(value)
    return bool(normalized) and any(token in normalized for token in _HOSPITAL_HINT_TOKENS)


def _looks_like_room_name(value: str) -> bool:
    normalized = _clean_log_upload_scope_value(value)
    return bool(normalized) and any(token in normalized for token in _ROOM_HINT_TOKENS)


def _extract_hospital_room_scope_for_log_upload(question: str) -> tuple[str | None, str | None]:
    normalized = _normalize_device_question(question)
    hospital_name, room_name = _extract_hospital_room_scope(normalized)
    hospital_name = _clean_log_upload_scope_value(hospital_name or "")
    room_name = _clean_log_upload_scope_value(room_name or "")
    if _looks_like_hospital_name(hospital_name) and _looks_like_room_name(room_name):
        return hospital_name, room_name

    slash_parts = [_clean_log_upload_scope_value(part) for part in re.split(r"\s*/\s*", normalized) if part.strip()]
    for index, part in enumerate(slash_parts):
        if not _looks_like_hospital_name(part):
            continue
        for candidate_room in slash_parts[index + 1 :]:
            if _looks_like_room_name(candidate_room):
                return part, candidate_room

    compact_text = _clean_log_upload_scope_value(normalized)
    if not compact_text:
        return None, None
    room_patterns = [
        r"(?P<hospital>.+?)\s+(?P<room>(?:초음파실|진료실|병실|분만실|수술실|상담실)\S*)$",
        r"(?P<hospital>.+?)\s+(?P<room>\S*(?:초음파실|진료실|병실|분만실|수술실|상담실)\S*)$",
    ]
    for pattern in room_patterns:
        match = re.search(pattern, compact_text)
        if not match:
            continue
        hospital_candidate = _clean_log_upload_scope_value(match.group("hospital"))
        room_candidate = _clean_log_upload_scope_value(match.group("room"))
        if _looks_like_hospital_name(hospital_candidate) and _looks_like_room_name(room_candidate):
            return hospital_candidate, room_candidate

    return None, None


_OPERATIONS_ROUTE_GROUP = "operations"


_FILE_ROOM_LABEL_PATTERN = re.compile(
    r"(?:^|(?<=[\s)]))(?:병실(?:명)?|진료실명)(?:[ \t]*[:=][ \t]*|[ \t]+|$)",
    re.MULTILINE,
)


def _is_file_location(hospital: str | None, room: str | None, *, structured: bool) -> bool:
    """파일 2차 입력에서 필드가 분리된 경우에만 복합 명칭과 MDA의 사내 장소명을 받는다."""
    if not hospital or not room or cs.BARCODE_PATTERN.search(hospital) or cs.BARCODE_PATTERN.search(room):
        return False
    if is_explicit_location(hospital, room):
        return True
    if not structured:
        return False
    # '서울 예시병원'의 앞 단어가 다른 병원, 병실이나 장비라면 두 대상을 합치지 않는다.
    # 검증에만 뒷부분을 쓰고 DB에는 입력한 전체 이름으로 정확히 일치하는 장소를 요청한다.
    prefix, _, name = hospital.partition(" ")
    if name and not name.startswith("("):
        if (
            not re.fullmatch(r"[가-힣A-Za-z]+", prefix)
            or is_explicit_location(prefix, None)
            or prefix.endswith(("실", "말고", "취소", "제외"))
        ):
            return False
        return is_explicit_location(name, room)
    return bool(
        re.fullmatch(r"[가-힣A-Za-z]+(?:실|재단)(?:\s*\([가-힣A-Za-z]+\))?", hospital)
        and is_explicit_location(None, room)
    )


@dataclass(frozen=True, slots=True)
class DeviceFileCommand:
    """파일 명령에서 분리한 대상과 날짜다. 실행 시 장비명이나 병실에서 날짜를 다시 찾지 않는다."""

    route: str
    date_field: str = ""
    device_name: str | None = None
    hospital_name: str | None = None
    room_name: str | None = None
    barcode: str | None = None
    probe_remote: bool = True
    is_receipt: bool = False

    def resolve_day(self, request: CompanyAssistantRequest) -> tuple[str, bool]:
        """슬랙 알림 대조, 실제 작업과 전달 확인 모두 원래 요청일 기준으로 날짜를 계산한다."""
        timestamp = str(request.metadata.get("message_id") or "")
        reference = None
        if request.channel == "slack" and re.fullmatch(r"\d{10}(?:\.\d+)?", timestamp):
            reference = datetime.fromtimestamp(int(timestamp.partition(".")[0]), get_local_zone()).date()
        return _extract_log_date_with_presence(self.date_field, reference_date=reference)

    def matches_scope(self, request: CompanyAssistantRequest) -> bool:
        """전송된 범위는 원문의 대상을 제한하는 데만 쓴다. 다른 대상이나 미확정 대상은 거부한다."""
        scope = request_metadata_scope(request)
        return all(
            not supplied or (target or "").casefold() == supplied.casefold()
            for supplied, target in (
                (scope.barcode, self.barcode),
                (scope.device_name, self.device_name),
                (scope.hospital_name, self.hospital_name),
                (scope.room_name, self.room_name),
            )
        )


_FILE_ROUTES = {
    "download": DEVICE_FILE_DOWNLOAD_ROUTE,
    "recovery": DEVICE_FILE_RECOVERY_ROUTE,
    "log": DEVICE_LOG_UPLOAD_ROUTE,
    "lookup": DEVICE_FILE_LOOKUP_ROUTE,
    "file_id": DEVICE_FILE_LOOKUP_ROUTE,
}


def is_bare_download_request(question: str) -> bool:
    """검증된 알림의 대상을 보완할 때만 대상 없는 단독 다운로드 명령을 허용한다."""
    command = _FILE_COMMAND.fullmatch(question.strip())
    return bool(command and command.lastgroup == "download")


def parse_file_command(question: str) -> DeviceFileCommand | None:
    """명령 하나와 대상 필드만 소비한다. 다른 지시나 두 번째 대상이 남으면 실행하지 않는다."""
    text = question.strip()
    match = _FILE_COMMAND.search(text)
    if not match or not match.lastgroup:
        return None
    action = match.lastgroup
    command = DeviceFileCommand(_FILE_ROUTES[action], probe_remote=action != "file_id")
    fields = text[:match.start()]
    # 202504는 월별 스트리밍 복원과 일자별 장비 복구가 겹치므로 두 경로로 보내지 않는다.
    if action == "recovery" and _COMPACT_YEAR_MONTH_PATTERN.search(fields) and _STREAMING_RESTORE_COMMAND.search(text):
        return None
    return _parse_file_fields(command, fields)


def _parse_file_fields(command: DeviceFileCommand, fields: str) -> DeviceFileCommand | None:
    """현재 명령과 직전 대상 입력 모두 같은 문법으로 전체 필드를 검증한다."""
    scope = " ".join(fields.split())
    is_log = command.route == DEVICE_LOG_UPLOAD_ROUTE
    # 바코드 한 건만 소비한다. 추가 바코드가 남으면 아래 날짜 필드 검사에서 거부된다.
    if not is_log and (barcode := _BARCODE_FIELD.search(scope)):
        command = replace(command, barcode=barcode[1])
        # 5줄 양식의 'A-2'는 병실명이다. 장비로 판정하기 전에 위치를 먼저 확정한다.
        if location := _extract_multiline_file_location(fields):
            hospital, room, day = location
            return replace(command, hospital_name=hospital, room_name=room, date_field=day)
        scope = (scope[:barcode.start()] + " " + scope[barcode.end():]).strip()

    # 날짜가 위치 앞에 올 때 '어제 테스트병원' 전체를 병원명으로 사용하지 않는다.
    # 위치는 한 쌍만 제거해 추가 병실, 지시, 날짜가 섞인 문장을 거부한다.
    hospital = room = None
    room_label = _FILE_ROOM_LABEL_PATTERN.search(scope)
    if room_label or any(token in scope for token in _ROOM_HINT_TOKENS):
        first, _, rest = scope.partition(" ")
        address = rest if _is_log_date_field(first) else scope
        hospital, room = (
            _extract_hospital_room_scope_for_log_upload(address)
            if is_log else _extract_hospital_room_scope(address)
        )
        labeled = bool(not is_log and room_label and re.match(r"병원명(?:\s|[:=])", address))
        if not _is_file_location(hospital, room, structured=labeled):
            return None
        scope = remove_command_location(scope, hospital, room)

    devices = _explicit_device_names(scope)
    # 로그 업로드는 장비명과 병실이 일치하는지 대조할 수 없어 둘을 함께 받지 않는다.
    if len(devices) > 1 or (is_log and devices and hospital):
        return None
    device = next(iter(devices.values()), None)
    if device:
        if is_ambiguous_device_name(device):
            return None
        scope = re.sub(
            rf"(?:(?:장비명|devicename)\s*[:=]?\s*)?{re.escape(device)}",
            " ", scope, count=1, flags=re.IGNORECASE,
        ).strip()
    date_field = re.sub(r"^(?:날짜|일자)\s*[:=]?\s*", "", scope)
    # 날짜를 생략한 로그 확인은 오늘이지만, '날짜:'만 남은 불완전한 명령은 실행하지 않는다.
    if scope and not _is_log_date_field(date_field):
        return None
    return replace(command, date_field=date_field, device_name=device, hospital_name=hospital, room_name=room)


def needs_device_file_operation_context(question: str) -> bool:
    """현재 명령에 대상이 없을 때만 요청자 본인의 스레드 발화를 확인한다."""
    command = parse_file_command(question)
    if command is None or command.barcode:
        return False
    return command.route != DEVICE_LOG_UPLOAD_ROUTE or not (command.device_name or command.hospital_name)


def resolve_file_command(request: CompanyAssistantRequest) -> DeviceFileCommand | None:
    """원문에 생략한 대상만 같은 작성자의 이전 발화로 보완한다."""
    command = parse_file_command(request.question)
    if command is None:
        return None
    if command.route == DEVICE_LOG_UPLOAD_ROUTE:
        if command.device_name or command.hospital_name:
            return command
        # 로그 업로드는 장비에 명령을 보낼 수 있다. 직전 발화가 온전한 위치 한 쌍일
        # 때만 이어받고, 새 장비명이나 불완전한 위치를 건너뛰어 과거 병실을 쓰지 않는다.
        previous = next(same_actor_messages(request), None)
        if not previous:
            return None
        text = previous["text"].strip()
        hospital, room = _extract_hospital_room_scope_for_log_upload(text)
        if not is_explicit_location(hospital, room) or remove_command_location(text, hospital, room):
            return None
        return replace(command, hospital_name=hospital, room_name=room)
    if command.barcode:
        return command
    # 검증된 알림은 이미 현재 명령에 바코드가 있다. 일반 후속은 취소, 정정이나
    # 화제 전환을 건너뛰어 과거 바코드를 재사용하지 않도록 직전 발화만 확인한다.
    previous = next(same_actor_messages(request), None)
    if previous:
        text = re.sub(r"^<@[^>]+>\s*", "", previous["text"].strip())
        # '바코드 영상 몇 개야?'의 대상도 유지한다. 집계 문구를 제외한 나머지는
        # 동일한 필드 검사를 거치므로 부정 표현이나 복수 대상은 이어받지 않는다.
        if count := _SCOPE_COUNT_QUERY_SUFFIX_PATTERN.search(text):
            fields = re.sub(_FILE_MEDIA + r"$", "", text[:count.start()].rstrip())
            target = _parse_file_fields(command, fields)
        else:
            target = parse_file_command(text) or _parse_file_fields(command, text)
        # 날짜와 작업 종류는 현재 지시만 사용한다. 장비나 병실을 버리면 다른
        # 병원까지 검색할 수 있으므로 이전 범위도 유지하고 충돌하면 다시 묻는다.
        if target and target.barcode and all(
            not current or not prior or current.casefold() == prior.casefold()
            for current, prior in (
                (command.device_name, target.device_name),
                (command.hospital_name, target.hospital_name),
                (command.room_name, target.room_name),
            )
        ):
            return replace(
                command, barcode=target.barcode,
                device_name=command.device_name or target.device_name,
                hospital_name=command.hospital_name or target.hospital_name,
                room_name=command.room_name or target.room_name,
            )
    if command.route == DEVICE_FILE_DOWNLOAD_ROUTE:
        return replace(command, route=DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE)
    if command.route == DEVICE_FILE_RECOVERY_ROUTE:
        # 불완전한 복구 명령도 전용 작업 권한을 확인하고 실행부에서 대상을 다시 묻는다.
        return command
    return None


def resolve_device_file_operation_scope(
    request: CompanyAssistantRequest,
) -> tuple[str | None, str | None]:
    """슬랙의 MDA 알림 대조와 실제 파일 작업이 같은 대상과 날짜를 사용한다."""
    command = resolve_file_command(request)
    if not command or not command.matches_scope(request):
        return None, None
    try:
        day, explicit = command.resolve_day(request)
    except ValueError:
        return command.barcode, None
    return command.barcode, day if explicit else None


def resolve_file_operation(request: CompanyAssistantRequest) -> DeviceFileCommand | None:
    """분류와 실행에서 같은 작업을 확정한다. DM 전달 영수증은 원문을 다시 실행하지 않는다."""
    if str(request.metadata.get("route_group") or "").strip() != _OPERATIONS_ROUTE_GROUP:
        return None
    action = request.metadata.get("operation_action")
    if action is not None:
        if (
            isinstance(action, Mapping)
            and action.keys() == {"name", "phase", "delivery"}
            and action.get("name") == DEVICE_FILE_DOWNLOAD_DELIVERY_ACTION
            and action.get("phase") == "delivered"
        ):
            return DeviceFileCommand(DEVICE_FILE_DOWNLOAD_ROUTE, probe_remote=False, is_receipt=True)
        # 다른 작업이나 잘못된 영수증에 포함된 원문으로 장비 작업을 새로 시작하지 않는다.
        return None
    return resolve_file_command(request)


def match_device_file_operation_route(request: CompanyAssistantRequest) -> str | None:
    command = resolve_file_operation(request)
    return command.route if command else None


def _extract_multiline_file_location(question: str) -> tuple[str, str, str] | None:
    """작업을 제외한 바코드, 병원, 병실, 날짜가 각각 한 줄씩 입력된 경우의 범위다."""

    fields = [line.strip().strip("`'\"“”‘’").strip() for line in question.splitlines()]
    lines = [field for field in fields if field]
    if len(lines) != 4:
        return None
    barcode, hospital, room, date_field = lines
    date_field = re.sub(r"^(?:날짜|일자)\s*(?:[:=]\s*)?", "", date_field)
    if not cs.BARCODE_PATTERN.fullmatch(barcode) or not _is_log_date_field(date_field):
        return None

    # 병실명을 장비명으로 오인하지 않도록 A-2 같은 위치 식별자도 필드로 검증한다.
    hospital = re.sub(r"^병원(?:명)?(?:\s*[:=]\s*|\s+|$)", "", hospital)
    room_label = _FILE_ROOM_LABEL_PATTERN.match(room)
    if room_label is not None:
        room = room[room_label.end():]
    if not _is_file_location(hospital, room, structured=True):
        return None
    return hospital, room, date_field


def _explicit_device_names(question: str) -> dict[str, str]:
    normalized = re.sub(r"<@[^>]+>", " ", str(question or ""))
    candidates = [
        *(match.group(1) for match in _DEVICE_NAME_SCOPE_PATTERN.finditer(normalized)),
        *(match.group(1) for match in _DEVICE_NAME_TOKEN_PATTERN.finditer(normalized)),
    ]
    exact: dict[str, str] = {}
    for raw_candidate in candidates:
        candidate = str(raw_candidate or "").strip().strip("`'\"")
        if candidate and cs.S3_DEVICE_NAME_PATTERN.fullmatch(candidate):
            exact.setdefault(candidate.casefold(), candidate)
    return exact
