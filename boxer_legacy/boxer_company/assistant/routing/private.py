"""Admin·app-user·barcode operation의 provider-free 분류 정본이다."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_TOKEN_PATTERN,
    COMMAND_SUFFIX,
    AssistantRequestScopeMismatch,
    _normalize_spaces,
    resolve_assistant_request_scope,
    window_assistant_context_entries,
)
from boxer_company.assistant.routing.common import (
    CompanyOperationRequestContract as CompanyAssistantRequest,
)
from boxer_company.assistant.routing.common import (
    company_settings as cs,
)
from boxer_company.assistant.routing.common import (
    core_settings as s,
)
from boxer_company.assistant.routing.files import (
    _is_recording_streaming_restore_request,
)
from boxer_company.assistant.routing.knowledge import (
    looks_like_barcode_policy_question,
)
from boxer_company.recordings.query_dates import _DATE_PATTERN


def _extract_db_query(question: str) -> str | None:
    normalized = (question or "").strip()
    lowered = normalized.lower()
    if lowered.startswith("db 조회"):
        return normalized[5:].strip()
    if lowered.startswith("db조회"):
        return normalized[4:].strip()
    return None


_PROFILE_LOOKUP = r"(?:유저|산모)\s*조회"


def _app_user_command(question: str, barcode: str, command: str) -> bool:
    """앱 사용자 조회는 현재 문장에 대상 하나와 조회 명령만 있을 때 허용한다."""
    target = rf"(?:바코드\s*[:=]?\s*)?{re.escape(barcode)}"
    return bool(re.fullmatch(
        rf"(?:{target}\s*{command}|{command}\s*{target})" + COMMAND_SUFFIX,
        question.strip(), re.IGNORECASE,
    ))


def _should_analyze_app_user_baby_selection(question: str, barcode: str) -> bool:
    # 이 분석도 앱 사용자 API를 호출하므로 예시 속 바코드나 타인의 정보로 조회하지 않는다.
    return _app_user_command(
        question, barcode,
        rf"(?:{_PROFILE_LOOKUP}|람다|lambda)(?:에서|시)?\s*(?:아기|아이|태아)?\s*"
        r"(?:한\s*명만|하나만|선택|누락|안\s*나)(?:\s*(?:나오는|오는|되는|된|보이는|선택되는))?"
        r"\s*(?:원인(?:\s*분석)?|분석|이유)",
    )


def _should_lookup_barcode(question: str, barcode: str) -> bool:
    return _app_user_command(question, barcode, _PROFILE_LOOKUP)


_BARCODE_VALIDATION_CONTEXT_HINTS = (
    "유효성 검사",
    "유효성 검증",
    "바코드 검증",
    "걸리는 바코드",
    "막히는 바코드",
    "차단 대상",
    "제한 대상",
    "special_barcodes",
    "special barcode",
)


_BARCODE_VALIDATION_STATUS_HINTS = (
    "걸리",
    "막히",
    "차단",
    "제한",
    "통과",
    "허용",
    "무료 바코드",
    "무료바코드",
    "핑크 바코드",
    "핑크바코드",
    "pink barcode",
    "FREE",
    "환불 바코드",
    "환불바코드",
    "환불",
    "REFUND",
    "refund",
)


_BARCODE_VALIDATION_POLICY_HINTS = (
    "기준",
    "정책",
    "규칙",
    "방법",
)


_PINK_CLASSIFICATION_REASON_HINTS = (
    "왜",
    "이유",
    "분류되지",
    "분류 안",
    "기록되지",
    "기록 안",
    "등록되지",
    "등록 안",
    "안됐",
    "안 됐",
    "누락",
    "대조",
    "첫 녹화",
    "첫녹화",
)


_PINK_CLASSIFICATION_SUBJECT_HINTS = (
    "핑크",
    "무료",
    "FREE",
    "special_barcodes",
    "special barcode",
)


def _contains_any_hint(question: str, hints: tuple[str, ...]) -> bool:
    normalized = str(question or "").strip()
    lowered = normalized.lower()
    return any(hint in normalized or hint.lower() in lowered for hint in hints)


def _is_barcode_validation_status_request(question: str, barcode: str | None) -> bool:
    # 정책 사례의 차단/환불 표현을 특정 바코드의 현재 상태 조회로 해석하지 않는다.
    if looks_like_barcode_policy_question(question):
        return False
    if not str(barcode or "").strip():
        return False
    normalized = str(question or "").strip()
    if not normalized:
        return False
    has_status_hint = _contains_any_hint(
        normalized,
        _BARCODE_VALIDATION_STATUS_HINTS,
    )
    if (
        _contains_any_hint(normalized, _BARCODE_VALIDATION_POLICY_HINTS)
        and not has_status_hint
    ):
        # thread에 바코드가 있어도 "검증 기준" 같은 플레이북 질문은
        # 현재 바코드의 MDA 상태 조회로 선점하지 않는다.
        return False
    if _contains_any_hint(normalized, _BARCODE_VALIDATION_CONTEXT_HINTS):
        return True
    return has_status_hint


def _is_barcode_pink_classification_reason_request(question: str, barcode: str | None) -> bool:
    # 첫 영상 삭제/이전의 가정형 질문은 등록 병원 대조가 아니라 정책 근거로 답한다.
    if looks_like_barcode_policy_question(question):
        return False
    if not str(barcode or "").strip():
        return False
    normalized = str(question or "").strip()
    if not normalized:
        return False
    return _contains_any_hint(
        normalized,
        _PINK_CLASSIFICATION_SUBJECT_HINTS,
    ) and _contains_any_hint(normalized, _PINK_CLASSIFICATION_REASON_HINTS)


_RESTRICTION = re.compile(
    r"핑크|무료바코드|환불|제한(?:목록|바코드|대상|인데)|차단|안막|막히지않|유효성검사|바코드검증"
    r"|pinkbarcode|special_barcodes|refund"
)
_RECORDING_PASSED = re.compile(
    r"(?:녹화|촬영|저장)(?:가|이|를|을|는)?(?:왜|어떻게|그대로|정상적으로)?"
    r"(?:진행(?!되지않|이?안|실패)|시작|성공|허용|완료|통과|돼|됐|되었|된|됨|했|한이유|가능했)"
    r"|찍혔|찍힌|통과(?:했|됐|된|되었)|뚫렸|안막[혔히힌]|막히지않"
    r"|차단이?(?:왜|어떻게)?(?:되지)?(?:안|않|못)"
)
# 단순 검사 실패와 검사 설정의 적용 지연을 분리한다.
_VALIDATION_SYNC = re.compile(
    r"동기화|싱크|목록반영|cfg1_barcode_sync_date|유효성검사.{0,24}(?:적용|반영|지연|늦)"
)
_DELAY = re.compile(r"늦|지연|안됐|안된|안되|않았|누락|실패|밀렸|밀린|미반영|언제(?:적용|반영)")


def _has_validation_incident(text: str) -> bool:
    # '첫 녹화 후 왜 핑크로 분류됐어?'는 등록 사유 조회를 유지한다.
    if "첫녹화" in text and ("분류" in text or "날짜" in text) and "차단" not in text:
        return False
    restriction = _RESTRICTION.search(text)
    return bool(
        (restriction and _RECORDING_PASSED.search(text))
        or (_VALIDATION_SYNC.search(text) and _DELAY.search(text) and (restriction or "바코드" in text))
    )


def _is_incident_target_answer(question: str) -> bool:
    # 누락된 대상만 보충한 답글은 첫 질문의 권한 경계를 유지한다.
    # 다른 동사가 섞인 장비 정보 요청, 새 조회와 변경 명령은 포함하지 않는다.
    text, devices = _DEVICE_NAME_TOKEN_PATTERN.subn(" ", question)
    text, barcodes = cs.BARCODE_PATTERN.subn(" ", text)
    text, dates = _DATE_PATTERN.subn(" ", text)
    return bool(
        (devices or barcodes or dates)
        and re.fullmatch(r"(?:바코드|번호|장비명?|날짜|일자|녹화일|은|는|이야|야|이요|요|입니다|[\s,.?!:=\x60])*", text)
    )


def is_barcode_recording_investigation(request: CompanyAssistantRequest) -> bool:
    """판정이 기대와 달랐던 사건만 기존 바코드 조회 권한 안에서 조사한다."""
    if not cs.AGENT_ENABLED or request.metadata.get("operation_action") is not None:
        return False
    text = re.sub(r"\s+", "", request.question).lower()
    passed = _RECORDING_PASSED.search(text)
    if passed or _VALIDATION_SYNC.search(text):
        if looks_like_barcode_policy_question(request.question):
            return False
        if _has_validation_incident(text):
            return True
        if not (passed or _DELAY.search(text) or "왜" in text or "이력" in text):
            return False
    elif not request.context_entries or not _is_incident_target_answer(request.question):
        return False

    # '그럼 동기화가 안 된 거야?'는 같은 사람의 직전 사건에만 연결한다.
    # 다른 사람의 장비나 문서 속 예시로 실데이터 조회를 시작하지 않는다.
    if not request.actor_id:
        return False
    for entry in reversed(window_assistant_context_entries(request)[-8:]):
        if (
            entry.get("kind", "message") != "message"
            or entry.get("source") != "slack"
            or entry.get("author_id") != request.actor_id
            or (entry.get("created_at") and entry["created_at"] == request.metadata.get("message_id"))
        ):
            continue
        previous = re.sub(r"\s+", "", entry["text"]).lower()
        if _has_validation_incident(previous):
            return not looks_like_barcode_policy_question(entry["text"])
        if not (_VALIDATION_SYNC.search(previous) or _is_incident_target_answer(entry["text"])):
            break
    return False


_REQUEST_LOG_PREFIXES = (
    "요청 로그",
    "요청로그",
    "request log",
    "requestlog",
)


_REQUEST_LOG_OVERVIEW_PREFIXES = (
    "요청 통계",
    "요청통계",
)


_REQUEST_LOG_DATE_PATTERN = re.compile(r"20\d{2}-\d{2}-\d{2}")
_REQUEST_LOG_LIMIT_PATTERN = re.compile(r"(100|[1-9]\d?)(?:개|건)?")
_REQUEST_LOG_SUFFIX = re.compile(r"(?:조회|확인|보여|알려)" + COMMAND_SUFFIX + r"\Z")
_REQUEST_LOG_MODES = {
    "사용자": "users", "유저": "users", "user": "users", "users": "users",
    "라우트": "routes", "경로": "routes", "route": "routes", "routes": "routes",
    "최근": "recent", "recent": "recent",
}


@dataclass(frozen=True)
class RequestLogQuerySpec:
    mode: str
    target_date: str | None
    scope_label: str
    limit: int
    user_query: str | None = None


def _extract_request_log_query(question: str) -> RequestLogQuerySpec | None:
    """현재 명령의 종류와 대상, 기간, 건수를 분리하고 상충하는 조건은 조회하지 않는다."""
    normalized = _normalize_spaces(question)
    for prefix in (*_REQUEST_LOG_PREFIXES, *_REQUEST_LOG_OVERVIEW_PREFIXES):
        if normalized.lower().startswith(prefix):
            remainder = _REQUEST_LOG_SUFFIX.sub("", normalized[len(prefix):]).strip()
            break
    else:
        return None

    # '최근20건', '사용자오늘'처럼 붙여 쓴 기존 명령도 받되, 이름이나 Slack ID의
    # 일부를 기간이나 건수로 사용하지 않는다. Allison은 전체 기간(all)이 아니다.
    remainder = re.sub(r"^(최근|사용자|유저|라우트|경로)(?=오늘|어제|전체|누적|\d)", r"\1 ", remainder)
    summary = prefix in _REQUEST_LOG_OVERVIEW_PREFIXES
    mode = period = user_query = limit = None
    # '요청 로그 하지마'의 뒷말을 사용자명으로 해석하지 않는다. 기존 영문 이름과
    # Slack ID는 그대로 받고, 한글이나 공백이 있는 이름은 큰따옴표로 경계를 표시한다.
    remainder = remainder.replace("“", '"').replace("”", '"')
    for field in re.findall(r'"[^"]+"|\S+', remainder):
        token = field.lower()
        if token in _REQUEST_LOG_MODES:
            if mode is not None:
                return None
            mode = _REQUEST_LOG_MODES[token]
        elif token in {"오늘", "어제", "전체", "누적", "today", "yesterday", "all"} or _REQUEST_LOG_DATE_PATTERN.fullmatch(token):
            if period is not None:
                return None
            period = token
        elif count := _REQUEST_LOG_LIMIT_PATTERN.fullmatch(token):
            if limit is not None:
                return None
            limit = int(count.group(1))
        elif token in {"통계", "요약", "overview", "summary"}:
            summary = True
        elif user_query is None and re.fullmatch(r'[A-Za-z][A-Za-z0-9.-]*|"[가-힣A-Za-z][가-힣A-Za-z0-9 .-]*"', field):
            user_query = field.strip('"')
        else:
            return None

    # 요약을 원문 목록으로 바꾸거나 통계에서 사용자 필터를 버리고 전체를 조회하지 않는다.
    if (user_query and (mode or summary)) or (summary and mode == "recent"):
        return None
    mode = mode or ("overview" if summary else "recent")
    default_limit, max_limit = {
        "recent": (100, 100), "overview": (5, 10), "users": (10, 20), "routes": (10, 20),
    }[mode]

    # 요청 로그의 현지 날짜로 한 번만 계산한다. 미지정은 오늘, 명시한 전체만 무제한이다.
    if period in {"전체", "누적", "all"}:
        target_date, scope_label = None, "전체 누적"
    elif period and _REQUEST_LOG_DATE_PATTERN.fullmatch(period):
        try:
            target_date = datetime.strptime(period, "%Y-%m-%d").date().isoformat()
        except ValueError:
            return None
        scope_label = f"`{target_date}`"
    else:
        today = datetime.now(ZoneInfo(s.REQUEST_LOG_TIMEZONE)).date()
        yesterday = period in {"어제", "yesterday"}
        target_date = (today - timedelta(days=1) if yesterday else today).isoformat()
        scope_label = f"{'어제' if yesterday else '오늘'} (`{target_date}`)"
    return RequestLogQuerySpec(
        mode=mode, target_date=target_date, scope_label=scope_label,
        limit=min(limit or default_limit, max_limit), user_query=user_query,
    )


def _extract_s3_log_request(normalized_question: str) -> dict[str, str]:
    # 조회 문장을 토큰 전체로 대조한다. 첫 장비나 날짜를 고르고 나머지 지시를
    # 무시하면 금지 문구, 복수 대상, 조회 방법 질문도 실제 로그를 읽게 된다.
    device_name = date_token = ""
    for token in normalized_question.split():
        if token.lower() in cs.S3_LOG_RESERVED_TOKENS:
            continue
        path = cs.S3_LOG_PATH_PATTERN.fullmatch(token)
        file = cs.S3_LOG_FILE_TOKEN_PATTERN.fullmatch(token)
        if path and not device_name and not date_token:
            device_name, date_token = path.groups()
        elif file or cs.S3_LOG_DATE_TOKEN_PATTERN.fullmatch(token):
            if date_token:
                raise ValueError("조회할 날짜를 하루만 입력해줘")
            date_token = file.group(1) if file else token
        elif not device_name and cs.S3_DEVICE_NAME_PATTERN.fullmatch(token):
            device_name = token
        else:
            raise ValueError("장비 한 대와 날짜 하루만 입력해줘. 예: s3 로그 MB-200 2026-03-04")

    if not date_token:
        raise ValueError("로그 조회는 날짜가 필요해. 예: s3 로그 <device-name> 2026-03-04")
    try:
        datetime.strptime(date_token, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("날짜 형식은 YYYY-MM-DD로 입력해줘") from exc

    if not device_name:
        raise ValueError("장비명을 같이 입력해줘. 예: s3 로그 <device-name> 2026-03-04")

    return {"kind": "log", "device_name": device_name, "log_date": date_token}


def _extract_s3_request(question: str) -> dict[str, str] | None:
    normalized = _normalize_spaces(question)
    if not normalized:
        return None

    lowered = normalized.lower()
    if not re.match(r"^s3(\s|$)", lowered):
        return None

    if "로그" in normalized or "log" in lowered:
        return _extract_s3_log_request(normalized)

    if any(keyword in normalized for keyword in ("초음파", "영상")) or "ultrasound" in lowered:
        match = re.fullmatch(
            r"s3\s+(?:(?:초음파\s*)?영상|초음파|ultrasound)\s+(?:바코드\s*)?(\d{11})"
            r"(?:\s*(?:조회|확인|보여))?" + COMMAND_SUFFIX, normalized, re.IGNORECASE,
        )
        if not match:
            raise ValueError("영상 조회는 바코드 하나만 입력해줘. 예: s3 영상 12345678910")
        return {"kind": "ultrasound", "barcode": match.group(1)}

    raise ValueError("지원 형식: s3 영상 <바코드> 또는 s3 로그 <장비명> <YYYY-MM-DD>")


OPERATIONS_ROUTE_GROUP = "operations"


APP_USER_PROFILE_ROUTE = "app_user_lookup"


APP_USER_BABY_ANALYSIS_ROUTE = "app_user_baby_selection_analysis"


BARCODE_VALIDATION_STATUS_ROUTE = "barcode_validation_status"


BARCODE_PINK_CLASSIFICATION_ROUTE = "barcode_pink_classification_reason"


ADMIN_S3_ULTRASOUND_ROUTE = "admin_s3_ultrasound"


ADMIN_S3_DEVICE_LOG_ROUTE = "admin_s3_device_log"


ADMIN_READONLY_SQL_ROUTE = "admin_readonly_sql"


ADMIN_REQUEST_LOG_ROUTE = "admin_request_log"


RECORDING_STREAMING_RESTORE_ROUTE = "recording_streaming_restore"


def match_private_operations_route(
    request: CompanyAssistantRequest,
) -> str | None:
    """외부 조회나 mutation 없이 operations 요청의 정확한 route만 고른다."""

    if not _is_operations_request(request):
        return None
    try:
        return _match_private_operations_route_strict(request)
    except AssistantRequestScopeMismatch:
        # 실제 실행 route가 같은 불일치를 값 노출 없는 guard 응답으로 닫는다.
        return None


def _is_operations_request(request: CompanyAssistantRequest) -> bool:
    return (
        str(request.metadata.get("route_group") or "").strip()
        == OPERATIONS_ROUTE_GROUP
    )


def _match_private_operations_route_strict(
    request: CompanyAssistantRequest,
) -> str | None:
    question = request.question
    barcode = resolve_assistant_request_scope(request).barcode

    # 기존 Slack은 admin handler를 Notion·장비·바코드 handler보다 먼저
    # 실행했다. 한 문장에 바코드 작업 표현이 함께 있어도 명시적인 S3/DB/
    # request-log 요청이 조회 route를 선점하도록 이 순서를 그대로 둔다.
    s3_route = _match_s3_operation(question)
    if s3_route is not None:
        return s3_route
    if _extract_request_log_query(question) is not None:
        return ADMIN_REQUEST_LOG_ROUTE
    if _extract_db_query(question) is not None:
        return ADMIN_READONLY_SQL_ROUTE

    # 더 구체적인 PII 원인 분석을 일반 profile 조회보다 먼저 고정한다.
    if barcode and _should_analyze_app_user_baby_selection(question, barcode):
        return APP_USER_BABY_ANALYSIS_ROUTE
    if barcode and _should_lookup_barcode(question, barcode):
        return APP_USER_PROFILE_ROUTE

    if barcode and _is_barcode_pink_classification_reason_request(
        question,
        barcode,
    ):
        return BARCODE_PINK_CLASSIFICATION_ROUTE
    if barcode and _is_barcode_validation_status_request(question, barcode):
        return BARCODE_VALIDATION_STATUS_ROUTE
    # 기존 barcode handler는 핑크/유효성 read를 먼저 끝낸 뒤에만 월 단위
    # streaming 복원을 실행했다. 혼합 문장에서 mutation이 앞서지 않게 한다.
    if barcode and _is_recording_streaming_restore_request(question, barcode):
        return RECORDING_STREAMING_RESTORE_ROUTE

    return None


def _match_s3_operation(question: str) -> str | None:
    """S3 parser만 실행하며 잘못된 형식도 전용 route의 안전한 안내로 보낸다."""

    try:
        request = _extract_s3_request(question)
    except ValueError:
        normalized = " ".join(str(question or "").split())
        lowered = normalized.lower()
        if not lowered.startswith("s3 ") and lowered != "s3":
            return None
        if "로그" in normalized or "log" in lowered:
            return ADMIN_S3_DEVICE_LOG_ROUTE
        if any(token in normalized for token in ("영상", "초음파")) or (
            "ultrasound" in lowered
        ):
            return ADMIN_S3_ULTRASOUND_ROUTE
        # 기존 admin handler는 `s3`로 시작한 미지원 형식도 parser 오류를
        # 바로 답했다. 첫 S3 route를 입력 오류 sink로 써 remote에서도
        # local fallback 없이 같은 안내를 반환한다.
        return ADMIN_S3_ULTRASOUND_ROUTE

    if request is None:
        return None
    if request.get("kind") == "ultrasound":
        return ADMIN_S3_ULTRASOUND_ROUTE
    if request.get("kind") == "log":
        return ADMIN_S3_DEVICE_LOG_ROUTE
    return None
