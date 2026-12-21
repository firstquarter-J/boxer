"""녹화 읽기 규칙과 자연어 해석에서 같은 운영 날짜와 범위를 확정한다."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

from boxer_company.assistant.routing.common import (
    _DAY_BEFORE_YESTERDAY_HINTS,
    _DEVICE_NAME_SCOPE_PATTERN,
    _DEVICE_NAME_TOKEN_PATTERN,
    _LOG_DATE_PATTERNS,
    _TODAY_HINTS,
    _TOMORROW_HINTS,
    _extract_log_date_with_presence,
    _is_embedded_numeric_date_match,
    _is_log_date_field,
)
from boxer_company.config import settings as company_settings

_DATE_RANGE_WORDS = re.compile(
    r"부터|까지|이후|이전|전후|\b(?:between|since|until|after|before|through)\b|"
    r"[~～〜–—]|(?:지난|다음|이번|저번|금|작)\s*(?:주|달|월|년도?|분기)|"
    r"올해|작년|내년|\d+\s*(?:일|주|개월)\s*(?:전|동안|간)|"
    r"(?:최근|지난|향후)\s*(?:\d+\s*(?:일|주|개월)|일주일|한\s*달)|"
    r"(?:하루|이틀|사흘|나흘)\s*전|어저께|그저께|"
    r"[월화수목금토일]\s*요일|주말|\b(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)\b|"
    r"\b(?:past|last|this|next)\s+(?:\d+\s+)?(?:days?|weeks?|months?|years?)\b|"
    r"\b\d+\s+(?:days?|weeks?|months?)\s+ago\b|"
    r"\b(?:january|february|march|april|may|june|july|august|september|october|november|december)\s+\d",
    re.IGNORECASE,
)
_TIME_OF_DAY_PATTERN = re.compile(
    r"(?:오전|오후|새벽|아침|점심|저녁|낮|밤)(?=[\d\s.,!?]|[에는도쯤경]|$)|"
    # '12:00에'의 조사도 단어 문자이므로 숫자 경계로 시각을 확인한다.
    r"(?<!\d)\d{1,2}\s*시(?!간)|(?<!\d)\d{1,2}\s*:\s*\d{2}(?!\d)|"
    r"\b(?:morning|afternoon|evening|night|noon|midnight)\b|"
    r"\b\d{1,2}\s*[ap]\.?m\.?(?!\w)|\d+\s*(?:시간|분\s*(?:전|간|동안)|hours?\b|minutes?\b)",
    re.IGNORECASE,
)
_VAGUE_RECENCY = re.compile(
    r"최근|요즘|요새|방금|\brecent(?:ly)?\b|\blately\b", re.IGNORECASE
)
# 지원 날짜를 걷어낸 뒤 남은 기간과 연도는 조회 조건 누락이다. '한주병원'처럼
# 이름의 일부인 경우는 제외하고, '일주일 전'이나 '한 달간'은 날짜를 다시 묻는다.
_UNRESOLVED_PERIOD = re.compile(
    r"(?<!\d)\d+\s*(?:일|주|개월|달|년)|"
    r"(?<![가-힣])(?:일주일|[한두세네]\s*(?:주|달))(?=전|후|동안|간|치|내|의|은|는|도|\W|$)"
)
_SAME_DAY = re.compile(r"(?:그|같은)\s*날(?:짜)?")

_RELATIVE_DAY_PATTERN = re.compile(
    "|".join(
        re.escape(value)
        for value in sorted(
            (
                *_DAY_BEFORE_YESTERDAY_HINTS,
                *company_settings.YESTERDAY_HINTS,
                *_TODAY_HINTS,
                *_TOMORROW_HINTS,
            ),
            key=len,
            reverse=True,
        )
    ),
    re.IGNORECASE,
)

# 긴 날짜부터 검사해 ISO 날짜 안의 월일을 중복 집계하지 않는다.
_DATE_PATTERN = re.compile(
    "|".join(
        f"(?P<{kind}>{pattern.pattern})"
        for kind, pattern in (*_LOG_DATE_PATTERNS, ("relative", _RELATIVE_DAY_PATTERN))
    ),
    re.IGNORECASE,
)
_RANGE_JOINER = re.compile(r"\s*(?:[~～〜–—-]|부터|to|through|until)\s*", re.IGNORECASE)
# 로그에서 이미 구분하는 이벤트에 직접 붙은 순서 표현만 날짜 조건과 분리한다.
# '날짜 이후'나 '자정 이후'처럼 이벤트를 확인할 수 없는 범위는 그대로 검증한다.
_LOG_EVENT = "|".join(map(re.escape, (*company_settings.SCAN_FOCUSED_HINTS, *company_settings.LOG_ERROR_KEYWORDS)))
_LOG_EVENT_ORDER = re.compile(
    rf"(?<!\w)(?:{_LOG_EVENT})\s*(?:이후|이전|전후)|"
    rf"\b(?:after|before)\s+(?:the\s+)?(?:{_LOG_EVENT})\b",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class _DateCandidate:
    text: str | None = None
    target_date: date | None = None
    ambiguous: bool = False
    depends_on_turn_date: bool = False
    end_date: date | None = None
    references_same_day: bool = False


def _without_identifiers(text: str) -> str:
    """일자와 기간을 세기 전에 식별자를 뺀다. MB2-1218은 12월 18일 조건이 아니다."""
    text = _DEVICE_NAME_SCOPE_PATTERN.sub(" ", text)
    text = _DEVICE_NAME_TOKEN_PATTERN.sub(" ", text)
    return company_settings.BARCODE_PATTERN.sub(" ", text)


def _date_candidate(text: str, reference_date: date) -> _DateCandidate:
    # 복수 날짜, 기간과 오류를 먼저 살펴 단일 날짜 파서가 첫 값만 채택하는 일을 막는다.
    date_input = _without_identifiers(text)
    if _DATE_RANGE_WORDS.search(
        _RELATIVE_DAY_PATTERN.sub(" ", date_input)
    ) or _TIME_OF_DAY_PATTERN.search(date_input):
        return _DateCandidate(ambiguous=True)
    candidates: dict[str, _DateCandidate] = {}
    remainder = list(date_input)
    for match in _DATE_PATTERN.finditer(date_input):
        kind = match.lastgroup or ""
        # 날짜 바로 뒤의 조사는 장비명에 포함된 숫자와 다르게 처리한다.
        has_calendar_suffix = re.match(
            r"(?:은|는|에|도|의|로)", date_input[match.end() :]
        )
        if (
            kind != "relative"
            and not has_calendar_suffix
            and _is_embedded_numeric_date_match(date_input, match, kind)
        ):
            continue
        raw_date = match.group()
        # 장비 파일 명령처럼 불완전한 연도와 혼합 구분자를 거부하고 '12/1,2'의 첫날만 쓰지 않는다.
        if (kind in {"numeric_ymd", "korean_ymd"} and not _is_log_date_field(raw_date)) or re.match(
            r"\s*[,，]\s*\d{1,2}(?=[일에는]|\W|$)", date_input[match.end():]
        ):
            return _DateCandidate(ambiguous=True)
        try:
            parsed, present = _extract_log_date_with_presence(
                raw_date,
                reference_date=reference_date,
            )
        except ValueError:
            return _DateCandidate(ambiguous=True)
        if present:
            remainder[match.start() : match.end()] = " " * (match.end() - match.start())
            candidates.setdefault(
                parsed,
                _DateCandidate(
                    text=raw_date,
                    target_date=date.fromisoformat(parsed),
                    depends_on_turn_date=kind in {
                        "relative",
                        "korean_md",
                        "numeric_md",
                        "numeric_md_dash",
                        "compact_mmdd",
                    },
                ),
            )
    try:
        unparsed = "".join(remainder)
        _, present = _extract_log_date_with_presence(unparsed, reference_date=reference_date)
    except ValueError:
        return _DateCandidate(ambiguous=True)
    if present or len(candidates) > 1 or _UNRESOLVED_PERIOD.search(unparsed):
        return _DateCandidate(ambiguous=True)
    # 직전 발화의 대상과 하루를 함께 검증하는 호출자만 '그날'을 해소할 수 있다.
    # 명시한 날짜나 미지원 조건이 섞였다면 이전 날짜로 대체하지 않는다.
    if same_day := _SAME_DAY.search(date_input):
        if candidates:
            return _DateCandidate(ambiguous=True)
        return _DateCandidate(text=same_day.group(), ambiguous=True, references_same_day=True)
    return next(iter(candidates.values()), _DateCandidate())


def log_date_candidate(text: str, reference_date: date) -> _DateCandidate:
    """이벤트 순서 외에 유효한 하루가 명시돼야 그날의 로그만 조회할 수 있다."""
    conditions, events = _LOG_EVENT_ORDER.subn(" ", text)
    day = _date_candidate(conditions, reference_date)
    # 날짜가 없으면 여러 날의 기본 검색으로 확대하지 않는다. '그날'은 호출자가
    # 같은 바코드의 직전 하루만 이어받도록 기존 확인 절차를 유지한다.
    if events and not day.target_date and not day.references_same_day:
        return _DateCandidate(ambiguous=True)
    return day


def recording_count_dates(text: str, reference_date: date) -> _DateCandidate:
    """시작일과 종료일이 모두 명시된 범위만 양 끝을 포함한 집계로 보낸다."""
    # '지금까지 총 몇 개'는 별도 시작일이 없는 전체 개수 질문이다.
    date_input = _without_identifiers(text).replace("`", "")
    date_input = re.sub(r"지금\s*까지|현재\s*까지", " ", date_input)
    if _VAGUE_RECENCY.search(date_input):
        return _DateCandidate(ambiguous=True)
    dates = list(_DATE_PATTERN.finditer(date_input))
    if len(dates) == 1:
        only = dates[0]
        if re.search(r"\bfrom\s*$", date_input[:only.start()], re.IGNORECASE) or re.match(
            r"\s*(?:to\b|-)", date_input[only.end():], re.IGNORECASE
        ):
            return _DateCandidate(ambiguous=True)
    if len(dates) != 2:
        return _date_candidate(date_input, reference_date)

    first, last = dates
    joiner = date_input[first.end():last.start()].strip().lower()
    prefix = date_input[:first.start()]
    if joiner == "and" and re.search(r"\bbetween\s*$", prefix, re.IGNORECASE):
        prefix = re.sub(r"\bbetween\s*$", "", prefix, flags=re.IGNORECASE)
    elif not _RANGE_JOINER.fullmatch(joiner):
        return _DateCandidate(ambiguous=True)
    prefix = re.sub(r"\bfrom\s*$", "", prefix, flags=re.IGNORECASE)
    suffix = re.sub(r"^\s*까지", "", date_input[last.end():])
    # 기간 외에 빠뜨린 시간대, 상대일 또는 해석하지 못한 날짜가 없는지 확인한다.
    remaining = _date_candidate(prefix + " " + suffix, reference_date)
    if remaining.ambiguous or remaining.target_date:
        return _DateCandidate(ambiguous=True)
    start = _date_candidate(first.group(), reference_date)
    end = _date_candidate(last.group(), reference_date)
    if not start.target_date or not end.target_date or start.target_date > end.target_date:
        return _DateCandidate(ambiguous=True)
    return _DateCandidate(
        # '어제부터 오늘까지는?' 같은 후속 질문에서 기간 전체를 한 번에 뺄 수 있게 한다.
        text=date_input[len(prefix):len(date_input) - len(suffix)],
        target_date=start.target_date,
        end_date=end.target_date,
        depends_on_turn_date=start.depends_on_turn_date or end.depends_on_turn_date,
    )
