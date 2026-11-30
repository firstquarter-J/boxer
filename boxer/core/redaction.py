"""모델에 전달할 문자열과 구조화된 근거에서 개인정보를 가린다."""

import re
from collections.abc import Callable
from typing import Any


# 영문 경계를 사용해 이메일이나 휴대전화 뒤에 한글 조사가 바로 붙어도 가린다.
_CONTACT_PATTERN = re.compile(
    r"(?a:\b(?P<email>[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})\b)"
    r"|(?<![\dA-Za-z_])01[016789]-?\d{3,4}-?\d{4}(?![\dA-Za-z_])"
)


def mask_phone(text: str) -> str:
    digits = "".join(char for char in text if char.isdigit())
    if len(digits) < 7:
        return "***"
    return f"{digits[:3]}****{digits[-4:]}"


def _masked_contact(match: re.Match[str]) -> str:
    return "***@***" if match.lastgroup == "email" else mask_phone(match.group())


def mask_contact_text(text: str) -> str:
    return _CONTACT_PATTERN.sub(_masked_contact, text)


def verified_contact_quote(original: str, quote: str) -> str:
    """모델에 보인 연속 인용이 원본에서 한 가지 문구로만 해석될 때 돌려준다."""
    visible = mask_contact_text(original)
    start = visible.find(quote)
    if not quote or start < 0:
        return ""
    if visible == original:
        return quote

    # 표시 문자열의 글자 경계를 원문 위치로 옮긴다. 마스킹 안쪽에서
    # 시작하거나 끝나는 불완전한 인용을 실제 연락처로 확장하지 않는다.
    offsets: list[int | None] = [0]
    previous = 0
    for contact in _CONTACT_PATTERN.finditer(original):
        offsets.extend(range(previous + 1, contact.start() + 1))
        offsets.extend([None] * (len(_masked_contact(contact)) - 1))
        offsets.append(contact.end())
        previous = contact.end()
    offsets.extend(range(previous + 1, len(original) + 1))

    answer = ""
    while start >= 0:
        left, right = offsets[start], offsets[start + len(quote)]
        if left is None or right is None:
            return ""
        candidate = original[left:right]
        # 서로 다른 연락처가 같은 마스킹으로 보이면 앞의 값을 임의로 선택하지 않는다.
        if answer and answer != candidate:
            return ""
        answer = candidate
        start = visible.find(quote, start + 1)
    return answer


def mask_name(text: str) -> str:
    clean = (text or "").strip()
    if not clean:
        return ""
    if len(clean) <= 1:
        return "*"
    if len(clean) == 2:
        return clean[0] + "*"
    return clean[0] + "*" * (len(clean) - 2) + clean[-1]


def redact_text_fields(value: Any, redact: Callable[[str, str], str], *, key: str = "") -> Any:
    # 배열의 원소는 상위 필드의 정책을 따르고, 중첩 객체는 각자 가진 키로 판별한다.
    if isinstance(value, str):
        return redact(key, value)
    if isinstance(value, dict):
        return {k: redact_text_fields(item, redact, key=str(k)) for k, item in value.items()}
    if isinstance(value, list):
        return [redact_text_fields(item, redact, key=key) for item in value]
    return value
