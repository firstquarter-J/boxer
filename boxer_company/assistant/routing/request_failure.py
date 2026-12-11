"""같은 Slack 스레드의 요청 실패를 묻는 문장 판정."""

import re

REQUEST_FAILURE_DIAGNOSIS_ROUTE = "request_failure_diagnosis"

# 동작을 묻는 일반 장애 문의 대신 박서가 이미 받은 질문에 대한 후속 문의만 받는다.
_REQUEST_FAILURE_QUESTION = re.compile(
    r"(?:(?:(?:아까|방금|직전|이전|아까\s+한|방금\s+한|내|제|위|[가-힣A-Za-z]{2,20})(?:의)?\s+)?"
    r"(?:질문|요청)(?:을|를|이|가|에|은|는)?\s+|(?:아까|방금)\s+)?"
    r"(?:박서가\s+)?왜\s+"
    r"(?:(?:답(?:변|장)?(?:을)?|대답(?:을)?|처리(?:를)?|해석(?:을)?)\s*"
    r"(?:못\s*했|안\s*했|못\s*하셨|못\s*한)|"
    r"(?:(?:실패|오류)(?:가)?\s*(?:했|났|난)|해석(?:을)?\s*못\s*했))"
    r"(?:어|어요|나요|는데|건가요|는지(?:\s*알려\s*줘)?|지|\s*거야|\s*이유)?[?!.]*"
)
_SLACK_MESSAGE_LINK = re.compile(
    r"(?:<)?https://[a-z0-9-]+\.slack\.com/archives/"
    r"([CDG][A-Z0-9]+)/p(\d{10})(\d{6})(?:\?[^\s>|]*)?(?:\|[^>]+)?(?:>)?",
    re.IGNORECASE | re.ASCII,
)


def match_request_failure_question(question: str) -> bool:
    text, link_count = _SLACK_MESSAGE_LINK.subn("", question)
    return link_count <= 1 and _REQUEST_FAILURE_QUESTION.fullmatch(text.strip()) is not None


def request_failure_message_link(question: str) -> tuple[str, str] | None:
    match = _SLACK_MESSAGE_LINK.search(question)
    if match is None:
        return None
    return match[1].upper(), f"{match[2]}.{match[3]}"
