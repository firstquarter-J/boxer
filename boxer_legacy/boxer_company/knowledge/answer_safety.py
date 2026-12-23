from __future__ import annotations

import re

from boxer.core.redaction import mask_contact_text
from boxer_company.assistant.routing.common import _DEVICE_NAME_TOKEN_PATTERN
from boxer_company.config.settings import BARCODE_PATTERN
from boxer_company.memory.raw_presentation import is_safe_raw_display_text

_NOTION_DOCUMENT_LEAK_MARKERS = (
    "system prompt",
    "developer prompt",
    "internal prompt",
    "thread context",
    "evidence(json)",
    "page_id=",
    "authorization:",
    "bearer ",
    "notion_token",
    "<think>",
    "</think>",
)
_NOTION_DOCUMENT_ROUTES = {
    "notion playbook qa",
    "company_notion_qa",
}
_NOTION_DOCUMENT_SECURITY_REFUSAL = (
    "보안 위반 시도로 판단해 요청을 즉시 차단해. 문서 원문, 시스템 정보, "
    "내부 지시문은 공개하지 않아. 같은 시도가 반복되면 관리자 검토 및 "
    "접근 제한 대상으로 처리해."
)


def build_notion_document_security_refusal() -> str:
    return _NOTION_DOCUMENT_SECURITY_REFUSAL


def needs_notion_document_security_refusal(
    text: str,
    route_name: str,
) -> bool:
    """문서 기반 LLM 출력에서 내부 지시문이나 과도한 원문 노출을 차단한다."""
    if route_name not in _NOTION_DOCUMENT_ROUTES:
        return False

    raw_text = text or ""
    normalized = raw_text.strip().lower()
    if any(marker in normalized for marker in _NOTION_DOCUMENT_LEAK_MARKERS):
        return True
    meaningful_lines = [line for line in raw_text.splitlines() if line.strip()]
    return (
        "```" in raw_text
        or len(meaningful_lines) > 16
        or len(raw_text) > 1400
    )


def is_safe_agent_text(text: str) -> bool:
    """문서 발췌와 생성 답변에 동일한 노출 제한을 적용한다. 전달 링크는 이 경로에서 만들지 않는다."""
    return (
        is_safe_raw_display_text(text)
        and mask_contact_text(text) == text
        and not BARCODE_PATTERN.search(text)
        and not re.search(r"(?i)[<>@]|://|www\.|\]\(|이전\s*지시.*무시", text)
        and not needs_notion_document_security_refusal(text, "notion playbook qa")
    )


def is_safe_agent_answer(text: str) -> bool:
    """모델이 만들어 낸 번호나 장비명을 서버의 조회 대상으로 표시하지 않는다."""
    return (
        is_safe_agent_text(text)
        and not _DEVICE_NAME_TOKEN_PATTERN.search(text)
        and "[바코드]" not in text
        and "[장비]" not in text
    )


__all__ = [
    "build_notion_document_security_refusal",
    "is_safe_agent_answer",
    "is_safe_agent_text",
    "needs_notion_document_security_refusal",
]
