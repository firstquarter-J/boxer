import json
from datetime import date, datetime
from decimal import Decimal
from typing import Callable
from typing import Any

from anthropic import Anthropic

from boxer.core import settings as s
from boxer.core.redaction import (
    mask_contact_text as _mask_text,
    mask_name,
    mask_phone as _mask_phone,
    redact_text_fields,
)
from boxer.core.llm import _ask_claude_with_meta, _ask_ollama_chat
from boxer.core.utils import _truncate_text

_NAME_KEYWORDS = (
    "realname",
    "fullname",
    "username",
)
_PHONE_KEYWORDS = ("phone", "phonenumber", "mobile", "tel")
_EMAIL_KEYWORDS = ("email",)


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return str(value)


def _mask_evidence_text(key: str, value: str) -> str:
    lowered = key.lower()
    if any(token in lowered for token in _PHONE_KEYWORDS):
        return _mask_phone(value)
    if any(token in lowered for token in _EMAIL_KEYWORDS):
        return "***@***"
    if any(token in lowered for token in _NAME_KEYWORDS):
        return mask_name(value)
    return _mask_text(value)


def _serialize_evidence_payload(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, default=_json_default, separators=(",", ":"))
    return _truncate_text(raw, max(500, s.LLM_SYNTHESIS_MAX_EVIDENCE_CHARS))


def _build_retrieval_synthesis_input(
    question: str,
    thread_context: str,
    evidence_payload: Any,
    *,
    extra_rules: str = "",
    output_schema: dict[str, Any] | None = None,
) -> str:
    evidence_text = _serialize_evidence_payload(evidence_payload)
    normalized_question = (question or "").strip()
    normalized_extra_rules = (extra_rules or "").rstrip()

    # 스레드 유무와 관계없이 같은 질문, 근거, 출력 규칙을 모델에 전달한다.
    context_prefix = f"Thread context (older -> newer):\n{thread_context}\n\n" if thread_context else ""
    user_input = (
        f"{context_prefix}"
        "User question:\n"
        f"{normalized_question}\n\n"
        "Evidence(JSON):\n"
        f"{evidence_text}\n\n"
        "Output rules:\n"
    )
    # JSON을 요청한 호출에는 자연어 요약 규칙을 섞지 않는다. 스키마 제약을
    # 지원하지 않는 모델도 같은 출력 계약을 프롬프트에서 읽을 수 있다.
    if output_schema is not None:
        schema_json = json.dumps(output_schema, ensure_ascii=False, separators=(",", ":"))
        return f"{user_input}Return only JSON matching this schema:\n{schema_json}{normalized_extra_rules}"
    return (
        user_input
        + "1) Answer in the user's language when it is clear from the question; otherwise answer in English.\n"
        "2) Use only evidence.\n"
        "3) If evidence is insufficient, say what is missing.\n"
        "4) Do not claim actions or results not in evidence.\n"
        "5) Do not change the requested subject or data source unless evidence explicitly supports it.\n"
        "6) For factual checks, start with direct yes/no and one-sentence reason."
        f"{normalized_extra_rules}"
    )


def _synthesize_retrieval_answer(
    question: str,
    thread_context: str,
    evidence_payload: Any,
    *,
    provider: str,
    claude_client: Anthropic | None,
    system_prompt: str | None = None,
    extra_rules: str = "",
    evidence_transform: Callable[[Any], Any] | None = None,
    max_tokens: int | None = None,
    ollama_timeout_sec: int | None = None,
    output_schema: dict[str, Any] | None = None,
) -> str:
    normalized_provider = (provider or "").lower().strip()
    if not normalized_provider:
        return ""

    payload = evidence_payload
    if s.LLM_SYNTHESIS_MASKING_ENABLED:
        payload = redact_text_fields(evidence_payload, _mask_evidence_text)
    if evidence_transform is not None:
        payload = evidence_transform(payload)

    user_input = _build_retrieval_synthesis_input(
        question=question,
        thread_context=thread_context,
        evidence_payload=payload,
        extra_rules=extra_rules,
        output_schema=output_schema,
    )
    prompt = (system_prompt or s.RETRIEVAL_SYNTHESIS_SYSTEM_PROMPT).strip()

    if normalized_provider == "claude":
        if claude_client is None:
            return ""
        response = _ask_claude_with_meta(
            claude_client,
            user_input,
            system_prompt=prompt,
            max_tokens=max_tokens,
            output_schema=output_schema,
        )
        if str(response.get("stop_reason") or "").strip().lower() == "max_tokens":
            return ""
        return str(response.get("text") or "").strip()

    if normalized_provider == "ollama":
        return _ask_ollama_chat(
            user_input,
            system_prompt=prompt,
            max_tokens=max_tokens,
            timeout_sec=ollama_timeout_sec,
            think=False,
        )

    return ""
