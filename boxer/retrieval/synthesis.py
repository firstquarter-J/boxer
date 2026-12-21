import json
from collections.abc import Callable
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from boxer.core import settings as s
from boxer.core.llm import (
    InvalidStructuredOutput,
    UsageCallback,
    _ask_claude_with_meta,
    _ask_ollama_chat,
    _supports_claude_json_schema,
)
from boxer.core.redaction import (
    mask_contact_text,
    mask_name,
    mask_phone,
    redact_text_fields,
)
from boxer.core.utils import _truncate_text

EvidenceTransform = Callable[[Any], Any]
SYNTHESIS_PROVIDERS = frozenset({"claude", "ollama"})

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
        return mask_phone(value)
    if any(token in lowered for token in _EMAIL_KEYWORDS):
        return "***@***"
    if any(token in lowered for token in _NAME_KEYWORDS):
        return mask_name(value)
    return mask_contact_text(value)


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
    native_schema: bool = False,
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
    # API가 스키마를 적용하면 긴 열거형을 질문마다 토큰으로 다시 보내지 않는다.
    # 구형 모델에는 기존처럼 본문으로 스키마를 전달한다.
    if output_schema is not None:
        if native_schema:
            return f"{user_input}Return only JSON.{normalized_extra_rules}"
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


def synthesize_retrieval_answer(
    question: str,
    thread_context: str,
    evidence_payload: Any,
    *,
    provider: str,
    provider_client: Any | None = None,
    system_prompt: str | None = None,
    extra_rules: str = "",
    evidence_transform: EvidenceTransform | None = None,
    max_tokens: int | None = None,
    timeout_sec: int | None = None,
    output_schema: dict[str, Any] | None = None,
    model: str | None = None,
    cache_system_prompt: bool = False,
    on_usage: UsageCallback | None = None,
) -> str:
    """조회 근거를 마스킹한 뒤 선택한 공급자에만 요청한다. Claude의 제한 시간은 클라이언트가 정한다."""
    provider = (provider or "").lower().strip()
    if provider not in SYNTHESIS_PROVIDERS or (provider == "claude" and provider_client is None):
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
        native_schema=output_schema is not None and (
            provider == "ollama" or _supports_claude_json_schema(model)
        ),
    )
    prompt = (system_prompt or s.RETRIEVAL_SYNTHESIS_SYSTEM_PROMPT).strip()

    if provider == "claude":
        response = _ask_claude_with_meta(
            provider_client,
            user_input,
            system_prompt=prompt,
            max_tokens=max_tokens,
            output_schema=output_schema,
            model=model,
            cache_system_prompt=cache_system_prompt,
            on_usage=on_usage,
        )
        # 모델이 거부하거나 생성을 중단하면 본문 일부가 스키마에 맞아도 채택하지 않는다.
        stop_reason = str(response.get("stop_reason") or "").strip().lower()
        if output_schema is not None and stop_reason and stop_reason != "end_turn":
            raise InvalidStructuredOutput
        if stop_reason == "max_tokens":
            return ""
        return str(response.get("text") or "").strip()

    return _ask_ollama_chat(
        user_input,
        system_prompt=prompt,
        max_tokens=max_tokens,
        timeout_sec=timeout_sec,
        think=False,
        model=model,
        output_schema=output_schema,
        on_usage=on_usage,
    )
