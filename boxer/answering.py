from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from boxer.context.entries import ContextEntry
from boxer.context.windowing import _render_context_text
from boxer.core import settings as s
from boxer.core.llm import InvalidStructuredOutput, _build_claude_client
from boxer.retrieval.synthesis import (
    SYNTHESIS_PROVIDERS,
    EvidenceTransform,
    synthesize_retrieval_answer,
)

SynthesizeFn = Callable[..., str]


@dataclass(frozen=True, slots=True)
class AnswerRequest:
    question: str
    evidence: Any
    context_entries: tuple[ContextEntry, ...] = field(default_factory=tuple)
    system_prompt: str | None = None
    extra_rules: str = ""
    evidence_transform: EvidenceTransform | None = None
    max_tokens: int | None = None
    timeout_sec: int | None = None
    output_schema: dict[str, Any] | None = None
    model: str | None = None
    # 고정된 시스템 지침만 전달할 때 명시적으로 켠다. 질문과 조회 결과는 evidence에 둔다.
    cache_system_prompt: bool = False


@dataclass(frozen=True, slots=True)
class AnswerResult:
    text: str
    provider: str
    used_llm: bool
    failure_reason: str | None = None
    usage: dict[str, int] | None = field(default=None, hash=False)


class AnswerEngine:
    def __init__(
        self,
        *,
        provider: str,
        provider_client: Any | None = None,
        context_max_chars: int | None = None,
        synthesize: SynthesizeFn = synthesize_retrieval_answer,
        logger: logging.Logger | None = None,
    ) -> None:
        self._provider = (provider or "").strip().lower()
        self._provider_client = provider_client
        self._context_max_chars = max(
            1,
            context_max_chars
            if context_max_chars is not None
            else s.THREAD_CONTEXT_MAX_CHARS,
        )
        self._synthesize = synthesize
        self._logger = logger or logging.getLogger(__name__)

    @property
    def provider(self) -> str:
        return self._provider

    def answer(self, request: AnswerRequest) -> AnswerResult:
        if self._provider not in SYNTHESIS_PROVIDERS:
            return AnswerResult(
                text="",
                provider=self._provider,
                used_llm=False,
                failure_reason="unsupported_provider" if self._provider else "provider_unconfigured",
            )

        # adapter가 전달한 정규화 entry만 렌더링해 채널 원본 payload가 prompt로 새지 않게 한다.
        context_text = _render_context_text(
            list(request.context_entries),
            max_chars=self._context_max_chars,
        )
        # 엔진은 여러 요청이 공유한다. 토큰 수는 한 호출 안에서만 수집하고,
        # 별도 합성 함수를 주입한 호출에는 선택한 옵션만 추가한다.
        usage: dict[str, int] = {}
        options: dict[str, Any] = {}
        if self._synthesize is synthesize_retrieval_answer:
            options["on_usage"] = usage.update
        if request.output_schema is not None:
            options["output_schema"] = request.output_schema
        if request.model:
            options["model"] = request.model
        if request.cache_system_prompt and self._provider == "claude":
            options["cache_system_prompt"] = True
        try:
            text = self._synthesize(
                question=request.question,
                thread_context=context_text,
                evidence_payload=request.evidence,
                provider=self._provider,
                provider_client=self._provider_client,
                system_prompt=request.system_prompt,
                extra_rules=request.extra_rules,
                evidence_transform=request.evidence_transform,
                max_tokens=request.max_tokens,
                timeout_sec=request.timeout_sec,
                **options,
            ).strip()
        except InvalidStructuredOutput:
            # 통신 장애와 구별해 호출자가 거부된 출력으로 후속 작업을 시작하지 않게 한다.
            return AnswerResult("", self._provider, False, failure_reason="invalid_output", usage=usage or None)
        except Exception as exc:
            # 공급자 SDK와 주입한 합성 함수의 예외에는 질문과 인증 정보가 섞일 수 있다.
            # 원문은 시간 초과 판별에만 쓰고 로그와 응답에는 고정된 실패 사유를 남긴다.
            lowered = f"{type(exc).__name__} {exc}".lower()
            timed_out = isinstance(exc, TimeoutError) or "timeout" in lowered or "timed out" in lowered
            reason = "timeout" if timed_out else "provider_error"
            self._logger.warning(
                "Evidence answer provider failed provider=%s error_type=%s reason=%s",
                self._provider,
                type(exc).__name__,
                reason,
            )
            return AnswerResult(
                text="",
                provider=self._provider,
                used_llm=False,
                failure_reason=reason,
                usage=usage or None,
            )
        return AnswerResult(
            text=text,
            provider=self._provider,
            used_llm=bool(text),
            failure_reason=None if text else "empty_response",
            usage=usage or None,
        )


def create_answer_engine_from_settings() -> AnswerEngine:
    """공개 adapter가 같은 feature flag와 provider credential 조립을 사용하게 한다."""
    # 합성 flag가 꺼진 프로세스는 provider client도 만들지 않아 모든 채널이 같은 경계에서 닫힌다.
    provider = s.LLM_PROVIDER if s.LLM_SYNTHESIS_ENABLED else ""
    provider_client: Any | None = None
    has_claude_credentials = any(
        value and "REPLACE_ME" not in value
        for value in (
            s.ANTHROPIC_API_KEY,
            s.ANTHROPIC_AUTH_TOKEN,
            s.ANTHROPIC_AUTH_TOKEN_COMMAND,
        )
    )
    if provider == "claude" and has_claude_credentials:
        provider_client = _build_claude_client()
    return AnswerEngine(
        provider=provider,
        provider_client=provider_client,
    )


__all__ = [
    "AnswerEngine",
    "AnswerRequest",
    "AnswerResult",
    "EvidenceTransform",
    "create_answer_engine_from_settings",
    "synthesize_retrieval_answer",
]
