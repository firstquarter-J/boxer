"""실행 단계마다 서버가 검증한 읽기 도구만 제공하고 관측값으로 다음 조회를 선택한다."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field

from boxer.answering import AnswerEngine
from boxer_company.assistant.agent.context import (
    InvestigationHistory,
    model_text,
    prior_messages,
)
from boxer_company.assistant.agent.planner import (
    INCIDENT_TOOLS,
    READ_TOOLS,
    choose_tools,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import (
    _AMBIGUOUS_VIDEO,
    _CLARIFY_INTENT,
    _FOLLOWUP_CUE,
    _FOLLOWUP_WORDS,
    _MAX_CONTEXT_MESSAGE_CHARS,
    _MAX_QUESTION_CHARS,
    _RECORDING_CUE,
    _REFERENCE_CUE,
    NATURAL_LANGUAGE_READ_TIMEOUT_SEC,
    NaturalLanguageReadError,
    can_reuse_read_context,
)
from boxer_company.assistant.prompt_security import (
    build_prompt_security_refusal,
    is_prompt_exfiltration_attempt,
)
from boxer_company.assistant.transport_contracts import (
    AGENT_READ_ROUTE,
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
)

_MAX_ROUNDS = 3
_MAX_TOOLS = 4
# 외부 호출 중단/재시도는 각 provider가 담당한다. 남은 예산이 없으면 다음 호출을 시작하지 않는다.
_TURN_SECONDS = 36
_LOOKUP_FAILED = "조회 중 오류가 발생해 해당 근거를 확인하지 못했어."
Tool = Callable[[str], CompanyAssistantResult | None]


def _can_share_previous(
    request: CompanyAssistantRequest, question: str, previous: str, known_read: bool
) -> bool:
    # 스레드에는 관리 명령이나 개인 대화도 섞인다. 같은 작성자라는 이유만으로
    # 이전 발화를 전송하지 않는다. 대상 확인을 위한 맨 숫자와 날짜 응답도 허용한다.
    if _AMBIGUOUS_VIDEO.fullmatch(previous):
        return True
    if not (
        _REFERENCE_CUE.search(question)
        or _FOLLOWUP_CUE.search(question)
        or _RECORDING_CUE.search(question)
        or _FOLLOWUP_WORDS.fullmatch(question)
        or question.startswith(("어제", "오늘", "그제", "[바코드]"))
    ):
        return False
    if known_read:
        return True
    # 재시작 직후나 대상이 빠져 되물은 경우에는 녹화 관련 질문만 복원한다.
    return bool(
        len(previous) <= _MAX_CONTEXT_MESSAGE_CHARS
        and _RECORDING_CUE.search(previous)
        and can_reuse_read_context(request, previous)
    )


@dataclass(slots=True)
class ReadTrace:
    started: float = field(default_factory=time.monotonic)
    rounds: int = 0
    results: dict[str, CompanyAssistantResult] = field(default_factory=dict)
    observations: dict[str, str] = field(default_factory=dict)
    failure: str | None = None
    model_succeeded: bool = False

    @property
    def remaining(self) -> float:
        return _TURN_SECONDS - (time.monotonic() - self.started)

    def invoke(self, name: str, execute: Tool) -> None:
        if (
            name in self.results
            or len(self.results) >= _MAX_TOOLS
            or self.remaining <= 0
        ):
            self.failure = "agent_limit"
            return
        try:
            result = execute(name)
        except (OSError, RuntimeError, ValueError, KeyError):
            # 도메인 provider 예외에는 SQL, 원문, 주소 등이 섞인다.
            result = None
        if result is None:
            result = build_message_result(
                route=name,
                outcome="failed",
                body=_LOOKUP_FAILED,
                fallback_reason="tool_failed",
            )
        # 일반 대화에 requester DM, 링크 전달 권한이나 작업 영수증을 승격하지 않는다.
        if (
            result.files
            or result.operation_result is not None
            or result.memory_capture is not None
            or not result.messages
            or any(
                m.private_links or m.delivery_scope != "conversation"
                for m in result.messages
            )
        ):
            result = build_message_result(
                route=name,
                outcome="denied",
                body="이 조회는 별도 확인이 필요해.",
                fallback_reason="unsafe_tool_result",
            )
        self.results[name] = result
        text = "\n".join(m.body for m in result.messages)
        self.observations[name] = (
            model_text(text)[:1000] if result.outcome == "answered" else result.outcome
        )


class ReadAgent:
    def __init__(self, engine: AnswerEngine, logger: logging.Logger) -> None:
        self.engine = engine
        self.history = InvestigationHistory()
        self.logger = logger

    def run(
        self,
        request: CompanyAssistantRequest,
        execute: Tool,
        *,
        investigation: Callable[[ReadTrace], CompanyAssistantResult] | None = None,
    ) -> CompanyAssistantResult | None:
        incident = investigation is not None
        route = BARCODE_RECORDING_INVESTIGATION_ROUTE if incident else AGENT_READ_ROUTE
        if not request.actor_id or not request.question.strip():
            return None
        previous = prior_messages(request)
        question = model_text(request.question)
        if is_prompt_exfiltration_attempt(request.question):
            return build_message_result(
                route=route,
                outcome="denied",
                body=build_prompt_security_refusal(),
                fallback_reason="security_refusal",
            )
        if not question or len(request.question) > _MAX_QUESTION_CHARS:
            return build_message_result(
                route=route,
                outcome="needs_input",
                body="확인할 대상과 질문을 짧게 다시 알려줘.",
                fallback_reason="unsupported_agent_question",
            )
        if not incident and _AMBIGUOUS_VIDEO.fullmatch(question):
            return execute("clarify")

        context = {"current_message": question}
        if previous:
            tools = self.history.previous(request, previous[0])
            # 무관한 과거 대화나 다른 도메인의 작업을 모델에 주입하지 않는다.
            if tools and set(tools).issubset(
                INCIDENT_TOOLS if incident else READ_TOOLS
            ):
                context["previous_tools"] = tools
            # 사건의 장비, 날짜와 번호는 scan_target이 직접 대조한다.
            if not incident and _can_share_previous(
                request, question, previous[0].question, "previous_tools" in context
            ):
                context["previous_same_actor_message"] = model_text(
                    previous[0].question
                )[:_MAX_CONTEXT_MESSAGE_CHARS]
        trace = ReadTrace()
        try:
            for _ in range(_MAX_ROUNDS):
                if trace.remaining < NATURAL_LANGUAGE_READ_TIMEOUT_SEC:
                    trace.failure = "agent_limit"
                    break
                trace.rounds += 1
                try:
                    plan = choose_tools(
                        self.engine,
                        incident=incident,
                        context=context,
                        observations=trace.observations,
                    )
                    trace.model_succeeded = True
                except NaturalLanguageReadError as exc:
                    trace.failure = exc.reason
                    break
                if plan.action in ("clarify", "unhandled", "finish"):
                    if not trace.results:
                        if plan.action == "unhandled" and not incident:
                            return None
                        return build_message_result(
                            route=route,
                            outcome="needs_input",
                            used_llm=True,
                            body=_CLARIFY_INTENT
                            if not incident
                            else "어느 녹화 건의 차단 여부를 확인할지 알려줘.",
                            fallback_reason="ambiguous_request",
                        )
                    break
                if len(plan.tools) + len(trace.results) > _MAX_TOOLS:
                    trace.failure = "agent_limit"
                    break
                for name in plan.tools:
                    trace.invoke(name, execute)
                    result = trace.results.get(name)
                    if result and result.outcome == "needs_input" and not incident:
                        return self._compose(trace)
                    if result and result.outcome in ("denied", "needs_input"):
                        return build_message_result(
                            route=route,
                            outcome=result.outcome,
                            used_llm=True,
                            body=result.messages[0].body,
                            fallback_reason=result.fallback_reason,
                        )
                    if trace.failure:
                        break
                if (
                    trace.failure
                    or plan.action == "read"
                    or len(trace.results) == _MAX_TOOLS
                ):
                    break
            else:
                trace.failure = "agent_limit"
            if not trace.results and not (
                # 별도 권한과 대상이 검증된 조사만 정해진 근거로 답한다. 잘못된 도구나 인자는 실행하지 않는다.
                incident and trace.failure in {"timeout", "provider_error"}
            ):
                return build_message_result(
                    route=route,
                    outcome="failed",
                    body="질문을 해석하지 못했어. 잠시 후 다시 시도해줘.",
                    fallback_reason=trace.failure or "invalid_output",
                )
            result = investigation(trace) if investigation else self._compose(trace)
            if result.outcome == "answered":
                self.history.remember(
                    request,
                    tuple(
                        t for t, r in trace.results.items() if r.outcome == "answered"
                    ),
                )
            return result
        finally:
            # 관측 로그에는 질문, 식별자, 근거와 모델 응답을 남기지 않는다.
            self.logger.info(
                "agent_read route=%s planning_calls=%d tools=%s failure=%s duration_ms=%d",
                route,
                trace.rounds,
                ",".join(trace.results),
                trace.failure or "none",
                int((time.monotonic() - trace.started) * 1000),
            )

    @staticmethod
    def _compose(trace: ReadTrace) -> CompanyAssistantResult:
        completed = [r for r in trace.results.values() if r.outcome == "answered"]
        bodies = list(
            dict.fromkeys(m.body for r in trace.results.values() for m in r.messages)
        )
        if trace.failure:
            bodies.append("추가 조사를 마치지 못해 지금까지 확인한 결과만 표시했어.")
        # 각 도구의 원문 수치, 날짜, 출처를 유지한다. 모델이 다른 건의 값을 섞지 않게 한다.
        # 여러 도구의 응답을 합쳐도 Slack 단일 메시지 계약(30,000자)을 넘지 않는다.
        limit = 29_500 // len(bodies)
        bodies = [
            body if len(body) <= limit else body[:limit] + "… (일부 생략)"
            for body in bodies
        ]
        first = next(iter(trace.results.values()))
        outcome = "answered" if completed else first.outcome
        if any(r.outcome == "needs_input" for r in trace.results.values()):
            outcome = "needs_input"
        return build_message_result(
            route=AGENT_READ_ROUTE,
            outcome=outcome,
            body="\n\n".join(bodies),
            used_llm=True,
            fallback_reason=trace.failure
            or next(
                (
                    r.fallback_reason
                    for r in trace.results.values()
                    if r.fallback_reason
                ),
                None,
            ),
        )
