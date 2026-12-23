"""실행 단계마다 서버가 검증한 읽기 도구만 제공하고 관측값으로 다음 조회를 선택한다."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from boxer.answering import AnswerEngine
from boxer_company.assistant.agent.answer import compose_read_answer
from boxer_company.assistant.agent.context import (
    InvestigationHistory,
    model_text,
    prior_messages,
)
from boxer_company.assistant.agent.planner import Plan, available_tools, choose_tools
from boxer_company.assistant.agent.questions import validate_response
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import (
    DEVICE_TOOLS,
    REQUIRED_INCIDENT_TOOLS,
    SUMMARY_TOOLS,
    Skill,
)
from boxer_company.assistant.answer_composer import CompanyEvidenceAnswerComposer
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import (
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

if TYPE_CHECKING:
    from boxer_company.recordings.web_read import WebRecordingQuery

_MAX_ROUNDS = 3
_MAX_TOOLS = 4
# 외부 호출 중단/재시도는 각 provider가 담당한다. 남은 예산이 없으면 다음 호출을 시작하지 않는다.
_TURN_SECONDS = 36
_LOOKUP_FAILED = "조회 중 오류가 발생해 해당 근거를 확인하지 못했어."
Tool = Callable[[str], SkillResult | None]


def _observation(name: str, result: SkillResult) -> object:
    """추가 단계에 필요한 고정 형식의 집계와 상태만 전달한다. 문서, 목록, 원문 로그는 제외한다."""
    if result.outcome != "answered" or not (
        name in SUMMARY_TOOLS or name in DEVICE_TOOLS or name in REQUIRED_INCIDENT_TOOLS
    ):
        return result.outcome
    return result.evidence()


def _can_share_previous(
    request: CompanyAssistantRequest, question: str, previous: str, known_read: bool
) -> bool:
    # 스레드에는 관리 명령이나 개인 대화도 섞인다. 같은 작성자라는 이유만으로
    # 이전 발화를 전송하지 않는다. 대상 확인을 위한 맨 숫자와 날짜 응답도 허용한다.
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
    results: dict[str, SkillResult] = field(default_factory=dict)
    planning_ms: int = 0
    answer_ms: int = 0
    answer_status: str = "skipped"
    tool_ms: dict[str, int] = field(default_factory=dict)
    usage: dict[str, int] = field(default_factory=dict)
    failure: str | None = None
    model_succeeded: bool = False

    @property
    def remaining(self) -> float:
        return _TURN_SECONDS - (time.monotonic() - self.started)

    @property
    def observations(self) -> dict[str, object]:
        # 추가 조회를 결정할 때만 만들고 최종 답변용 문서 발췌는 포함하지 않는다.
        return {name: _observation(name, result) for name, result in self.results.items()}

    @contextmanager
    def measure_plan(self) -> Iterator[None]:
        """이전 선택을 재사용할 때는 모델 호출 수나 시간을 늘리지 않는다."""
        self.rounds += 1
        started = time.monotonic()
        try:
            yield
            self.model_succeeded = True
        finally:
            self.planning_ms += int((time.monotonic() - started) * 1000)

    @contextmanager
    def measure_answer(self) -> Iterator[None]:
        """최종 답변의 모델 호출은 조회 시간이나 계획 호출에 합산하지 않는다."""
        started = time.monotonic()
        try:
            yield
        finally:
            self.answer_ms = int((time.monotonic() - started) * 1000)

    @contextmanager
    def measure_tool(self, name: str) -> Iterator[None]:
        """내부 실행기가 같아도 모델이 고른 스킬별로 실패를 포함한 소요 시간을 남긴다."""
        started = time.monotonic()
        try:
            yield
        finally:
            self.tool_ms[name] = int((time.monotonic() - started) * 1000)

    def invoke(self, name: str, execute: Tool, *, single: bool = False) -> SkillResult | None:
        """첫 조회 결과를 저장한다. 호출 한도에 걸리면 실행과 결과 재사용을 모두 중단한다."""
        if name in self.results or len(self.results) >= _MAX_TOOLS or self.remaining <= 0:
            self.failure = "agent_limit"
            return None
        try:
            with self.measure_tool(name):
                result = execute(name)
        except (OSError, RuntimeError, ValueError, KeyError):
            # 도메인 provider 예외에는 SQL, 원문, 주소 등이 섞인다.
            result = None
        if result is None:
            result = SkillResult(outcome="failed", notice=_LOOKUP_FAILED, reason="tool_failed")
        if not single and result.response is not None:
            checked = validate_response(result.response)
            if checked is not result.response:
                result = SkillResult.direct(checked)
        self.results[name] = result
        return result

    def log(self, logger: logging.Logger, route: str) -> None:
        # 계획 토큰은 첫 단계와 추가 조사를 합산하고 최종 생성의 결과와 시간은 구분한다.
        # 질문, 식별자, 인자, 예외와 결과는 남기지 않는다. 미보고 토큰은 0과 구분한다.
        logger.info(
            "agent_read route=%s planning_calls=%d tools=%s failure=%s duration_ms=%d "
            "planning_ms=%d tool_calls=%d tool_ms=%s input_tokens=%s output_tokens=%s "
            "cache_creation_input_tokens=%s cache_read_input_tokens=%s answer_status=%s answer_ms=%d",
            route,
            self.rounds,
            ",".join(self.tool_ms),
            self.failure or "none",
            int((time.monotonic() - self.started) * 1000),
            self.planning_ms,
            len(self.tool_ms),
            ",".join(f"{name}={ms}" for name, ms in self.tool_ms.items()),
            self.usage.get("input_tokens"),
            self.usage.get("output_tokens"),
            self.usage.get("cache_creation_input_tokens"),
            self.usage.get("cache_read_input_tokens"),
            self.answer_status,
            self.answer_ms,
        )


class ReadAgent:
    def __init__(
        self, engine: AnswerEngine, logger: logging.Logger, *, composer: CompanyEvidenceAnswerComposer,
    ) -> None:
        self.engine = engine
        self.composer = composer
        self.history = InvestigationHistory()
        self.logger = logger

    def _plan_context(
        self,
        request: CompanyAssistantRequest,
        question: str,
        *,
        incident: bool,
        device_context: dict | None,
    ) -> dict:
        """현재 권한에 남아 있는 도구와 연관된 직전 발화만 계획의 단서로 제공한다."""
        context = {"current_message": question}
        if device_context:
            context.update(device_context)
        if previous := next(prior_messages(request), None):
            tools = self.history.previous(request, previous.question)
            allowed = available_tools(
                incident=incident,
                allow_device_reads=device_context is not None,
                recordings_only=request.channel == "web",
            )
            # 무관한 과거 대화나 다른 도메인의 작업을 모델에 주입하지 않는다.
            if tools and set(tools).issubset(allowed):
                context["previous_tools"] = tools
            # 사건의 장비, 날짜와 번호는 scan_target이 직접 대조한다.
            if not incident and _can_share_previous(
                request, question, previous.question, "previous_tools" in context
            ):
                context["previous_same_actor_message"] = model_text(previous.question)[
                    :_MAX_CONTEXT_MESSAGE_CHARS
                ]
        return context

    def run(
        self,
        request: CompanyAssistantRequest,
        execute: Tool,
        *,
        investigation: Callable[[ReadTrace], CompanyAssistantResult] | None = None,
        device_context: dict | None = None,
        web: WebRecordingQuery | None = None,
        delegated_skills: tuple[Skill, ...] = (),
    ) -> CompanyAssistantResult | None:
        """일반 조회는 근거를 조합하고 첫 계획의 단독 위임은 서버 전용 검증기로 보낸다."""
        incident = investigation is not None
        route = BARCODE_RECORDING_INVESTIGATION_ROUTE if incident else AGENT_READ_ROUTE
        if not request.actor_id or not request.question.strip():
            return None
        question = model_text(request.question)
        if is_prompt_exfiltration_attempt(request.question):
            return build_message_result(
                route=route,
                outcome="denied",
                body=build_prompt_security_refusal(),
                fallback_reason="security_refusal",
            )
        # 웹 입력은 회사 API에서 2,000자로 제한한다. 슬랙의 모델 입력 제한은 그대로 둔다.
        if not question or len(request.question) > (2000 if request.channel == "web" else _MAX_QUESTION_CHARS):
            return build_message_result(
                route=route,
                outcome="needs_input",
                body="확인할 대상과 질문을 짧게 다시 알려줘.",
                fallback_reason="unsupported_agent_question",
            )
        # 빈 문맥에는 현재 질문의 장비를 쓸 수 있다. None은 장비 조회 권한이 없다는 뜻이다.
        if request.channel != "slack" or incident:
            device_context = None
            delegated_skills = ()
        exclusive = {skill.name: skill for skill in delegated_skills}
        if web is not None:
            if request.channel != "web" or incident:
                raise ValueError("invalid_web_read_scope")
            context = {"current_message": question, **web.plan_context()}
        else:
            context = self._plan_context(request, question, incident=incident, device_context=device_context)
        trace = ReadTrace()
        single = None
        try:
            for _ in range(_MAX_ROUNDS):
                if trace.remaining < NATURAL_LANGUAGE_READ_TIMEOUT_SEC:
                    trace.failure = "agent_limit"
                    break
                if web is not None and (web.expired() or (not web.resume_tools and not web.can_call_model())):
                    trace.failure = "timeout"
                    break
                if web is not None and web.resume_tools:
                    # 날짜만 바뀐 경우 직전 성공한 선택으로 한 번만 실행한다.
                    # 아래에서 현재 호출자의 허용 범위와 날짜를 다시 확인한다.
                    plan = Plan("read", web.resume_tools)
                else:
                    try:
                        with trace.measure_plan():
                            plan = choose_tools(
                                self.engine,
                                incident=incident,
                                context=context,
                                observations=trace.observations,
                                allow_device_reads=device_context is not None,
                                recordings_only=request.channel == "web",
                                delegated_skills=delegated_skills,
                                usage=trace.usage,
                            )
                    except NaturalLanguageReadError as exc:
                        trace.failure = exc.reason
                        break
                if plan.action == "finish":
                    break
                if plan.action in ("clarify", "unhandled"):
                    # 중간 조회 뒤에도 되묻기와 미지원 결정은 최종이다. 부분 결과를
                    # 성공 이력에 남기거나 조사에 필요한 추가 조회를 시작하지 않는다.
                    if plan.action == "unhandled" and not incident:
                        return None
                    clarification = plan.clarification or _CLARIFY_INTENT
                    return build_message_result(
                        route=route,
                        outcome="needs_input",
                        used_llm=True,
                        body="어느 녹화 건의 차단 여부를 확인할지 알려줘." if incident else clarification,
                        fallback_reason="ambiguous_request",
                    )
                if len(plan.tools) + len(trace.results) > _MAX_TOOLS:
                    trace.failure = "agent_limit"
                    break
                if web is not None:
                    # 하나라도 적용할 수 없는 조건이 있으면 묶음 전체를 조회 전에 거부한다.
                    invalid = web.validate(plan.tools)
                    if invalid is not None:
                        return invalid
                # 같은 단계에 둘 다 있으면 MDA의 현재 설치 위치부터 대조한다.
                # 모델이 로그를 먼저 나열했다는 이유로 불일치한 장비를 조회하지 않는다.
                tools = plan.tools
                if "device_connection" in tools and "device_logs" in tools:
                    tools = tuple(sorted(tools, key=lambda name: name == "device_logs"))
                for name in tools:
                    # 단독 실행이라는 제약은 계획 검증에서 확정됐다. 모든 스킬을
                    # 같은 호출 예산, 실패 처리와 전달 범위 검증 아래 한 번만 실행한다.
                    single = exclusive.get(name)
                    result = trace.invoke(name, execute, single=single is not None)
                    if result is None or single is not None:
                        break
                    # 앞 단계에서 로그를 읽었어도 뒤늦게 장비 불일치를 발견하면
                    # 이전 결과를 노출하지 않고 대상 확인 안내만 돌려준다.
                    if result.outcome in ("denied", "needs_input"):
                        return build_message_result(
                            route=route,
                            outcome=result.outcome,
                            used_llm=True,
                            body=result.notice or result.response.messages[0].body,
                            fallback_reason=result.reason,
                        )
                if trace.failure or plan.action == "read" or len(trace.results) == _MAX_TOOLS:
                    break
            else:
                trace.failure = "agent_limit"
            # 잘못된 계획은 어느 단계에서든 중단한다. 별도 권한과 대상을 검증한 조사만
            # 첫 모델 호출이 시간 초과나 공급자 장애로 실패했을 때 정해진 조회를 보완한다.
            can_recover = incident and trace.failure in {"timeout", "provider_error"}
            if trace.failure == "invalid_output" or not (trace.results or can_recover):
                return build_message_result(
                    route=route,
                    outcome="failed",
                    body="질문을 해석하지 못했어. 잠시 후 다시 시도해줘.",
                    fallback_reason=trace.failure or "invalid_output",
                )
            if investigation:
                result = investigation(trace)
            else:
                # 날짜만 바꾼 웹 요청은 기존 집계 표시를 유지한다. 남은 시간 안에
                # 끝낼 수 없는 호출이나 중단된 조사에서 새 모델 호출을 시작하지 않는다.
                can_generate = not trace.failure and trace.remaining >= NATURAL_LANGUAGE_READ_TIMEOUT_SEC
                if web is not None:
                    can_generate = can_generate and not web.resume_tools and web.can_call_model()
                result = compose_read_answer(request, trace, self.composer, can_generate=can_generate, single=single)
            if result.outcome == "answered" and request.channel == "slack" and single is None:
                self.history.remember(
                    request,
                    tuple(t for t, r in trace.results.items() if r.outcome == "answered"),
                )
            return result
        finally:
            trace.log(self.logger, route)
