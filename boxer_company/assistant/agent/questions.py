"""일반 질문에서 전용 응답 형식이나 추가 검증이 필요한 읽기 스킬."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

from boxer_company.assistant.agent.skills import (
    CONVERSATION,
    QUESTION_SKILLS,
    QuestionHandler,
    Skill,
)
from boxer_company.assistant.contracts import (
    AssistantOutcome,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.service import CompanyAssistantRoute
from boxer_company.assistant.transport_contracts import AGENT_READ_ROUTE

Conversation = Callable[[], CompanyAssistantRequest | CompanyAssistantResult]


def question_handlers(
    routes: dict[str, CompanyAssistantRoute], *, allow_operation_reads: bool, allow_device_reads: bool,
) -> dict[Skill, QuestionHandler]:
    """등록된 읽기 실행기 중 현재 호출자에게 허용한 스킬과 직접 실행 함수만 연결한다."""
    # 저장된 진단은 두 권한이 필요하다. 일반 작업 조회 권한만으로 장비에 접근할 수 없다.
    allowed = {
        "basic": True,
        "operations": allow_operation_reads,
        "diagnostic": allow_operation_reads and allow_device_reads,
    }
    handlers = {}
    for skill in QUESTION_SKILLS:
        if not allowed.get(skill.access, False):
            continue
        # 구버전 handle은 표현별 분류까지 수행한다. 직접 실행 함수가 없으면
        # 모델에 제공하지 않고 다른 라우트로 대체하지도 않는다.
        handler = skill.handler or getattr(routes.get(skill.route_name), "answer_selected", None)
        if callable(handler):
            handlers[skill] = handler
    return handlers


def question_message(
    text: str,
    *,
    reason: str = "missing_query_scope",
    outcome: AssistantOutcome = "needs_input",
) -> CompanyAssistantResult:
    """잘못 선택된 스킬을 다른 조회나 자유대화로 재시도하지 않는다."""
    return build_message_result(
        route=AGENT_READ_ROUTE,
        outcome=outcome,
        body=text,
        used_llm=True,
        fallback_reason=reason,
    )


def answer_selected_question(
    skill: Skill,
    request: CompanyAssistantRequest,
    handlers: dict[Skill, QuestionHandler],
    conversation: Conversation,
) -> CompanyAssistantResult:
    """서버에서 허용한 이름으로만 실행하고 전용 응답을 모델에 다시 보내지 않는다."""
    handler = handlers.get(skill)
    if handler is None:
        return question_message("이 기능은 사용할 수 없어.", reason="skill_unavailable", outcome="denied")
    if skill == CONVERSATION:
        # 기억은 대화 선택 후에만 조회한다. 집계나 기간 안내가 있으면 모델 없이 끝낸다.
        prepared = conversation()
        result = prepared if isinstance(prepared, CompanyAssistantResult) else handler(prepared, skill.name)
    else:
        result = handler(request, skill.name)

    if skill.name == "diagnostic_snapshot":
        if result is None:
            return question_message(
                "이 스레드에 저장된 진단 결과가 없어. 현재 연결 상태를 조회하려면 장비명을 알려줘.",
                reason="diagnostic_snapshot_missing",
                outcome="no_evidence",
            )
        # 저장된 진단은 장비 작업 영수증 없이 단일 메시지로만 전달한다.
        if len(result.messages) != 1 or result.sources:
            return question_message(
                "저장된 진단 결과를 표시할 수 없어.", reason="unsafe_tool_result", outcome="denied"
            )
        result = replace(result, route=AGENT_READ_ROUTE)

    if result is None:
        return question_message("조회할 대상과 필요한 정보를 조금 더 구체적으로 알려줘.")
    # 엑셀은 주간 보고서의 전용 직렬화 검증을 거쳐 요청자에게만 전달한다.
    if (
        result.operation_result is not None
        or result.memory_capture is not None
        or not result.has_conversation_messages
        or (result.files and skill.route_name != "weekly_recordings_summary")
    ):
        return question_message(
            "이 요청은 전용 경로에서 확인해야 해.", reason="unsafe_tool_result", outcome="denied"
        )
    return result
