from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, Literal, get_args

from boxer import AnswerEngine
from boxer.context.windowing import window_context_entries
from boxer.core import settings as core_settings
from boxer_company.assistant.agent.answer import compose_single_answer
from boxer_company.assistant.agent.loop import ReadAgent
from boxer_company.assistant.agent.questions import (
    Conversation,
    question_handlers,
    question_message,
    read_question,
)
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import (
    BUILTIN_SKILLS,
    CONVERSATION,
    DEVICE_TOOLS,
    PLAYBOOK_TOPICS,
    STRUCTURED_READ_INTENTS,
    SUMMARY_TOOLS,
)
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerComposerDeps,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import (
    NaturalLanguageReadDecision,
    NaturalLanguageReadError,
    NaturalLanguageReadInterpreter,
)
from boxer_company.assistant.prompt_security import (
    build_prompt_security_refusal,
    is_prompt_exfiltration_attempt,
)
from boxer_company.assistant.routing.read import (
    AssistantRequestScopeMismatch,
    _extract_barcode,
    barcode_scope_error,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.assistant.service import (
    CompanyAssistantRoute,
    answer_routes,
    index_routes,
)
from boxer_company.assistant.structured_route import (
    StructuredAssistantRoute,
)
from boxer_company.config import settings as company_settings
from boxer_company.devices.diagnostics.agent import DeviceReads
from boxer_company.devices.routes.led import (
    DeviceLedLogAssistantRoute,
    DeviceLedPatternGuideAssistantRoute,
    NotionReferenceLoader,
)
from boxer_company.integrations.box_db import _load_recordings_context_by_barcode
from boxer_company.knowledge.agent_search import (
    VERIFIED_KNOWLEDGE,
    search_operating_knowledge,
)
from boxer_company.knowledge.playbook_route import NotionPlaybookQAAssistantRoute
from boxer_company.knowledge.playbooks import _select_notion_references
from boxer_company.knowledge.workspace_route import (
    CompanyNotionAssistantRoute,
    CompanyNotionAssistantRouteDeps,
)
from boxer_company.recordings.agent_summary import RecordingSummary
from boxer_company.recordings.analysis_scope import InterpretedAnalysisScope
from boxer_company.recordings.barcode_log_route import (
    BarcodeLogAssistantRoute,
)
from boxer_company.recordings.barcode_query_route import (
    BarcodeQueryAssistantRoute,
)
from boxer_company.recordings.context import RequestScopedRecordingsContext
from boxer_company.recordings.failure_route import (
    RecordingFailureAssistantRoute,
)

CompanyAssistantStage = Literal[
    "notion",
    "device",
    "failure",
    "log",
    "structured",
    "barcode",
    "knowledge",
    "freeform",
    "operations",
]
RecordingsLoader = Callable[[str], dict[str, Any]]
ConfigFlag = Callable[[], bool]
PartialResultHandler = Callable[[CompanyAssistantResult], None]
RequestGuard = Callable[
    [CompanyAssistantRequest],
    CompanyAssistantResult | None,
]
KnowledgeRouteFactory = Callable[
    [
        RequestScopedRecordingsContext,
        CompanyEvidenceAnswerComposer,
    ],
    Sequence[CompanyAssistantRoute],
]

# 단계가 지정되지 않은 기존 API만 이 순서로 첫 번째 응답을 찾는다.
COMPANY_ASSISTANT_STAGE_ORDER: tuple[CompanyAssistantStage, ...] = get_args(CompanyAssistantStage)


@dataclass(frozen=True, slots=True)
class CompanyAssistantRuntimeDeps:
    """프로세스 공통 의존성을 요청 단위 route graph로 조립하는 입력이다."""

    answer_engine: AnswerEngine
    provider_ready: Callable[[], bool]
    get_s3_client: Callable[[], Any]
    synthesis_enabled: bool = True
    recordings_loader: RecordingsLoader = _load_recordings_context_by_barcode
    notion_reference_loader: NotionReferenceLoader = _select_notion_references
    s3_query_enabled: ConfigFlag = company_settings.is_s3_query_enabled
    db_configured: ConfigFlag = company_settings.has_db_connection_settings
    timeout_message: str = "AI 답변 생성 시간이 초과됐어. 잠시 후 다시 시도해줘"
    context_max_chars: int = core_settings.THREAD_CONTEXT_MAX_CHARS
    notion_route_deps: CompanyNotionAssistantRouteDeps | None = None
    request_guard: RequestGuard | None = None
    # 보고서와 권한이 필요한 장비 상세는 기본 구조화 조회보다 먼저 검사한다.
    structured_read_routes: tuple[CompanyAssistantRoute, ...] = ()
    # 작업 route는 read route와 분리한 stage에 주입해 transport가
    # 별도 capability와 재시도 금지 정책을 적용할 수 있게 한다.
    operation_routes: tuple[CompanyAssistantRoute, ...] = ()
    # provider-backed 일반 대화도 API 프로세스에서만 주입한다.
    freeform_routes: tuple[CompanyAssistantRoute, ...] = ()
    structured_device_filter_enabled: bool = True
    structured_device_live_enrichment_enabled: bool = True
    log_analysis_live_enrichment_enabled: bool = False
    log_analysis_explicit_date_required: bool = False
    natural_language_read_engine: AnswerEngine | None = None
    read_agent: ReadAgent | None = None


class CompanyAssistantRuntime:
    """회사 API에서 요청별 실행기와 캐시를 구성한다."""

    def __init__(
        self,
        deps: CompanyAssistantRuntimeDeps,
        *,
        knowledge_routes: Sequence[CompanyAssistantRoute] = (),
        knowledge_route_factory: KnowledgeRouteFactory | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._deps = deps
        self._knowledge_routes = tuple(knowledge_routes)
        self._knowledge_route_factory = knowledge_route_factory
        self._logger = logger or logging.getLogger(__name__)

        # 공급자와 설정만 가진 실행기는 프로세스 안에서 공유한다.
        # 녹화 캐시나 요청별 조회 상태가 필요한 실행기는 start_turn에서 조립한다.
        self._composer = CompanyEvidenceAnswerComposer(
            CompanyEvidenceAnswerComposerDeps(
                answer_engine=deps.answer_engine,
                synthesis_enabled=deps.synthesis_enabled,
                provider_ready=deps.provider_ready,
            ),
            logger=self._logger,
        )
        self._notion = CompanyNotionAssistantRoute(
            deps.notion_route_deps
            or CompanyNotionAssistantRouteDeps(
                answer_engine=deps.answer_engine,
                synthesis_enabled=deps.synthesis_enabled,
                provider_ready=deps.provider_ready,
            ),
            logger=self._logger,
        )

    def start_turn(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantTurn:
        """요청별 조회 범위와 캐시를 격리하고 설정을 한 번만 확인한다."""
        normalized_request, barcode = _normalize_turn_request(
            request,
            context_max_chars=self._deps.context_max_chars,
        )
        request_guard_result = _run_request_guard(
            normalized_request,
            self._deps.request_guard,
            logger=self._logger,
        )
        scope_mismatch_result = _resolve_scope_mismatch_result(normalized_request)
        recordings = RequestScopedRecordingsContext(
            barcode=barcode,
            loader=self._deps.recordings_loader,
        )
        s3_query_enabled = _read_config_flag(
            "s3_query_enabled",
            self._deps.s3_query_enabled,
            logger=self._logger,
        )
        db_configured = _read_config_flag(
            "db_configured",
            self._deps.db_configured,
            logger=self._logger,
        )
        route_groups = self._build_route_groups(
            recordings=recordings,
            s3_query_enabled=s3_query_enabled,
            db_configured=db_configured,
        )
        return CompanyAssistantTurn(
            request=normalized_request,
            recordings=recordings,
            route_groups=route_groups,
            request_guard_result=request_guard_result,
            scope_mismatch_result=scope_mismatch_result,
            logger=self._logger,
        )

    def answer(
        self,
        request: CompanyAssistantRequest,
        *,
        on_partial_result: PartialResultHandler | None = None,
    ) -> CompanyAssistantResult | None:
        """단계를 지정하지 않은 기존 API 요청만 표준 순서로 실행한다."""
        return self.start_turn(request).answer(
            on_partial_result=on_partial_result,
        )

    def answer_stage(
        self,
        request: CompanyAssistantRequest,
        stage: CompanyAssistantStage,
        *,
        on_partial_result: PartialResultHandler | None = None,
    ) -> CompanyAssistantResult | None:
        """권한과 조회 범위 검사를 거쳐 API가 지정한 단계만 실행한다."""
        return self.start_turn(request).answer_stage(
            stage,
            on_partial_result=on_partial_result,
        )

    def answer_natural_language_read(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        # 명시적으로 요청된 읽기 단계만 사용하고 모델에는 보강 전 요청을 준다.
        return self.start_turn(request).answer_natural_language_read(
            request,
            self._deps.natural_language_read_engine,
            None if request.metadata.get("legacy_natural_language_read") else self._deps.read_agent,
            device_reads=(
                DeviceReads(request, self._deps.get_s3_client)
                if request.channel == "slack" and request.metadata.get("allow_device_reads") is True
                else None
            ),
        )

    def answer_question(
        self,
        request: CompanyAssistantRequest,
        *,
        conversation: Conversation,
        stored_only: bool,
        allow_device_reads: bool,
        allow_operation_reads: bool,
    ) -> CompanyAssistantResult:
        """한 질문에 한 번만 실행 그래프를 조립하고 선택된 도구에만 접근한다."""
        agent = self.read_agent
        if agent is None or request.channel != "slack":
            return _natural_language_read_message(
                "지금은 질문을 해석할 수 없어.",
                reason="provider_unavailable",
            )
        # 인증된 대화 정보는 conversation 콜백만 갖는다. 계획, 도구와 후속 조회는
        # 기억 항목이나 전달용 메타데이터를 전혀 받지 않는다.
        request = replace(request, memory_context=None, memory_entries=())
        turn = self.start_turn(request)
        result = turn.answer_natural_language_read(
            request,
            agent.engine,
            agent,
            device_reads=DeviceReads(request, self._deps.get_s3_client) if allow_device_reads else None,
            conversation=conversation,
            allow_operation_reads=allow_operation_reads,
            stored_only=stored_only,
        )
        if result is None:
            return question_message(
                "이 요청에 사용할 수 있는 기능이 없어. 지원 기능은 ‘사용법’으로 확인해줘.",
                reason="unsupported_question",
            )
        return result

    @property
    def read_agent(self) -> ReadAgent | None:
        """서버에서 허용한 웹 조회와 슬랙 질문에 같은 읽기 에이전트를 사용한다."""
        return self._deps.read_agent

    def _build_route_groups(
        self,
        *,
        recordings: RequestScopedRecordingsContext,
        s3_query_enabled: bool,
        db_configured: bool,
    ) -> dict[CompanyAssistantStage, tuple[CompanyAssistantRoute, ...]]:
        composer = self._composer
        knowledge = self._knowledge_routes
        if self._knowledge_route_factory is not None:
            knowledge += tuple(self._knowledge_route_factory(recordings, composer))

        # 설정값은 turn 시작 시 한 번만 읽어 동일 요청의 모든 route가
        # 같은 DB/S3 가용성 판단을 사용하게 한다.
        return {
            "notion": (self._notion,),
            "device": (
                DeviceLedLogAssistantRoute(
                    self._deps.get_s3_client,
                    s3_enabled=s3_query_enabled,
                    logger=self._logger,
                ),
                DeviceLedPatternGuideAssistantRoute(
                    composer,
                    self._deps.notion_reference_loader,
                    timeout_message=self._deps.timeout_message,
                    logger=self._logger,
                ),
            ),
            "failure": (
                RecordingFailureAssistantRoute(
                    recordings,
                    self._deps.get_s3_client,
                    s3_query_enabled=s3_query_enabled,
                    db_configured=db_configured,
                    live_enrichment_enabled=(self._deps.log_analysis_live_enrichment_enabled),
                    explicit_date_required=(self._deps.log_analysis_explicit_date_required),
                    logger=self._logger,
                ),
            ),
            "log": (
                BarcodeLogAssistantRoute(
                    recordings,
                    self._deps.get_s3_client,
                    s3_query_enabled=lambda: s3_query_enabled,
                    db_configured=lambda: db_configured,
                    live_enrichment_enabled=(self._deps.log_analysis_live_enrichment_enabled),
                    explicit_date_required=(self._deps.log_analysis_explicit_date_required),
                    logger=self._logger,
                ),
            ),
            "structured": self._deps.structured_read_routes
            + (
                StructuredAssistantRoute(
                    device_filter_enabled=(self._deps.structured_device_filter_enabled),
                    device_live_enrichment_enabled=(self._deps.structured_device_live_enrichment_enabled),
                    logger=self._logger,
                ),
            ),
            "barcode": (
                BarcodeQueryAssistantRoute(
                    recordings,
                    answer_composer=composer,
                    timeout_message=self._deps.timeout_message,
                    logger=self._logger,
                ),
            ),
            "knowledge": knowledge,
            "operations": self._deps.operation_routes,
            "freeform": self._deps.freeform_routes,
        }


class CompanyAssistantTurn:
    """한 요청 안에서 route 순서와 recordings 조회 상태를 공유한다."""

    def __init__(
        self,
        *,
        request: CompanyAssistantRequest,
        recordings: RequestScopedRecordingsContext,
        route_groups: Mapping[CompanyAssistantStage, tuple[CompanyAssistantRoute, ...]],
        request_guard_result: CompanyAssistantResult | None,
        scope_mismatch_result: CompanyAssistantResult | None,
        logger: logging.Logger,
    ) -> None:
        self.request = request
        self.recordings = recordings
        self._route_groups = route_groups
        # 같은 이름의 실행기가 다른 단계를 덮어쓸 수 없도록 한 번만 검증한다.
        # 명시적 작업은 기존 단계에만 남겨 질문 스킬에서 접근할 수 없게 한다.
        self._read_routes = index_routes(route for routes in route_groups.values() for route in routes)
        for operation in route_groups["operations"]:
            del self._read_routes[operation.name]
        self._request_guard_result = request_guard_result
        self._scope_mismatch_result = scope_mismatch_result
        self._logger = logger

    @property
    def barcode(self) -> str | None:
        return self.recordings.barcode

    def routes_for_stage(
        self,
        stage: CompanyAssistantStage,
    ) -> tuple[CompanyAssistantRoute, ...]:
        _validate_stage(stage)
        return self._route_groups[stage]

    def answer_stage(
        self,
        stage: CompanyAssistantStage,
        *,
        on_partial_result: PartialResultHandler | None = None,
    ) -> CompanyAssistantResult | None:
        """명시한 단계만 실행한다. 일반 질문의 스킬 선택은 이 단계를 순회하지 않는다."""
        _validate_stage(stage)
        if self._request_guard_result is not None:
            # 프로세스 공통 read-only 경계는 route matcher나 조회보다 먼저 적용한다.
            return self._request_guard_result
        if stage != "notion" and self._scope_mismatch_result is not None:
            # 질문과 adapter scope가 다르면 DB/S3 선조회 전에 막는다.
            return self._scope_mismatch_result
        return answer_routes(self._route_groups[stage], self.request, on_partial_result)

    def answer_natural_language_read(
        self,
        original_request: CompanyAssistantRequest,
        engine: AnswerEngine | None,
        agent: ReadAgent | None = None,
        *,
        device_reads: DeviceReads | None = None,
        conversation: Conversation | None = None,
        stored_only: bool = False,
        allow_operation_reads: bool = False,
    ) -> CompanyAssistantResult | None:
        guard_result = self._request_guard_result or self._scope_mismatch_result
        if guard_result is not None:
            return replace(guard_result, route="natural_language_read")
        if is_prompt_exfiltration_attempt(original_request.question):
            return _natural_language_read_message(
                build_prompt_security_refusal(), reason="security_refusal", outcome="denied"
            )
        if engine is None:
            return _natural_language_read_message(
                "지금은 질문 해석을 사용할 수 없어. 잠시 후 다시 시도해줘",
                reason="provider_unavailable",
            )
        interpreter = NaturalLanguageReadInterpreter(engine)
        if agent is None:
            return self._answer_single_read(original_request, interpreter)

        # 새 질문 API에서만 전용 스킬을 연다. 구버전은 단일 본문만 처리할 수 있다.
        handlers = question_handlers(
            self._read_routes,
            allow_operation_reads=allow_operation_reads,
            allow_device_reads=device_reads is not None,
        ) if conversation else {}

        # 저장 대화는 DB에서만 처리한다. 원문을 계획 모델이나 다른 도구에 넘기지 않는다.
        if stored_only:
            assert conversation is not None
            if CONVERSATION not in handlers:
                return question_message("이 기능은 사용할 수 없어.", reason="skill_unavailable", outcome="denied")
            reading = read_question(CONVERSATION, original_request, handlers[CONVERSATION], conversation)
            return compose_single_answer(CONVERSATION, reading, agent.composer)

        summary = RecordingSummary(self.recordings)

        def is_completed_followup(question: str) -> bool:
            return not SUMMARY_TOOLS.isdisjoint(agent.history.previous(original_request, question))

        # 등록과 권한 검사를 통과한 실행기만 이름으로 찾는다. 실행 인자를 모델에서 받지 않는다.
        exclusive = {skill.name: skill for skill in handlers}

        def execute(tool: str) -> SkillResult | None:
            """모델은 이름만 정한다. 원문에서 검증한 대상과 날짜만 도구에 전달한다."""
            if skill := exclusive.get(tool):
                assert conversation is not None
                return read_question(skill, original_request, handlers[skill], conversation)
            if tool in DEVICE_TOOLS:
                return device_reads.read(tool) if device_reads else None
            decision = interpreter.interpret(
                original_request,
                selected_intent=tool,
                is_completed_followup=is_completed_followup,
            )
            if decision is None:
                return None
            return self._read_selected(decision, original_request, summary=summary)

        return agent.run(
            original_request,
            execute,
            device_context=device_reads.thread_context() if device_reads else None,
            delegated_skills=tuple(handlers),
        )

    def _answer_single_read(
        self,
        original_request: CompanyAssistantRequest,
        interpreter: NaturalLanguageReadInterpreter,
    ) -> CompanyAssistantResult | None:
        """구버전 단일 의도 조회의 오류와 응답 형식을 보존한다."""
        try:
            decision = interpreter.interpret(original_request)
        except NaturalLanguageReadError as exc:
            # 저장과 운영 진단에는 서버 고정 코드만 남긴다. 모델 출력이나 질문 원문은 쓰지 않는다.
            self._logger.warning(
                "Natural language read failed request_id=%s reason=%s detail=%s",
                original_request.request_id,
                exc.reason,
                exc.detail,
            )
            body = {
                "timeout": "질문 분류 시간이 초과됐어. 같은 질문으로 다시 시도해줘",
                "provider_error": "질문 분류 모델 호출에 문제가 생겼어. 잠시 후 같은 질문으로 다시 시도해줘",
                "invalid_output": (
                    "분류 모델이 정해진 형식으로 응답하지 않아 조회를 시작하지 못했어. "
                    "조회할 대상과 확인하려는 내용을 다시 알려줘"
                ),
            }[exc.reason]
            return _natural_language_read_message(
                body,
                reason=exc.reason,
            )
        if decision is None:
            return None

        # 구버전은 기존 출처와 단일 메시지 형식만 지원한다. 에이전트에서 이 경로로 재실행하지 않는다.
        if decision.intent in PLAYBOOK_TOPICS:
            result = self._legacy_playbook(decision.intent, original_request)
        else:
            reading = self._read_selected(decision, original_request, summary=None)
            result = reading.response if reading else None
            if reading and reading.notice:
                result = build_message_result(
                    route="natural_language_read", outcome=reading.outcome,
                    body=reading.notice, fallback_reason=reading.reason,
                )
        if result is None:
            result = _natural_language_read_message(
                "지금은 녹화 날짜를 확인할 수 없어",
                reason="recorded_date_unavailable",
            )
        # 영상 개수처럼 기존 실행 함수가 모델 없이 답해도 해석 호출은 기록한다.
        return replace(result, used_llm=result.used_llm or decision.used_llm)

    def _read_selected(
        self,
        decision: NaturalLanguageReadDecision,
        original_request: CompanyAssistantRequest,
        *,
        summary: RecordingSummary | None,
    ) -> SkillResult | None:
        """서버가 검증한 범위로 읽는다. 추가 선택이나 답변 생성은 하지 않는다."""
        if decision.intent == "clarify":
            return SkillResult(
                outcome="needs_input", reason="ambiguous_request",
                notice=decision.clarification or "어떤 정보를 확인할지 조금 더 알려줘",
            )
        if decision.intent in PLAYBOOK_TOPICS:
            return search_operating_knowledge(original_request.question, topic=decision.intent)
        if decision.intent in STRUCTURED_READ_INTENTS:
            # 이전 영상 질문에서 복원한 바코드를 새 병원이나 장비 질문에 섞지 않는다.
            structured = self._read_routes[StructuredAssistantRoute.name]
            assert isinstance(structured, StructuredAssistantRoute)
            response = structured.answer_selected(original_request, decision.intent)
            return SkillResult.direct(response) if response else None

        # 원문과 서버가 확정한 요청 캐시가 일치해야 한다. 로그는 장비와 병실도 별도로 검증한다.
        barcode = decision.barcode
        if not barcode or barcode != self.recordings.barcode:
            return SkillResult(
                outcome="needs_input", reason="barcode_confirmation_required",
                notice="어느 바코드로 조회할지 번호를 알려줘",
            )
        skill = BUILTIN_SKILLS.get(decision.intent)
        if skill and skill.group == "analysis":
            analyzer = self._read_routes[skill.route_name]
            assert isinstance(analyzer, (BarcodeLogAssistantRoute, RecordingFailureAssistantRoute))
            scope = InterpretedAnalysisScope(skill.name, barcode, decision.target_date)
            return analyzer.read_evidence(self.request, interpreted=scope)

        requested_scope = resolve_assistant_request_scope(self.request)
        if error := barcode_scope_error(original_request.question, requested_scope):
            return SkillResult(outcome="needs_input", reason="unsupported_recordings_scope", notice=error)
        if decision.intent not in SUMMARY_TOOLS:
            return None
        if summary is not None:
            return summary.read(decision)
        response = self._legacy_summary(decision, barcode)
        return SkillResult.direct(response) if response else None

    def _legacy_playbook(
        self, intent: str, request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        """이전 API는 버전별 고정 근거와 문서 링크를 원래 계약으로 반환한다."""
        if intent in VERIFIED_KNOWLEDGE:
            reading = search_operating_knowledge(request.question, topic=intent)
            return build_message_result(
                route=NotionPlaybookQAAssistantRoute.name, outcome=reading.outcome,
                body=reading.notice or "\n\n".join([*reading.facts["statements"], *reading.references]),
                fallback_reason=reading.reason,
            )
        playbook = self._read_routes.get(NotionPlaybookQAAssistantRoute.name)
        if not isinstance(playbook, NotionPlaybookQAAssistantRoute):
            return _natural_language_read_message(
                "지금은 운영 문서 조회를 사용할 수 없어", reason="playbook_unavailable",
            )
        return playbook.answer_playbook_question(self.request, search_topic=PLAYBOOK_TOPICS[intent])

    def _legacy_summary(
        self, decision: NaturalLanguageReadDecision, barcode: str,
    ) -> CompanyAssistantResult | None:
        """이전 API의 단일 집계에는 기존 라우트명과 날짜 표시를 유지한다."""
        route = self._read_routes[BarcodeQueryAssistantRoute.name]
        assert isinstance(route, BarcodeQueryAssistantRoute)
        if decision.intent == "video_count":
            return route.answer_video_count(self.request, barcode, decision.target_date, decision.end_date)
        if decision.intent == "last_recorded_at":
            return route.answer_last_recorded_at(self.request, barcode, decision.target_date)
        if decision.intent == "recorded_on_date" and decision.target_date is not None:
            return route.answer_recorded_on_date(self.request, barcode, decision.target_date)
        return _natural_language_read_message(
            "확인할 녹화 날짜를 하루로 지정해줘", reason="date_confirmation_required", outcome="needs_input",
        )

    def answer(
        self,
        *,
        on_partial_result: PartialResultHandler | None = None,
    ) -> CompanyAssistantResult | None:
        """단계가 없는 기존 요청은 정해진 순서대로 첫 답변을 반환한다."""
        for stage in COMPANY_ASSISTANT_STAGE_ORDER:
            result = self.answer_stage(
                stage,
                on_partial_result=on_partial_result,
            )
            if result is not None:
                return result
        return None


def _natural_language_read_message(
    body: str,
    *,
    reason: str,
    outcome: Literal["denied", "failed", "needs_input"] = "failed",
) -> CompanyAssistantResult:
    return build_message_result(
        route="natural_language_read",
        outcome=outcome,
        body=body,
        fallback_reason=reason,
    )


def _normalize_turn_request(
    request: CompanyAssistantRequest,
    *,
    context_max_chars: int,
) -> tuple[CompanyAssistantRequest, str | None]:
    metadata_barcode = _metadata_barcode(request.metadata)
    question_barcode = _extract_barcode(request.question)
    barcode = question_barcode or metadata_barcode
    if barcode is None:
        barcode = _extract_latest_context_barcode(
            request,
            context_max_chars=context_max_chars,
        )

    # context에서 복원한 값도 route scope guard가 검증할 수 있도록
    # 새 mapping에만 넣고 adapter가 준 원본 metadata는 수정하지 않는다.
    if barcode and not metadata_barcode:
        normalized_metadata = dict(request.metadata)
        normalized_metadata["barcode"] = barcode
        return replace(request, metadata=normalized_metadata), barcode
    return request, barcode


def _extract_latest_context_barcode(
    request: CompanyAssistantRequest,
    *,
    context_max_chars: int,
) -> str | None:
    if not request.actor_id:
        return None
    # 길이 제한 전에 작성자를 확인해 다른 사람의 장비 작업이나 바코드를 복원하지 않는다.
    entries = window_context_entries(
        [
            entry
            for entry in request.context_entries
            if str(entry.get("author_id") or "").strip() == request.actor_id
        ],
        max_chars=max(0, context_max_chars),
    )
    for entry in reversed(entries):
        barcode = _extract_barcode(str(entry.get("text") or ""))
        if barcode:
            return barcode
    return None


def _metadata_barcode(metadata: Mapping[str, Any]) -> str | None:
    value = metadata.get("barcode")
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    return normalized or None


def _resolve_scope_mismatch_result(
    request: CompanyAssistantRequest,
) -> CompanyAssistantResult | None:
    metadata_barcode = _metadata_barcode(request.metadata)
    if metadata_barcode and not company_settings.BARCODE_PATTERN.fullmatch(metadata_barcode):
        return build_scope_mismatch_result(AssistantRequestScopeMismatch("barcode"))
    try:
        resolve_assistant_request_scope(request)
    except AssistantRequestScopeMismatch as mismatch:
        return build_scope_mismatch_result(mismatch)
    return None


def _read_config_flag(
    name: str,
    reader: ConfigFlag,
    *,
    logger: logging.Logger,
) -> bool:
    try:
        return bool(reader())
    except Exception as exc:
        # 설정 provider 자체의 장애도 요청 경계를 깨지 않게 fail closed한다.
        logger.warning(
            "Company assistant config read failed name=%s error_type=%s",
            name,
            type(exc).__name__,
        )
    return False


def _run_request_guard(
    request: CompanyAssistantRequest,
    guard: RequestGuard | None,
    *,
    logger: logging.Logger,
) -> CompanyAssistantResult | None:
    if guard is None:
        return None
    try:
        return guard(request)
    except Exception as exc:
        # 정책 구현 오류가 조회 허용으로 이어지지 않도록 fail closed한다.
        logger.warning(
            "Company assistant request guard failed request_id=%s error_type=%s",
            request.request_id,
            type(exc).__name__,
        )
        return build_message_result(
            route="request_guard",
            outcome="denied",
            body=("요청의 읽기 전용 정책을 확인하지 못했어. 잠시 후 다시 시도해줘"),
            fallback_reason="request_guard_error",
        )


def _validate_stage(stage: str) -> None:
    if stage not in COMPANY_ASSISTANT_STAGE_ORDER:
        raise ValueError(f"지원하지 않는 assistant stage야: {stage}")


__all__ = [
    "COMPANY_ASSISTANT_STAGE_ORDER",
    "CompanyAssistantRuntime",
    "CompanyAssistantRuntimeDeps",
    "CompanyAssistantStage",
    "CompanyAssistantTurn",
    "KnowledgeRouteFactory",
    "RequestGuard",
]
