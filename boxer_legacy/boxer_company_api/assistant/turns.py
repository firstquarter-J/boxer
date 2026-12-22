"""어시스턴트 turn의 권한 확인, 요청 실행, 기억과 감사 기록 처리."""

from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import replace
from typing import Any, Protocol, cast

from fastapi import Request
from fastapi.responses import JSONResponse, StreamingResponse

from boxer_company.assistant.contracts import (
    AssistantMessage,
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.assistant.operations import (
    is_retryable_company_mutation_result,
    is_uncertain_company_mutation_result,
    match_live_device_company_operation_route,
    match_mutation_capable_company_operation_route,
)
from boxer_company.assistant.routing.read import match_structured_read_route
from boxer_company.assistant.routing.request_failure import (
    REQUEST_FAILURE_DIAGNOSIS_ROUTE,
)
from boxer_company.assistant.transport_contracts import (
    AGENT_READ_ROUTE,
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
)
from boxer_company.config import settings as company_settings
from boxer_company.devices.ssh_security import company_api_device_ssh_context
from boxer_company.memory.commands import MEMORY_MANAGE_ROUTE
from boxer_company_api.assistant.request_log import (
    STRUCTURED_BARCODE_ROUTE_CONFLICT,
    diagnose_request_failure,
)
from boxer_company_api.assistant.routing import resolve_effective_turn_route
from boxer_company_api.assistant.schemas import (
    AssistantTurnInput,
    DeviceFileDownloadDeliveryActionInput,
    DeviceOperationDeliveryActionInput,
    RequestLogDeliveryActionInput,
    serialize_result,
)
from boxer_company_api.assistant.streaming import accepts_ndjson, start_turn_stream
from boxer_company_api.config.settings import CompanyApiSettings
from boxer_company_api.memory.service import MemoryService
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.policies import (
    authorize_turn,
    authorize_web_read,
    can_execute_operation,
    can_probe_device,
    validate_request_id,
    validate_traceparent,
)
from boxer_company_api.transport.problems import CompanyApiProblem
from boxer_company_api.transport.request_guard import MutationRequestGuard

_RUNTIME_STAGES = {"device_detail": "structured", "health": "freeform", "fun": "freeform"}


class AssistantRuntime(Protocol):
    def answer(
        self,
        request: Any,
        *,
        on_partial_result: Callable[[Any], None] | None = None,
    ) -> Any:
        ...

    def answer_stage(
        self,
        request: Any,
        stage: str,
        *,
        on_partial_result: Callable[[Any], None] | None = None,
    ) -> Any:
        ...

    def answer_question(
        self, request: CompanyAssistantRequest, *,
        conversation: Callable[[], CompanyAssistantRequest | CompanyAssistantResult],
        stored_only: bool, allow_device_reads: bool, allow_operation_reads: bool,
    ) -> CompanyAssistantResult:
        ...

    def answer_natural_language_read(self, request: Any) -> Any:
        ...


def execute_assistant_turn(
    request: Request,
    turn: AssistantTurnInput,
    *,
    caller_registry: CallerRegistry,
    api_settings: CompanyApiSettings,
    runtime: AssistantRuntime | None,
    memory_runtime: MemoryService,
    mutation_request_guard: MutationRequestGuard,
    request_log_state: dict[str, bool],
    is_ready: Callable[[], bool],
    persist_turn: Callable[..., bool],
    persist_delivery: Callable[..., str],
    emit_event: Callable[..., None],
    heartbeat_seconds: float,
    max_stream_bytes: int,
) -> JSONResponse | StreamingResponse:
    """승인된 turn에서 runtime 실행, 불확실한 변경 방지, 감사 마감을 함께 수행한다."""

    request_id = validate_request_id(
        request.headers.get("X-Request-ID")
    )
    request.state.request_id = request_id
    traceparent = validate_traceparent(
        request.headers.get("traceparent"),
        request_id,
    )
    request.state.traceparent = traceparent

    # 인증·caller scope를 먼저 끝낸 뒤에만 runtime과 조회 의존성에 진입한다.
    principal = caller_registry.authenticate(
        request.headers.get("Authorization"),
        request_id,
    )
    hinted_domain_request = turn.to_company_request(request_id)
    route_decision = resolve_effective_turn_route(
        hinted_domain_request,
        client_route_group=turn.routeGroup,
    )
    if turn.webContext is not None or "assistant.dashboard.read" in principal.capabilities:
        # 사내 웹 호출자는 같은 내부 경로에서도 검증된 전용 조회 경로만 쓴다.
        authorize_web_read(
            principal, turn.tenantId, turn.actorId, "assistant.turn.read",
            country=request.headers.get("X-Boxer-Country"), request_id=request_id,
        )
        if (
            turn.webContext is None
            or route_decision.route_group != "natural_language_read"
            or route_decision.client_hint_mismatch
        ):
            raise CompanyApiProblem(status=403, code="caller_not_allowed", request_id=request_id)
        if len(turn.question) > 2000:
            raise CompanyApiProblem(status=422, code="validation_failed", request_id=request_id)
        dashboard = getattr(request.app.state, "device_dashboard", None)
        web_runtime = getattr(request.app.state, "web_recording_turns", None)
        agent = getattr(runtime, "read_agent", None)
        if (
            api_settings.deployment_country != "kr"
            or not api_settings.natural_language_read_enabled
            or dashboard is None
            or web_runtime is None
            or agent is None
            or not is_ready()
        ):
            raise CompanyApiProblem(
                status=503, code="service_not_ready", request_id=request_id, retryable=True,
            )
        payload = web_runtime.execute(
            turn, request=hinted_domain_request, dashboard=dashboard, agent=agent,
        )
        emit_event(
            "company_api_web_turn_completed", request_id=request_id,
            route=payload["route"], outcome=payload["outcome"],
        )
        return JSONResponse(payload)
    # capability는 caller가 보낸 routeGroup이 아니라 서버 matcher가
    # 확정한 민감 범위로 검사해 None/freeform/structured 우회를 막는다.
    authorize_turn(
        principal,
        turn,
        request_id,
        effective_route_group=route_decision.route_group,
    )
    # 구버전의 후속 조회도 일반 질문의 저장 진단 조회와 같은 두 권한이 필요하다.
    # 작업 권한은 위에서 확인했고, 명시적 요청과 스레드 기반 요청 모두 장비 권한을 확인한다.
    if route_decision.operation_route == "device_diagnostic_followup" and not can_probe_device(principal):
        raise CompanyApiProblem(status=403, code="caller_not_allowed", request_id=request_id)
    # 슬랙 멘션은 예약에 쓰는 요청 ID와 감사 행의 메시지가 같아야 한다. 다른 발화의
    # ID로 같은 작업을 재실행하거나 기존 행을 덮기 전에 막는다. 직접 호출과 진단
    # 프로브는 멘션과 별도 형식의 ID를 사용한다.
    audit = turn.auditContext
    if (
        audit is not None
        and request_id.startswith("slack:")
        and request_id != f"slack:{turn.tenantId}:{audit.channelId}:{audit.messageId}"
    ):
        raise CompanyApiProblem(status=409, code="request_id_conflict", request_id=request_id)
    # 신구 Slack과 API가 섞일 때도 조사 요청을 실시간 operation으로
    # 바꾸지 않는다. 표식은 서버의 자체 판정과 양방향으로 일치해야 한다.
    agent_unavailable = (turn.agentRoute is not None or turn.routeGroup == "question") and not (
        company_settings.AGENT_ENABLED and api_settings.natural_language_read_enabled
    )
    investigation_mismatch = (turn.agentRoute == BARCODE_RECORDING_INVESTIGATION_ROUTE) != (
        route_decision.operation_route == BARCODE_RECORDING_INVESTIGATION_ROUTE
    )
    if route_decision.client_hint_mismatch or agent_unavailable or investigation_mismatch:
        if (
            turn.channel == "slack"
            and turn.scope is not None
            and turn.scope.channelContextId
            and turn.routeGroup == "structured"
            and route_decision.route_group == "operations"
            and match_structured_read_route(hinted_domain_request) == "recordings_filter"
            and route_decision.operation_route
            in {"barcode_validation_status", "barcode_pink_classification_reason"}
            # 유효성 검사로 종료하는 요청도 기존 작업의 감사 행을 덮지 않는다.
            and mutation_request_guard.reserve(
                caller_id=principal.caller_id, request_id=request_id, turn=turn, mutation_capable=False,
            ).status == "bypass"
        ):
            # 인증된 분류 충돌도 종료 전에 기존 감사 로그에 원문 없이 기록한다.
            persist_turn(
                turn=turn,
                request_id=request_id,
                route="structured_read",
                outcome="failed",
                message_count=0,
                enabled=api_settings.request_log_enabled,
                db_path=api_settings.request_log_path,
                fallback_reason=STRUCTURED_BARCODE_ROUTE_CONFLICT,
            )
        # 권한·caller scope 확인 뒤 안전한 일반 validation problem만
        # 반환하고 어떤 matcher 이름이나 질문 원문도 노출하지 않는다.
        raise CompanyApiProblem(
            status=422,
            code="validation_failed",
            request_id=request_id,
            retryable=False,
        )
    if route_decision.route_group != turn.routeGroup:
        # 이후 feature flag, request-log, mutation/replay guard와 runtime이
        # 모두 같은 server-owned effective group 하나를 사용한다.
        turn = turn.model_copy(
            update={"routeGroup": route_decision.route_group}
        )
    domain_request = turn.to_company_request(request_id)
    request_log_delivery_receipt = isinstance(
        turn.operationAction,
        RequestLogDeliveryActionInput,
    )
    delivery_receipt = isinstance(
        turn.operationAction,
        (
            DeviceFileDownloadDeliveryActionInput,
            DeviceOperationDeliveryActionInput,
            RequestLogDeliveryActionInput,
        ),
    )
    if (
        turn.routeGroup == "operations"
        and not api_settings.operations_enabled
        and not request_log_delivery_receipt
    ):
        # PII/admin/mutation이 함께 있는 stage는 API와 Slack rollout 양쪽에서
        # 명시적으로 켜기 전에는 runtime에 진입하지 않는다. 이미 수행된
        # Slack 전달 receipt는 domain feature-off와 무관하게 마감한다.
        raise CompanyApiProblem(
            status=503,
            code="service_not_ready",
            request_id=request_id,
            retryable=False,
        )
    # 접속 허용 여부와 중복 실행 방지는 권한 검사와 같은 서버 판정을 사용한다.
    # 발송 확인은 장비 작업을 재예약하지 않고 기존 요청과의 일치 여부만 검사한다.
    live_device_route = mutation_route = None
    if turn.routeGroup == "device_detail":
        live_device_route = mutation_route = "device_detail"
    elif turn.routeGroup == "operations" and not request_log_delivery_receipt:
        live_device_route = match_live_device_company_operation_route(
            domain_request, resolved_route=route_decision.operation_route,
        )
        if not delivery_receipt:
            mutation_route = match_mutation_capable_company_operation_route(
                domain_request, resolved_route=route_decision.operation_route,
            )
    if live_device_route is not None and not api_settings.live_device_enabled:
        # 코드 우선 배포 상태에서는 read-only operations를 유지하되,
        # MDA/SSH 설정을 검증하지 않은 live 장비 경로만 닫는다.
        raise CompanyApiProblem(
            status=503,
            code="service_not_ready",
            request_id=request_id,
            retryable=False,
        )
    if not is_ready():
        raise CompanyApiProblem(
            status=503,
            code="service_not_ready",
            request_id=request_id,
            retryable=True,
        )

    # 읽기 요청도 기존 작업의 ID를 쓸 수 없고, 발송 확인은 저장 중인 원래 요청과
    # 일치해야 감사를 마감한다.
    guard_decision = mutation_request_guard.reserve(
        caller_id=principal.caller_id,
        request_id=request_id,
        turn=turn,
        mutation_capable=mutation_route is not None,
        delivery_receipt=delivery_receipt,
    )
    if guard_decision.status == "conflict":
        raise CompanyApiProblem(
            status=409,
            code="request_id_conflict",
            request_id=request_id,
            retryable=False,
        )
    if guard_decision.status == "busy":
        raise CompanyApiProblem(
            status=409,
            code="operation_in_progress",
            request_id=request_id,
            retryable=False,
        )
    if guard_decision.status == "replay":
        # NDJSON을 요청했어도 완료 replay는 기존 JSON 200 하나로 반환한다.
        # client는 이를 final-only 응답으로 해석해 runtime을 재실행하지 않는다.
        return JSONResponse(content=dict(guard_decision.payload or {}))
    reservation = guard_decision.reservation

    if request_log_delivery_receipt:
        # Slack 전달 receipt는 domain route를 재실행하지 않고 같은
        # message identity의 pending row만 최종 상태로 upsert한다.
        receipt_started_at = time.monotonic()
        delivery_state = persist_delivery(
            turn=turn,
            request_id=request_id,
            action=turn.operationAction,
            enabled=api_settings.request_log_enabled,
            db_path=api_settings.request_log_path,
        )
        if delivery_state == "conflict":
            raise CompanyApiProblem(
                status=409,
                code="request_id_conflict",
                request_id=request_id,
                retryable=False,
            )
        if delivery_state == "failed":
            request_log_state["ready"] = False
            raise CompanyApiProblem(
                status=500,
                code="internal_error",
                request_id=request_id,
                retryable=False,
            )
        if delivery_state == "disabled":
            # operations 실행 결과를 받은 뒤 감사 저장소가 꺼진 receipt를
            # 성공으로 가장하지 않는다. 잘못 조립된 direct app도 fail-closed한다.
            request_log_state["ready"] = False
            raise CompanyApiProblem(
                status=503,
                code="service_not_ready",
                request_id=request_id,
                retryable=False,
            )
        receipt_payload = serialize_result(
            CompanyAssistantResult(
                route="request_log_delivery",
                outcome="answered",
                messages=(
                    AssistantMessage(
                        body="요청 로그 전달 상태를 반영했어",
                        mention_actor=False,
                    ),
                ),
            ),
            request_id,
        )
        emit_event(
            "company_api_turn_completed",
            caller_id=principal.caller_id,
            channel=turn.channel,
            route_group="operations",
            request_id=request_id,
            route="request_log_delivery",
            outcome="answered",
            fallback_reason="",
            source_count=0,
            used_llm=False,
            status=200,
            duration_ms=int(
                (time.monotonic() - receipt_started_at) * 1_000
            ),
        )
        return JSONResponse(content=receipt_payload)

    operation_action_name = str(
        getattr(turn.operationAction, "name", None) or ""
    )
    staged_request_log_route: str | None = None
    if (
        turn.routeGroup == "operations"
        and turn.auditContext is not None
        and not delivery_receipt
        and operation_action_name
        != "device_diagnostic_followup_probe"
    ):
        # Slack가 local 저장을 닫기 전에 API가 먼저 감사 소유권을
        # 확보한다. runtime/직렬화 예외도 masked row 없이 사라지지 않고,
        # 동일 request ID replay도 pending row보다 먼저 완료되지 않는다.
        staged_request_log_route = route_decision.operation_route or "operations"
        if not persist_turn(
            turn=turn,
            request_id=request_id,
            route=staged_request_log_route,
            outcome="pending_execution",
            message_count=0,
            enabled=api_settings.request_log_enabled,
            db_path=api_settings.request_log_path,
            status_override="pending_execution",
        ):
            request_log_state["ready"] = False
            if reservation is not None:
                mutation_request_guard.release(reservation)
            raise CompanyApiProblem(
                status=503,
                code="service_not_ready",
                request_id=request_id,
                retryable=False,
            )

    # 두 조회 경로 모두 서버에 등록한 권한만 신뢰한다. 호출자가 보낸 표식은
    # 구버전의 응답 형식만 구분하며 조회 권한을 부여하지 않는다.
    allow_device_reads = (
        turn.routeGroup in {"question", "natural_language_read"}
        and api_settings.live_device_enabled
        and can_probe_device(principal)
    )

    def answer_question(assistant: AssistantRuntime) -> CompanyAssistantResult:
        """계획에서 대화 기억을 격리하고 대화 스킬이 선택된 뒤에만 서버에서 조회한다."""
        stored_only = memory_runtime.is_stored_history_request(domain_request)
        question = replace(domain_request, context_entries=()) if stored_only else domain_request
        return assistant.answer_question(
            question,
            conversation=lambda: memory_runtime.bind_stored(question, stored_only=stored_only),
            stored_only=stored_only,
            allow_device_reads=allow_device_reads,
            # 명시적 작업의 읽기 부분도 해당 호출자의 작업 권한 안에서만 노출한다.
            allow_operation_reads=api_settings.operations_enabled and can_execute_operation(principal),
        )

    def execute_turn(
        on_partial_result: Callable[[Any], None] | None = None,
    ) -> dict[str, Any]:
        """runtime 실행과 guard·감사 마감을 하나의 worker 경계에서 끝낸다."""

        started_at = time.monotonic()
        device_ssh_state = None
        try:
            typed_runtime = cast(AssistantRuntime, runtime)
            conversation_stage = (turn.routeGroup in {"freeform", "fun"}
                or (turn.routeGroup is None and memory_runtime.is_stored_history_request(domain_request)))
            # 전용 명령으로 확정된 경우에만 기억 관리에 진입한다. 다른 작업이나
            # 버튼에 함께 전달된 원문을 기억 수정 명령으로 다시 해석하지 않는다.
            memory_management = (
                turn.routeGroup == "operations"
                and route_decision.operation_route == MEMORY_MANAGE_ROUTE
            )
            memory_request = (
                memory_runtime.bind_verified(domain_request)
                if conversation_stage or memory_management
                else domain_request
            )
            # 기간 합계는 LLM 준비 상태나 모델 입력에 의존하지 않고 API가 확정한 숫자만 쓴다.
            memory_result = None
            failure_diagnosis = (
                turn.routeGroup == "operations"
                and route_decision.operation_route == REQUEST_FAILURE_DIAGNOSIS_ROUTE
            )
            if memory_management:
                memory_result = memory_runtime.manage(memory_request)
            elif conversation_stage:
                memory_request = memory_runtime.stored_history_request(memory_request)
                memory_result = memory_runtime.stored_history_response(
                    memory_request,
                    route="company_team_fun" if turn.routeGroup == "fun" else "company_freeform",
                )
            # API context는 host 선택을 바꾸지 않고 side-effect marker와
            # 요청당 mutation/open 횟수 제한만 활성화한다.
            with company_api_device_ssh_context() as device_ssh_state:
                if failure_diagnosis:
                    result = diagnose_request_failure(
                        turn,
                        request_id,
                        enabled=api_settings.request_log_enabled,
                        db_path=api_settings.request_log_path,
                    )
                elif memory_result is not None:
                    result = memory_result
                elif turn.routeGroup == "question":
                    result = answer_question(typed_runtime)
                elif turn.routeGroup == "natural_language_read":
                    # 구버전 Slack은 기존 해석기 응답만 이해한다. 표식 유무는
                    # 서버 라우팅과 권한 판정이 끝난 뒤에만 해석기 선택에 쓴다.
                    read_request = domain_request
                    if turn.channel == "slack" and turn.agentRoute is None:
                        read_request = replace(
                            domain_request,
                            metadata={**domain_request.metadata, "legacy_natural_language_read": True},
                        )
                    elif turn.agentRoute == AGENT_READ_ROUTE and allow_device_reads:
                        read_request = replace(
                            domain_request,
                            metadata={**domain_request.metadata, "allow_device_reads": True},
                        )
                    # 명시한 읽기 단계만 해석하고 저장된 대화 질문은 제외한다.
                    result = (
                        typed_runtime.answer_natural_language_read(read_request)
                        if api_settings.natural_language_read_enabled
                        and not memory_runtime.is_stored_history_request(domain_request)
                        else None
                    )
                else:
                    # 구버전은 지정된 단계만 실행한다. 장비 상세와 팀 대화의 권한은
                    # API에서 이미 검증했으므로 여기서는 실행 단계 이름만 변환한다.
                    progress = {"on_partial_result": on_partial_result} if on_partial_result is not None else {}
                    if turn.routeGroup is None:
                        result = typed_runtime.answer(memory_request, **progress)
                    else:
                        result = typed_runtime.answer_stage(
                            memory_request, _RUNTIME_STAGES.get(turn.routeGroup, turn.routeGroup), **progress,
                        )
            payload = serialize_result(result, request_id)
            # 분할·잘림을 끝낸 실제 wire part를 capture identity로 삼는다.
            result = memory_runtime.capture(memory_request, result, answer_parts=tuple(
                message["body"] for message in payload["messages"]
                if message["deliveryScope"] == "conversation"))
            if result is not None and result.memory_capture is not None:
                with_memory = {**payload, "memoryCapture": dict(result.memory_capture)}
                if len(json.dumps(with_memory, ensure_ascii=False).encode("utf-8")) <= max_stream_bytes:
                    payload = with_memory
        except Exception as exc:
            side_effect_attempted = bool(
                device_ssh_state is not None
                and device_ssh_state.mutation_attempted
            )
            if staged_request_log_route is not None and not (
                persist_turn(
                    turn=turn,
                    request_id=request_id,
                    route=staged_request_log_route,
                    outcome=(
                        "uncertain"
                        if side_effect_attempted
                        else "failed"
                    ),
                    message_count=0,
                    enabled=api_settings.request_log_enabled,
                    db_path=api_settings.request_log_path,
                    status_override="error",
                    error_type=type(exc).__name__,
                )
            ):
                request_log_state["ready"] = False
            if reservation is not None:
                # 모든 외부 write transport가 공통 request marker를 전송 직전에
                # 세운다. 사전조회 실패는 target을 해제하고, 전송 뒤 오류만
                # 프로세스 생존 동안 불명 상태로 보존한다.
                if side_effect_attempted:
                    mutation_request_guard.mark_uncertain(reservation)
                else:
                    mutation_request_guard.release(reservation)
            # 예외 문자열에는 credential이나 조회 원문이 섞일 수 있어
            # transport 경계에서는 오류 타입·원문을 응답이나 로그에 넣지 않는다.
            emit_event(
                "company_api_turn_failed",
                caller_id=principal.caller_id,
                channel=turn.channel,
                route_group=str(turn.routeGroup or "all"),
                request_id=request_id,
                status=500,
                duration_ms=int(
                    (time.monotonic() - started_at) * 1_000
                ),
            )
            raise CompanyApiProblem(
                status=500,
                code="internal_error",
                request_id=request_id,
                # 실제 외부 write 전 실패는 재호출 가능하지만, 전송 뒤 오류는
                # 처리 여부가 불명이라 caller에게 자동 재시도를 권하지 않는다.
                retryable=not side_effect_attempted,
            ) from None

        mutation_result_uncertain = False
        mutation_result_retryable = False
        if reservation is not None:
            assert mutation_route is not None
            mutation_result_retryable = (
                is_retryable_company_mutation_result(
                    mutation_route=mutation_route,
                    result=result,
                )
            )
            mutation_result_uncertain = (
                is_uncertain_company_mutation_result(
                    mutation_route=mutation_route,
                    result=result,
                    side_effect_attempted=bool(
                        device_ssh_state is not None
                        and device_ssh_state.mutation_attempted
                    ),
                )
            )
            if mutation_result_uncertain:
                # route가 예외를 안전한 failed 결과로 감싸도 처리 여부가
                # 불명인 mutation은 완료 cache로 바꾸거나 target을 해제하지 않는다.
                mutation_request_guard.mark_uncertain(reservation)
        should_persist_request_log = (
            not delivery_receipt
            # 미매칭은 이어지는 기존 일반 답변이 같은 요청 ID로 기록한다.
            and not (
                turn.routeGroup == "natural_language_read" and result is None
            )
            and not (
                getattr(turn.operationAction, "name", None)
                == "device_diagnostic_followup_probe"
                and str(payload["outcome"]) == "no_evidence"
                and str(payload.get("fallbackReason") or "")
                == "diagnostic_snapshot_missing"
            )
        )
        request_log_persisted = (
            not should_persist_request_log
            or persist_turn(
                turn=turn,
                request_id=request_id,
                route=str(payload["route"]),
                outcome=str(payload["outcome"]),
                message_count=len(payload["messages"]),
                enabled=api_settings.request_log_enabled,
                db_path=api_settings.request_log_path,
                fallback_reason=payload.get("fallbackReason"),
                operation_result=getattr(
                    result,
                    "operation_result",
                    None,
                ),
            )
        )
        if not request_log_persisted:
            # 이미 수행한 mutation의 성공 응답을 5xx로 뒤집어 사용자 재실행을
            # 유도하지 않는다. 대신 같은 프로세스의 후속 요청을 모두 막는다.
            request_log_state["ready"] = False
        if reservation is not None and not mutation_result_uncertain:
            if request_log_persisted:
                if mutation_result_retryable:
                    # unique ACK claim은 같은 request ID로 다시 읽어도
                    # 중복 side effect가 없어 transient SQLite 실패를 고정하지 않는다.
                    mutation_request_guard.release(reservation)
                else:
                    # pending_delivery가 transaction으로 보인 뒤에만 replay에
                    # final payload를 공개해 receipt가 missing row를 보지 않게 한다.
                    mutation_request_guard.complete(reservation, payload)
            else:
                mutation_request_guard.mark_uncertain(reservation)

        emit_event(
            "company_api_turn_completed",
            caller_id=principal.caller_id,
            channel=turn.channel,
            route_group=str(turn.routeGroup or "all"),
            request_id=request_id,
            route=str(payload["route"]),
            outcome=str(payload["outcome"]),
            fallback_reason=str(
                payload.get("fallbackReason") or ""
            ),
            source_count=len(payload["sources"]),
            used_llm=bool(payload["usedLlm"]),
            status=200,
            duration_ms=int(
                (time.monotonic() - started_at) * 1_000
            ),
        )
        return payload

    if accepts_ndjson(request):
        def release_on_start_error(exc: Exception) -> None:
            # worker가 시작되지 못하면 감사 기록과 예약을 요청 스레드에서 마감한다.
            if staged_request_log_route is not None and not (
                persist_turn(
                    turn=turn,
                    request_id=request_id,
                    route=staged_request_log_route,
                    outcome="failed",
                    message_count=0,
                    enabled=api_settings.request_log_enabled,
                    db_path=api_settings.request_log_path,
                    status_override="error",
                    error_type=type(exc).__name__,
                )
            ):
                request_log_state["ready"] = False
            if reservation is not None:
                mutation_request_guard.release(reservation)

        return start_turn_stream(
            request_id=request_id,
            execute_turn=execute_turn,
            on_start_error=release_on_start_error,
            heartbeat_seconds=heartbeat_seconds,
            max_bytes=max_stream_bytes,
        )

    return JSONResponse(content=execute_turn())
