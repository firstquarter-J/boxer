"""회사 슬랙 멘션의 권한 검사와 라우트 실행 순서를 담당한다."""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from functools import partial
from typing import Any
from urllib.parse import urlsplit

from boxer.context.entries import ContextEntry
from boxer_adapter_slack.events.contracts import (
    MentionHandler,
    MentionPayload,
    SlackReplyFn,
)
from boxer_adapter_slack.events.request_log import (
    _merge_request_log_metadata,
    _set_request_log_route,
    _set_request_log_skip_persist,
    _set_request_log_status,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.assistant.routing.common import same_actor_messages
from boxer_company.assistant.routing.files import (
    is_bare_download_request,
    resolve_device_file_operation_scope,
)
from boxer_company.assistant.routing.read import requires_dedicated_turn
from boxer_company.assistant.routing.request_failure import (
    REQUEST_FAILURE_DIAGNOSIS_ROUTE,
)
from boxer_company.assistant.transport_contracts import (
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
    DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION,
    DEVICE_FILE_DOWNLOAD_ROUTE,
    DEVICE_FILE_LOOKUP_ROUTE,
    DEVICE_FILE_RECOVERY_ROUTE,
    MAX_OPERATION_CONTEXT_CHARS,
    build_trusted_mda_recovery_scope_metadata,
    context_limits,
)
from boxer_company.config import settings as cs
from boxer_company.memory.questions import is_stored_conversation_question
from boxer_company.recordings.media.scope import needs_recording_media_diagnosis_context
from boxer_company_adapter_slack.api.client import CompanyAssistantApiClient
from boxer_company_adapter_slack.api.routes import SlackAssistantTurns
from boxer_company_adapter_slack.devices.file_scope import (
    lookup_alert_download_scope,
    lookup_device_file_scope_from_mda_recovery_thread,
)
from boxer_company_adapter_slack.dispatch.access import (
    BASE_ACCESS_DENIED_REPLY,
    SlackBaseAccessRuntime,
    handle_base_access_management_command,
)
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    assistant_slack_route_name,
    build_company_assistant_request,
)
from boxer_company_adapter_slack.dispatch.health import (
    _format_ping_llm_status,
    read_remote_ping_health,
)
from boxer_company_adapter_slack.dispatch.operation_delivery import (
    PROGRESS_OPERATION_ROUTES,
    OperationDelivery,
)
from boxer_company_adapter_slack.dispatch.recording_media_context import (
    load_recording_media_thread_context_entries,
)
from boxer_company_adapter_slack.dispatch.security_review import (
    SecurityReviewRoutesContext,
)
from boxer_company_adapter_slack.dispatch.thread_learning import (
    _load_thread_context_entries_for_learning,
)
from boxer_company_adapter_slack.hpa.routes import HpaChangeRoutesContext
from boxer_company_adapter_slack.memory.conversation import SlackConversationMemory


@dataclass(frozen=True, slots=True)
class MentionRouting:
    handle_hpa: Callable[[HpaChangeRoutesContext], bool]
    handle_security_review: Callable[[SecurityReviewRoutesContext], bool]
    is_scanner_patch: Callable[[str], bool]
    needs_file_context: Callable[[str], bool]
    match_operation: Callable[[CompanyAssistantRequest], str | None]
    operation_stage: Callable[[CompanyAssistantRequest], str | None]


@dataclass(frozen=True, slots=True)
class MentionSlackIO:
    load_context: Callable[..., Sequence[ContextEntry]]
    load_user_name: Callable[..., str | None]
    load_permalink: Callable[..., str | None]
    render_result: Callable[..., int]
    render_download: Callable[..., bool]


def build_mention_handler(
    *,
    base_access_runtime: SlackBaseAccessRuntime,
    company_api_client: CompanyAssistantApiClient,
    conversation_memory: SlackConversationMemory | None,
    natural_language_read_enabled: bool,
    routing: MentionRouting,
    slack: MentionSlackIO,
) -> MentionHandler:
    """접근 권한을 확인한 뒤 같은 멘션의 조회, 작업과 발송을 순서대로 처리한다."""

    def _handle_company_mention(
        payload: MentionPayload,
        reply: SlackReplyFn,
        client: Any,
        logger: logging.Logger,
    ) -> None:
        question = str(payload.get("question") or "").strip()
        user_id = str(payload.get("user_id") or "").strip() or None
        workspace_id = str(
            payload.get("workspace_id") or ""
        ).strip()
        channel_id = str(payload.get("channel_id") or "").strip()
        current_ts = str(payload.get("current_ts") or "").strip()
        thread_ts = str(
            payload.get("thread_ts") or current_ts
        ).strip()

        if handle_base_access_management_command(
            payload,
            reply,
            client,
            logger,
            runtime=base_access_runtime,
        ):
            return
        if not base_access_runtime.is_allowed(
            workspace_id,
            user_id,
        ):
            _set_request_log_route(payload, "base_access")
            _set_request_log_status(payload, "denied")
            reply(BASE_ACCESS_DENIED_REPLY)
            return

        scanner_abi_patch_intent = (
            routing.is_scanner_patch(question)
        )
        if (
            not scanner_abi_patch_intent
            and routing.handle_hpa(
                HpaChangeRoutesContext(
                    question=question,
                    payload=payload,
                    user_id=user_id,
                    workspace_id=workspace_id,
                    channel_id=channel_id,
                    current_ts=current_ts,
                    thread_ts=thread_ts,
                    reply=reply,
                    client=client,
                    logger=logger,
                ),
            )
        ):
            return

        if not scanner_abi_patch_intent and question.casefold() == "ping":
            _set_request_log_route(
                payload,
                "ping",
                handler_type="company_api",
                route_mode="remote",
            )
            try:
                health_ok = read_remote_ping_health(company_api_client, payload)
            except Exception as exc:
                logger.warning(
                    "Company API ping health failed thread_ts=%s "
                    "error_type=%s",
                    thread_ts,
                    type(exc).__name__,
                )
                health_ok = False
            reply(
                f"🏓 pong\n• llm: {_format_ping_llm_status(health_ok)}"
            )
            return

        if routing.handle_security_review(
            SecurityReviewRoutesContext(
                question=question,
                payload=payload,
                user_id=user_id,
                channel_id=channel_id,
                thread_ts=thread_ts,
                reply=reply,
                client=client,
                logger=logger,
                api_client=company_api_client,
            )
        ):
            return

        # 대상 없이 다운로드만 요청한 답글은 검증된 알림 root의 식별값으로 보강한다.
        alert_download_scope = (
            lookup_alert_download_scope(
                client=client,
                logger=logger,
                channel_id=channel_id,
                thread_ts=thread_ts,
                current_ts=current_ts,
            )
            if not payload.get("is_bot") and is_bare_download_request(question)
            else None
        )
        context_entries: tuple[ContextEntry, ...] | None = None
        stored_conversation_question = is_stored_conversation_question(question, current_ts)
        human_read = natural_language_read_enabled and bool(question and user_id) and not payload.get("is_bot")
        use_question_api = human_read and cs.AGENT_ENABLED
        needs_file_context = routing.needs_file_context(question)
        needs_media_context = needs_recording_media_diagnosis_context(question)

        def get_context_entries(*, for_question: bool = False) -> tuple[ContextEntry, ...]:
            nonlocal context_entries
            # 원글에는 앞선 답글이 없다. 저장 대화와 알림에서 확정한 다운로드 대상도
            # 별도 Slack 조회 없이 각각 기억 DB와 검증된 원문 식별값만 쓴다.
            if thread_ts == current_ts or stored_conversation_question or alert_download_scope is not None:
                return ()
            if context_entries is None:
                # 일반 질문은 원글의 위치와 최신 답글을 함께 보존한다. 영상 알림을
                # 확인한 뒤 일반 질문으로 돌아올 때도 같은 문맥 한도를 적용한다.
                load_context = slack.load_context
                if for_question:
                    load_context = partial(load_context, root_window=context_limits("question"))
                if needs_media_context:
                    # 영상 알림의 식별 root만 별도로 보존해 짧은 fallback과 댓글 window에 의한 유실을 막는다.
                    entries = load_recording_media_thread_context_entries(
                        client,
                        logger,
                        channel_id,
                        thread_ts,
                        current_ts,
                        fallback_loader=load_context,
                    )
                else:
                    entries = load_context(client, logger, channel_id, thread_ts, current_ts)
                context_entries = tuple(entries)
            return context_entries

        operation_probe_request = build_company_assistant_request(
            payload,
            context_entries=(
                # 파일 명령에는 이전 원글을 새 실행 대상으로 보충하지 않는다.
                get_context_entries(for_question=use_question_api and not needs_file_context)
                if needs_file_context or needs_media_context
                else ()
            ),
        )
        if needs_file_context and operation_probe_request.context_entries:
            # 분류와 전송 모두 요청자 직전 발화 하나만 사용한다. 타인의 긴 댓글이
            # 장비 조건을 밀어내거나 API에서 명령이 달라지지 않게 한도를 먼저 적용한다.
            previous = next(same_actor_messages(operation_probe_request), None)
            context_entries = (
                (previous,) if previous and len(previous["text"]) <= MAX_OPERATION_CONTEXT_CHARS else ()
            )
            operation_probe_request = replace(operation_probe_request, context_entries=context_entries)
        if alert_download_scope is not None:
            operation_probe_request = replace(
                operation_probe_request,
                question=(
                    f"{alert_download_scope.barcode} {alert_download_scope.log_date} "
                    f"장비명 {alert_download_scope.device_name} {question}"
                ),
            )
        operation_route = routing.match_operation(
            operation_probe_request
        )
        # 구버전은 ping 장애 설명도 실측 작업으로 해석한다. 명시적 명령이 아니면
        # 장비 상세나 후속 진단으로도 넘어가지 않도록 조회 단계 전에 멈춘다.
        if (
            not use_question_api
            and not scanner_abi_patch_intent
            and re.search(r"\bping\b", question, re.ASCII | re.IGNORECASE)
            and not requires_dedicated_turn(operation_probe_request, operation_route)
        ):
            _set_request_log_skip_persist(payload, True)
            _set_request_log_status(payload, "needs_input")
            reply("장비에 ping을 보내려면 장비명과 함께 `원격 접속 ping 확인`을 입력해줘.")
            return

        # 스레드 후속 질문은 API가 실제로 받는 문맥으로 다시 분류한다.
        # 문맥만 보고 명령을 실행하지 않고 읽기 전용 조사에만 진입한다.
        if (
            use_question_api
            and operation_route in {None, "device_diagnostic_analysis"}
            and not operation_probe_request.context_entries
            and (thread_entries := get_context_entries(for_question=operation_route is None))
        ):
            question_request = replace(operation_probe_request, context_entries=thread_entries)
            scoped_route = routing.match_operation(question_request)
            if scoped_route == BARCODE_RECORDING_INVESTIGATION_ROUTE:
                operation_probe_request = question_request
                operation_route = scoped_route
        dedicated = use_question_api and requires_dedicated_turn(operation_probe_request, operation_route)
        turns = SlackAssistantTurns(company_api_client, logger)

        def log_api_route(route: str) -> None:
            _set_request_log_route(
                payload, assistant_slack_route_name(route),
                handler_type="company_api", route_mode="remote",
            )

        def handle_read_stage(request: CompanyAssistantRequest, stage: str) -> bool:
            # 대화가 가능한 두 경로만 기억용 식별자가 필요하다. 작업과 장비 조회에는 보내지 않는다.
            if conversation_memory is not None and stage in {"question", "knowledge"}:
                request = replace(request, memory_context=conversation_memory.context_for(payload))
            result = turns.read(
                request, stage,
                natural_language_read=(
                    human_read and not cs.AGENT_ENABLED and operation_route is None
                    and not stored_conversation_question
                ),
            )
            if result is None:
                return False
            log_api_route(result.route)
            _merge_request_log_metadata(
                payload,
                assistantOutcome=result.outcome,
                assistantFallbackReason=result.fallback_reason,
                assistantUsedLlm=result.used_llm,
            )
            receipts: list[dict[str, Any]] = []
            capture = result.memory_capture
            delivery_reply = (
                conversation_memory.delivery_reply(reply, capture, receipts)
                if conversation_memory is not None and capture else reply
            )
            try:
                slack.render_result(
                    result,
                    reply=delivery_reply,
                    actor_id=user_id,
                    client=client,
                    logger=logger,
                )
            finally:
                # 실패한 발송을 성공으로 꾸미지 않고 확인된 부분만 receipt에 남긴다.
                if conversation_memory is not None and capture:
                    conversation_memory.record_delivery(capture, receipts)
            return True

        # 사람의 일반 질문은 문서, 저장 대화, 보고서와 진단 후속까지 API가 한 번에 판정한다.
        # 미일치나 장애에도 다음 단계로 보내지 않는다. 장비 상세와 명시 작업은 전용 권한이 필요하다.
        if use_question_api and not dedicated:
            # 예전 장비 점검 후보도 질문으로 확정되면 같은 스레드 문맥을 한 번만 수집한다.
            request = replace(operation_probe_request, context_entries=get_context_entries(for_question=True))
            handle_read_stage(request, "question")
            return

        delivery = OperationDelivery(
            payload=payload,
            reply=reply,
            actor_id=user_id,
            client=client,
            logger=logger,
            api=company_api_client,
            render_result=slack.render_result,
            render_download=slack.render_download,
        )
        operation_audit_context: dict[str, Any] | None = None

        def audit_permalink(logged_link: object, timestamp: str) -> str | None:
            # 캐시와 신규 조회에 같은 채널, 도메인 검증을 적용한다.
            value = str(logged_link or "").strip() or slack.load_permalink(
                client, channel_id, timestamp, logger,
            )
            normalized = str(value or "").strip()
            try:
                parsed = urlsplit(normalized)
            except ValueError:
                return None
            if (
                parsed.scheme != "https"
                or not str(parsed.hostname or "").casefold().endswith(
                    ".slack.com"
                )
                or parsed.username is not None
                or parsed.password is not None
                or not parsed.path.startswith(
                    f"/archives/{channel_id}/p"
                )
                or parsed.fragment
            ):
                return None
            return normalized

        def get_operation_audit_context() -> dict[str, Any]:
            nonlocal operation_audit_context
            if operation_audit_context is not None:
                return dict(operation_audit_context)
            request_log = payload.get("request_log")
            log_context = (
                request_log if isinstance(request_log, dict) else {}
            )
            user_name = str(
                log_context.get("user_name") or ""
            ).strip() or slack.load_user_name(
                client,
                workspace_id,
                user_id or "",
                logger,
            )
            permalink = audit_permalink(log_context.get("permalink"), current_ts)
            thread_permalink = (
                audit_permalink(log_context.get("thread_permalink"), thread_ts)
                if thread_ts != current_ts else None
            )
            operation_audit_context = {
                "event_type": "app_mention",
                "channel_id": channel_id,
                "message_id": current_ts,
                "thread_id": thread_ts,
                "is_thread_root": current_ts == thread_ts,
            }
            if user_name:
                operation_audit_context["user_name"] = user_name
            if permalink:
                operation_audit_context["permalink"] = permalink
            if thread_permalink:
                operation_audit_context["thread_permalink"] = (
                    thread_permalink
                )
            return dict(operation_audit_context)

        def deliver_operation(request: CompanyAssistantRequest, result: CompanyAssistantResult) -> None:
            """일반 작업과 기존 진단 모두 실제 발송 결과를 같은 요청의 감사 기록에 한 번만 남긴다."""
            try:
                delivered = delivery.render(request, result)
            except Exception as exc:
                delivery.acknowledge_request_log(request, delivered=False, error_type=type(exc).__name__)
                raise
            # DM 실패나 API 응답 유실 안내만 보냈다면 실제 작업 결과는 전달되지 않았다.
            # API에서 받은 업무상 실패 답변은 정상적으로 전달할 수 있다.
            error_type = None if delivered else "SlackDeliveryFailed"
            if result.route == "operations" and result.outcome == "failed":
                error_type = "CompanyApiResultUnavailable"
            delivery.acknowledge_request_log(request, delivered=error_type is None, error_type=error_type)

        def handle_operation(operation_route: str) -> None:
            """확정된 작업만 공통 API로 보내고, 같은 요청의 감사 기록과 전달을 마감한다."""
            _set_request_log_skip_persist(payload, True)
            audit = get_operation_audit_context()
            metadata: dict[str, Any] = {"audit_context": audit}
            if operation_route == BARCODE_RECORDING_INVESTIGATION_ROUTE:
                metadata["agent_route"] = operation_route
            # 실패 설명은 중앙 감사 기록만, 학습은 전용 범위의 댓글만 조회한다.
            # 학습 전 일반 질문용 댓글을 중복 조회하지 않는다.
            if operation_route == REQUEST_FAILURE_DIAGNOSIS_ROUTE:
                execution_context = ()
            elif operation_route == "thread_playbook_learning":
                execution_context = tuple(
                    _load_thread_context_entries_for_learning(
                        client,
                        logger,
                        channel_id=channel_id,
                        thread_ts=thread_ts,
                        current_ts=current_ts,
                    )
                )
                # 감사용으로 이미 검증한 원글 링크와 요청자 이름을 재사용한다.
                metadata["thread_permalink"] = audit.get(
                    "permalink" if thread_ts == current_ts else "thread_permalink"
                )
            else:
                execution_context = get_context_entries()
            if operation_route in {
                "recording_streaming_restore",
                "device_box_update",
                "device_agent_update",
                "device_power_off",
                DEVICE_FILE_DOWNLOAD_ROUTE,
            }:
                metadata["actor_name"] = audit.get("user_name")
            if alert_download_scope is None and operation_route in {
                DEVICE_FILE_LOOKUP_ROUTE,
                DEVICE_FILE_DOWNLOAD_ROUTE,
                DEVICE_FILE_RECOVERY_ROUTE,
            }:
                barcode, log_date = (
                    resolve_device_file_operation_scope(
                        operation_probe_request
                    )
                )
                if barcode and log_date:
                    trusted_contexts = (
                        lookup_device_file_scope_from_mda_recovery_thread(
                            client=client,
                            logger=logger,
                            channel_id=channel_id,
                            thread_ts=thread_ts,
                            requested_barcode=barcode,
                            requested_date=log_date,
                        )
                    )
                    if len(trusted_contexts) == 1:
                        metadata.update(
                            build_trusted_mda_recovery_scope_metadata(
                                barcode=barcode,
                                log_date=log_date,
                                device_context=trusted_contexts[0],
                            )
                        )
            request = replace(
                operation_probe_request,
                context_entries=execution_context,
                metadata={**operation_probe_request.metadata, **metadata},
            )
            if conversation_memory is not None and operation_route == "conversation_memory_manage":
                request = replace(request, memory_context=conversation_memory.context_for(payload, manage=True))
            log_api_route(operation_route)

            def render_partial(partial_result: CompanyAssistantResult) -> None:
                try:
                    slack.render_result(
                        partial_result,
                        reply=reply,
                        actor_id=user_id,
                        client=client,
                        logger=logger,
                    )
                except Exception as exc:
                    logger.warning(
                        "Remote operation progress delivery failed "
                        "request_id=%s error_type=%s",
                        request.request_id,
                        type(exc).__name__,
                    )

            result = turns.operation(
                request,
                expected_route=operation_route,
                on_partial_result=render_partial if operation_route in PROGRESS_OPERATION_ROUTES else None,
            )
            _set_request_log_status(payload, result.outcome)
            deliver_operation(request, result)

        def handle_diagnostic_probe() -> bool:
            if not question or stored_conversation_question:
                return False
            digest = hashlib.sha256(
                operation_probe_request.request_id.encode("utf-8")
            ).hexdigest()[:32]
            request = replace(
                build_company_assistant_request(
                    payload,
                    context_entries=get_context_entries(),
                    metadata={
                        "audit_context": get_operation_audit_context(),
                        "operation_action": {
                            "name": (
                                DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION
                            )
                        },
                    },
                ),
                request_id=f"diag-probe:{digest}",
            )
            _set_request_log_skip_persist(payload, True)
            result = turns.operation(request, expected_route="device_diagnostic_followup")
            if (
                result.route == "device_diagnostic_followup"
                and result.outcome == "no_evidence"
                and result.fallback_reason
                == "diagnostic_snapshot_missing"
            ):
                request_log = payload.get("request_log")
                if isinstance(request_log, dict):
                    request_log.pop("skip_persist", None)
                return False
            log_api_route(result.route)
            deliver_operation(request, result)
            return True

        if dedicated:
            # 명시적 명령을 다시 문서 검색이나 일반 조회로 분류하지 않는다.
            # 장비 상세도 전용 권한과 결과 계약으로 한 번만 실행한다.
            if operation_route is not None:
                handle_operation(operation_route)
            elif not handle_read_stage(operation_probe_request, "device_detail"):
                reply("조회할 장비 한 대 또는 병원과 병실을 명확히 알려줘.")
            return

        # 기존 방식의 봇과 에이전트 비활성 환경에서만 단계별 우선순위를 적용한다.
        operation_stage = routing.operation_stage(operation_probe_request) if operation_route else None
        if operation_route and operation_stage == "pre_notion":
            return handle_operation(operation_route)

        request = build_company_assistant_request(payload, context_entries=get_context_entries())
        if handle_read_stage(request, "notion"):
            return
        if operation_route and operation_stage == "device":
            return handle_operation(operation_route)
        for stage in ("device", "failure", "log", "structured"):
            if handle_read_stage(request, stage):
                return
        if operation_route and operation_stage == "barcode":
            return handle_operation(operation_route)
        if handle_read_stage(request, "barcode"):
            return
        if handle_diagnostic_probe():
            return
        if operation_route and operation_stage == "knowledge" and operation_route != "device_diagnostic_followup":
            return handle_operation(operation_route)
        if handle_read_stage(request, "knowledge"):
            return

        reply(
            "지원 기능이 궁금하면 `사용법`이라고 보내줘",
            mention_user=False,
        )

    return _handle_company_mention
