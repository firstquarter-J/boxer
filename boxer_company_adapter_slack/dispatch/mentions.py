"""회사 슬랙 멘션의 권한 검사와 라우트 실행 순서를 담당한다."""

from __future__ import annotations

import hashlib
import logging
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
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
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.routing.read import (
    is_usage_help_question,
    match_device_detail_route,
    match_weekly_recordings_summary_route,
    needs_scoped_recording_analysis,
)
from boxer_company.assistant.routing.request_failure import (
    REQUEST_FAILURE_DIAGNOSIS_ROUTE,
)
from boxer_company.assistant.transport_contracts import (
    AGENT_READ_ROUTE,
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
    DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION,
    DEVICE_FILE_DOWNLOAD_ROUTE,
    DEVICE_FILE_LOOKUP_ROUTE,
    DEVICE_FILE_RECOVERY_ROUTE,
    _looks_like_company_notion_search,
    build_trusted_mda_recovery_scope_metadata,
    resolve_device_file_operation_scope,
)
from boxer_company.recordings.media.scope import needs_recording_media_diagnosis_context
from boxer_company_adapter_slack.api.client import (
    CompanyApiContractError,
    CompanyAssistantApiClient,
)
from boxer_company_adapter_slack.api.routes import CompanyOperationsApiRolloutService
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
from boxer_company_adapter_slack.memory.questions import is_stored_conversation_question

_ALERT_DOWNLOAD_REQUEST = re.compile(
    r"(?:(?:이\s*)?(?:영상|동영상|파일)\s*)?다운로드"
    r"(?:\s*(?:해\s*줘|해\s*주세요|부탁(?:해(?:요)?)?))?[.!?。！？]*"
)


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
    remote_read_services: dict[str, Any],
    remote_operation_service: CompanyOperationsApiRolloutService,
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
        text = str(payload.get("text") or "")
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

        if not scanner_abi_patch_intent and "ping" in text:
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
            if not payload.get("is_bot") and _ALERT_DOWNLOAD_REQUEST.fullmatch(question)
            else None
        )
        context_entries: tuple[ContextEntry, ...] | None = None
        stored_conversation_question = False

        def get_context_entries() -> tuple[ContextEntry, ...]:
            nonlocal context_entries
            # 다운로드 대상이 확정되면 별도 댓글 조회 없이 원문 식별값을 쓴다.
            if stored_conversation_question or alert_download_scope is not None:
                return ()
            if context_entries is None:
                if needs_recording_media_diagnosis_context(question):
                    # 영상 알림의 식별 root만 별도로 보존해 짧은 fallback과 댓글 window에 의한 유실을 막는다.
                    entries = load_recording_media_thread_context_entries(
                        client,
                        logger,
                        channel_id,
                        thread_ts,
                        current_ts,
                        fallback_loader=slack.load_context,
                    )
                else:
                    entries = slack.load_context(client, logger, channel_id, thread_ts, current_ts)
                context_entries = tuple(entries)
            return context_entries

        operation_probe_request = build_company_assistant_request(
            payload,
            context_entries=(
                get_context_entries()
                # 영상 알림의 후속 질문은 본문에 대상이 없어도 스레드의
                # 장비, 바코드와 세션 시각을 API의 DB 대조용 문맥으로 보낸다.
                if (
                    routing.needs_file_context(question)
                    or needs_recording_media_diagnosis_context(question)
                )
                else ()
            ),
        )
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
        # 명시 operation의 필요한 스레드 문맥은 유지하고 일반 대화 기록 조회만 분리한다.
        stored_conversation_question = operation_route is None and is_stored_conversation_question(question, current_ts)
        human_read = (
            natural_language_read_enabled
            and bool(question and user_id)
            and not payload.get("is_bot")
            and not stored_conversation_question
        )
        agent_first = human_read and "agent" in remote_read_services
        # 스레드 후속 질문은 API가 실제로 받는 문맥으로 다시 분류한다.
        # 문맥만 보고 명령을 실행하지 않고 읽기 전용 조사에만 진입한다.
        if (
            agent_first
            and operation_route in {None, "device_diagnostic_analysis"}
            and not operation_probe_request.context_entries
            and (thread_entries := get_context_entries())
        ):
            scoped_request = replace(operation_probe_request, context_entries=thread_entries)
            scoped_route = routing.match_operation(scoped_request)
            if scoped_route == BARCODE_RECORDING_INVESTIGATION_ROUTE:
                operation_probe_request = scoped_request
                operation_route = scoped_route
            elif scoped_route is not None and operation_route is None:
                agent_first = False
        if (
            agent_first
            and operation_route == "device_diagnostic_analysis"
            and match_device_detail_route(operation_probe_request) is not None
        ):
            # 상세와 진단은 서로 다른 실시간 권한을 쓴다. 둘 다 일치하면
            # 아직 요청을 실행하지 않고 명시적인 선택을 받는다.
            _set_request_log_skip_persist(payload, True)
            _set_request_log_status(payload, "needs_input")
            reply("장비 정보 조회와 실시간 원인 진단 중 어느 쪽이 필요해? 장비명과 함께 `장비 정보` 또는 `진단 시작`을 입력해줘.")
            return
        operation_stage = (
            routing.operation_stage(operation_probe_request)
            if operation_route is not None
            else None
        )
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

        def safe_permalink(value: str | None) -> str | None:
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
            permalink = safe_permalink(
                str(log_context.get("permalink") or "").strip()
                or slack.load_permalink(
                    client,
                    channel_id,
                    current_ts,
                    logger,
                )
            )
            thread_permalink = (
                safe_permalink(
                    str(
                        log_context.get("thread_permalink") or ""
                    ).strip()
                    or slack.load_permalink(
                        client,
                        channel_id,
                        thread_ts,
                        logger,
                    )
                )
                if thread_ts != current_ts
                else None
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

        def handle_operation(expected_stage: str) -> bool:
            if (
                operation_route is None
                or operation_stage != expected_stage
                or (
                    expected_stage == "knowledge"
                    and operation_route == "device_diagnostic_followup"
                )
            ):
                return False
            _set_request_log_skip_persist(payload, True)
            metadata: dict[str, Any] = {
                "audit_context": get_operation_audit_context()
            }
            if operation_route == BARCODE_RECORDING_INVESTIGATION_ROUTE:
                metadata["agent_route"] = operation_route
            # 실패 설명은 현재 스레드의 중앙 감사 기록만 조회한다.
            execution_context = (
                () if operation_route == REQUEST_FAILURE_DIAGNOSIS_ROUTE
                else get_context_entries()
            )
            if operation_route == "thread_playbook_learning":
                execution_context = tuple(
                    _load_thread_context_entries_for_learning(
                        client,
                        logger,
                        channel_id=channel_id,
                        thread_ts=thread_ts,
                        current_ts=current_ts,
                    )
                )
                metadata["thread_permalink"] = (
                    slack.load_permalink(
                        client,
                        channel_id,
                        thread_ts,
                        logger,
                    )
                )
            if operation_route in {
                "recording_streaming_restore",
                "device_box_update",
                "device_agent_update",
                "device_power_off",
                DEVICE_FILE_DOWNLOAD_ROUTE,
            }:
                metadata["actor_name"] = slack.load_user_name(
                    client,
                    workspace_id,
                    user_id or "",
                    logger,
                )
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
            _set_request_log_route(
                payload,
                assistant_slack_route_name(operation_route),
                handler_type="company_api",
                route_mode="remote",
            )

            def render_partial(partial_result: Any) -> None:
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

            result = (
                remote_operation_service.answer_with_progress(
                    request,
                    render_partial,
                )
                if operation_route in PROGRESS_OPERATION_ROUTES
                else remote_operation_service.answer(request)
            )
            if result is None:
                return False
            _set_request_log_status(payload, result.outcome)
            try:
                delivery.render(request, result)
            except Exception as exc:
                delivery.acknowledge_request_log(
                    request,
                    delivered=False,
                    error_type=type(exc).__name__,
                )
                raise
            delivery.acknowledge_request_log(
                request,
                delivered=True,
            )
            return True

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
            result = remote_operation_service.answer(request)
            if (
                result is not None
                and result.route == "device_diagnostic_followup"
                and result.outcome == "no_evidence"
                and result.fallback_reason
                == "diagnostic_snapshot_missing"
            ):
                request_log = payload.get("request_log")
                if isinstance(request_log, dict):
                    request_log.pop("skip_persist", None)
                return False
            if result is None:
                raise CompanyApiContractError(
                    "company_api_diagnostic_probe_result_invalid",
                    request_id=request.request_id,
                )
            _set_request_log_route(
                payload,
                assistant_slack_route_name(result.route),
                handler_type="company_api",
                route_mode="remote",
            )
            try:
                slack.render_result(
                    result,
                    reply=reply,
                    actor_id=user_id,
                    client=client,
                    logger=logger,
                )
            except Exception as exc:
                delivery.acknowledge_request_log(
                    request,
                    delivered=False,
                    error_type=type(exc).__name__,
                )
                raise
            delivery.acknowledge_request_log(
                request,
                delivered=True,
            )
            return True

        if handle_operation("pre_notion"):
            return

        # read wrapper는 matcher만 Slack에서 판정하고 근거 조회는 API에
        # 맡긴다. operation gate를 stage 사이에 그대로 둔다.
        # 기존 대화 조회와 작업 명령은 자연어 읽기 단계에 전달하지 않는다.
        natural_language_read_eligible = human_read and operation_route is None
        request = build_company_assistant_request(
            payload,
            context_entries=get_context_entries(),
            metadata=(
                {"natural_language_read_eligible": True}
                if natural_language_read_eligible
                else None
            ),
        )
        if conversation_memory is not None:
            request = replace(request, memory_context=conversation_memory.context_for(payload))

        def handle_read_stage(stage: str) -> bool:
            # 미일치로 기존 단계를 계속하더라도 새 표식은 agent 요청에만 보낸다.
            stage_request = (
                replace(request, metadata={**request.metadata, "agent_route": AGENT_READ_ROUTE})
                if stage == "agent" else request
            )
            result = remote_read_services[stage].answer(stage_request)
            if result is None:
                return False
            _set_request_log_route(
                payload,
                assistant_slack_route_name(result.route),
                handler_type="company_api",
                route_mode="remote",
            )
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

        # 장비 상세는 SSH 권한이 별도로 필요하다. 명시적 문서 검색, 도움말과
        # 보고서 요청도 원래 계약으로 보내고 일반 질문만 도구 선택에 맡긴다.
        if (
            agent_first
            and natural_language_read_eligible
            and not is_usage_help_question(question)
            and not _looks_like_company_notion_search(question)
            and match_weekly_recordings_summary_route(request) is None
            and match_device_detail_route(request) is None
            and not needs_scoped_recording_analysis(request)
            and handle_read_stage("agent")
        ):
            return
        if handle_read_stage("notion"):
            return
        if handle_operation("device"):
            return
        for stage in ("device", "failure", "log", "structured"):
            if handle_read_stage(stage):
                return
        if handle_operation("barcode"):
            return
        if handle_read_stage("barcode"):
            return
        if handle_diagnostic_probe():
            return
        if handle_operation("knowledge"):
            return
        if handle_read_stage("knowledge"):
            return

        reply(
            "지원 기능이 궁금하면 `사용법`이라고 보내줘",
            mention_user=False,
        )

    return _handle_company_mention
