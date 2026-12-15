"""회사 슬랙 런타임의 설정, 원격 서비스, 이벤트 처리기와 리포터를 조립한다."""

from __future__ import annotations

import logging
import os
from typing import Any

from slack_bolt import App

from boxer_adapter_slack.events.handlers import create_slack_app
from boxer_adapter_slack.events.request_log import (
    _load_slack_permalink,
    _load_slack_user_name,
)
from boxer_adapter_slack.events.threads import load_slack_thread_context_entries
from boxer_company.assistant.routing.operations import (
    company_operation_legacy_stage,
    match_company_operation_route,
)
from boxer_company.assistant.transport_contracts import (
    _is_device_scanner_abi_patch_intent,
    company_operation_route_names,
    needs_device_file_operation_context,
)
from boxer_company.config import settings as cs
from boxer_company_adapter_slack.api.client import (
    CompanyApiContractError,
    CompanyAssistantApiClient,
    load_company_api_client_settings,
)
from boxer_company_adapter_slack.api.routes import (
    CompanyNaturalLanguageReadApiRolloutService,
    wrap_company_barcode_freeform_service,
    wrap_company_barcode_log_service,
    wrap_company_barcode_residual_service,
    wrap_company_barcode_service,
    wrap_company_barcode_timeline_service,
    wrap_company_device_db_detail_service,
    wrap_company_device_filter_service,
    wrap_company_device_service,
    wrap_company_freeform_service,
    wrap_company_notion_service,
    wrap_company_operations_service,
    wrap_company_playbook_service,
    wrap_company_recording_failure_service,
    wrap_company_structured_service,
    wrap_company_usage_help_service,
    wrap_company_weekly_summary_service,
)
from boxer_company_adapter_slack.automation.api_client import CompanyAutomationApiClient
from boxer_company_adapter_slack.automation.delivery import (
    validate_automation_delivery_journal_preflight,
)
from boxer_company_adapter_slack.automation.device_health import (
    attach_device_health_monitor_reporter,
)
from boxer_company_adapter_slack.automation.device_notifications import (
    attach_device_notification_alert_reporter,
)
from boxer_company_adapter_slack.automation.device_round import (
    attach_daily_device_round_reporter,
)
from boxer_company_adapter_slack.automation.weekly_recordings import (
    attach_weekly_recordings_reporter,
)
from boxer_company_adapter_slack.devices.alert_api import DeviceHealthAlertApiBridge
from boxer_company_adapter_slack.dispatch.access import build_slack_base_access_runtime
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    render_company_assistant_result,
    render_device_file_download_delivery,
)
from boxer_company_adapter_slack.dispatch.mentions import (
    MentionRouting,
    MentionSlackIO,
    build_mention_handler,
)
from boxer_company_adapter_slack.dispatch.messages import build_message_handler
from boxer_company_adapter_slack.dispatch.security_review import (
    _handle_security_review_request,
)
from boxer_company_adapter_slack.dispatch.team_chat import handle_fun_message
from boxer_company_adapter_slack.hpa.api_client import (
    HpaChangeApiClient,
    build_hpa_change_remote_routes_config,
)
from boxer_company_adapter_slack.hpa.reporter import attach_hpa_change_remote_reporter
from boxer_company_adapter_slack.hpa.routes import (
    HpaChangeRoutesContext,
    HpaChangeRoutesDeps,
    _handle_hpa_change_request,
)
from boxer_company_adapter_slack.memory.api_client import CompanyMemoryApiClient
from boxer_company_adapter_slack.memory.conversation import (
    build_slack_conversation_memory,
)
from boxer_company_adapter_slack.runtime.startup_guard import (
    _validate_ec2_runtime_aws_env,
)


def _require_transport_only_remote_settings() -> None:
    """API scheduler가 domain cycle을 소유하지 않으면 기동을 거부한다."""

    # API와 Slack이 같은 process import cache가 아니라 각 host env를 직접
    # 읽어 scheduler 소유권을 확인한다.
    if os.getenv(
        "BOXER_COMPANY_API_AUTOMATION_SCHEDULER_ENABLED",
        "false",
    ).strip().lower() in {"1", "true", "yes", "on"}:
        return
    raise CompanyApiContractError(
        "company_api_transport_only_remote_required"
    )


def _build_remote_read_service(
    api_client: CompanyAssistantApiClient,
    logger: logging.Logger,
    *,
    natural_language_read_enabled: bool = False,
) -> dict[str, Any]:
    """기존 operation/read 우선순위를 보존하는 remote stage들을 만든다."""

    # stage를 한 체인으로 합치면 final freeform이 뒤의 operation을 먼저
    # 소비한다. 기존 stage 사이 operation gate를 유지하도록 분리한다.
    structured = wrap_company_structured_service(
        None,
        api_client,
        logger,
    )
    structured = wrap_company_device_filter_service(
        structured,
        api_client,
        logger,
    )
    structured = wrap_company_device_db_detail_service(
        structured,
        api_client,
        logger,
    )
    structured = wrap_company_weekly_summary_service(
        structured,
        api_client,
        logger,
    )

    barcode = wrap_company_barcode_service(None, api_client, logger)
    barcode = wrap_company_barcode_residual_service(
        barcode,
        api_client,
        logger,
    )
    barcode = wrap_company_barcode_timeline_service(
        barcode,
        api_client,
        logger,
    )

    # 에이전트를 켜면 자연어 읽기를 일반 조회보다 먼저 한 번만 실행한다.
    # 미매칭이 기존 knowledge 체인으로 내려가도 같은 API를 다시 호출하지 않는다.
    natural_language_read = (
        CompanyNaturalLanguageReadApiRolloutService(
            api_client=api_client, logger=logger,
        )
        if natural_language_read_enabled
        else None
    )
    knowledge = wrap_company_playbook_service(
        None if cs.AGENT_ENABLED else natural_language_read, api_client, logger,
    )
    knowledge = wrap_company_barcode_freeform_service(
        knowledge,
        api_client,
        logger,
    )
    knowledge = wrap_company_usage_help_service(
        knowledge,
        api_client,
        logger,
    )
    knowledge = wrap_company_freeform_service(
        knowledge,
        api_client,
        logger,
    )

    return {
        **(
            {"agent": natural_language_read}
            if cs.AGENT_ENABLED and natural_language_read is not None
            else {}
        ),
        "notion": wrap_company_notion_service(None, api_client, logger),
        "device": wrap_company_device_service(None, api_client, logger),
        "failure": wrap_company_recording_failure_service(
            None,
            api_client,
            logger,
        ),
        "log": wrap_company_barcode_log_service(None, api_client, logger),
        "structured": structured,
        "barcode": barcode,
        "knowledge": knowledge,
    }


def create_app() -> App:
    from boxer_company.config.deployment import validate_deployment_settings

    # 미국 Slack도 국가/feature 설정을 먼저 검증하고 외부 연결을 시작한다.
    validate_deployment_settings(role="slack")
    _validate_ec2_runtime_aws_env()
    app_logger = logging.getLogger(__name__)
    company_api_settings = load_company_api_client_settings()
    _require_transport_only_remote_settings()
    from boxer_company_adapter_slack.api.client import validate_company_api_deployment

    # 미국은 옛 한국 API와 token이 함께 복사된 경우에도 첫 mutation 전에 닫힌다.
    validate_company_api_deployment(company_api_settings)
    # 구 no-batch receipt는 poll loop가 시작되기 전에 읽기 전용으로 차단한다.
    validate_automation_delivery_journal_preflight(
        state_path=cs.AUTOMATION_DELIVERY_STATE_PATH,
    )

    base_access_runtime = build_slack_base_access_runtime(
        logger=app_logger
    )
    company_api_client = CompanyAssistantApiClient(
        company_api_settings
    )
    # 기본 off이며 일반 기억 DTO는 명시 멘션, 승인된 원문 범위는 native event로 전송한다.
    conversation_memory = build_slack_conversation_memory(
        CompanyMemoryApiClient(company_api_settings),
        is_allowed=base_access_runtime.is_allowed,
        logger=app_logger,
    )
    if conversation_memory is not None:
        company_api_client.memory_request_preparer = conversation_memory.prepare
    automation_api_client = CompanyAutomationApiClient(
        company_api_settings,
        logger=app_logger,
    )
    natural_language_read_enabled = os.getenv(
        "BOXER_COMPANY_NATURAL_LANGUAGE_READ_ENABLED", "false"
    ).strip().lower() in {"1", "true", "yes", "on"}
    remote_read_services = _build_remote_read_service(
        company_api_client,
        app_logger,
        natural_language_read_enabled=natural_language_read_enabled,
    )
    remote_operation_service = wrap_company_operations_service(
        None,
        company_api_client,
        app_logger,
        match_company_operation_route,
        company_operation_route_names(),
    )
    device_health_alert_api_bridge = DeviceHealthAlertApiBridge(
        company_api_client
    )

    hpa_change_routes_config = build_hpa_change_remote_routes_config()
    hpa_change_api_client = (
        HpaChangeApiClient(
            company_api_settings,
            workspace_id=company_api_settings.automation_tenant_id,
            logger=app_logger,
        )
        if hpa_change_routes_config.enabled
        else None
    )

    def _submit_hpa_change_request(request: Any) -> Any:
        if hpa_change_api_client is None:
            raise CompanyApiContractError(
                "company_api_hpa_transport_disabled"
            )
        return hpa_change_api_client.submit_request(request)

    def _lookup_hpa_change_thread(*args: Any, **kwargs: Any) -> Any:
        if hpa_change_api_client is None:
            raise CompanyApiContractError(
                "company_api_hpa_transport_disabled"
            )
        return hpa_change_api_client.lookup_thread_job(*args, **kwargs)

    # 조립된 조회와 발송 함수만 전달해 이벤트별 권한 검사와 실행 순서를 한 곳에서 관리한다.
    def handle_hpa(context: HpaChangeRoutesContext) -> bool:
        return _handle_hpa_change_request(
            context,
            hpa_change_routes_config,
            HpaChangeRoutesDeps(
                submit_request=_submit_hpa_change_request,
                lookup_thread_job=_lookup_hpa_change_thread,
            ),
        )

    handle_mention = build_mention_handler(
        base_access_runtime=base_access_runtime,
        company_api_client=company_api_client,
        conversation_memory=conversation_memory,
        natural_language_read_enabled=natural_language_read_enabled,
        remote_read_services=remote_read_services,
        remote_operation_service=remote_operation_service,
        routing=MentionRouting(
            handle_hpa=handle_hpa,
            handle_security_review=_handle_security_review_request,
            is_scanner_patch=_is_device_scanner_abi_patch_intent,
            needs_file_context=needs_device_file_operation_context,
            match_operation=match_company_operation_route,
            operation_stage=company_operation_legacy_stage,
        ),
        slack=MentionSlackIO(
            load_context=load_slack_thread_context_entries,
            load_user_name=_load_slack_user_name,
            load_permalink=_load_slack_permalink,
            render_result=render_company_assistant_result,
            render_download=render_device_file_download_delivery,
        ),
    )
    handle_message = build_message_handler(
        company_api_client=company_api_client,
        base_access_runtime=base_access_runtime,
        handle_mention=handle_mention,
        handle_fun_message=handle_fun_message,
    )

    app = create_slack_app(
        handle_mention,
        handle_message,
        **({"message_change_handler": conversation_memory.source_event,
            "message_observer": conversation_memory.observe_message} if conversation_memory is not None else {}),
    )
    if conversation_memory is not None:
        conversation_memory.start(app.client, company_api_settings.automation_tenant_id)
    if hpa_change_api_client is not None:
        attach_hpa_change_remote_reporter(
            app,
            hpa_change_api_client,
            poll_interval_sec=cs.HPA_CHANGE_POLL_INTERVAL_SEC,
            logger=app_logger,
        )
    attach_weekly_recordings_reporter(
        app,
        logger=app_logger,
        automation_client=automation_api_client,
    )
    attach_device_health_monitor_reporter(
        app,
        logger=app_logger,
        base_access_checker=base_access_runtime.is_allowed,
        action_api_bridge=device_health_alert_api_bridge,
        automation_client=automation_api_client,
        notification_automation_client=automation_api_client,
    )
    attach_device_notification_alert_reporter(
        app,
        logger=app_logger,
        automation_client=automation_api_client,
    )
    attach_daily_device_round_reporter(
        app,
        logger=app_logger,
        automation_client=automation_api_client,
    )
    return app


# 팩토리 참조를 저장한 호출자는 물리 폴더를 옮겨도 같은 공개 이름으로 복원한다.
create_app.__module__ = "boxer_company_adapter_slack.company"
