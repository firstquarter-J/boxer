from __future__ import annotations

import logging
from typing import Any

from boxer_company.admin.bot_review import (
    SECURITY_REVIEW_ROUTE,
    SecurityReviewAssistantRoute,
)
from boxer_company.admin.routes import (
    build_private_operations_routes,
)
from boxer_company.assistant.agent.investigation import BarcodeInvestigationRoute
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
)
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.routing.automation import DAILY_AUTO_UPDATE_ROUTE
from boxer_company.assistant.routing.devices import DEVICE_COMMANDS
from boxer_company.assistant.routing.files import parse_file_command
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.assistant.service import (
    CompanyAssistantRoute,
    answer_routes,
    index_routes,
)
from boxer_company.assistant.transport_contracts import company_operation_route_names
from boxer_company.automation.update_route import (
    DailyAutoUpdateAssistantRoute,
    DailyAutoUpdateControl,
)
from boxer_company.devices.routes.alert_action import (
    DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
    DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE,
    DEVICE_HEALTH_ALERT_SMS_ROUTE,
    DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE,
    DEVICE_HEALTH_ALERT_VOICE_ROUTE,
    DeviceHealthAlertActionAssistantRoute,
    DeviceHealthAlertActionRouteDeps,
)
from boxer_company.devices.routes.files import (
    DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE,
    DEVICE_FILE_DOWNLOAD_ROUTE,
    DEVICE_FILE_LOOKUP_ROUTE,
    DEVICE_FILE_RECOVERY_ROUTE,
    DEVICE_LOG_UPLOAD_ROUTE,
    DeviceFileOperationsAssistantRoute,
)
from boxer_company.devices.routes.operations import (
    DEVICE_OPERATION_DELIVERY_ACTION,
    DeviceOperationsAssistantRoute,
)
from boxer_company.knowledge.write_route import (
    ThreadPlaybookLearningAssistantRoute,
)
from boxer_company.recordings.media.diagnosis_route import (
    RecordingMediaDiagnosisAssistantRoute,
)

_DEVICE_FILE_OPERATION_ROUTES = frozenset(
    {
        DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE,
        DEVICE_LOG_UPLOAD_ROUTE,
        DEVICE_FILE_LOOKUP_ROUTE,
        DEVICE_FILE_DOWNLOAD_ROUTE,
        DEVICE_FILE_RECOVERY_ROUTE,
    }
)
# 장비 조회도 SSH 터널을 열 수 있다. 음성 목록만 장비에 접속하지 않는다.
_LIVE_DEVICE_ACTIONS = DEVICE_COMMANDS | {
    "device_diagnostic_followup",
    DEVICE_OPERATION_DELIVERY_ACTION,
}
_DEVICE_OPERATION_ROUTES = _LIVE_DEVICE_ACTIONS | {"device_voice_catalog"}
_LIVE_DEVICE_OPERATION_ROUTES = _LIVE_DEVICE_ACTIONS | {
    "recording_streaming_restore",
    DEVICE_LOG_UPLOAD_ROUTE,
    DEVICE_FILE_DOWNLOAD_ROUTE,
    DEVICE_FILE_RECOVERY_ROUTE,
    DEVICE_HEALTH_ALERT_VOICE_ROUTE,
}
# 장비 접속 외에도 파일 조회, 설정 변경, 전송과 전달 확인은 같은 요청 ID로
# 중복 실행하지 않는다. 파일 조회의 실제 접속 여부는 아래에서 인자로 구분한다.
_MUTATION_CAPABLE_OPERATION_ROUTES = _LIVE_DEVICE_OPERATION_ROUTES | {
    DEVICE_FILE_LOOKUP_ROUTE,
    DAILY_AUTO_UPDATE_ROUTE,
    "thread_playbook_learning",
    SECURITY_REVIEW_ROUTE,
    DEVICE_HEALTH_ALERT_SMS_ROUTE,
    DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
    DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE,
}
_UNCERTAIN_MUTATION_FALLBACK_REASONS = frozenset(
    {
        # 원자 교체 이후 fsync 실패일 수도 있어 같은 요청을 자동 재실행하지 않는다.
        "daily_auto_update_save_failed",
        "sms_delivery_receipt_persist_failed",
        "sms_delivery_confirmation_required",
        "voice_guide_dispatch_uncertain",
        "device_operation_delivery_receipt_in_progress",
    }
)
_ATTEMPT_REQUIRED_UNCERTAIN_FALLBACK_REASONS = frozenset(
    {"operation_error", "knowledge_write_failed"}
)
_UNCERTAIN_MUTATION_FALLBACK_REASONS_BY_ROUTE = {
    # 이 route는 공용 fallback 이름을 쓰지만, guard admission 뒤의
    # dependency 실패는 mutation 전후를 구분할 수 없어 재실행하면 안 된다.
    "recording_streaming_restore": frozenset(
        {"dependency_error", "empty_result"}
    ),
}


class _CompanyOperationDispatcher:
    """명시적 작업 단계에서만 공통 우선순위를 한 번 평가하고 실행기 하나를 호출한다."""

    name = "operations"

    def __init__(self, handlers: dict[str, CompanyAssistantRoute]) -> None:
        self._handlers = handlers

    def handle(self, request: CompanyAssistantRequest) -> CompanyAssistantResult | None:
        return self.handle_with_progress(request, None)

    def handle_with_progress(
        self,
        request: CompanyAssistantRequest,
        on_partial_result: Any,
    ) -> CompanyAssistantResult | None:
        matched = match_company_operation_route(request)
        if matched is None or matched not in self._handlers:
            return None
        result = answer_routes((self._handlers[matched],), request, on_partial_result)
        return self._validate_result(matched, result)

    @staticmethod
    def _validate_result(
        matched: str,
        result: CompanyAssistantResult | None,
    ) -> CompanyAssistantResult:
        if result is not None and result.route == matched:
            return result
        # matcher와 executor가 다시 어긋나도 뒤 route나 mutation으로 계속
        # 내려가지 않고, 확정 route 이름만 담은 안전한 실패로 끝낸다.
        return build_message_result(
            route=matched,
            outcome="failed",
            body="요청 경로를 실행할 수 없어. 잠시 후 다시 시도해줘",
            fallback_reason="operation_dispatch_mismatch",
        )


def match_mutation_capable_company_operation_route(
    request: CompanyAssistantRequest,
    *,
    resolved_route: str | None = None,
) -> str | None:
    """서버가 판정한 작업에서 중복 실행 방지 대상을 고른다. 단독 호출은 직접 판정한다."""

    matched = resolved_route or match_company_operation_route(request)
    return matched if matched in _MUTATION_CAPABLE_OPERATION_ROUTES else None


def match_live_device_company_operation_route(
    request: CompanyAssistantRequest,
    *,
    resolved_route: str | None = None,
) -> str | None:
    """서버가 판정한 작업에서 MDA, SSH, 장비 파일 설정이 필요한 경우만 고른다."""

    matched = resolved_route or match_company_operation_route(request)
    if matched == DEVICE_FILE_LOOKUP_ROUTE:
        # fileId 기반 DB/S3 확인은 live 장비 접속이 없고, 실제 장비 파일을
        # 보겠다는 질문만 MDA/SSH preflight를 수행한다.
        command = parse_file_command(request.question)
        return matched if command and command.probe_remote else None
    return matched if matched in _LIVE_DEVICE_OPERATION_ROUTES else None


def is_uncertain_company_mutation_result(
    *,
    mutation_route: str,
    result: CompanyAssistantResult,
    side_effect_attempted: bool = False,
) -> bool:
    """정상 반환됐지만 side effect 완료 여부가 불명인 결과만 식별한다."""

    if result.outcome != "failed":
        return False
    fallback_reason = str(result.fallback_reason or "").strip()
    if fallback_reason in _UNCERTAIN_MUTATION_FALLBACK_REASONS:
        return True
    if fallback_reason in _ATTEMPT_REQUIRED_UNCERTAIN_FALLBACK_REASONS:
        return side_effect_attempted
    if mutation_route == "device_detail":
        # device_detail은 DB/MDA precheck와 sshOrder 이후 오류가 같은 fallback을
        # 공유하므로, request-scoped open 시도가 관찰된 경우에만 sticky다.
        return side_effect_attempted and fallback_reason in {
            "dependency_error",
            "query_error",
        }
    return side_effect_attempted and fallback_reason in (
        _UNCERTAIN_MUTATION_FALLBACK_REASONS_BY_ROUTE.get(
            mutation_route,
            frozenset(),
        )
    )


def is_retryable_company_mutation_result(
    *,
    mutation_route: str,
    result: CompanyAssistantResult,
) -> bool:
    """영속 unique claim을 다시 읽어도 안전한 저장소 실패만 해제한다."""

    return bool(
        mutation_route == DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE
        and result.outcome == "failed"
        and str(result.fallback_reason or "").strip()
        == "device_health_alert_ack_store_failed"
    )


def build_company_operation_routes(
    *,
    context_max_chars: int,
    claude_client: Any = None,
    answer_composer: CompanyEvidenceAnswerComposer | None = None,
    timeout_message: str | None = None,
    logger: logging.Logger | None = None,
    device_health_alert_action_deps: (
        DeviceHealthAlertActionRouteDeps | None
    ) = None,
    daily_auto_update_control: DailyAutoUpdateControl | None = None,
    investigation: BarcodeInvestigationRoute | None = None,
) -> tuple[CompanyAssistantRoute, ...]:
    """API 시작 시 실행기를 이름으로 등록한다. 작업 간 우선순위는 공통 판정기가 소유한다."""

    private_routes = build_private_operations_routes(
        answer_composer=answer_composer,
        timeout_message=timeout_message,
        logger=logger,
    )
    security_route = SecurityReviewAssistantRoute()
    alert_route = DeviceHealthAlertActionAssistantRoute(
        deps=device_health_alert_action_deps,
        logger=logger,
    )
    learning_route = ThreadPlaybookLearningAssistantRoute(
        context_max_chars=context_max_chars,
        claude_client=claude_client,
        logger=logger,
    )
    file_route = DeviceFileOperationsAssistantRoute(logger=logger)
    device_route = DeviceOperationsAssistantRoute(
        answer_composer=answer_composer,
        timeout_message=(
            timeout_message
            or "AI 답변 생성 시간이 초과됐어. 잠시 후 다시 시도해줘"
        ),
        logger=logger,
    )

    handlers = index_routes(
        (
            security_route,
            DailyAutoUpdateAssistantRoute(daily_auto_update_control, logger=logger),
            learning_route,
            RecordingMediaDiagnosisAssistantRoute(logger=logger),
            *private_routes,
            *((investigation,) if investigation else ()),
        )
    )
    # 여러 명령을 처리하는 실행기에도 단일 실행기와 같은 중복 등록 검사를 적용한다.
    alert_actions = {
        DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE,
        DEVICE_HEALTH_ALERT_SMS_ROUTE,
        DEVICE_HEALTH_ALERT_VOICE_ROUTE,
        DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
        DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE,
    }
    for names, handler in (
        (alert_actions, alert_route),
        (_DEVICE_FILE_OPERATION_ROUTES, file_route),
        (_DEVICE_OPERATION_ROUTES, device_route),
    ):
        if handlers.keys() & names:
            raise ValueError("Company assistant route names must be unique")
        handlers.update(dict.fromkeys(names, handler))
    return (_CompanyOperationDispatcher(handlers),)


__all__ = [
    "build_company_operation_routes",
    "company_operation_route_names",
    "is_retryable_company_mutation_result",
    "is_uncertain_company_mutation_result",
    "match_live_device_company_operation_route",
    "match_mutation_capable_company_operation_route",
]
