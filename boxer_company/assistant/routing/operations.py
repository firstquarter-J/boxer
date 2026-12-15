"""회사 operation의 provider-free 전체 우선순위 정본이다."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import Any, Literal

from boxer_company.memory.commands import MEMORY_MANAGE_ROUTE, parse_memory_command
from boxer_company.recordings.media.scope import (
    RECORDING_MEDIA_DIAGNOSIS_ROUTE,
    match_recording_media_diagnosis_route,
)

from boxer_company.assistant.routing.automation import (
    DAILY_AUTO_UPDATE_ROUTE,
    parse_daily_auto_update_command,
)
from boxer_company.assistant.routing.common import (
    CompanyOperationRequestContract,
    _extract_barcode,
    _is_explicit_barcode_log_analysis_request,
    _is_recording_failure_analysis_request,
)
from boxer_company.assistant.routing.devices import (
    DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION,
    DEVICE_OPERATION_DELIVERY_ACTION,
    _extract_device_name_for_audio_probe,
    _extract_device_name_for_diagnostic_freeform,
    _extract_device_name_for_diagnostic_start,
    _extract_device_name_for_remote_access_probe,
    _extract_device_name_for_status_probe,
    _extract_device_name_for_update,
    _has_device_diagnostic_start_hint,
    _is_device_agent_update_request,
    _is_device_audio_probe_request,
    _is_device_box_update_request,
    _is_device_captureboard_probe_request,
    _is_device_diagnostic_freeform_request,
    _is_device_diagnostic_start_request,
    _is_device_led_log_analysis_request,
    _is_device_led_pattern_help_request,
    _is_device_led_probe_request,
    _is_device_memory_patch_request,
    _is_device_pm2_probe_request,
    _is_device_power_off_request,
    _is_device_remote_access_probe_request,
    _is_device_status_probe_request,
    _is_device_update_status_request,
    _is_device_voice_catalog_request,
    _is_device_voice_change_request,
    _select_device_diagnostic_followup_command_keys,
    match_device_operation_route,
    match_device_read_route,
)
from boxer_company.assistant.routing.files import (
    DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE,
    _extract_hospital_room_scope_for_log_upload,
    _extract_recording_streaming_restore_month,
    _is_barcode_device_file_probe_request,
    _is_device_log_upload_check_request,
    _is_recording_streaming_restore_request,
    _should_download_device_files,
    _should_recover_device_files,
    match_device_file_operation_route,
)
from boxer_company.assistant.routing.knowledge import (
    _is_thread_playbook_learning_request,
    match_notion_playbook_route,
    match_thread_playbook_learning_route,
)
from boxer_company.assistant.routing.private import (
    ADMIN_READONLY_SQL_ROUTE,
    ADMIN_REQUEST_LOG_ROUTE,
    ADMIN_S3_DEVICE_LOG_ROUTE,
    ADMIN_S3_ULTRASOUND_ROUTE,
    APP_USER_BABY_ANALYSIS_ROUTE,
    APP_USER_PROFILE_ROUTE,
    BARCODE_PINK_CLASSIFICATION_ROUTE,
    BARCODE_VALIDATION_STATUS_ROUTE,
    RECORDING_STREAMING_RESTORE_ROUTE,
    RequestLogQuerySpec,
    _extract_db_query,
    _extract_request_log_query,
    _extract_s3_request,
    _is_barcode_pink_classification_reason_request,
    _is_barcode_validation_status_request,
    _should_analyze_app_user_baby_selection,
    _should_lookup_barcode,
    is_barcode_recording_investigation,
    match_private_operations_route,
)
from boxer_company.assistant.routing.request_failure import (
    REQUEST_FAILURE_DIAGNOSIS_ROUTE,
    match_request_failure_question,
)
from boxer_company.assistant.transport_contracts import (
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
    DEVICE_HEALTH_ALERT_MARK_DONE_ACTION,
    DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
    DEVICE_HEALTH_ALERT_SMS_ACTION,
    DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE,
    DEVICE_HEALTH_ALERT_SMS_ROUTE,
    DEVICE_HEALTH_ALERT_UI_RECEIPT_ACTION,
    DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE,
    DEVICE_HEALTH_ALERT_VOICE_ACTION,
    DEVICE_HEALTH_ALERT_VOICE_ROUTE,
    DEVICE_SCANNER_ABI_PATCH_ROUTE,
)


SECURITY_REVIEW_ACTION = "security_review"


SECURITY_REVIEW_ROUTE = "security_review"


def match_security_review_route(
    request: CompanyOperationRequestContract,
) -> str | None:
    if str(request.metadata.get("route_group") or "").strip() != "operations":
        return None
    action = request.metadata.get("operation_action")
    if not isinstance(action, Mapping):
        return None
    if str(action.get("name") or "").strip() != SECURITY_REVIEW_ACTION:
        return None
    return SECURITY_REVIEW_ROUTE


_DEVICE_HEALTH_ALERT_ACTION_ROUTES = {
    DEVICE_HEALTH_ALERT_VOICE_ACTION: DEVICE_HEALTH_ALERT_VOICE_ROUTE,
    DEVICE_HEALTH_ALERT_MARK_DONE_ACTION: DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
}


def match_device_health_alert_action_route(
    request: CompanyOperationRequestContract,
) -> str | None:
    """question 내용과 무관하게 검증된 typed metadata만 분류한다."""

    if str(request.metadata.get("route_group") or "").strip() != "operations":
        return None
    raw_action = request.metadata.get("operation_action")
    if not isinstance(raw_action, Mapping):
        return None
    action_name = str(raw_action.get("name") or "").strip()
    if action_name == DEVICE_HEALTH_ALERT_UI_RECEIPT_ACTION:
        return (
            DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE
            if str(raw_action.get("phase") or "").strip() == "receipt"
            else None
        )
    if action_name == DEVICE_HEALTH_ALERT_SMS_ACTION:
        phase = str(raw_action.get("phase") or "").strip()
        if phase == "prepare":
            return DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE
        if phase == "execute":
            return DEVICE_HEALTH_ALERT_SMS_ROUTE
        return None
    return _DEVICE_HEALTH_ALERT_ACTION_ROUTES.get(action_name)


_LEGACY_PRE_DEVICE_PRIVATE_ROUTES = frozenset(
    {
        ADMIN_S3_ULTRASOUND_ROUTE,
        ADMIN_S3_DEVICE_LOG_ROUTE,
        ADMIN_READONLY_SQL_ROUTE,
        ADMIN_REQUEST_LOG_ROUTE,
    }
)


_LEGACY_EARLY_DEVICE_OPERATION_ROUTES = frozenset(
    {
        "device_voice_catalog",
        "device_voice_change",
        "device_diagnostic_snapshot",
    }
)


def as_operations_request(
    request: CompanyOperationRequestContract,
) -> CompanyOperationRequestContract:
    """Slack의 원 요청을 실행 없이 operations 분류 문맥으로 좁힌다."""

    if str(request.metadata.get("route_group") or "").strip() == "operations":
        return request
    metadata: dict[str, Any] = dict(request.metadata)
    metadata["route_group"] = "operations"
    return replace(request, metadata=metadata)


def match_company_operation_route(
    request: CompanyOperationRequestContract,
) -> str | None:
    """Slack/API가 공유하는 operation 전체 우선순위를 순수하게 판정한다."""

    scoped = as_operations_request(request)
    # 기억 관리도 API operations 권한을 통과하며 현재 질문만으로 분류한다.
    if scoped.metadata.get("operation_action") is None and parse_memory_command(scoped.question) is not None:
        return MEMORY_MANAGE_ROUTE
    if (
        scoped.metadata.get("operation_action") is None
        and match_request_failure_question(scoped.question)
    ):
        return REQUEST_FAILURE_DIAGNOSIS_ROUTE
    # Slack 보안검토 transport가 만든 typed action은 자연어 mutation
    # matcher보다 먼저 확정해 probe 본문을 명령으로 오인하지 않게 한다.
    security_review = match_security_review_route(scoped)
    if security_review is not None:
        return security_review
    # Slack action은 이미 typed target과 명시적 action name을 담으므로
    # 자연어 mutation guard보다 먼저 질문 비의존 matcher로 확정한다.
    alert_action = match_device_health_alert_action_route(scoped)
    if alert_action is not None:
        return alert_action
    device_action_route = match_device_operation_route(scoped)
    if device_action_route == DEVICE_OPERATION_DELIVERY_ACTION:
        # Slack 최종 메시지 성공 뒤 온 typed receipt는 질문 속 학습/admin/file
        # 표현보다 먼저 잡아 원 장비 명령을 다시 실행하지 않는다.
        return device_action_route
    if device_action_route == DEVICE_SCANNER_ABI_PATCH_ROUTE:
        # 스캐너 패치와 학습/admin/file 등 다른 명령을 섞어도 일부만 먼저
        # 실행하지 않는다. 전용 exact parser가 전체 문장을 fail-closed한다.
        return device_action_route
    raw_operation_action = scoped.metadata.get("operation_action")
    if (
        isinstance(raw_operation_action, dict)
        and raw_operation_action
        == {"name": DEVICE_DIAGNOSTIC_FOLLOWUP_PROBE_ACTION}
    ):
        # knowledge 위치에서 adapter가 보낸 typed snapshot probe는 질문에
        # 섞인 다른 자연어 matcher보다 정확한 route를 먼저 확정한다.
        return "device_diagnostic_followup"
    # 자동화 설정은 장비 mutation·문서 검색보다 먼저 잡되, 실제 변경은
    # 전용 parser가 전체 명령을 검증한 경우에만 API에서 실행한다.
    if parse_daily_auto_update_command(scoped.question) is not None:
        return DAILY_AUTO_UPDATE_ROUTE
    learning_route = match_thread_playbook_learning_route(scoped)
    if learning_route is not None:
        return learning_route

    # 현재 질문의 영상 검사 의도만 승격하고 thread의 명령 문구는 실행하지 않는다.
    media_diagnosis = match_recording_media_diagnosis_route(scoped)
    if media_diagnosis is not None:
        return media_diagnosis

    private_route = match_private_operations_route(scoped)
    if private_route in _LEGACY_PRE_DEVICE_PRIVATE_ROUTES:
        # 기존 Slack의 admin route는 Notion·장비 route보다 먼저 실행됐다.
        return private_route
    if private_route == "recording_streaming_restore":
        try:
            _extract_recording_streaming_restore_month(scoped.question)
        except ValueError:
            pass
        else:
            # 기존 device handler는 유효한 월 단위 streaming 복원 문구를 첫
            # guard에서 바로 barcode handler로 넘겼다. 음성·업데이트·전원 표현이
            # 함께 있어도 장비 mutation이 복원을 선점하지 않게 이 위치를 지킨다.
            return private_route

    file_route = match_device_file_operation_route(scoped)
    if file_route == DEVICE_FILE_DOWNLOAD_BARCODE_REQUIRED_ROUTE:
        # 바코드 없는 다운로드 안내는 기존 device handler의 첫 guard였다.
        return file_route

    device_route = device_action_route
    if device_route in _LEGACY_EARLY_DEVICE_OPERATION_ROUTES:
        # 음성 변경과 진단 시작은 기존 device handler에서 LED/file보다 앞이다.
        return device_route
    if match_device_read_route(scoped) is not None:
        # LED S3 분석·패턴 안내는 operation이 아니며 기존에는 file보다 먼저
        # 처리됐다. operation gateway가 이 조회를 선점하지 않게 넘긴다.
        return None
    if file_route is not None:
        return file_route
    # 저장된 스캔 판정을 묻는 사건을 현재 제한 상태나 실시간 장비 진단이
    # 선점하지 않게 한다. 명시적인 작업, PII 조회, typed action은 승격하지 않는다.
    if (
        private_route in {None, BARCODE_PINK_CLASSIFICATION_ROUTE, BARCODE_VALIDATION_STATUS_ROUTE}
        and device_route in {None, "device_diagnostic_followup", "device_diagnostic_analysis"}
        and is_barcode_recording_investigation(scoped)
    ):
        return BARCODE_RECORDING_INVESTIGATION_ROUTE
    if device_route in {
        "device_diagnostic_followup",
        "device_diagnostic_analysis",
    }:
        # 앱 사용자 조회, 바코드 판정과 영상 복원을 후속 장비 진단보다 먼저 선택한다.
        if private_route is not None:
            return private_route
        if _is_explicit_barcode_log_analysis_request(scoped.question) or (
            any(term in scoped.question for term in ("녹화", "영상", "촬영", "업로드"))
            and _is_recording_failure_analysis_request(scoped.question, _extract_barcode(scoped.question))
        ):
            # 현재 질문의 바코드 로그/녹화 실패는 DB/S3 조회가 맡는다. 단순
            # '원인 분석'이나 이전 대화의 번호만으로 실시간 진단을 낮추지 않는다.
            return None
        if (
            device_route == "device_diagnostic_analysis"
            and match_notion_playbook_route(scoped) is not None
        ):
            # Notion playbook도 freeform live 진단보다 먼저 답했다.
            return None
        return device_route
    if device_route is not None:
        return device_route
    return private_route


CompanyOperationLegacyStage = Literal[
    "pre_notion",
    "device",
    "barcode",
    "knowledge",
]


def company_operation_legacy_stage(
    request: CompanyOperationRequestContract,
) -> CompanyOperationLegacyStage | None:
    """공통 판정이 선택한 작업을 슬랙 멘션의 어느 단계에서 실행할지 정한다."""

    scoped = as_operations_request(request)
    matched = match_company_operation_route(scoped)
    if matched is None:
        return None
    if matched in (
        {
            SECURITY_REVIEW_ROUTE,
            REQUEST_FAILURE_DIAGNOSIS_ROUTE,
            DAILY_AUTO_UPDATE_ROUTE,
            RECORDING_MEDIA_DIAGNOSIS_ROUTE,
            # 병실명의 '초음파'가 일반 녹화 조회로도 분류되므로 확정된 바코드 판정을 먼저 보낸다.
            BARCODE_VALIDATION_STATUS_ROUTE,
            BARCODE_PINK_CLASSIFICATION_ROUTE,
            BARCODE_RECORDING_INVESTIGATION_ROUTE,
            "thread_playbook_learning",
        }
        | set(_LEGACY_PRE_DEVICE_PRIVATE_ROUTES)
        | {
            DEVICE_HEALTH_ALERT_SMS_PREPARE_ROUTE,
            DEVICE_HEALTH_ALERT_SMS_ROUTE,
            DEVICE_HEALTH_ALERT_VOICE_ROUTE,
            DEVICE_HEALTH_ALERT_MARK_DONE_ROUTE,
            DEVICE_HEALTH_ALERT_UI_RECEIPT_ROUTE,
        }
    ):
        return "pre_notion"
    if matched in {
        "device_diagnostic_followup",
        "device_diagnostic_analysis",
    }:
        # 저장 snapshot 후속과 자유 진단은 기존 모든 barcode route 뒤의
        # knowledge 위치에서만 실행됐다.
        return "knowledge"
    if (
        match_device_file_operation_route(scoped) == matched
        or match_device_operation_route(scoped) == matched
    ):
        # 장비와 일자 파일 작업은 Notion 다음, 분석 route들보다 앞이었다.
        return "device"
    # 앱 사용자 조회와 영상 복원은 기존 바코드 처리 위치를 유지한다.
    return "barcode"


__all__ = [
    "ADMIN_READONLY_SQL_ROUTE",
    "ADMIN_REQUEST_LOG_ROUTE",
    "ADMIN_S3_DEVICE_LOG_ROUTE",
    "ADMIN_S3_ULTRASOUND_ROUTE",
    "APP_USER_BABY_ANALYSIS_ROUTE",
    "APP_USER_PROFILE_ROUTE",
    "BARCODE_PINK_CLASSIFICATION_ROUTE",
    "BARCODE_RECORDING_INVESTIGATION_ROUTE",
    "BARCODE_VALIDATION_STATUS_ROUTE",
    "CompanyOperationLegacyStage",
    "CompanyOperationRequestContract",
    "RECORDING_STREAMING_RESTORE_ROUTE",
    "RequestLogQuerySpec",
    "SECURITY_REVIEW_ACTION",
    "SECURITY_REVIEW_ROUTE",
    "_extract_db_query",
    "_extract_device_name_for_audio_probe",
    "_extract_device_name_for_diagnostic_freeform",
    "_extract_device_name_for_diagnostic_start",
    "_extract_device_name_for_remote_access_probe",
    "_extract_device_name_for_status_probe",
    "_extract_device_name_for_update",
    "_extract_hospital_room_scope_for_log_upload",
    "_extract_recording_streaming_restore_month",
    "_extract_request_log_query",
    "_extract_s3_request",
    "_has_device_diagnostic_start_hint",
    "_is_barcode_device_file_probe_request",
    "_is_barcode_pink_classification_reason_request",
    "_is_barcode_validation_status_request",
    "_is_device_agent_update_request",
    "_is_device_audio_probe_request",
    "_is_device_box_update_request",
    "_is_device_captureboard_probe_request",
    "_is_device_diagnostic_freeform_request",
    "_is_device_diagnostic_start_request",
    "_is_device_led_log_analysis_request",
    "_is_device_led_pattern_help_request",
    "_is_device_led_probe_request",
    "_is_device_log_upload_check_request",
    "_is_device_memory_patch_request",
    "_is_device_pm2_probe_request",
    "_is_device_power_off_request",
    "_is_device_remote_access_probe_request",
    "_is_device_status_probe_request",
    "_is_device_update_status_request",
    "_is_device_voice_catalog_request",
    "_is_device_voice_change_request",
    "_is_recording_streaming_restore_request",
    "_is_thread_playbook_learning_request",
    "_select_device_diagnostic_followup_command_keys",
    "_should_analyze_app_user_baby_selection",
    "_should_download_device_files",
    "_should_lookup_barcode",
    "_should_recover_device_files",
    "as_operations_request",
    "company_operation_legacy_stage",
    "match_company_operation_route",
    "match_device_health_alert_action_route",
    "match_security_review_route",
]
