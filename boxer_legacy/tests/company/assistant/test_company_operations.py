from dataclasses import replace

from boxer_company.assistant.contracts import (
    AssistantMessage,
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.assistant.operations import (
    company_operation_route_names,
    is_uncertain_company_mutation_result,
    match_live_device_company_operation_route,
    match_mutation_capable_company_operation_route,
)
from boxer_company.assistant.routing.operations import (
    company_operation_legacy_stage,
    match_company_operation_route,
)
from boxer_company.devices.routes.operations import (
    DEVICE_OPERATION_DELIVERY_ACTION,
)


def _request(
    question: str,
    *,
    context_entries: tuple[dict[str, str], ...] = (),
) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="req-operation-router",
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="1700000000.000001",
        question=question,
        locale="ko",
        context_entries=context_entries,  # type: ignore[arg-type]
        metadata={"channel_id": "C1"},
    )


def test_device_delivery_receipt_precedes_natural_language_routes() -> None:
    request = _request(
        "이 스레드 학습해. MB2-C00419 박스 업데이트",
    )
    request = replace(
        request,
        metadata={
            **request.metadata,
            "operation_action": {
                "name": DEVICE_OPERATION_DELIVERY_ACTION,
                "phase": "delivered",
                "delivery": {
                    "route": "device_box_update",
                    "device_name": "MB2-C00419",
                    "requested_version": "2.11.300",
                    "current_box_version": "2.11.299",
                    "dispatch_message": "dispatch accepted",
                    "wait_status": "completed",
                    "wait_ok": True,
                },
            },
        },
    )

    assert (
        match_company_operation_route(request)
        == DEVICE_OPERATION_DELIVERY_ACTION
    )
    assert company_operation_legacy_stage(request) == "device"
    assert match_mutation_capable_company_operation_route(request)
    assert (
        match_live_device_company_operation_route(request)
        == DEVICE_OPERATION_DELIVERY_ACTION
    )
    assert DEVICE_OPERATION_DELIVERY_ACTION in company_operation_route_names()


def test_explicit_device_operations_enter_mutation_guard() -> None:
    expected = {
        "MB2-C00419 업데이트 상태": "device_update_status",
        "MB2-C00419 장비 소리 출력 점검": "device_audio_probe",
        "MB2-C00419 원격 접속 ping 확인": "device_remote_access_probe",
        "MB2-C00419 pm2 상태": "device_pm2_probe",
        "MB2-C00419 캡처보드 상태": "device_captureboard_probe",
        # 장비 번호와 제품명, 장비명 라벨을 별도 날짜나 다른 지시로 오인하지 않는다.
        "MB2-1218 LED 상태 확인": "device_led_probe",
        "MB2-C00419 mommybox-v2 update": "device_box_update",
        "장비명: MB2-C00419 메모리 패치": "device_memory_patch",
        "MB2-C00419 장비 상태": "device_status_probe",
        # 노션 키워드가 포함된 완결된 진단 명령도 장비 작업 권한을 거친다.
        "MB2-C00419 메모리 진단": "device_diagnostic_analysis",
    }

    for question, route in expected.items():
        request = _request(question)
        assert match_company_operation_route(request) == route
        assert match_mutation_capable_company_operation_route(request)

    followup = _request(
        "최근 종료 원인",
        context_entries=(
            {
                "kind": "message",
                "source": "slack",
                "author_id": "U1",
                "text": "MB2-C00419 진단 시작",
            },
        ),
    )
    assert (
        match_company_operation_route(followup)
        == "device_diagnostic_followup"
    )
    assert match_mutation_capable_company_operation_route(followup)


def test_only_ambiguous_failed_mutation_results_stay_uncertain() -> None:
    def result(fallback_reason: str) -> CompanyAssistantResult:
        return CompanyAssistantResult(
            route="device_power_off",
            outcome="failed",
            messages=(AssistantMessage(body="실패"),),
            fallback_reason=fallback_reason,
        )

    for fallback_reason in (
        "sms_delivery_receipt_persist_failed",
        "sms_delivery_confirmation_required",
        "voice_guide_dispatch_uncertain",
        "device_operation_delivery_receipt_in_progress",
    ):
        assert is_uncertain_company_mutation_result(
            mutation_route="device_power_off",
            result=result(fallback_reason),
        )

    for fallback_reason in (
        "operation_error",
        "knowledge_write_failed",
    ):
        assert is_uncertain_company_mutation_result(
            mutation_route="device_power_off",
            result=result(fallback_reason),
            side_effect_attempted=True,
        )
        assert not is_uncertain_company_mutation_result(
            mutation_route="device_power_off",
            result=result(fallback_reason),
            side_effect_attempted=False,
        )

    assert is_uncertain_company_mutation_result(
        mutation_route="recording_streaming_restore",
        result=result("dependency_error"),
        side_effect_attempted=True,
    )
    assert not is_uncertain_company_mutation_result(
        mutation_route="recording_streaming_restore",
        result=result("dependency_error"),
        side_effect_attempted=False,
    )
    assert is_uncertain_company_mutation_result(
        mutation_route="device_detail",
        result=result("query_error"),
        side_effect_attempted=True,
    )
    assert not is_uncertain_company_mutation_result(
        mutation_route="device_detail",
        result=result("query_error"),
        side_effect_attempted=False,
    )
    for fallback_reason in (
        "feature_disabled",
        "device_health_alert_target_lookup_failed",
        "voice_guide_dispatch_failed",
    ):
        assert not is_uncertain_company_mutation_result(
            mutation_route="device_power_off",
            result=result(fallback_reason),
        )
