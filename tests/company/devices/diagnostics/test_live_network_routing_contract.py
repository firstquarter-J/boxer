from dataclasses import replace
from unittest.mock import Mock

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.factory import _guard_read_only_request
from boxer_company.devices.routes.operations import (
    DeviceOperationsAssistantRoute,
    DeviceOperationsRouteDeps,
)
from boxer_company_api.assistant.routing import resolve_effective_turn_route


def test_reported_long_network_question_keeps_operations_and_read_only_boundary():
    # '마미박스'라는 단어 때문에 장애 조사가 문서 검색으로 바뀌었던 질문이다.
    request = CompanyAssistantRequest(
        request_id="network", tenant_id="test", actor_id="user", channel="slack",
        conversation_id="thread", locale="ko",
        question=(
            "MB2-C00330 네트워크 오류 원인 확인해줘. 마미박스 앱 문제인지 유선 네트워크 연결 문제인지, "
            "시스템 로그와 앱 로그를 함께 보고 근거랑 점검할 부분까지 알려줘."
        ),
    )
    assert resolve_effective_turn_route(request, client_route_group="question").route_group == "question"
    # 구버전 문서 조회에서도 장비 명령을 실행하지 않는다.
    denied = _guard_read_only_request(replace(request, metadata={"route_group": "knowledge"}))
    assert denied.outcome == "denied" and denied.route == "unsupported_live_diagnostic"

    legacy = resolve_effective_turn_route(request, client_route_group="operations")
    assert legacy.operation_route == "device_diagnostic_analysis"
    diagnostic = Mock(return_value=("장비 네트워크 진단 결과", {"route": "device_diagnostic_freeform"}))
    route = DeviceOperationsAssistantRoute(deps=DeviceOperationsRouteDeps(
        start_diagnostic_analysis=diagnostic, device_runtime_configured=lambda: True,
    ))
    operation = replace(request, metadata={"channel_id": "channel", "route_group": legacy.route_group})
    # 구버전 operations를 직접 호출해도 긴 장애 설명은 접속 명령이 아니다.
    assert route.handle(operation).outcome == "needs_input"
    diagnostic.assert_not_called()
    command = replace(operation, question="MB2-C00330 네트워크 진단")
    assert route.handle(command).outcome == "answered"
    diagnostic.assert_called_once_with(
        question=command.question, device_name="MB2-C00330", workspace_id="test", channel_id="channel",
        thread_ts="thread", requested_by="user", resend_ssh_open=False,
    )
