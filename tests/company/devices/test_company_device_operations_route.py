from __future__ import annotations

import unittest
from dataclasses import replace
from typing import Any
from unittest.mock import ANY, Mock, patch

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
)
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.assistant.routing.read import requires_dedicated_turn
from boxer_company.config import settings as cs
from boxer_company.devices.routes.operations import (
    DEVICE_OPERATION_DELIVERY_ACTION,
    DeviceOperationsAssistantRoute,
    DeviceOperationsRouteDeps,
)


def _request(
    question: str,
    *,
    route_group: str | None = "operations",
    metadata: dict[str, Any] | None = None,
    context_entries: tuple[dict[str, str], ...] = (),
) -> CompanyAssistantRequest:
    request_metadata = dict(metadata or {})
    if route_group is not None:
        request_metadata["route_group"] = route_group
    return CompanyAssistantRequest(
        request_id="REQ-DEVICE-OP-1",
        tenant_id="TENANT-1",
        actor_id="ACTOR-1",
        channel="test",
        conversation_id="THREAD-1",
        question=question,
        locale="ko",
        context_entries=context_entries,  # type: ignore[arg-type]
        metadata=request_metadata,
    )


class DeviceOperationsRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        # route/domain 호출 테스트는 로컬 .env 유무와 분리하고, 설정 안내
        # 자체는 predicate를 명시적으로 false로 주입한 테스트에서 검증한다.
        configured = patch.multiple(
            cs,
            MDA_GRAPHQL_URL="https://mda.example/graphql",
            MDA_ADMIN_USER_PASSWORD="test-password",
            DEVICE_SSH_PASSWORD="test-password",
        )
        configured.start()
        self.addCleanup(configured.stop)

    def test_only_a_direct_command_can_contact_a_device(self) -> None:
        contact = Mock()
        route = DeviceOperationsAssistantRoute(DeviceOperationsRouteDeps(
            request_box_update=contact, request_power_off=contact, change_voice=contact,
            patch_pm2_memory=contact, probe_runtime_component=contact, start_diagnostic=contact,
            probe_remote_access=contact, start_diagnostic_analysis=contact,
        ))
        for question in (
            "MB2-C00419 ping 안 되는데 전원 꺼진 상태야?",
            "MB2-C00419 장비 업데이트 이후 ping 실패하는 이유는?",
            "MB2-C00419 MB2-C00420 장비 종료",
            "전원 MB2-C00419 꺼줘",
            "MB2-C00419 귀여운 음성으로 바꾸는 방법 알려줘",
            "MB2-C00419 메모리 패치하지 마",
            "`MB2-C00419 PM2 상태 확인`",
            "MB2-C00419 진단 시작하고 장비 종료해줘",
            "MB2-C00419 어제 앱 진단",
            "MB2-C00419 SSH ping 실패 이유는?",
        ):
            self.assertEqual(route.handle(_request(question)).outcome, "needs_input", question)
        contact.assert_not_called()

    def test_voice_catalog_requires_a_complete_command(self) -> None:
        # 설정값이 담긴 목록은 명시적 작업만 직접 표시한다. 일반 질문은 에이전트가 처리한다.
        catalog = Mock(return_value="음성 목록")
        route = DeviceOperationsAssistantRoute(DeviceOperationsRouteDeps(build_voice_catalog=catalog))
        for text in ("음성 목록이 왜 안 보여?", "음성 목록 보여주지 마", "`음성 목록`"):
            request = _request(text)
            self.assertFalse(requires_dedicated_turn(request, match_company_operation_route(request)), text)
            self.assertIsNone(route.handle(request), text)

        command = _request("장비 음성 세트 목록 보여줘")
        self.assertTrue(requires_dedicated_turn(command, match_company_operation_route(command)))
        self.assertEqual(route.handle(command).route, "device_voice_catalog")
        catalog.assert_called_once_with()

    def test_command_target_must_fit_the_delivery_contract(self) -> None:
        # 일반 명령과 스캐너 전용 명령 모두 전달 가능한 최대 길이까지만 실행한다.
        device = "MB2-" + "A" * 155 + "1"
        contact = Mock(return_value=("완료", {}))
        route = DeviceOperationsAssistantRoute(DeviceOperationsRouteDeps(
            request_power_off=contact, apply_scanner_abi_patch=contact,
        ))
        with patch.object(cs, "DEVICE_SCANNER_ABI_PATCH_ENABLED", True):
            for command in ("전원 꺼", "스캐너 패치"):
                contact.reset_mock()
                route.handle(_request(f"{device}1 {command}"))
                contact.assert_not_called()
                route.handle(_request(f"{device} {command}"))
                contact.assert_called_once()
                self.assertEqual(contact.call_args.kwargs["device_name"], device)

    def test_followup_uses_saved_snapshot_without_another_ssh_request(self) -> None:
        load = Mock(return_value={"request": {"deviceName": "MB2-C00419"}})
        route = DeviceOperationsAssistantRoute(DeviceOperationsRouteDeps(
            load_diagnostic_snapshot=load, build_diagnostic_followup_fallback=lambda *_: "저장 결과",
        ))
        request = _request(
            "그래서 종료 원인은?", metadata={"channel_id": "C1"},
            context_entries=({"text": "MB2-C00419 진단 시작"},),
        )
        with patch("boxer_company.devices.diagnostics.analysis._wait_for_mda_device_agent_ssh") as ssh:
            result = route.handle(request)
        self.assertEqual(result.messages[0].body, "저장 결과")
        load.assert_called_once_with(workspace_id="TENANT-1", channel_id="C1", thread_ts="THREAD-1")
        ssh.assert_not_called()

    def test_mutation_failure_is_not_retried_or_exposed(self) -> None:
        update = Mock(side_effect=RuntimeError("secret-mda-token"))
        deps = replace(
            DeviceOperationsRouteDeps(),
            request_box_update=update,
        )

        result = DeviceOperationsAssistantRoute(deps).handle(
            _request("MB2-C00419 박스 업데이트")
        )

        assert result is not None
        self.assertEqual(result.route, "device_box_update")
        self.assertEqual(result.outcome, "failed")
        self.assertEqual(result.fallback_reason, "operation_error")
        self.assertNotIn("secret-mda-token", result.messages[0].body)
        update.assert_called_once_with(
            "MB2-C00419 박스 업데이트",
            device_name="MB2-C00419",
            on_dispatched=ANY,
            resend_ssh_open=False,
        )

    def test_delivery_receipt_logs_once_and_rejects_changed_replay(
        self,
    ) -> None:
        payload = {
            "route": "device_box_update",
            "request": {
                "deviceName": "MB2-C00419",
                "requestedVersion": "2.11.300",
            },
            "device": {
                "deviceName": "MB2-C00419",
                "version": "2.11.299",
            },
            "dispatch": {
                "status": True,
                "message": "dispatch accepted",
            },
            "wait": {"status": "completed", "ok": True},
        }

        def update(
            question: str,
            *,
            device_name: str,
            on_dispatched: object,
            resend_ssh_open: bool,
        ) -> tuple[str, dict[str, Any]]:
            self.assertFalse(resend_ssh_open)
            assert callable(on_dispatched)
            on_dispatched("진행 중")
            return "완료", payload

        operation = Mock(side_effect=update)
        build_activity = Mock(return_value={"activityType": "device.edit"})
        create_activity = Mock(return_value={"status": True})
        route = DeviceOperationsAssistantRoute(
            replace(
                DeviceOperationsRouteDeps(),
                request_box_update=operation,
                build_update_activity_input=build_activity,
                create_activity_log=create_activity,
            )
        )
        request = _request(
            "MB2-C00419 박스 업데이트",
            metadata={
                "channel_id": "CHANNEL-1",
                "actor_name": "홍 길동",
            },
        )
        initial = route.handle_with_progress(request, lambda result: None)
        assert initial is not None
        assert initial.operation_result is not None
        outgoing = initial.operation_result["delivery"]
        assert isinstance(outgoing, dict)
        receipt_delivery = {
            "route": outgoing["route"],
            "device_name": outgoing["deviceName"],
            "requested_version": outgoing["requestedVersion"],
            "current_box_version": outgoing["currentBoxVersion"],
            "dispatch_message": outgoing["dispatchMessage"],
            "wait_status": outgoing["waitStatus"],
            "wait_ok": outgoing["waitOk"],
        }
        receipt = replace(
            request,
            metadata={
                **request.metadata,
                "operation_action": {
                    "name": DEVICE_OPERATION_DELIVERY_ACTION,
                    "phase": "delivered",
                    "delivery": receipt_delivery,
                },
            },
        )

        ack = route.handle(receipt)
        duplicate = route.handle(receipt)
        altered = replace(
            receipt,
            metadata={
                **receipt.metadata,
                "operation_action": {
                    "name": DEVICE_OPERATION_DELIVERY_ACTION,
                    "phase": "delivered",
                    "delivery": {
                        **receipt_delivery,
                        "dispatch_message": "different accepted message",
                    },
                },
            },
        )
        conflict = route.handle(altered)

        self.assertIsNotNone(ack)
        self.assertEqual(duplicate, ack)
        assert ack is not None
        self.assertEqual(ack.route, DEVICE_OPERATION_DELIVERY_ACTION)
        self.assertEqual(ack.outcome, "answered")
        self.assertFalse(ack.messages[0].mention_actor)
        assert conflict is not None
        self.assertEqual(conflict.outcome, "denied")
        self.assertEqual(
            conflict.fallback_reason,
            "device_operation_delivery_receipt_conflict",
        )
        build_activity.assert_called_once_with(
            question="MB2-C00419 박스 업데이트",
            user_id="ACTOR-1",
            user_name="홍 길동",
            channel_id="CHANNEL-1",
            thread_ts="THREAD-1",
            result_payload=payload,
        )
        create_activity.assert_called_once_with(
            {"activityType": "device.edit"}
        )
        operation.assert_called_once()
