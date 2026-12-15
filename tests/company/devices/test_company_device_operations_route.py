from __future__ import annotations

import unittest
from dataclasses import replace
from typing import Any
from unittest.mock import ANY, Mock, patch

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
)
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
