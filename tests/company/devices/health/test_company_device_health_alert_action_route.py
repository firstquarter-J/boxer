from __future__ import annotations

import json
import logging
import unittest
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import Mock, patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.transport_contracts import (
    DEVICE_HEALTH_ALERT_ACK_REQUEST_ID_PREFIX,
)
from boxer_company.config import settings as company_settings
from boxer_company.devices.routes import alert_action as action_route
from boxer_company.devices.routes.alert_action import (
    DEVICE_HEALTH_ALERT_MARK_DONE_ACTION,
    DEVICE_HEALTH_ALERT_SMS_ACTION,
    DEVICE_HEALTH_ALERT_SMS_ROUTE,
    DEVICE_HEALTH_ALERT_VOICE_ACTION,
    DeviceHealthAlertActionAssistantRoute,
    DeviceHealthAlertActionRouteDeps,
)
from boxer_company.devices.ssh_security import (
    company_api_device_ssh_context,
)
from boxer_company_api.assistant.schemas import AssistantTurnInput
from boxer_company_api.transport.auth import CallerPrincipal
from boxer_company_api.transport.policies import authorize_turn
from boxer_company_api.transport.problems import CompanyApiProblem


def _action_metadata(
    name: str,
    *,
    include_sms: bool = False,
) -> dict[str, object]:
    action: dict[str, object] = {
        "name": name,
        "phase": (
            "execute"
            if name != DEVICE_HEALTH_ALERT_SMS_ACTION or include_sms
            else "prepare"
        ),
        "target": {
            "hospital_seq": 31,
            "hospital_name": "분당제일병원",
            "room_name": "2진료실",
            "device_name": "MB2-C00419",
            "issue": "캡처보드 연결 확인 필요",
            "alert_category": "video_signal",
            "problem_components": ["캡처보드"],
        },
    }
    if include_sms:
        action["sms"] = {
            "phone_number": "01012345678",
            "message": "직접 작성한 안내 문자입니다.",
        }
    return {
        "route_group": "operations",
        "channel_id": "C-HEALTH",
        "operation_action": action,
    }


def _request(name: str, *, include_sms: bool = False) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id=(
            f"{DEVICE_HEALTH_ALERT_ACK_REQUEST_ID_PREFIX}test"
            if name == DEVICE_HEALTH_ALERT_MARK_DONE_ACTION
            else "REQ-ALERT-ACTION-1"
        ),
        tenant_id="TENANT-1",
        actor_id="ACTOR-1",
        channel="slack",
        conversation_id="3000.001",
        # Typed action route가 질문 문구를 실행 명령으로 해석하지 않는지 고정한다.
        question="이 문구는 실행 명령이 아니야",
        locale="ko",
        metadata=_action_metadata(name, include_sms=include_sms),
    )


def _exact_target() -> dict[str, object]:
    return {
        "hospitalSeq": 31,
        "hospitalName": "분당제일병원",
        "roomName": "2진료실",
        "deviceName": "MB2-C00419",
        "telephone": "0310000000",
        "deviceAlertPhone": "01012345678",
    }


class DeviceHealthAlertActionRouteTests(unittest.TestCase):
    def test_sms_action_calls_exact_target_and_provider_once(self) -> None:
        load_target = Mock(return_value=_exact_target())
        send_sms = Mock(
            return_value={
                "status": "sent",
                "ok": True,
                "provider": "solapi",
                "groupId": "GROUP-1",
                "messageId": "MESSAGE-1",
                "smsDeliveryStatus": "accepted",
            }
        )
        remember_sms_delivery = Mock(return_value=True)
        write_event = Mock(return_value=True)
        deps = replace(
            DeviceHealthAlertActionRouteDeps(),
            load_exact_target=load_target,
            send_sms=send_sms,
            remember_sms_delivery=remember_sms_delivery,
            now=lambda: datetime(2026, 8, 14, tzinfo=UTC),
            write_event=write_event,
        )

        result = DeviceHealthAlertActionAssistantRoute(deps).handle(
            _request(DEVICE_HEALTH_ALERT_SMS_ACTION, include_sms=True)
        )

        assert result is not None
        self.assertEqual(result.route, DEVICE_HEALTH_ALERT_SMS_ROUTE)
        self.assertEqual(result.outcome, "answered")
        load_target.assert_called_once()
        send_sms.assert_called_once()
        payload = send_sms.call_args.args[0]
        self.assertEqual(payload["sms"]["to"], "01012345678")
        self.assertEqual(payload["origin"]["requestId"], "REQ-ALERT-ACTION-1")
        self.assertNotIn("slack", payload)
        self.assertEqual(result.operation_result["groupId"], "GROUP-1")
        serialized_receipt = json.dumps(result.operation_result, ensure_ascii=False)
        self.assertNotIn("01012345678", serialized_receipt)
        self.assertNotIn("직접 작성한", serialized_receipt)
        self.assertNotIn("GROUP-1", result.messages[0].body)
        remember_sms_delivery.assert_called_once()
        remembered_item = remember_sms_delivery.call_args.args[0]
        self.assertEqual(remembered_item["smsGroupId"], "GROUP-1")
        self.assertEqual(remembered_item["device"], "MB2-C00419")
        write_event.assert_called_once()
        event_type, occurred_at, event = write_event.call_args.args
        self.assertEqual(event_type, "alert_action_requested")
        self.assertEqual(
            occurred_at,
            datetime(2026, 8, 14, tzinfo=UTC),
        )
        self.assertEqual(event["actionId"], DEVICE_HEALTH_ALERT_SMS_ACTION)
        self.assertEqual(event["device"], "MB2-C00419")
        self.assertEqual(event["result"]["status"], "answered")

    def test_target_mismatch_blocks_every_side_effect(self) -> None:
        load_target = Mock(return_value=None)
        get_mda = Mock()
        send_command = Mock()
        send_sms = Mock()
        deps = replace(
            DeviceHealthAlertActionRouteDeps(),
            load_exact_target=load_target,
            get_mda_device=get_mda,
            send_mda_command=send_command,
            send_sms=send_sms,
        )

        result = DeviceHealthAlertActionAssistantRoute(deps).handle(
            _request(DEVICE_HEALTH_ALERT_VOICE_ACTION)
        )

        assert result is not None
        self.assertEqual(result.outcome, "denied")
        self.assertEqual(
            result.fallback_reason,
            "device_health_alert_target_mismatch",
        )
        get_mda.assert_not_called()
        send_command.assert_not_called()
        send_sms.assert_not_called()

    def test_sms_transport_timeout_is_called_once_and_marked_uncertain(self) -> None:
        payload = {
            "sms": {
                "to": "01012345678",
                "message": "안내 문자",
            }
        }
        with (
            patch.object(company_settings, "DEVICE_HEALTH_MONITOR_SMS_PROVIDER", "solapi"),
            patch.object(company_settings, "SOLAPI_API_KEY", "test-key"),
            patch.object(company_settings, "SOLAPI_API_SECRET", "test-secret"),
            patch.object(company_settings, "SOLAPI_FROM_NUMBER", "01099998888"),
            patch.object(
                action_route,
                "_build_solapi_authorization_header",
                return_value="test-authorization",
            ),
            patch.object(
                action_route.requests,
                "post",
                side_effect=TimeoutError("timeout"),
            ) as post_mock,
            company_api_device_ssh_context() as mutation_state,
        ):
            result = action_route._send_device_health_alert_sms(
                payload,
                logger=logging.getLogger("test.alert.sms"),
            )

        self.assertEqual(result["smsDeliveryStatus"], "confirm_required")
        self.assertTrue(mutation_state.mutation_attempted)
        post_mock.assert_called_once()


class DeviceHealthAlertActionApiContractTests(unittest.TestCase):
    def _turn_payload(self) -> dict[str, object]:
        return {
            "tenantId": "TENANT-1",
            "actorId": "ACTOR-1",
            "channel": "slack",
            "conversationId": "THREAD-1",
            "question": "typed action",
            "locale": "ko",
            "routeGroup": "operations",
            "operationAction": {
                "name": DEVICE_HEALTH_ALERT_SMS_ACTION,
                "phase": "execute",
                "target": {
                    "hospitalSeq": 31,
                    "hospitalName": "분당제일병원",
                    "roomName": "2진료실",
                    "deviceName": "MB2-C00419",
                    "issue": "캡처보드 연결 확인 필요",
                    "alertCategory": "video_signal",
                    "problemComponents": ["캡처보드"],
                },
                "sms": {
                    "phoneNumber": "01012345678",
                    "message": "안내 문자",
                },
            },
        }

    def test_policy_requires_specific_alert_action_capability(self) -> None:
        turn = AssistantTurnInput.model_validate(self._turn_payload())
        base_principal = CallerPrincipal(
            caller_id="slack-prod",
            tenant_ids=frozenset({"TENANT-1"}),
            channels=frozenset({"slack"}),
            actor_ids=frozenset({"ACTOR-1"}),
            capabilities=frozenset(
                {"assistant.turn.read", "assistant.operation.execute"}
            ),
        )

        with self.assertRaises(CompanyApiProblem) as raised:
            authorize_turn(
                base_principal,
                turn,
                "REQ-1",
                effective_route_group="operations",
            )
        self.assertEqual(raised.exception.status, 403)

        authorized = replace(
            base_principal,
            capabilities=frozenset(
                {
                    "assistant.turn.read",
                    "assistant.operation.execute",
                    "assistant.device.alert.execute",
                }
            ),
        )
        self.assertIs(
            authorize_turn(
                authorized,
                turn,
                "REQ-1",
                effective_route_group="operations",
            ),
            authorized,
        )
