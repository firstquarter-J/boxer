from __future__ import annotations

import unittest
from unittest.mock import Mock

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.devices.routes.detail import (
    DeviceDbDetailAssistantRoute,
)


def _request(
    question: str,
    *,
    route_group: str | None = None,
) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="REQ-DEVICE-DB-1",
        tenant_id="TENANT-1",
        actor_id="ACTOR-1",
        channel="test",
        conversation_id="CONVERSATION-1",
        question=question,
        locale="ko",
        metadata=(
            {"route_group": route_group}
            if route_group is not None
            else {}
        ),
    )


class DeviceDbDetailRouteTests(unittest.TestCase):
    def test_route_calls_only_db_query_without_live_enrichment(self) -> None:
        query = Mock(
            return_value=(
                "*장비 조회 결과*\n"
                "• 장비 번호: `42`\n"
                "• 장비명: `MB2-C00419`\n"
                "• 버전: `9.9.9`\n"
                "• version: `9.9.9`\n"
                "• 병원: `테스트병원`\n"
                "• 병실: `1진료실`\n"
                "• SSH 연결 상태: 연결 가능\n"
                "• 초음파 영상 다운로드 가능 상태: 가능\n"
                "• 캡처보드 종류: `USB`\n"
                "• captureBoardType: `USB`\n"
                "• MDA 상태: `ONLINE`\n"
                "• PM2 상태: `online`\n"
                "• status: `ACTIVE`\n"
                "• 활성 유무: `활성`\n"
                "• 설치 유무: `설치`"
            )
        )
        route = DeviceDbDetailAssistantRoute(query_devices=query)

        result = route.handle(_request("MB2-C00419 장비 정보"))

        assert result is not None
        self.assertEqual(result.route, "device_db_detail")
        self.assertEqual(result.outcome, "answered")
        self.assertFalse(result.used_llm)
        self.assertEqual(result.sources, ())
        query.assert_called_once_with(
            device_name="MB2-C00419",
            device_seq=None,
            hospital_name=None,
            room_name=None,
            hospital_seq=None,
            hospital_room_seq=None,
            status=None,
            active_flag=None,
            install_flag=None,
            count_only=False,
            include_live_enrichment=False,
        )

        body = result.messages[0].body
        self.assertIn("**장비 조회 결과**", body)
        self.assertIn("`devices.status` DB 저장값", body)
        self.assertIn("DB 저장 status: `ACTIVE`", body)
        self.assertNotIn("버전", body)
        self.assertNotIn("version", body.lower())
        self.assertNotIn("캡처보드", body)
        self.assertNotIn("captureboard", body.lower())
        self.assertNotIn("SSH", body)
        self.assertNotIn("MDA", body)
        self.assertNotIn("PM2", body)
        self.assertNotIn("다운로드 가능 상태", body)
