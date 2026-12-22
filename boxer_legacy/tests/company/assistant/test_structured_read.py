from __future__ import annotations

from unittest import TestCase
from unittest.mock import patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.structured_read import answer_structured_read
from boxer_company.assistant.structured_route import StructuredAssistantRoute


def _request(question, **metadata):
    return CompanyAssistantRequest(
        request_id="read",
        tenant_id="tenant",
        actor_id="actor",
        channel="test",
        conversation_id="thread",
        question=question,
        locale="ko",
        metadata=metadata,
    )


class StructuredReadTests(TestCase):
    def setUp(self):
        self.route = StructuredAssistantRoute()
        # 실제 DB 연결 없이 규칙과 같은 실행부에 전달되는 인자를 검증한다.
        self.queries = {
            key: self.enterContext(
                patch(
                    f"boxer_company.assistant.structured_route._query_{key}_by_filters",
                    return_value="*조회 결과*",
                )
            )
            for key in ("hospitals", "hospital_rooms", "devices")
        }

    def test_missing_or_unsupported_scope_is_not_dropped(self):
        cases = (
            ("병실이 몇 개야?", "room_count"),
            ("서울병원과 부산병원의 진료실이 몇 개야?", "room_count"),
            ("서울병원 장비 껐다가 다시 켜줘", "device_count"),
            ("서울병원 어제부터 오늘까지 추가된 병원이 어딨어?", "hospital_list"),
        )
        for question, intent in cases:
            with self.subTest(question=question):
                result = answer_structured_read(_request(question), intent, self.route)
                self.assertEqual(result.outcome, "needs_input")
        for query in self.queries.values():
            query.assert_not_called()
