from __future__ import annotations

from unittest import TestCase
from unittest.mock import patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.routing.read import (
    has_structured_location_filter,
    match_structured_read_route,
)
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

    def test_barcode_only_analysis_detects_explicit_location_or_device(self):
        for text in (
            "테스트병원에서",
            "병실명",
            "deviceSeq=3",
            "Green Clinic",
            "room #3",
            "MB2-X00001",
        ):
            with self.subTest(text=text):
                self.assertTrue(has_structured_location_filter(text))
        for text in (
            "스캔 기록",
            "오류 내역",
            "녹화 누락",
            "녹화 실패 원인",
            "장비 기록",
        ):
            with self.subTest(text=text):
                self.assertFalse(has_structured_location_filter(text))

    def test_paraphrases_preserve_hospital_and_room_filters(self):
        cases = (
            (
                "2026년에 새로 생긴 병원은 몇 곳이야?",
                "hospital_count",
                "hospitals",
                {"target_year": 2026, "count_only": True},
            ),
            (
                "2026-12-01에 추가된 병원이 어딘지 알려줘",
                "hospital_list",
                "hospitals",
                {"target_date": "2026-12-01", "count_only": False},
            ),
            (
                "서울병원에 진료실이 몇 곳이나 되는지 알려줘",
                "room_count",
                "hospital_rooms",
                {"hospital_name": "서울병원", "count_only": True},
            ),
            (
                "서울병원에 어떤 진료실들이 있지?",
                "room_list",
                "hospital_rooms",
                {"hospital_name": "서울병원", "count_only": False},
            ),
        )
        for question, intent, table, filters in cases:
            with self.subTest(question=question):
                request = _request(question)
                self.assertIsNone(match_structured_read_route(request))
                result = answer_structured_read(request, intent, self.route)
                self.assertEqual(result.route, table + "_filter")
                self.assertEqual(result.outcome, "answered")
                actual = self.queries[table].call_args.kwargs
                self.assertEqual(
                    {k: v for k, v in actual.items() if v is not None}, filters
                )

    def test_device_counts_are_db_only(self):
        cases = (
            ("서울병원에 장비가 몇 대야?", {"hospital_name": "서울병원"}),
            (
                "서울병원에 설치된 마미박스가 몇 대야?",
                {"hospital_name": "서울병원", "install_flag": 1},
            ),
            (
                "서울병원 1진료실에 비활성 장비가 몇 대 남았어?",
                {"hospital_name": "서울병원", "room_name": "1진료실", "active_flag": 0},
            ),
            ("미설치 장비가 얼마나 돼?", {"install_flag": 0}),
            ("How many not active devices are left?", {"active_flag": 0}),
            (
                "서울병원에 활성화된 기기는 몇 대야?",
                {"hospital_name": "서울병원", "active_flag": 1},
            ),
            (
                "How many machines are installed at 서울병원?",
                {"hospital_name": "서울병원", "install_flag": 1},
            ),
            ("status=ACTIVE인 장비가 몇 대지?", {"status": "ACTIVE"}),
        )
        for question, filters in cases:
            with self.subTest(question=question):
                result = answer_structured_read(
                    _request(question), "device_count", self.route
                )
                self.assertEqual(result.route, "devices_filter")
                actual = self.queries["devices"].call_args.kwargs
                self.assertEqual(
                    {k: v for k, v in actual.items() if v is not None},
                    {**filters, "count_only": True, "include_live_enrichment": False},
                )

    def test_missing_or_unsupported_scope_is_not_dropped(self):
        cases = (
            ("병실이 몇 개야?", "room_count"),
            ("어제 서울병원에 설치된 장비가 몇 대야?", "device_count"),
            ("서울병원과 부산병원의 진료실이 몇 개야?", "room_count"),
            ("서울병원 유료 장비가 몇 대야?", "device_count"),
            ("서울병원 장비 껐다가 다시 켜줘", "device_count"),
            ("서울병원 오프라인 장비가 몇 대야?", "device_count"),
            ("서울병원에 초음파실이 몇 개야?", "room_count"),
            ("서울병원에 활성 장비와 비활성 장비가 몇 대야?", "device_count"),
            ("서울병원에 오디오 장애가 있는 장비가 몇 대야?", "device_count"),
            ("부산 지역에서 비활성 장비가 몇 대야?", "device_count"),
            ("How many active devices in Green Clinic?", "device_count"),
            ("서울병원 2진료실 어제 촬영은 몇 건이야?", "room_count"),
            ("서울병원 MB2-X00001의 병실은 어디?", "room_list"),
            ("서울병원 어제부터 오늘까지 추가된 병원이 어딨어?", "hospital_list"),
            ("이번 달 추가된 병원은 어디야?", "hospital_list"),
            ("2026년 서울병원에 장비가 몇 대야?", "hospital_count"),
            ("12345678901 서울병원에 진료실 몇 개야?", "room_count"),
            ("서울병원 1진료실과 2진료실에 장비 얼마나 있어?", "device_count"),
        )
        for question, intent in cases:
            with self.subTest(question=question):
                result = answer_structured_read(_request(question), intent, self.route)
                self.assertEqual(result.outcome, "needs_input")
        for query in self.queries.values():
            query.assert_not_called()

    def test_previous_location_does_not_expand_current_filter(self):
        result = answer_structured_read(
            _request("미설치 장비가 얼마나 돼?", hospital_name="서울병원"),
            "device_count",
            self.route,
        )
        self.assertEqual(result.outcome, "needs_input")
        self.queries["devices"].assert_not_called()
