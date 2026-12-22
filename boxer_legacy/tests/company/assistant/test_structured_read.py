from __future__ import annotations

from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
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
            for key in ("hospitals", "hospital_rooms", "devices", "recordings", "ultrasound_captures")
        }

    def test_selected_skill_decides_table_and_result_size(self):
        # 기존 조회 표현이 없어도 같은 조건으로 서로 다른 테이블과 반환 범위를 선택한다.
        request = _request("예시의원(수원) 3진료실에서 2026-12-05에 남긴 것만")
        for skill, table, count in (
            ("recording_count", "recordings", True),
            ("capture_search", "ultrasound_captures", False),
        ):
            result = self.route.answer_selected(request, skill)
            self.assertEqual(result.outcome, "answered")
            self.queries[table].assert_called_once_with(
                barcode=None, hospital_name="예시의원(수원)", room_name="3진료실",
                hospital_seq=None, hospital_room_seq=None, target_date="2026-12-05",
                target_year=None, count_only=count,
            )

    def test_device_count_preserves_the_full_location(self):
        request = _request("서울 예시병원 본동 2층 1진료실 장비 몇 대야?")
        self.route.answer_selected(request, "device_count")
        filters = self.queries["devices"].call_args.kwargs
        self.assertEqual((filters["hospital_name"], filters["room_name"]), ("서울 예시병원", "본동 2층 1진료실"))

    def test_missing_or_unsupported_scope_is_not_dropped(self):
        cases = (
            ("병실이 몇 개야?", "room_count"),
            ("서울병원과 부산병원의 진료실이 몇 개야?", "room_count"),
            ("서울병원 1, 2진료실 녹화 몇 건이야?", "recording_count"),
            ("서울병원 1층 병실 목록", "room_list"),
            ("활성 장비 중 서울 예시병원 2진료실 장비 몇 대야?", "device_count"),
            ("서울병원 상담실 어제 영상 몇 개야?", "recording_count"),
            ("서울병원 장비 껐다가 다시 켜줘", "device_count"),
            ("서울병원 어제부터 오늘까지 추가된 병원이 어딨어?", "hospital_list"),
            ("서울병원 MB2-X00001에서 어제 찍은 것", "recording_search"),
            ("3진료실 어제부터 오늘까지", "capture_count"),
            ("81000000000 82000000000 오늘", "capture_search"),
            ("이 병원에서 어제 찍은 것", "recording_count"),
            ("어제 업로드 실패한 영상 몇 건이야?", "recording_count"),
        )
        for question, intent in cases:
            with self.subTest(question=question):
                result = self.route.answer_selected(_request(question), intent)
                self.assertEqual(result.outcome, "needs_input")
        for query in self.queries.values():
            query.assert_not_called()

    def test_installation_count_preserves_negation(self):
        query = self.queries["devices"]
        for condition, expected in (("설치되어 있는", 1), ("설치돼 있지 않은", 0), ("설치한", 1), ("설치 안 한", 0)):
            self.route.answer_selected(_request(f"서울병원 {condition} 장비 몇 대야?"), "device_count")
            query.assert_called_once()
            self.assertEqual(query.call_args.kwargs["install_flag"], expected)
            query.reset_mock()

    def test_recording_filters_separate_hospital_names_from_media_and_status(self):
        query = self.queries["recordings"]
        for question, hospital in (("어제 녹화 영상 몇 개야?", None), ("성공병원 어제 녹화 몇 개?", "성공병원")):
            result = self.route.answer_selected(_request(question), "recording_count")
            self.assertEqual(result.outcome, "answered")
            self.assertEqual(query.call_args.kwargs["hospital_name"], hospital)
        # 이름을 제외한 나머지 문장에 실제 상태 조건이 있다면 전체 집계를 실행하지 않는다.
        filtered = self.route.answer_selected(_request("성공병원 어제 업로드 실패한 영상 수"), "recording_count")
        self.assertEqual(filtered.outcome, "needs_input")
        self.assertEqual(query.call_count, 2)

    def test_hospital_filter_cannot_disappear_on_a_followup(self):
        request = replace(_request("송탄 2026-12-03 녹화 목록"), channel="slack")
        self.route.answer_selected(request, "recording_search")
        query = self.queries["recordings"]
        self.assertEqual(query.call_args.kwargs["hospital_name"], "송탄")
        previous = {"source": "slack", "kind": "message", "author_id": "actor", "text": request.question}
        followup = replace(request, question="그럼 어제는?", context_entries=(previous,))
        self.assertEqual(self.route.answer_selected(followup, "recording_search").outcome, "needs_input")
        query.assert_called_once()

    def test_only_media_status_limits_a_followup(self):
        # 병원만 보충한 경우 원래 필터를 버릴 수 없지만, 다른 주제의 실패는 집계와 무관하다.
        previous = {"source": "slack", "kind": "message", "author_id": "actor", "text": "업로드 실패한 영상 몇 개?"}
        request = replace(_request("그럼 예시병원은?"), channel="slack", context_entries=(previous,))
        self.assertEqual(self.route.answer_selected(request, "recording_count").outcome, "needs_input")
        self.queries["recordings"].assert_not_called()
        fresh = replace(request, question="어제 녹화 몇 개?", context_entries=({**previous, "text": "로그인 실패"},))
        self.assertEqual(self.route.answer_selected(fresh, "recording_count").outcome, "answered")
        self.queries["recordings"].assert_called_once()
