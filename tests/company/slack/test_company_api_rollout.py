"""슬랙에 전달할 수 있는 응답과 추가 호출이 허용되는 구버전 예외를 검증한다."""

import logging
from dataclasses import replace
from unittest.mock import Mock

from boxer_company.assistant.contracts import (
    AssistantFile,
    AssistantMessage,
    CompanyAssistantRequest,
    SourceReference,
    build_message_result,
)
from boxer_company_adapter_slack.api.client import CompanyApiAvailabilityError
from boxer_company_adapter_slack.api.routes import SlackAssistantTurns
from tests.company.slack import agent_fixtures

send = agent_fixtures.send
_NO_MATCH = build_message_result(
    route="unhandled", outcome="no_evidence", fallback_reason="no_matching_route", body="대상 없음",
)
_CHAT = build_message_result(route="company_freeform", outcome="answered", body="답변")


def test_only_legacy_no_match_can_continue_to_freeform():
    request = CompanyAssistantRequest("R1", "T1", "U1", "slack", "1.0", "올라온 컷이 도합 얼마야?", "ko")
    api = Mock()
    turns = SlackAssistantTurns(api, logging.getLogger(__name__))
    api.answer.side_effect = [_NO_MATCH, _CHAT]
    assert turns.read(request, "knowledge", natural_language_read=True) == _CHAT

    # 조회 결과가 비어도 정상적으로 처리된 질문은 자유 대화로 보내지 않는다.
    empty = build_message_result(route="notion_playbook_qa", outcome="no_evidence", body="근거 없음")
    api.answer.side_effect = [empty]
    assert turns.read(request, "knowledge", natural_language_read=True) == empty
    assert [call.kwargs["route_group"] for call in api.answer.call_args_list] == [
        "natural_language_read", "freeform", "natural_language_read",
    ]


def test_question_stops_on_no_match_or_api_failure(send):
    for response, reason in (
        (_NO_MATCH, "company_api_unexpected_route"),
        (CompanyApiAvailabilityError("unavailable"), "company_api_availability"),
    ):
        (call,), answer = send("81000000000 어제 영상 몇 개야?", response)
        assert call.kwargs["route_group"] == "question"
        assert answer.outcome == "failed" and answer.fallback_reason == reason


def test_freeform_rejects_unsafe_or_malformed_memory_permalink(send):
    for uri in (
        "https://unit.slack.com.evil.invalid/archives/C1/p1792100000000001",
        "https://user:pass@unit.slack.com/archives/C1/p1792100000000001",
        "https://unit.slack.com/archives/C1/p1792100000000001?cid=C_OTHER",
        "https://unit.slack.com/archives/C1/p1792100000000001?token=synthetic-value",
    ):
        source = SourceReference(source_id="src_" + "a" * 64, title="이전 대화 근거", uri=uri)
        _, answer = send("디디가 최근 한 말", replace(_CHAT, sources=(source,)))
        assert answer.fallback_reason == "company_api_unsafe_memory_sources"


def test_question_limits_delivery_to_public_messages_and_report_attachment(send):
    question = "지난주 녹화 통계 엑셀로 줘"
    file = AssistantFile(filename="recordings-trend-2026-12-07_2026-12-13.xlsx", content=b"PK\x03\x04")
    report = replace(_CHAT, route="weekly_recordings_summary", files=(file,))
    (call,), answer = send(question, report)
    assert call.kwargs["route_group"] == "question" and answer == report
    for unsafe in (
        replace(_CHAT, files=(file,)),
        replace(_CHAT, messages=(AssistantMessage(body="링크", delivery_scope="requester"),)),
        replace(_CHAT, operation_result={"kind": "activity"}),
        replace(_CHAT, route="device_detail"),
    ):
        _, answer = send(question, unsafe)
        assert answer.outcome == "failed"
