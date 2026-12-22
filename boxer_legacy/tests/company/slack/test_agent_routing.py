"""슬랙 멘션부터 API의 실제 경로 판정까지 검사한다. 외부 API와 발송만 막는다."""

from dataclasses import replace

import pytest

from boxer_company.assistant.contracts import AssistantMessage, build_message_result
from boxer_company.assistant.operations import (
    match_live_device_company_operation_route,
    match_mutation_capable_company_operation_route,
)
from boxer_company.team import context as team_context
from boxer_company_adapter_slack.api.client import _serialize_request
from boxer_company_api.assistant.routing import resolve_effective_turn_route
from boxer_company_api.assistant.schemas import AssistantTurnInput
from tests.company.slack import agent_fixtures
from tests.company.slack.agent_fixtures import (
    AGENT_ANSWER,
    INCIDENT_ANSWER,
    INCIDENT_THREAD,
    REPEATED_QUESTION,
)

send = agent_fixtures.send
_NO_MATCH = build_message_result(
    route="unhandled", outcome="no_evidence", fallback_reason="no_matching_route", body="대상 없음",
)


def test_investigation_requires_operations_but_cannot_start_device_actions(send):
    (call,), _ = send(INCIDENT_THREAD[0][1], INCIDENT_ANSWER)
    request = call.args[0]
    turn = AssistantTurnInput.model_validate(_serialize_request(request, route_group=call.kwargs["route_group"]))
    assert turn.auditContext is not None and turn.agentRoute == INCIDENT_ANSWER.route
    received = turn.to_company_request(request.request_id)
    assert match_live_device_company_operation_route(received) is None
    assert match_mutation_capable_company_operation_route(received) is None
    assert resolve_effective_turn_route(received, client_route_group="natural_language_read").client_hint_mismatch


def test_sync_followup_requires_an_incident_from_the_same_actor(send):
    history = ({"kind": "message", "source": "slack", "author_id": "U1", "text": INCIDENT_THREAD[0][1]},)
    for actor, group, result in (("U1", "operations", INCIDENT_ANSWER), ("U2", "natural_language_read", AGENT_ANSWER)):
        (call,), answer = send("그럼 동기화가 안 된 거야?", result, actor=actor, context=history)
        assert call.kwargs["route_group"] == group
        assert answer == result


@pytest.mark.parametrize(("question", "group", "route"), (
    ("2026-12-03 MB2-X00001에서 81000000000을 스캔한 로그를 분석해줘", "log", "barcode_log_analysis"),
    ("81000000000 2026-12-03 테스트산부인과 3진료실에서 녹화 실패 원인 분석", "failure", "recording_failure_analysis"),
))
def test_explicit_recording_analysis_keeps_the_location_aware_read_route(send, question, group, route):
    expected = build_message_result(route=route, outcome="answered", body="저장 로그 조회")
    (call,), answer = send(question, expected)
    assert call.kwargs["route_group"] == group and answer == expected
    request = call.args[0]
    turn = AssistantTurnInput.model_validate(_serialize_request(request, route_group=group))
    received = turn.to_company_request(request.request_id)
    effective = resolve_effective_turn_route(received, client_route_group=turn.routeGroup)
    assert not effective.client_hint_mismatch and effective.route_group == group
    assert match_live_device_company_operation_route(received) is None


def test_agent_precedes_read_and_falls_back_only_on_validated_miss(send):
    count = build_message_result(route="recordings_filter", outcome="answered", body="집계 결과")
    question = "81000000000 어제 영상 몇 개야?"
    (call,), answer = send(question, AGENT_ANSWER)
    assert call.kwargs["route_group"] == "natural_language_read" and answer == AGENT_ANSWER
    calls, answer = send(question, _NO_MATCH, count)
    assert [c.kwargs["route_group"] for c in calls] == ["natural_language_read", "structured"]
    assert calls[0].args[0].metadata["agent_route"] == AGENT_ANSWER.route
    assert "agent_route" not in calls[1].args[0].metadata
    assert answer == count
    (call,), answer = send("cfg1_barcode_sync_date가 11/26이면 무슨 뜻이야?", AGENT_ANSWER)
    assert call.kwargs["route_group"] == "natural_language_read" and answer == AGENT_ANSWER


def test_stored_question_and_bot_are_not_agent_input(send, monkeypatch):
    monkeypatch.setattr(team_context, "TEAM_MEMBER_PROFILES", ({"name": "테스터", "user_id": "U2"},))
    chat = build_message_result(route="company_freeform", outcome="answered", body="응답")
    (call,), answer = send("테스터가 최근 뭐랬어?", chat)
    assert call.kwargs["route_group"] == "freeform" and answer == chat
    count = build_message_result(route="recordings_filter", outcome="answered", body="집계 결과")
    for options in ({"bot": True}, {"enabled": False}):
        (call,), answer = send("81000000000 어제 영상 몇 개야?", count, **options)
        assert call.kwargs["route_group"] == "structured" and answer == count


@pytest.mark.parametrize(("question", "result", "group"), (
    ("MB2-X00001 장비 정보", "device_detail", "device_detail"),
    ("81000000000 핑크바코드로 등록된 이유는?", "barcode_pink_classification_reason", "operations"),
    ("81000000000 유효성 검사해줘", "barcode_validation_status", "operations"),
    ("81000000000 유저 조회", "app_user_lookup", "operations"),
))
def test_protected_queries_never_use_early_read(send, question, result, group):
    expected = build_message_result(route=result, outcome="answered", body="조회")
    (call,), answer = send(question, expected)
    assert call.kwargs["route_group"] == group and answer == expected


def test_ambiguous_device_detail_or_diagnostic_asks_before_any_probe(send):
    calls, answer = send("MB2-X00001 왜 장비 정보 이상해?")
    assert not calls
    assert "장비 정보" in answer and "진단 시작" in answer


@pytest.mark.parametrize(("question", "response"), (
    ("어제 영상은?", replace(AGENT_ANSWER, operation_result={"kind": "activity"})),
    (REPEATED_QUESTION, replace(INCIDENT_ANSWER, messages=(AssistantMessage(body="링크", delivery_scope="requester"),))),
))
def test_unsafe_agent_result_is_terminal(send, question, response):
    calls, answer = send(question, response)
    assert len(calls) == 1 and answer.outcome == "failed"
    assert answer.fallback_reason == "company_api_unsafe_agent_result"
