"""슬랙에서 일반 질문과 별도 권한이 필요한 요청의 전달 경계를 검증한다."""

from dataclasses import replace

import pytest

from boxer_company.assistant.contracts import AssistantMessage, build_message_result
from boxer_company.assistant.transport_contracts import (
    MAX_CONTEXT_CHARS,
    MAX_CONTEXT_ENTRIES,
    MAX_OPERATION_CONTEXT_CHARS,
)
from boxer_company.team import context as team_context
from boxer_company_adapter_slack.api.client import _serialize_request
from tests.company.slack import agent_fixtures
from tests.company.slack.agent_fixtures import (
    AGENT_ANSWER,
    INCIDENT_ANSWER,
    INCIDENT_HISTORY,
    REPEATED_QUESTION,
)

send = agent_fixtures.send


def test_sync_followup_requires_an_incident_from_the_same_actor(send):
    for actor, group, result in (("U1", "operations", INCIDENT_ANSWER), ("U2", "question", AGENT_ANSWER)):
        (call,), answer = send("그럼 동기화가 안 된 거야?", result, actor=actor, context=INCIDENT_HISTORY)
        assert call.kwargs["route_group"] == group
        assert answer == result


def test_stored_question_uses_api_but_bot_and_disabled_keep_legacy_route(send, monkeypatch):
    monkeypatch.setattr(team_context, "TEAM_MEMBER_PROFILES", ({"name": "테스터", "user_id": "U2"},))
    chat = build_message_result(route="company_freeform", outcome="answered", body="응답")
    (call,), answer = send("테스터가 최근 뭐랬어?", chat, context=INCIDENT_HISTORY)
    assert call.kwargs["route_group"] == "question" and answer == chat
    assert not call.args[0].context_entries
    count = build_message_result(route="recordings_filter", outcome="answered", body="집계 결과")
    for options in ({"bot": True}, {"enabled": False}):
        (call,), answer = send("81000000000 어제 영상 몇 개야?", count, **options)
        assert call.kwargs["route_group"] == "structured" and answer == count


@pytest.mark.parametrize("question", ("이 장비 접속이 왜 안 돼?", "이거 왜 그래?"))
def test_question_preserves_whole_root_and_latest_reply_within_both_limits(send, question):
    root = {"created_at": "1797300000.000001", "text": "예시병원 / 2진료실"}
    replies = [
        {"created_at": f"1797300000.{i:06d}", "text": f"{i} " + "가" * 500}
        for i in range(2, MAX_CONTEXT_ENTRIES + 2)
    ]
    (call,), _ = send(question, AGENT_ANSWER, context=[root, *replies])
    sent = _serialize_request(call.args[0], route_group="question")["contextEntries"]
    assert sent[0]["text"] == root["text"] and sent[-1]["text"] == replies[-1]["text"]
    assert len(sent) <= MAX_CONTEXT_ENTRIES and sum(len(entry["text"]) for entry in sent) <= MAX_CONTEXT_CHARS


def test_question_does_not_use_a_partial_root_to_select_one_device(send):
    # 잘린 원글에 두 번째 진료실만 누락되면 첫 위치가 유일한 후보로 보이게 된다.
    root = {"kind": "message", "source": "slack", "created_at": "1797300000.000001",
            "text": "예시병원 / 2진료실 " + "가" * MAX_CONTEXT_CHARS + " / 3진료실"}
    reply = {**root, "created_at": "1797300000.000002", "text": "SSH 접속 실패"}
    (call,), _ = send("이 장비 연결 상태 알려줘", AGENT_ANSWER, context=(root, reply))
    payload = _serialize_request(call.args[0], route_group="question")
    assert [entry["text"] for entry in payload["contextEntries"]] == [reply["text"]]


def test_file_followup_never_transmits_a_barcode_without_its_device(send):
    # 다른 사람의 댓글을 함께 보내면 바코드 길이만 남아 장비 조건이 잘릴 수 있다.
    previous = {"author_id": "U1", "created_at": "1797300000.000001", "text": "81000000000 MB2-X00001"}
    reply = {"author_id": "U2", "created_at": "1797300000.000002", "text": "가" * (MAX_OPERATION_CONTEXT_CHARS - 11)}
    result = build_message_result(route="device_file_download", outcome="needs_input", body="대상 확인")
    (call,), _ = send("2026-12-18 영상다운", result, context=(previous, reply))
    sent = _serialize_request(call.args[0], route_group="operations")["contextEntries"]
    assert [entry["text"] for entry in sent] == [previous["text"]]


@pytest.mark.parametrize(("question", "result", "group"), (
    ("MB2-X00001 장비 정보", "device_detail", "device_detail"),
    ("가상병원에 등록된 장비 목록 알려줘", "devices_filter", "device_detail"),
    ("MB2-X00001 원격 접속 ping 확인", "device_remote_access_probe", "operations"),
    ("MB2-X00001 장비 상태", "device_status_probe", "operations"),
    ("MB2-X00001 진단 시작", "device_diagnostic_snapshot", "operations"),
    ("81000000000 핑크바코드로 등록된 이유는?", "barcode_pink_classification_reason", "operations"),
    ("81000000000 유효성 검사해줘", "barcode_validation_status", "operations"),
    ("81000000000 유저 조회", "app_user_lookup", "operations"),
))
def test_protected_queries_never_use_early_read(send, question, result, group):
    expected = build_message_result(route=result, outcome="answered", body="조회")
    (call,), answer = send(question, expected)
    assert call.kwargs["route_group"] == group and answer == expected


@pytest.mark.parametrize("question", (
    "MB2-X00001 왜 장비 정보 이상해?",
    "mommybox-v2 전원 꺼",
    "<@UOTHER> MB2-X00001 스캐너 패치",
))
def test_only_an_unambiguous_command_can_enter_device_operations(send, question):
    (call,), answer = send(question, AGENT_ANSWER)
    assert call.kwargs["route_group"] == "question" and answer == AGENT_ANSWER


@pytest.mark.parametrize(("question", "options"), (
    ("MB2-X00001 ping은 되는데 SSH 왜 안 돼?", {"bot": True}),
    ("MB2-X00001 PING 실패할 때 장비 상태는?", {"enabled": False}),
))
def test_legacy_ping_symptom_cannot_start_a_probe(send, question, options):
    calls, answer = send(question, **options)
    assert not calls and "원격 접속 ping 확인" in answer


@pytest.mark.parametrize(("question", "response"), (
    ("어제 영상은?", replace(AGENT_ANSWER, operation_result={"kind": "activity"})),
    (REPEATED_QUESTION, replace(INCIDENT_ANSWER, messages=(AssistantMessage(body="링크", delivery_scope="requester"),))),
))
def test_unsafe_agent_result_is_terminal(send, question, response):
    calls, answer = send(question, response)
    assert len(calls) == 1 and answer.outcome == "failed"
    assert answer.fallback_reason == "company_api_unsafe_agent_result"
