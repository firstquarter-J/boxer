"""슬랙 멘션부터 API의 실제 경로 판정까지 검사한다. 외부 API와 발송만 막는다."""

import logging
from dataclasses import replace
from unittest.mock import Mock

import pytest

from boxer_company.assistant.contracts import AssistantMessage, build_message_result
from boxer_company.assistant.operations import (
    match_live_device_company_operation_route,
    match_mutation_capable_company_operation_route,
)
from boxer_company.assistant.transport_contracts import (
    AGENT_READ_ROUTE,
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
)
from boxer_company.config import settings
from boxer_company.team import context as team_context
from boxer_company_adapter_slack.api.client import _serialize_request
from boxer_company_adapter_slack.runtime import app
from boxer_company_api.assistant.routing import resolve_effective_turn_route
from boxer_company_api.assistant.schemas import AssistantTurnInput

_LOGGER = logging.getLogger(__name__)
_INCIDENT = build_message_result(
    route=BARCODE_RECORDING_INVESTIGATION_ROUTE, outcome="answered", body="스캔 당시 판정",
)
_AGENT = build_message_result(route=AGENT_READ_ROUTE, outcome="answered", body="근거 답변")
_NO_MATCH = build_message_result(
    route="unhandled", outcome="no_evidence", fallback_reason="no_matching_route", body="대상 없음",
)
_REPEATED = "제한목록에 등록이 되어있는데 왜 MB2-X00001여기서 녹화가 진행되었냐고요"
# 운영 질문 구조는 유지하고 병원, 장비와 바코드는 합성 값으로 교체한다.
_THREAD = (
    ("U1", ("테스트병원(광명) 3진료실(MB2-X00001) 2026-12-03 81000000000 핑크바코드가 녹화가 "
           "진행되었는데 동기화가 되지 않아서 녹화가 진행된 걸까요?\n\n"
           "MB2-X00001 2026-12-03 로그 확인 시 cfg1_barcode_sync_date”:“2026-11-26 내용이 확인되는데 "
           "11월 26일까지 핑크바코드 동기화가 되었다는 뜻인가요?")),
    ("U1", "81000000000 바코드는 핑크바코드로 MB2-X00001에서 녹화가 진행되면 안되는데 왜 녹화가 진행된걸까요?"),
    ("U1", _REPEATED),
    ("U1", _REPEATED),
    ("U2", "81000000000 바코드가 제한목록에 등록이 되어있는데 왜 MB2-X00001여기서 녹화가 진행되었을까요?"),
    ("U2", "MB2-X00001 장비의 유효성검사가 늦게 적용되었을까?"),
)


@pytest.fixture
def send(monkeypatch):
    monkeypatch.setattr(settings, "AGENT_ENABLED", True)

    def invoke(question, *responses, actor="U1", context=(), enabled=True, bot=False):
        api = Mock()
        api.answer.side_effect = responses
        api.acknowledge_request_log_delivery.return_value = build_message_result(
            route="request_log_delivery", outcome="answered", body="전송 기록",
        )
        render = Mock(return_value=1)
        handler = app.build_mention_handler(
            base_access_runtime=Mock(is_allowed=Mock(return_value=True)),
            company_api_client=api,
            conversation_memory=None,
            natural_language_read_enabled=enabled,
            remote_read_services=app._build_remote_read_service(
                api, _LOGGER, natural_language_read_enabled=enabled,
            ),
            remote_operation_service=app.wrap_company_operations_service(
                None, api, _LOGGER, app.match_company_operation_route, app.company_operation_route_names(),
            ),
            routing=app.MentionRouting(
                handle_hpa=lambda _: False, handle_security_review=lambda _: False,
                is_scanner_patch=app._is_device_scanner_abi_patch_intent,
                needs_file_context=app.needs_device_file_operation_context,
                match_operation=app.match_company_operation_route,
                operation_stage=app.company_operation_legacy_stage,
            ),
            slack=app.MentionSlackIO(
                load_context=lambda *_: tuple(context), load_user_name=lambda *_: "Tester",
                load_permalink=lambda *_: None, render_result=render, render_download=Mock(),
            ),
        )
        reply = Mock()
        handler(
            {"question": question, "text": question, "workspace_id": "T1", "user_id": actor,
             "channel_id": "C1", "thread_ts": "1797300000.000001", "is_bot": bot,
             "current_ts": f"1797300000.{1+len(context):06d}"},
            reply, Mock(), _LOGGER,
        )
        api.answer_with_progress.assert_not_called()
        if reply.called:
            reply.assert_called_once()
            render.assert_not_called()
            api.answer.assert_not_called()
            return [], reply.call_args.args[0]
        render.assert_called_once()
        return api.answer.call_args_list, render.call_args.args[0]

    return invoke


def test_replay_routes_all_six_questions_to_read_only_investigation(send):
    history = []
    for actor, question in _THREAD:
        (call,), answer = send(question, _INCIDENT, actor=actor, context=history)
        assert answer == _INCIDENT
        assert call.kwargs["route_group"] == "operations"
        request = call.args[0]
        turn = AssistantTurnInput.model_validate(_serialize_request(request, route_group="operations"))
        assert turn.auditContext is not None
        assert turn.agentRoute == _INCIDENT.route
        received = turn.to_company_request(request.request_id)
        assert len(received.context_entries) == len(history)
        route = resolve_effective_turn_route(received, client_route_group=turn.routeGroup)
        assert not route.client_hint_mismatch and route.route_group == "operations"
        assert app.match_company_operation_route(received) == _INCIDENT.route
        assert match_live_device_company_operation_route(received) is None
        assert match_mutation_capable_company_operation_route(received) is None
        # 같은 요청을 일반 읽기로 낮추면 API 권한 검증에서 거절되어야 한다.
        assert resolve_effective_turn_route(received, client_route_group="natural_language_read").client_hint_mismatch
        for author, text in ((actor, question), ("UBOT", "다른 번호 82000000000")):
            history.append({"kind": "message", "source": "slack", "author_id": author, "text": text,
                            "created_at": f"1797300000.{1+len(history):06d}"})


def test_sync_followup_requires_an_incident_from_the_same_actor(send):
    history = ({"kind": "message", "source": "slack", "author_id": "U1", "text": _THREAD[0][1]},)
    for actor, group, result in (("U1", "operations", _INCIDENT), ("U2", "natural_language_read", _AGENT)):
        (call,), answer = send("그럼 동기화가 안 된 거야?", result, actor=actor, context=history)
        assert call.kwargs["route_group"] == group
        assert answer == result


@pytest.mark.parametrize("text", ("MB2-X00001", "바코드는 81000000000이야", "12월 3일이요"))
def test_missing_scan_target_can_be_supplied_in_a_reply(send, text):
    history = ({"kind": "message", "source": "slack", "author_id": "U1", "text": _REPEATED},)
    (call,), answer = send(text, _INCIDENT, context=history)
    assert call.kwargs["route_group"] == "operations" and answer == _INCIDENT
    assert call.args[0].context_entries == history


@pytest.mark.parametrize(("question", "group", "route"), (
    ("2026-12-03 MB2-X00001에서 81000000000을 스캔한 로그를 분석해줘", "log", "barcode_log_analysis"),
    ("81000000000 2026-12-03 MB2-X00001에서 녹화 실패 원인 분석", "failure", "recording_failure_analysis"),
    ("81000000000 2026-12-03 병원명 테스트산부인과 병실명 3진료실 로그 분석", "log", "barcode_log_analysis"),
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
    (call,), answer = send(question, _AGENT)
    assert call.kwargs["route_group"] == "natural_language_read" and answer == _AGENT
    calls, answer = send(question, _NO_MATCH, count)
    assert [c.kwargs["route_group"] for c in calls] == ["natural_language_read", "structured"]
    assert calls[0].args[0].metadata["agent_route"] == _AGENT.route
    assert "agent_route" not in calls[1].args[0].metadata
    assert answer == count
    (call,), answer = send("cfg1_barcode_sync_date가 11/26이면 무슨 뜻이야?", _AGENT)
    assert call.kwargs["route_group"] == "natural_language_read" and answer == _AGENT


def test_no_second_agent_attempt_after_unhandled(send):
    probe = build_message_result(
        route="device_diagnostic_followup", outcome="no_evidence",
        fallback_reason="diagnostic_snapshot_missing", body="스냅샷 없음",
    )
    chat = build_message_result(route="company_freeform", outcome="answered", body="응답")
    calls, answer = send("오늘 점심은 뭘 먹지?", _NO_MATCH, probe, chat)
    assert [c.kwargs["route_group"] for c in calls] == ["natural_language_read", "operations", "freeform"]
    assert answer == chat


def test_stored_question_and_bot_are_not_agent_input(send, monkeypatch):
    monkeypatch.setattr(team_context, "TEAM_MEMBER_PROFILES", ({"name": "테스터", "user_id": "U2"},))
    chat = build_message_result(route="company_freeform", outcome="answered", body="응답")
    (call,), answer = send("테스터가 최근 뭐랬어?", chat)
    assert call.kwargs["route_group"] == "freeform" and answer == chat
    count = build_message_result(route="recordings_filter", outcome="answered", body="집계 결과")
    for options in ({"bot": True}, {"enabled": False}):
        (call,), answer = send("81000000000 어제 영상 몇 개야?", count, **options)
        assert call.kwargs["route_group"] == "structured" and answer == count


@pytest.mark.parametrize("question", (
    "81000000000 핑크인데 MB2-X00001에서 녹화가 왜 됐어?",
    "81000000000 제한 목록에 있었다는데 어째서 영상이 찍혔지?",
    "81000000000 환불 바코드가 차단되지 않았어. 이유가 뭘까?",
    "81000000000 핑크바코드인데 MB2-X00001에서 어떻게 촬영이 가능했어?",
    "81000000000 핑크 바코드 차단이 왜 안 됐어?",
    "81000000000 핑크 바코드로 분류됐는데 통과된 이유가 뭐야?",
))
def test_rephrased_unexpected_recording_questions(send, question):
    (call,), answer = send(question, _INCIDENT)
    assert call.kwargs["route_group"] == "operations" and answer == _INCIDENT


@pytest.mark.parametrize(("question", "result", "group"), (
    ("MB2-X00001 장비 정보", "device_detail", "device_detail"),
    ("81000000000 핑크바코드로 등록된 이유는?", "barcode_pink_classification_reason", "operations"),
    ("81000000000 유효성 검사해줘", "barcode_validation_status", "operations"),
    ("81000000000 유효성 검사 실패 이유는?", "barcode_validation_status", "operations"),
    ("81000000000 녹화가 진행 안 됐는데 핑크 맞아?", "barcode_pink_classification_reason", "operations"),
    ("81000000000 핑크인가요? 첫 녹화가 진행된 날짜는?", "barcode_pink_classification_reason", "operations"),
    ("81000000000 스캔했을 때 차단되는 이유가 뭔가요?", "barcode_validation_status", "operations"),
    ("81000000000 첫 녹화가 된 이후 왜 핑크로 분류됐어?", "barcode_pink_classification_reason", "operations"),
    ("81000000000 유저 조회", "app_user_lookup", "operations"),
    ("MB2-X00001 PM2 상태 확인", "device_pm2_probe", "operations"),
))
def test_protected_queries_never_use_early_read(send, question, result, group):
    expected = build_message_result(route=result, outcome="answered", body="조회")
    (call,), answer = send(question, expected)
    assert call.kwargs["route_group"] == group and answer == expected


def test_disabled_flag_preserves_existing_routing(send, monkeypatch):
    monkeypatch.setattr(settings, "AGENT_ENABLED", False)
    legacy = build_message_result(route="barcode_pink_classification_reason", outcome="answered", body="조회")
    (call,), answer = send(_THREAD[1][1], legacy)
    assert call.kwargs["route_group"] == "operations" and answer == legacy
    assert "agent_route" not in call.args[0].metadata


@pytest.mark.parametrize("question", ("MB2-X00001 왜 장비 정보 이상해?", "MB2-X00001 네트워크 상태 왜 이상해?"))
def test_ambiguous_device_detail_or_diagnostic_asks_before_any_probe(send, question):
    calls, answer = send(question)
    assert not calls
    assert "장비 정보" in answer and "진단 시작" in answer


def test_legacy_answer_cannot_satisfy_an_agent_read(send):
    old = build_message_result(route="barcode_video_count", outcome="answered", body="집계")
    calls, result = send("81000000000 어제 영상 몇 개야?", old)
    assert len(calls) == 1 and result.outcome == "failed"
    assert result.fallback_reason == "company_api_route_mismatch"


@pytest.mark.parametrize(("question", "response"), (
    ("어제 영상은?", replace(_AGENT, messages=(_AGENT.messages[0], AssistantMessage(body="추가 전송")))),
    ("어제 영상은?", replace(_AGENT, operation_result={"kind": "activity"})),
    (_REPEATED, replace(_INCIDENT, messages=(AssistantMessage(body="링크", delivery_scope="requester"),))),
))
def test_unsafe_agent_result_is_terminal(send, question, response):
    calls, answer = send(question, response)
    assert len(calls) == 1 and answer.outcome == "failed"
    assert answer.fallback_reason == "company_api_unsafe_agent_result"
