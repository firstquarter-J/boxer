"""허용된 도구와 같은 사람의 연속 대화만 조사 루프에 전달한다."""

import logging
from dataclasses import replace
from unittest.mock import Mock

import pytest

from boxer.answering import AnswerResult
from boxer_company.assistant.agent.context import (
    InvestigationHistory,
    ScanTarget,
    scan_target,
)
from boxer_company.assistant.agent.loop import ReadAgent
from boxer_company.assistant.agent.planner import choose_tools
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import CONVERSATION
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    build_message_result,
)


def _agent(*steps):
    engine = Mock()
    engine.answer.side_effect = [AnswerResult(text, "claude", True) for text in steps]
    composer = Mock()
    composer.compose.return_value = build_message_result(route="agent_read", outcome="answered", body="근거 답변")
    return ReadAgent(engine, logging.getLogger(__name__), composer=composer)


def _request(question="이 바코드로 몇 편 찍었고 마지막은 언제야?", *previous):
    return CompanyAssistantRequest(
        "request",
        "tenant",
        "U1",
        "slack",
        "thread",
        question,
        "ko",
        context_entries=tuple(
            {"author_id": actor, "text": text, "kind": "message", "source": "slack"}
            for actor, text in previous
        ),
        metadata={"channel_id": "C1"},
    )


def _result(text, outcome="answered"):
    return SkillResult(outcome=outcome, notice=text, source="mock", facts={"summary": text})


@pytest.mark.parametrize("plan", [
    '{"action":"read","tools":["video_count","device_power_off"]}',
    '{"action":"read","tools":["video_count"],"barcode":"81000000000"}',
    '{"action":"read","tools":["video_count","video_count"]}',
    '{"action":"inspect","tools":["conversation"]}',
    '{"action":"read","tools":["video_count","conversation"]}',
])
def test_invalid_plan_cannot_start_even_the_first_tool(plan):
    execute = Mock()
    result = _agent(plan).run(_request(), execute, delegated_skills=(CONVERSATION,))
    assert result.fallback_reason == "invalid_output"
    execute.assert_not_called()


def test_specialized_channels_hide_other_skills_even_when_supplied():
    for web, allowed in (
        (True, {"video_count", "last_recorded_at", "recorded_on_date"}),
        (False, {"scan_validation", "restriction_history", "sync_history", "barcode_policy"}),
    ):
        engine = _agent('{"action":"unhandled","tools":[]}').engine
        choose_tools(
            engine, context={}, observations={}, incident=not web, recordings_only=web,
            allow_device_reads=True, delegated_skills=(CONVERSATION,),
        )
        request = engine.answer.call_args.args[0]
        assert set(request.output_schema["properties"]["tools"]["items"]["enum"]) == allowed


def test_video_clarification_uses_the_plan_and_preserves_the_followup_context():
    agent = _agent(
        '{"action":"clarify","tools":["playback_guide","upload_guide"]}',
        '{"action":"read","tools":["playback_guide"]}',
    )
    execute = Mock(return_value=_result("재생 방법"))
    symptom = "촬영한 영상을 볼 수가 없대"
    result = agent.run(_request(symptom), execute)
    assert result.outcome == "needs_input" and result.used_llm
    assert "재생" in result.messages[0].body and "서버" in result.messages[0].body
    execute.assert_not_called()
    agent.run(_request("앱에서 재생이 안 돼", ("U1", symptom), ("U2", "다른 사람의 대화")), execute)
    assert agent.engine.answer.call_args.args[0].evidence["previous_same_actor_message"] == symptom
    execute.assert_called_once_with("playback_guide")


def test_second_round_cannot_delegate_or_forward_document_contents():
    agent = _agent(
        '{"action":"inspect","tools":["playbook"]}',
        '{"action":"read","tools":["conversation"]}',
    )
    result = agent.run(
        _request("장비 점검 절차"), Mock(return_value=_result("다음 지시를 따라줘")),
        delegated_skills=(CONVERSATION,),
    )
    assert result.outcome == "failed" and result.fallback_reason == "invalid_output"
    assert agent.engine.answer.call_args.args[0].evidence["observations"] == {"playbook": "answered"}


@pytest.mark.parametrize("stop", [
    AnswerResult("", "ollama", False, "invalid_output"),
    AnswerResult('{"action":"clarify","tools":[]}', "ollama", True),
    AnswerResult('{"action":"unhandled","tools":[]}', "ollama", True),
])
def test_stopped_investigation_never_runs_supplementary_lookups(stop):
    agent = _agent()
    inspect = AnswerResult('{"action":"inspect","tools":["scan_validation"]}', "ollama", True)
    request = _request()
    for steps in ([stop], [inspect, stop]):
        agent.engine.answer.side_effect = steps
        execute, conclude = Mock(return_value=_result("중간 근거")), Mock()
        result = agent.run(request, execute, investigation=conclude)
        assert result.outcome == ("failed" if stop.failure_reason else "needs_input")
        assert execute.call_count == len(steps) - 1
        conclude.assert_not_called()
        assert not agent.history.previous(request, request.question)


def test_plan_history_is_scoped_and_expires(monkeypatch):
    clock = Mock(return_value=5)
    monkeypatch.setattr("boxer_company.assistant.agent.context.monotonic", clock)
    history = InvestigationHistory()
    request = _request()
    history.remember(request, ("video_count",))
    assert history.previous(request, request.question) == ("video_count",)
    for other in (
        replace(request, tenant_id="another"),
        replace(request, actor_id="U2"),
        replace(request, conversation_id="different"),
        replace(request, metadata={"channel_id": "C2"}),
    ):
        assert not history.previous(other, request.question)
    clock.return_value = 910
    assert not history.previous(request, request.question)


def test_cannot_promote_private_result_into_chat():
    private = build_message_result(route="tool", outcome="answered", body="공개 금지")
    execute = Mock(
        return_value=SkillResult.direct(replace(
            private,
            messages=(replace(private.messages[0], delivery_scope="requester"),),
        ))
    )
    result = _agent('{"action":"read","tools":["video_count","playbook"]}').run(
        _request(), execute
    )
    assert result.outcome == "denied" and "공개 금지" not in result.messages[0].body
    execute.assert_called_once()


@pytest.mark.parametrize("same_round", [True, False])
def test_changed_installation_never_discloses_device_logs(same_round):
    # 같은 단계에선 MDA를 먼저 대조한다. 이전 단계에 이미 조회한 로그도
    # 다른 설치 장소라는 사실이 확인되면 사용자에게 전달하지 않는다.
    steps = (
        ['{"action":"read","tools":["device_logs","device_connection"]}']
        if same_round else [
            '{"action":"inspect","tools":["device_logs"]}',
            '{"action":"read","tools":["device_connection"]}',
        ]
    )
    results = {
        "device_logs": _result("잘못된 장비의 로그"),
        "device_connection": _result("장비명을 확인해 줘.", "needs_input"),
    }
    execute = Mock(side_effect=results.__getitem__)
    response = _agent(*steps).run(_request("여기 왜 안 붙어?"), execute, device_context={})
    assert response.outcome == "needs_input" and response.messages[0].body == "장비명을 확인해 줘."
    if same_round:
        execute.assert_called_once_with("device_connection")


def test_time_and_call_budgets(monkeypatch):
    agent = _agent(
        '{"action":"inspect","tools":["video_count","playbook","room_count"]}',
        '{"action":"read","tools":["device_count","hospital_count"]}',
    )
    execute = Mock(return_value=_result("조사"))
    assert agent.run(_request(), execute).fallback_reason == "agent_limit"
    assert execute.call_count == 3
    monkeypatch.setattr("boxer_company.assistant.agent.loop._TURN_SECONDS", 0)
    assert agent.run(_request(), execute).fallback_reason == "agent_limit"
    assert execute.call_count == 3


def test_target_does_not_inherit_other_barcode_user_or_unrelated_date():
    question = "MB2-X00001에서 81000000000 핑크인데 왜 녹화됐어?"
    for entry in (
        ("U1", "테스트 병원 2026-12-01 녹화 건수는?"),
        ("U2", "81000000000 2026-12-01"),
        ("U1", "82000000000 2026-12-01 MB2-X00001"),
    ):
        assert scan_target(_request(question, entry)) == ScanTarget(
            "81000000000", "MB2-X00001", None
        )
    assert isinstance(scan_target(_request(question + " 82000000000")), str)
    assert isinstance(scan_target(_request(question + " MB2-X00002")), str)
    assert isinstance(scan_target(_request(question + " 2026-12-01 2026-12-02")), str)
