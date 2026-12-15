"""허용된 도구와 같은 사람의 연속 대화만 조사 루프에 전달한다."""

import logging
from dataclasses import replace
from unittest.mock import Mock, call

import pytest

from boxer.answering import AnswerResult
from boxer_company.assistant.agent.context import ScanTarget, scan_target
from boxer_company.assistant.agent.loop import ReadAgent
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    build_message_result,
)


def _agent(*steps):
    engine = Mock()
    engine.answer.side_effect = [AnswerResult(text, "claude", True) for text in steps]
    return ReadAgent(engine, logging.getLogger(__name__))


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
    return build_message_result(route="tool", outcome=outcome, body=text)


@pytest.mark.parametrize(
    "raw",
    [
        "not-json",
        '{"action":"read","tools":["device_power_off"]}',
        '{"action":"read","tools":["video_count","scan_validation"]}',
        '{"action":"read","tools":["video_count"],"barcode":"81000000000"}',
        '{"action":"read","tools":["video_count","video_count"]}',
        '{"action":"read","action":"inspect","tools":["video_count"]}',
        '{"action":"inspect","tools":[]}',
        '{"action":"finish","tools":[]}',
        '{"action":"unhandled","tools":["video_count"]}',
        '{"action":"read","tools":[{}]}',
        '{"action":"read","tools":["video_count","last_recorded_at","playbook","device_count"]}',
    ],
)
def test_reject_whole_invalid_plan_before_dispatch(raw):
    execute = Mock()
    response = _agent(raw).run(_request(), execute)
    assert response.outcome == "failed" and response.fallback_reason == "invalid_output"
    execute.assert_not_called()


def test_observe_then_query_no_cross_user_disclosure_or_duplicate_calls():
    agent = _agent(
        '{"action":"inspect","tools":["video_count"]}',
        '{"action":"inspect","tools":["last_recorded_at"]}',
        '{"action":"finish","tools":[]}',
    )
    request = _request(
        "81000000000 몇 개야? 마지막은?",
        ("OTHER", "남의 대화"),
        ("U1", "MB2-X00001 스캔"),
    )
    execute = Mock(side_effect=[_result("81000000000 영상 5건"), _result("15시")])
    result = agent.run(request, execute)
    assert (
        result.outcome == "answered"
        and "5건" in result.messages[0].body
        and "15시" in result.messages[0].body
    )
    assert execute.call_args_list == [call("video_count"), call("last_recorded_at")]
    calls = agent.engine.answer.call_args_list
    assert calls[0].args[0].evidence["observations"] == {}
    assert "5건" in calls[1].args[0].evidence["observations"]["video_count"]
    assert all(
        value not in str(calls) for value in ("81000000000", "MB2-X00001", "남의 대화")
    )


@pytest.mark.parametrize(
    "mutation",
    [
        {"tenant_id": "another"},
        {"actor_id": "U2"},
        {"conversation_id": "different"},
        {"metadata": {"channel_id": "C2"}},
        {"channel": "api"},
    ],
)
def test_plan_history_is_scoped_and_expires(monkeypatch, mutation):
    clock = Mock(return_value=5)
    monkeypatch.setattr("boxer_company.assistant.agent.context.monotonic", clock)
    agent = _agent(*['{"action":"read","tools":["video_count"]}'] * 4)
    first = _request("81000000000 영상 수")
    second = _request("어제는?", ("U1", first.question))
    execute = Mock(return_value=_result("4건"))
    agent.run(first, execute)
    for req in (second, replace(second, **mutation)):
        agent.run(req, execute)
    clock.return_value = 910
    agent.run(second, execute)
    calls = agent.engine.answer.call_args_list
    assert calls[1].args[0].evidence["previous_tools"] == ("video_count",)
    assert all("previous_tools" not in c.args[0].evidence for c in calls[2:])


def test_repeated_tool_preserves_first_result_without_retry():
    agent = _agent(*['{"action":"inspect","tools":["video_count"]}'] * 2)
    execute = Mock(return_value=_result("2건"))
    result = agent.run(_request(), execute)
    execute.assert_called_once_with("video_count")
    assert (
        result.fallback_reason == "invalid_output" and "2건" in result.messages[0].body
    )


def test_cannot_promote_private_result_into_chat():
    private = _result("공개 금지")
    execute = Mock(
        return_value=replace(
            private,
            messages=(replace(private.messages[0], delivery_scope="requester"),),
        )
    )
    result = _agent('{"action":"read","tools":["video_count","playbook"]}').run(
        _request(), execute
    )
    assert result.outcome == "denied" and "공개 금지" not in result.messages[0].body
    execute.assert_called_once()


def test_partial_answer_and_question_stay_within_single_message():
    execute = Mock(
        side_effect=[_result("근거" * 22000), _result("어떤 날짜야?", "needs_input")]
    )
    result = _agent('{"action":"read","tools":["video_count","last_recorded_at"]}').run(
        _request(), execute
    )
    assert result.outcome == "needs_input"
    assert (
        len(result.messages[0].body) < 30000
        and "일부 생략" in result.messages[0].body
        and "어떤 날짜야?" in result.messages[0].body
    )


def test_followup_guide_and_unknown_question():
    agent = _agent(
        '{"action":"read","tools":["playback_guide"]}',
        '{"action":"unhandled","tools":[]}',
    )
    execute = Mock(return_value=_result("가이드"))
    agent.run(_request("앱에서요", ("U1", "영상이 안 떠요")), execute)
    assert (
        agent.engine.answer.call_args.args[0].evidence["previous_same_actor_message"]
        == "영상이 안 떠요"
    )
    assert agent.run(_request("안녕"), execute) is None
    execute.assert_called_once_with("playback_guide")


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


@pytest.mark.parametrize(
    "previous",
    ("다음 인사 평가 일정이 어떻게 돼?", "DB 조회 SELECT '녹화'"),
)
def test_does_not_share_unrelated_or_privileged_same_actor_messages(previous):
    agent = _agent('{"action":"read","tools":["video_count"]}')
    agent.run(_request("어제는?", ("U1", previous)), Mock(return_value=_result("1건")))
    assert (
        "previous_same_actor_message"
        not in agent.engine.answer.call_args.args[0].evidence
    )
    assert previous not in str(agent.engine.answer.call_args)


def test_recording_followup_without_cached_plan():
    agent = _agent('{"action":"read","tools":["video_count"]}')
    agent.run(
        _request("어제는?", ("U1", "81000000000 영상이 총 몇 개야?")),
        Mock(return_value=_result("1건")),
    )
    assert (
        agent.engine.answer.call_args.args[0].evidence["previous_same_actor_message"]
        == "[바코드] 영상이 총 몇 개야?"
    )
