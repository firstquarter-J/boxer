from datetime import date
from unittest.mock import Mock

import pytest

from boxer.answering import AnswerEngine, AnswerResult
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.natural_language_read import (
    NaturalLanguageReadDecision,
    NaturalLanguageReadInterpreter,
)


def _request(question, *entries, metadata=None):
    return CompanyAssistantRequest(
        "request",
        "workspace",
        "author",
        "slack",
        "thread",
        question,
        "ko",
        context_entries=entries,
        metadata=metadata or {},
    )


def _entry(text, *, author="author", created_at="1795248000.000001"):
    return {
        "kind": "message",
        "source": "slack",
        "author_id": author,
        "text": text,
        "created_at": created_at,
    }


def _interpreter(output):
    engine = Mock(spec=AnswerEngine)
    engine.answer.return_value = AnswerResult(output, "claude", True)
    return NaturalLanguageReadInterpreter(engine), engine


def test_followup_does_not_reinterpret_a_previous_yearless_date(monkeypatch):
    interpreter, _ = _interpreter('{"intent":"recorded_on_date"}')
    monkeypatch.setattr(
        "boxer_company.assistant.natural_language_read._current_local_date",
        lambda: date(2027, 1, 1),
    )

    result = interpreter.interpret(
        _request(
            "그럼 이걸로 찍혔어?",
            _entry("23456789012 12월 31일 녹화됐어?", created_at="1798675200.000001"),
        )
    )

    assert result and result.intent == "clarify"
    assert result.target_date is None


@pytest.mark.parametrize(
    "condition",
    [
        "최근 3일",
        "일주일 전",
        "26년",
        "어제부터",
        "2026-02-30",
        "2026-11-19 혹은 2026-11-20",
        "어제 12:00에",
        "12/1-3",
        "12/1,2",
    ],
)
def test_unresolved_date_does_not_default_to_an_unbounded_count(condition):
    interpreter, _ = _interpreter('{"intent":"video_count"}')
    result = interpreter.interpret(_request(f"23456789012 {condition} 영상 몇 개?"))
    assert result and result.intent == "clarify" and result.used_llm
    assert result.clarification and "날짜" in result.clarification


def test_log_event_order_does_not_change_the_requested_day():
    interpreter, _ = _interpreter("")

    def analyze(conditions):
        return interpreter.interpret(
            _request(f"23456789012 {conditions} 로그 순서대로 보여줘"), selected_intent="barcode_log_analysis",
        )

    day = NaturalLanguageReadDecision("barcode_log_analysis", "23456789012", date(2026, 12, 18))
    assert analyze("2026-12-18 스캔 이후") == day
    assert interpreter.interpret(
        _request("그날 스캔 이후 로그 보여줘", _entry("23456789012 2026-12-18 녹화 건수 알려줘")),
        selected_intent="barcode_log_analysis",
    ) == day
    # 날짜에 붙은 범위를 버리거나 날짜 없는 질문을 기본 여러 날로 넓히지 않는다.
    assert analyze("2026-12-18 이후 스캔").intent == "clarify"
    assert analyze("스캔 이후").intent == "clarify"


def test_same_day_requires_one_day_for_the_same_barcode():
    interpreter, _ = _interpreter('{"intent":"video_count"}')
    previous = _entry("23456789012 2026-12-03 녹화 몇 개?")
    question = "그날 녹화 개수 알려줘"
    assert interpreter.interpret(_request(question, previous)) == NaturalLanguageReadDecision(
        "video_count", "23456789012", date(2026, 12, 3)
    )
    changed = _request(f"34567890123 {question}", previous)
    period = _request(question, _entry("23456789012 어제부터 오늘까지 몇 개 녹화했어?"))
    for request in (changed, period):
        assert interpreter.interpret(request).intent == "clarify"


def test_followup_keeps_the_status_condition_for_the_selected_skill():
    # 보충한 번호는 실패 분석에 쓸 수 있지만 실패 건수만 집계할 수는 없다.
    interpreter, _ = _interpreter("")
    previous = _entry("업로드 실패한 영상 몇 개야?")
    request = _request("23456789012은?", previous)
    assert interpreter.interpret(request, selected_intent="video_count").intent == "clarify"
    analysis = interpreter.interpret(request, selected_intent="recording_failure_analysis")
    assert analysis.intent == "recording_failure_analysis" and analysis.barcode == "23456789012"
    followup = _request("그럼 몇 건?", previous, _entry(request.question))
    assert interpreter.interpret(followup, selected_intent="video_count").intent == "clarify"
    total = _request("그럼 전체 기록은 몇 개야?", previous, _entry(request.question))
    assert interpreter.interpret(total, selected_intent="video_count") == NaturalLanguageReadDecision(
        "video_count", "23456789012",
    )


def test_count_then_date_then_cause_uses_the_date_at_the_time_of_the_followup(monkeypatch):
    monkeypatch.setattr(
        "boxer_company.assistant.natural_language_read._current_local_date",
        lambda: date(2026, 11, 25),
    )
    anchor = _entry("23456789012 영상 몇 개야?")
    count, _ = _interpreter('{"intent":"video_count"}')
    assert count.interpret(_request("어제는?", anchor)) == NaturalLanguageReadDecision(
        "video_count", "23456789012", date(2026, 11, 24)
    )
    # 2026-11-21 자정 이후 한국에서 '어제'라고 한 발화가 기준이다.
    followup = _entry("어제는?", created_at="1795248000.000001")
    cause, engine = _interpreter('{"intent":"recording_failure_analysis"}')
    result = cause.interpret(_request(
        "왜 이렇게 적어?", anchor, _entry("34567890123 녹화 실패", author="other"), followup,
    ))
    assert result == NaturalLanguageReadDecision(
        "recording_failure_analysis", "23456789012", date(2026, 11, 20)
    )
    assert engine.answer.call_args.args[0].evidence["previous_same_actor_message"] == (
        "[바코드] 영상 몇 개야?\n어제는?"
    )


def test_multiple_barcodes_do_not_select_the_first_identifier():
    interpreter, _ = _interpreter('{"intent":"video_count"}')
    result = interpreter.interpret(
        _request("23456789012 아니면 34567890123 영상 몇 개?")
    )
    assert result and result.intent == "clarify" and not result.barcode
