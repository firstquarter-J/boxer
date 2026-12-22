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
        "어제부터",
        "2026-02-30",
        "2026-11-19 혹은 2026-11-20",
    ],
)
def test_unresolved_date_does_not_default_to_an_unbounded_count(condition):
    interpreter, _ = _interpreter('{"intent":"video_count"}')
    result = interpreter.interpret(_request(f"23456789012 {condition} 영상 몇 개?"))
    assert result and result.intent == "clarify" and result.used_llm
    assert result.clarification and "날짜" in result.clarification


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
