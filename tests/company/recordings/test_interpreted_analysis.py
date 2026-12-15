from datetime import date
from unittest.mock import Mock, patch

import pytest

from boxer.answering import AnswerResult
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.runtime import (
    CompanyAssistantRuntime,
    CompanyAssistantRuntimeDeps,
)
from boxer_company.recordings import barcode_log_route, failure_route

BARCODE = "12345678910"


def _turn(question, *, live=False, metadata=None, previous_day=""):
    loader = Mock(
        return_value={
            "summary": {"recordingCount": 1},
            "rows": [{"deviceSeq": 7}],
        }
    )
    runtime = CompanyAssistantRuntime(
        CompanyAssistantRuntimeDeps(
            answer_engine=Mock(provider="claude"),
            provider_ready=lambda: False,
            get_s3_client=lambda: "mock-s3",
            recordings_loader=loader,
            s3_query_enabled=lambda: True,
            db_configured=lambda: True,
            log_analysis_live_enrichment_enabled=live,
        )
    )
    request = CompanyAssistantRequest(
        request_id="test",
        tenant_id="company",
        actor_id="member",
        channel="slack",
        conversation_id="thread",
        question=question,
        locale="ko",
        metadata=metadata or {},
        context_entries=(
            {
                "kind": "message",
                "source": "slack",
                "author_id": "member",
                "text": f"{BARCODE} {previous_day} 영상이 몇 건이야?",
            },
        ),
    )
    return runtime.start_turn(request), loader


@pytest.mark.parametrize(
    ("stage", "module", "analyzer", "question"),
    [
        ("failure", failure_route, "_analyze_barcode_log_errors", "왜 이렇게 적어?"),
        (
            "log",
            barcode_log_route,
            "_analyze_barcode_log_scan_events",
            "그럼 스캔 기록도 찾아줘",
        ),
    ],
)
def test_interpreted_analysis_uses_confirmed_day_and_existing_db_s3_analyzers(
    stage,
    module,
    analyzer,
    question,
):
    # 스레드에서 검증한 일자가 전송 메타데이터나 질문의 짧은 표현보다 우선한다.
    turn, loader = _turn(
        question, metadata={"logDate": "2026-02-01"}, previous_day="2026-12-10"
    )
    route = turn.routes_for_stage(stage)[0]
    engine = Mock()
    engine.answer.return_value = AnswerResult(
        text=f'{{"intent":"{route.name}"}}', provider="ollama", used_llm=True
    )
    with patch.object(module, analyzer, return_value=("분석 결과", {})) as analyze:
        result = turn.answer_natural_language_read(turn.request, engine)
    assert result.route == route.name
    assert result.outcome == "answered"
    assert result.used_llm
    engine.answer.assert_called_once()
    assert BARCODE not in str(engine.answer.call_args.args[0].evidence)
    loader.assert_called_once_with(BARCODE)
    assert analyze.call_args.args == ("mock-s3", BARCODE, "2026-12-10")
    assert analyze.call_args.kwargs["include_live_enrichment"] is False


@pytest.mark.parametrize(
    ("stage", "barcode", "live"),
    [("failure", "10987654321", False), ("log", BARCODE, True)],
)
def test_interpreted_analysis_rejects_scope_changes_before_lookup(stage, barcode, live):
    turn, loader = _turn("왜 누락됐어?", live=live)
    route = turn.routes_for_stage(stage)[0]
    result = route.answer_interpreted_analysis(
        turn.request, barcode, date(2026, 12, 10)
    )
    assert result.outcome == "denied"
    loader.assert_not_called()
