from datetime import date
from unittest.mock import Mock, patch

import pytest

from boxer.answering import AnswerResult
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.runtime import (
    CompanyAssistantRuntime,
    CompanyAssistantRuntimeDeps,
)
from boxer_company.config import settings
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
        (
            "log",
            barcode_log_route,
            "_analyze_barcode_log_errors",
            "그럼 오류 내역도 찾아줘",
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
    ("stage", "module"), [("failure", failure_route), ("log", barcode_log_route)]
)
def test_interpreted_analysis_without_day_obeys_fixed_window(stage, module):
    turn, _ = _turn("어디서 누락된 걸까?", metadata={"logDate": "2026-02-01"})
    route = turn.routes_for_stage(stage)[0]
    with patch.object(
        module, "_analyze_barcode_log_phase1_window", return_value=("분석", {})
    ) as analyze:
        result = route.answer_interpreted_analysis(turn.request, BARCODE, None)
    assert result.outcome == "answered"
    assert analyze.call_args.kwargs["max_days"] == settings.LOG_PHASE1_MAX_DAYS
    assert analyze.call_args.kwargs["include_live_enrichment"] is False


@pytest.mark.parametrize("stage", ["failure", "log"])
@pytest.mark.parametrize(
    ("barcode", "live"),
    [
        ("10987654321", False),
        (BARCODE, True),
    ],
)
def test_interpreted_analysis_rejects_scope_changes_before_lookup(stage, barcode, live):
    turn, loader = _turn("왜 누락됐어?", live=live)
    route = turn.routes_for_stage(stage)[0]
    result = route.answer_interpreted_analysis(
        turn.request, barcode, date(2026, 12, 10)
    )
    assert result.outcome == "denied"
    loader.assert_not_called()


@pytest.mark.parametrize("stage", ["failure", "log"])
@pytest.mark.parametrize(
    ("condition", "metadata"),
    [
        ("가상병원에서", {}),
        ("deviceSeq=12", {}),
        ("세션 2에서", {}),
        ("최근", {}),
        ("", {"deviceName": "MB2-T00001"}),
    ],
)
def test_interpreted_analysis_does_not_drop_an_unapplied_filter(
    stage, condition, metadata
):
    turn, loader = _turn(f"그럼 {condition} 왜 누락됐어?", metadata=metadata)
    route = turn.routes_for_stage(stage)[0]
    result = route.answer_interpreted_analysis(turn.request, BARCODE, None)
    assert result.outcome == "needs_input"
    loader.assert_not_called()


def test_interpreted_failure_does_not_use_unverified_session_metadata():
    turn, _ = _turn("왜 이렇게 적어?", metadata={"selector": "세션 2"})
    route = turn.routes_for_stage("failure")[0]
    with (
        patch.object(
            failure_route, "_analyze_barcode_log_errors", return_value=("분석", {})
        ),
        patch.object(
            failure_route,
            "_narrow_recording_failure_analysis_evidence",
            return_value=(None, "세션을 지정해줘"),
        ) as narrow,
    ):
        result = route.answer_interpreted_analysis(
            turn.request, BARCODE, date(2026, 12, 10)
        )
    assert result.outcome == "needs_input"
    assert narrow.call_args.args[1] == turn.request.question
