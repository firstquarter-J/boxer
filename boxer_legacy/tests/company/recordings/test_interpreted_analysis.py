from datetime import date
from unittest.mock import Mock, patch

import pytest

from boxer.answering import AnswerResult
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.runtime import (
    CompanyAssistantRuntime,
    CompanyAssistantRuntimeDeps,
)
from boxer_company.recordings import (
    analysis_scope,
    barcode_log,
    barcode_log_route,
    failure_analysis,
    failure_route,
)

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
            "에러를 포함한 전체 로그 보여줘",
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


@pytest.mark.parametrize(("stage", "module"), [("failure", failure_route), ("log", barcode_log_route)])
def test_log_skills_share_only_verified_counts_and_findings(stage, module, tmp_path):
    # 서버가 보여줄 원문과 코드 참고 자료가 있어도 모델에는 판정만 전달한다.
    turn, _ = _turn(f"{BARCODE} 2026-12-10 구버전 장비의 녹화 실패 원인 분석")
    route = turn.routes_for_stage(stage)[0]
    skill = "barcode_log_errors" if stage == "log" else route.name
    source = tmp_path / "lib" / "Recorder"
    source.mkdir(parents=True)
    (source / "index.js").write_text("finishRecording('private-code')", encoding="utf-8")
    log = {
        "request": {"barcode": BARCODE, "date": "2026-12-10"},
        "summary": {"errorLineCount": 2},
        "records": [{
            "deviceName": "MB2-X00001", "hospitalName": "테스트병원", "recordingsOnDateCount": 0,
            "sessions": {"sessionCount": 1, "abnormalCount": 0},
            "errorLineCount": 2, "scanEventCount": 3, "classificationTags": ["untrusted"],
            "errorGroups": [{"component": "ffmpeg", "signature": "https://private.invalid/log"}],
        }],
    }
    scope = analysis_scope.InterpretedAnalysisScope(skill, BARCODE, date(2026, 12, 10))
    with (
        patch.object(failure_analysis, "_resolve_snapshot_path", return_value=tmp_path) as snapshot,
        patch.object(module, "_analyze_barcode_log_errors", return_value=(f"{BARCODE} 원문", log)) as analyze,
    ):
        result = route.read_evidence(turn.request, interpreted=scope)
    analyze.assert_called_once()
    assert BARCODE in result.response.messages[0].body
    assert not result.response.used_llm
    assert result.facts["errorLineCount"] == 2
    assert result.facts["assessment"] == "녹화 & 업로드 실패로 판단"
    if stage == "failure":
        snapshot.assert_called_once_with("legacy")
        assert result.facts["codeReferenceTopics"]
    for raw in (BARCODE, "MB2-X00001", "테스트병원", "private", "원문", "untrusted"):
        assert raw not in str(result.evidence())


@pytest.mark.parametrize("day", [date(2026, 12, 10), None])
def test_error_skill_keeps_session_errors_without_scan_timeline(day):
    # 스캔이라는 표현이 있어도 선택된 오류 스킬을 유지하고, 날짜 생략 시에도
    # 자동 탐색에서 이미 읽은 세션의 오류만 같은 범위로 돌려준다.
    turn, _ = _turn(f"{BARCODE} {day or ''} 스캔 내역 빼고 문제된 줄만 보여줘")
    engine = Mock()
    engine.answer.return_value = AnswerResult(
        text='{"intent":"barcode_log_errors"}', provider="ollama", used_llm=True
    )
    auto_day = date(2026, 12, 9)
    devices = [{"deviceName": "MB2-X00001"}]
    log = {
        "found": True,
        "key": "mock-log",
        "content_length": 120,
        "lines": [
            f"[12:20:29] Scanned : {BARCODE}",
            "[12:20:32] [app] [ERROR] sample-failure",
            "[12:24:22] Scanned : C_STOPSESS",
        ],
    }
    with (
        patch.object(barcode_log, "_extract_phase1_date_window", return_value=(auto_day, auto_day)),
        patch.object(barcode_log, "_lookup_device_contexts_by_barcode", return_value=devices),
        patch.object(
            barcode_log, "_merge_device_contexts_with_recordings_hospital_scope", return_value=(devices, False)
        ),
        patch.object(barcode_log, "_load_recordings_rows_on_date_by_barcode", return_value=[]),
        patch.object(barcode_log, "_fetch_s3_device_log_lines", return_value=log) as fetch,
    ):
        result = turn.answer_natural_language_read(turn.request, engine)
    assert result.outcome == "answered"
    assert "sample-failure" in result.messages[0].body
    assert "scanned 이벤트" not in result.messages[0].body
    fetch.assert_called_once_with("mock-s3", "MB2-X00001", str(day or auto_day), tail_only=False)


@pytest.mark.parametrize(
    ("stage", "location", "device_seq"),
    [("log", "MB2-X00001", None), ("failure", "테스트병원 2진료실", 13)],
)
def test_explicit_log_target_limits_both_recordings_and_s3(stage, location, device_seq):
    # 과거 녹화에 다른 병원이 있어도 지정한 장비의 당일 녹화와 로그만 조회한다.
    turn, loader = _turn(
        f"{BARCODE} 2026-12-10 {location} 로그 분석",
        metadata={"route_group": "question"},
    )
    route = turn.routes_for_stage(stage)[0]
    with (
        patch.object(
            analysis_scope,
            "_lookup_device_contexts_by_hospital_room",
            return_value=[{"deviceName": "MB2-X00001", "deviceSeq": 13}],
        ),
        patch.object(
            barcode_log,
            "_lookup_device_contexts_by_hospital_seqs",
            return_value=[{"deviceName": "MB2-X00002"}],
        ) as expand,
        patch.object(
            barcode_log, "_load_recordings_rows_on_date_by_barcode", return_value=[]
        ) as rows,
        patch.object(
            barcode_log, "_fetch_s3_device_log_lines", return_value={"found": False}
        ) as fetch,
    ):
        result = route.handle(
            turn.request, interpreted=analysis_scope.InterpretedAnalysisScope(route.name, BARCODE, date(2026, 12, 10))
        )
    assert result.outcome == "answered"
    loader.assert_not_called()
    expand.assert_not_called()
    rows.assert_called_once_with(
        BARCODE, "2026-12-10", device_seq=device_seq, device_name="MB2-X00001"
    )
    fetch.assert_called_once_with(
        "mock-s3", "MB2-X00001", "2026-12-10", tail_only=False
    )


def test_legacy_device_log_without_day_never_falls_back_to_other_devices():
    # 장비명의 1218은 조회 날짜가 아니다. 날짜 없는 지정 장비를 전체 장비로 넓히지도 않는다.
    turn, loader = _turn(f"{BARCODE} MB2-1218 로그 분석")
    result = turn.routes_for_stage("log")[0].handle(turn.request)
    assert result.outcome == "needs_input"
    loader.assert_not_called()


@pytest.mark.parametrize(
    ("stage", "barcode", "live"),
    [("failure", "10987654321", False), ("log", BARCODE, True)],
)
def test_interpreted_analysis_rejects_scope_changes_before_lookup(stage, barcode, live):
    turn, loader = _turn("왜 누락됐어?", live=live)
    route = turn.routes_for_stage(stage)[0]
    result = route.handle(
        turn.request, interpreted=analysis_scope.InterpretedAnalysisScope(route.name, barcode, date(2026, 12, 10))
    )
    assert result.outcome == "denied"
    loader.assert_not_called()
