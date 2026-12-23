from dataclasses import replace
from datetime import date
from unittest.mock import Mock, patch

import pytest

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings.analysis_scope import InterpretedAnalysisScope
from boxer_company.recordings.context import RequestScopedRecordingsContext
from boxer_company.recordings.failure_route import RecordingFailureAssistantRoute

_BARCODE = "12345678910"
_DAY = date(2026, 7, 20)


@pytest.fixture
def failure():
    loader = Mock(return_value={"summary": {"recordingCount": 1}, "rows": [{"deviceSeq": 7}]})
    route = RecordingFailureAssistantRoute(
        RequestScopedRecordingsContext(barcode=_BARCODE, loader=loader),
        get_s3_client=lambda: object(), s3_query_enabled=True, db_configured=True,
    )
    request = CompanyAssistantRequest(
        request_id="REQ-FAILURE-1", tenant_id="TENANT-1", actor_id="ACTOR-1", channel="slack",
        conversation_id="thread", locale="ko", question=f"{_BARCODE} {_DAY} 녹화 실패 원인 분석",
        # 작성자 본인의 지난 번호도 이번 질문의 선택으로 가져오면 안 된다.
        context_entries=({"kind": "message", "source": "slack", "author_id": "ACTOR-1", "text": "세션 1"},),
        metadata={"barcode": _BARCODE, "selector": "세션 1", "logDate": _DAY.isoformat()},
    )
    return route, request, InterpretedAnalysisScope(route.name, _BARCODE, _DAY), loader


def test_only_session_named_in_current_question_is_analyzed(failure):
    route, request, scope, _ = failure
    payload = {
        "request": {"barcode": _BARCODE, "date": _DAY.isoformat()},
        "records": [{
            "sessionDetails": [
                {"index": 1, "normalClosed": True, "errorLineCount": 12},
                {"index": 2, "normalClosed": False, "restartDetected": True, "errorLineCount": 1},
            ],
        }],
    }
    with patch("boxer_company.recordings.failure_route._analyze_barcode_log_errors", return_value=("", payload)):
        prompt = route.read_evidence(request, interpreted=scope)
        assert prompt.reason == "session_selector_required"
        assert f"{_BARCODE} {_DAY} 세션 1 녹화 실패 원인 분석" in prompt.response.messages[0].body
        assert route.handle(request).outcome == "needs_input"
        question = replace(request, question=f"{_BARCODE} {_DAY} 세션 2 녹화 실패 원인 분석")
        result = route.read_evidence(question, interpreted=scope)
        assert result.facts["selectedSessionNumber"] == 2
        assert result.facts["sessionCount"] == 1
        assert result.facts["errorLineCount"] == 1
        assert "재시작" in result.response.messages[0].body

        # 재조회한 범위에서 2번이 사라진 경우 1번 결과를 반환하지 않는다.
        payload["records"][0]["sessionDetails"].pop()
        missing = route.read_evidence(question, interpreted=scope)
        assert missing.reason == "session_selector_required" and not missing.facts


@pytest.mark.parametrize(("count", "assessment", "db_tag"), [
    (0, "추가 확인 필요", "db_row_missing"),
    (None, "세션과 DB 영상의 일치 여부 확인 필요", None),
    (1, "정상 녹화로 판단", "db_row_present"),
])
def test_selected_session_uses_its_own_recordings(failure, count, assessment, db_tag):
    route, request, scope, _ = failure
    # 첫 세션에 저장된 영상이 있어도 두 번째 세션의 성공 근거로 사용할 수 없다.
    payload = {"records": [{
        "recordingsOnDateCount": 2,
        "sessionDetails": [
            {"normalClosed": True, "sessionRecordingsCount": 1},
            {"normalClosed": True, "sessionRecordingsCount": count, "recordingsMatchAmbiguous": count is None},
        ],
    }]}
    question = replace(request, question=f"{_BARCODE} {_DAY} 세션 2 녹화 실패 원인 분석")
    with patch("boxer_company.recordings.failure_route._analyze_barcode_log_errors", return_value=("", payload)):
        result = route.read_evidence(question, interpreted=scope)
    assert result.facts["recordingsOnDateCount"] == 2
    assert result.facts["sessionRecordingsCount"] == count
    assert result.facts["assessment"] == assessment
    assert result.facts["logCountByFinding"] == ({db_tag: 1} if db_tag else {})
    body = result.response.messages[0].body
    assert assessment in body
    assert "날짜 기준 DB 영상 기록 `2개`" in body
    assert ("해당 세션 매칭 미확인" if count is None else f"해당 세션 `{count}개`") in body


@pytest.mark.parametrize("question", [
    f"{_DAY} 세션 2", f"{_BARCODE} 세션 2", f"{_BARCODE} {_DAY} 세션 1, 2",
    f"{_BARCODE} {_DAY} 세션 10", f"{_BARCODE} {_DAY} 마지막 세션",
])
def test_session_number_requires_current_barcode_day_and_one_visible_choice(failure, question):
    route, request, scope, loader = failure
    result = route.read_evidence(replace(request, question=question), interpreted=scope)
    assert result.outcome == "needs_input"
    loader.assert_not_called()
