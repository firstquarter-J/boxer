"""선택한 영상 스킬이 질문의 조회 범위를 넓히지 않도록 한다."""

from unittest.mock import Mock, patch

import pytest

from boxer import AnswerResult
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerComposerDeps,
    EvidenceAnswer,
)
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings import barcode_query_route as queries
from boxer_company.recordings.barcode_evidence_route import (
    BarcodeEvidenceFreeformAssistantRoute,
    BarcodeEvidenceFreeformRouteDeps,
)
from boxer_company.recordings.context import RequestScopedRecordingsContext


@pytest.mark.parametrize(("tool", "question", "outcome"), [
    ("video_info", "https://example.invalid/81000000000", "needs_input"),
    ("video_list", "81000000000 82000000000", "needs_input"),
    ("video_length", "81000000000 어제부터 오늘까지", "needs_input"),
    ("video_list", "81000000000 오늘", "needs_input"),
    ("video_list", "81000000000 업로드 실패한 영상 목록", "needs_input"),
    ("video_info", "81000000000 이 장비에서 찍힌 것만", "needs_input"),
    ("baby_ai_list", "82000000000", "denied"),
    ("barcode_validation_status", "81000000000", "denied"),
])
def test_unsupported_detail_scope_stops_before_lookup(tool, question, outcome):
    loader = Mock()
    route = queries.BarcodeQueryAssistantRoute(RequestScopedRecordingsContext("81000000000", loader))
    request = CompanyAssistantRequest("R", "T", "U", "slack", "S", question, "ko")
    with (
        patch.object(queries, "_query_baby_ai_list_by_barcode") as ai,
        patch.object(queries, "_query_barcode_validation_status") as mda,
    ):
        assert route.answer_selected(request, tool).outcome == outcome
        loader.assert_not_called()
        ai.assert_not_called()
        mda.assert_not_called()


def test_evidence_requires_an_explicit_request_before_sharing_recordings():
    row = {
        "seq": 200, "deviceSeq": 61, "hospitalName": "테스트병원", "roomName": "2진료실",
        "videoLength": 70, "streamingStatus": "AVAILABLE", "recordedAt": "2026-12-03T00:40:31",
    }
    loader = Mock(return_value={
        "summary": {"recordingCount": 2, "barcode": "81000000000"}, "rows": [row], "limit": 1, "has_more": True,
    })
    engine = Mock(provider="claude")
    engine.answer.return_value = AnswerResult("최근 영상 길이는 70초야.", "claude", True)
    composer = CompanyEvidenceAnswerComposer(CompanyEvidenceAnswerComposerDeps(engine, True, lambda: True))
    route = BarcodeEvidenceFreeformAssistantRoute(BarcodeEvidenceFreeformRouteDeps(
        RequestScopedRecordingsContext("81000000000", loader), composer, lambda: True,
    ))

    # 모델이 잘못 선택해도 바코드만 언급한 일반 대화에서는 녹화 기록을 읽지 않는다.
    def ask(text):
        request = CompanyAssistantRequest("R", "T", "U", "slack", "S", f"81000000000 {text}", "ko")
        return route.read_selected(request, route.name)

    assert ask("재밌는 이야기 해줘").outcome == "denied"
    loader.assert_not_called()
    answer = ask("녹화 기록을 근거로 영상 길이를 설명해 줘")
    assert isinstance(answer, EvidenceAnswer)
    loader.assert_called_once_with("81000000000")
    engine.answer.assert_not_called()
    response = answer.resolve()
    engine.answer.assert_called_once()
    # 상세 목록에는 식별자가 있어도 답변 모델에는 분석용 필드와 실제 조회 범위만 전달한다.
    model_request = engine.answer.call_args.args[0]
    assert "81000000000" not in str(model_request) and "테스트병원" not in str(model_request)
    evidence = model_request.evidence
    assert evidence["recordingsSummary"]["recordingCount"] == 2 and evidence["recordingsHasMore"]
    assert evidence["recordingsRows"] == [{
        "recordedAt": row["recordedAt"], "createdAt": None, "videoLength": 70, "streamingStatus": "AVAILABLE",
    }]
    assert row["deviceSeq"] == 61
    assert response.messages[0].body == "`81000000000`\n최근 영상 길이는 70초야."
