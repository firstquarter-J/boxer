"""선택한 영상 스킬이 질문의 조회 범위를 넓히지 않도록 한다."""

from unittest.mock import Mock, patch

import pytest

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
    loader = Mock(return_value={"summary": {"recordingCount": 1}})
    composer = Mock()
    route = BarcodeEvidenceFreeformAssistantRoute(BarcodeEvidenceFreeformRouteDeps(
        RequestScopedRecordingsContext("81000000000", loader), composer, lambda: True,
    ))
    # 모델이 잘못 선택해도 바코드만 언급한 일반 대화에서는 녹화 기록을 읽지 않는다.
    def ask(text):
        request = CompanyAssistantRequest("R", "T", "U", "slack", "S", f"81000000000 {text}", "ko")
        return route.answer_selected(request, route.name)

    assert ask("재밌는 이야기 해줘").outcome == "denied"
    loader.assert_not_called()
    composer.compose.assert_not_called()
    ask("녹화 기록을 근거로 촬영 간격을 설명해 줘")
    loader.assert_called_once_with("81000000000")
    composer.compose.assert_called_once()
