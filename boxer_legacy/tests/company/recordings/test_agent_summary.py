"""녹화 집계에서 모델에 전달할 근거와 서버가 표시할 결과의 경계를 확인한다."""

from datetime import date, datetime
from unittest.mock import Mock

from boxer_company.assistant.natural_language_read import NaturalLanguageReadDecision
from boxer_company.recordings import agent_summary
from boxer_company.recordings.context import RequestScopedRecordingsContext


def test_summary_keeps_scope_and_local_timestamp_separate_from_barcode(monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "kr")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Seoul")
    monkeypatch.setenv("AWS_REGION", "ap-northeast-2")
    load = Mock(return_value={"recordingCount": 1205, "lastRecordedAt": datetime(2026, 11, 30, 16)})
    monkeypatch.setattr(agent_summary.box_db, "_dated_recordings_summary", load)
    barcode = "81000000000"
    reader = agent_summary.RecordingSummary(RequestScopedRecordingsContext(barcode, Mock()))
    results = {
        name: reader.read(NaturalLanguageReadDecision(
            name, barcode, date(2026, 12, 1), end_date=date(2026, 12, 3),
        ))
        for name in ("video_count", "last_recorded_at")
    }
    load.assert_called_once_with(barcode, "2026-12-01", "2026-12-03")
    count = results["video_count"]
    assert "lastRecordedAt" not in count.facts and "count" not in results["last_recorded_at"].facts
    assert all(barcode not in str(r.facts) for r in results.values())
    assert barcode in agent_summary.render_summary(count, web=False)
    # 시작일과 마지막 녹화일이 우연히 같다. 범위에 있는 다른 날로 바꾸어도 검증에서 걸러야 한다.
    text = "2026-12-01 ~ 2026-12-03 녹화 **1,205건**, 마지막은 2026-12-01 01:00:00(KST)이야."
    assert agent_summary.valid_summary_answer(text, results)
    for wrong in (
        text.replace("1,205건", "1205개"),
        text.replace("01 ~ 2026-12-03", "03 ~ 2026-12-01"),
        text.replace("01 01:00", "03 01:00"),
        text.replace("KST", "UTC"),
    ):
        assert not agent_summary.valid_summary_answer(wrong, results)
