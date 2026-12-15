from datetime import date, datetime
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import pytest

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.integrations import box_db
from boxer_company.recordings import barcode_query_route
from boxer_company.recordings.barcode_query_route import BarcodeQueryAssistantRoute
from boxer_company.recordings.context import RequestScopedRecordingsContext


def _count_route(condition, *, loader, metadata=None):
    barcode = "23456789012"
    request = CompanyAssistantRequest(
        request_id="count",
        tenant_id="company",
        actor_id="actor",
        channel="slack",
        conversation_id="thread",
        question=f"{barcode} {condition} 영상 몇 개야?",
        locale="ko",
        metadata=metadata or {},
    )
    return BarcodeQueryAssistantRoute(
        RequestScopedRecordingsContext(barcode, loader)
    ).handle(request)


@pytest.mark.parametrize(
    ("condition", "zone", "utc_start", "utc_end"),
    [
        ("2026-03-08에", "Asia/Seoul", datetime(2026, 3, 7, 15), datetime(2026, 3, 8, 15)),
        ("2026-03-08", "America/Los_Angeles", datetime(2026, 3, 8, 8), datetime(2026, 3, 9, 7)),
        ("2026-11-01", "America/Los_Angeles", datetime(2026, 11, 1, 7), datetime(2026, 11, 2, 8)),
        ("2026-03-07~2026-03-08", "America/Los_Angeles", datetime(2026, 3, 7, 8), datetime(2026, 3, 9, 7)),
        ("2026-03-07부터 2026-03-08까지", "Asia/Seoul", datetime(2026, 3, 6, 15), datetime(2026, 3, 8, 15)),
        ("between 2026-03-07 and 2026-03-08", "America/Los_Angeles", datetime(2026, 3, 7, 8), datetime(2026, 3, 9, 7)),
    ],
)
def test_dated_count_uses_local_midnights_without_loading_recent_rows(condition, zone, utc_start, utc_end):
    loader = Mock(return_value={"summary": {"recordingCount": 7}})
    with (
        patch.object(box_db, "_local_zone", return_value=ZoneInfo(zone)),
        patch.object(box_db, "_load_recordings_timeline_summary_by_barcode",
                     return_value={"recordingCount": 2}) as aggregate,
    ):
        result = _count_route(condition, loader=loader)
    assert result.outcome == "answered"
    assert "2개" in result.messages[0].body
    assert "2026-" in result.messages[0].body
    aggregate.assert_called_once_with("23456789012", utc_start=utc_start, utc_end=utc_end)
    loader.assert_not_called()


@pytest.mark.parametrize(
    "condition",
    [
        "어제 혹은 오늘", "2026-02-30", "2026-06-09~2026-06-01", "어제부터",
        "지난주", "최근 3일", "지난 24시간", "오늘 오전", "2026-06-01~2026-06-02 저녁",
        "from 2026-06-01", "12월 10일이나 12일",
    ],
)
def test_ambiguous_count_does_not_silently_run_an_unbounded_query(condition):
    loader = Mock(return_value={"summary": {"recordingCount": 7}})
    with patch.object(box_db, "_load_recordings_timeline_summary_by_barcode") as aggregate:
        result = _count_route(condition, loader=loader)
    assert result.outcome == "needs_input"
    aggregate.assert_not_called()
    loader.assert_not_called()


def test_zero_recordings_are_distinct_from_a_missing_aggregate_or_an_unbounded_count():
    loader = Mock(return_value={"summary": {"recordingCount": 7}})
    with (
        patch.object(barcode_query_route, "_current_local_date", return_value=date(2026, 12, 15)),
        patch.object(box_db, "_local_zone", return_value=ZoneInfo("Asia/Seoul")),
        patch.object(box_db, "_load_recordings_timeline_summary_by_barcode",
                     side_effect=[{"recordingCount": 0}, {}, {"recordingCount": 2}]) as aggregate,
    ):
        today = _count_route("오늘", loader=loader)
        failed = _count_route("어제", loader=loader)
        period = _count_route("어제부터 오늘까지", loader=loader)
        total = _count_route("지금까지", loader=loader)
    assert today.outcome == "answered" and "0개" in today.messages[0].body
    assert failed.outcome == "failed" and "0개" not in failed.messages[0].body
    assert "2개" in period.messages[0].body
    assert "7개" in total.messages[0].body
    aggregate.assert_called_with(
        "23456789012", utc_start=datetime(2026, 12, 13, 15), utc_end=datetime(2026, 12, 15, 15)
    )
    loader.assert_called_once_with("23456789012")


def test_count_does_not_drop_the_device_scope():
    loader = Mock(return_value={"summary": {"recordingCount": 7}})
    with patch.object(box_db, "_load_recordings_timeline_summary_by_barcode") as aggregate:
        result = _count_route("어제", loader=loader, metadata={"deviceName": "MB2-X00001"})
    assert result.outcome == "needs_input"
    aggregate.assert_not_called()
    loader.assert_not_called()
