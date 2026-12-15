"""기간 해석부터 실제 집계 SQL, 인증 API와 Slack mock까지 추이 계약을 검증한다."""

from datetime import UTC, date, datetime
from unittest.mock import patch
from zoneinfo import ZoneInfo

from boxer_company.recordings.reports.trend_query import parse_recordings_trend_query
from tests.company.recordings import test_recordings_period_report as period_tests

recordings_db = period_tests.recordings_db

NOW = datetime(2026, 9, 23, 12, tzinfo=ZoneInfo("Asia/Seoul"))


def test_kst_year_boundary_and_leap_month():
    # UTC 일요일이어도 KST 월요일이면 막 끝난 주까지 네 주를 포함한다.
    now = datetime(2025, 12, 28, 15, tzinfo=UTC)
    query = parse_recordings_trend_query("최근 4주 녹화 추이", now=now)
    assert (query.start, query.end) == (date(2025, 12, 1), date(2025, 12, 28))
    leap = parse_recordings_trend_query("최근 1개월 녹화 추이", now=datetime(2024, 3, 31, tzinfo=UTC).replace(tzinfo=None))
    assert leap.start == date(2024, 2, 29)


def test_authenticated_api_and_slack_use_same_trend_contract(recordings_db):
    with patch("boxer_company.recordings.reports.weekly_route._coerce_weekly_recordings_report_now", return_value=NOW):
        result, reply = period_tests.render_authenticated_report("병원: A병원 최근 4주 녹화 2주 이상 감소 추이")
    assert len(result.files) == 1 and result.files[0].delivery_scope == "requester"
    assert result.files[0].filename.endswith(".xlsx")
    assert "**대상 병원** A병원" in result.messages[0].body
    assert "연속 감소" in result.messages[1].body
    assert reply.call_count == 5
