"""엑셀 내 외부 링크 차단과 요청자 전용 전달을 검증한다."""

import logging
from io import BytesIO
from unittest.mock import Mock

import pytest
from openpyxl import load_workbook

from boxer_company.assistant.contracts import (
    AssistantFile,
    AssistantMessage,
    CompanyAssistantResult,
)
from boxer_company.recordings.reports.options import RecordingsReportOptions
from boxer_company.recordings.reports.trend import build_recordings_trend_report
from boxer_company.recordings.reports.trend_excel import build_recordings_trend_excel
from boxer_company.recordings.reports.trend_query import parse_recordings_trend_query
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    render_company_assistant_result,
)
from tests.company.recordings import test_recordings_period_report as period_tests
from tests.company.recordings.test_recordings_trend import NOW

recordings_db = period_tests.recordings_db


# 전송 계층은 파일 헤더와 바이트만 확인한다. 실제 엑셀 내용은 통합 검증에서 확인한다.
_REPORT = AssistantFile("recordings-trend-2026-08-24_2026-09-20.xlsx", b"PK\x03\x04report")


def _result():
    return CompanyAssistantResult(route="weekly_recordings_summary", outcome="answered",
                                  messages=(AssistantMessage("분석 결과"),), files=(_REPORT,))


def test_hospital_name_cannot_inject_a_formula(recordings_db):
    breakdown_summary = build_recordings_trend_report(
        parse_recordings_trend_query("최근 4주 녹화 추이", now=NOW),
        now=NOW, options=RecordingsReportOptions(),
    )
    name = '=HYPERLINK("https://invalid.example", "외부 링크")'
    breakdown_summary["hospitalNames"] = [name]
    for row in breakdown_summary["entityTrends"]["totalCount"]["hospitals"]:
        row["name"] = name + "\x01"
    workbook = load_workbook(BytesIO(build_recordings_trend_excel(breakdown_summary, now=NOW).content))
    assert workbook["병원별 녹화"]["C2"].value == name
    assert workbook["병원별 녹화"]["C2"].data_type == "s"
    assert all(cell.data_type != "f" and cell.hyperlink is None for sheet in workbook for row in sheet for cell in row)
    workbook.close()


def test_renderer_uploads_exact_bytes_only_to_requester_dm():
    client, reply = Mock(), Mock()
    client.conversations_open.return_value = {"ok": True, "channel": {"id": "D123"}}
    client.files_upload_v2.return_value = {"ok": True}
    render_company_assistant_result(_result(), reply=reply, actor_id="U123", client=client, logger=logging.getLogger(__name__))
    client.conversations_open.assert_called_once_with(users=["U123"])
    client.files_upload_v2.assert_called_once()
    kwargs = client.files_upload_v2.call_args.kwargs
    assert kwargs["channel"] == "D123" and kwargs["file"] == _REPORT.content and kwargs["filename"] == _REPORT.filename
    assert "DM으로 보냈어" in reply.call_args.args[0]
    client.chat_postMessage.assert_not_called()


@pytest.mark.parametrize("failure", ["upload", "channel"])
def test_upload_failure_never_falls_back_to_public_or_retries(failure, caplog):
    client, reply = Mock(), Mock()
    client.conversations_open.return_value = {"ok": True, "channel": {"id": "C123" if failure == "channel" else "D123"}}
    client.files_upload_v2.side_effect = RuntimeError("secret-file-content")
    render_company_assistant_result(_result(), reply=reply, actor_id="U123",
                                    client=client, logger=logging.getLogger(__name__))
    assert "보내지 못했어" in reply.call_args.args[0]
    assert client.files_upload_v2.call_count == (1 if failure == "upload" else 0)
    assert "secret-file-content" not in caplog.text
