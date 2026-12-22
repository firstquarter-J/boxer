import logging
import sqlite3
from contextlib import contextmanager
from datetime import date, datetime
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.factory import create_company_assistant_runtime
from boxer_company.assistant.routing.read import (
    WEEKLY_RECORDINGS_SUMMARY_ROUTE,
)
from boxer_company.automation.contracts import AutomationCycleRequest
from boxer_company.automation.schedule import (
    AutomationScheduleConfig,
    plan_automation_cycle,
)
from boxer_company.automation.service import WeeklyRecordingsCycleHandler
from boxer_company.recordings.reports import weekly as report
from boxer_company.recordings.reports.weekly_route import (
    WeeklyRecordingsSummaryAssistantRoute,
)
from boxer_company_adapter_slack.api.client import _deserialize_result_payload
from boxer_company_adapter_slack.api.routes import SlackAssistantTurns
from boxer_company_adapter_slack.automation import weekly_recordings as weekly
from boxer_company_adapter_slack.automation.api_client import (
    AutomationRemoteDeliveryBatch,
)
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    render_company_assistant_result,
)
from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)


def request(question, *, barcode=None):
    return CompanyAssistantRequest(
        request_id="period-report-1", tenant_id="T1", actor_id="U1", channel="slack",
        conversation_id="1.0", question=question, locale="ko",
        metadata={"barcode": barcode} if barcode else {},
    )


def test_selected_report_does_not_expand_invalid_scope_into_a_company_report(recordings_db):
    route = WeeklyRecordingsSummaryAssistantRoute()
    barcode = request("지난주 초음파 영상 현황", barcode="12345678910")
    assert route.handle(barcode) is None
    for scoped in (
        barcode,
        request("지난주 A병원 2진료실 집계"),
        request("지난주 MB2-X00001은 얼마나 찍혔어?"),
        request("지난주 해당 병원에서는 얼마나 찍혔어?"),
        request("지난주 업로드가 성공한 영상 집계"),
        request("지난달 주간 녹화 통계"),
    ):
        assert route.answer_selected(scoped, route.name).outcome == "needs_input"
    assert route.answer_selected(request("엑셀만 보여줘"), "recordings_trend").outcome == "needs_input"
    assert route.answer_selected(request("최근 4주와 어제 추이"), "recordings_trend").outcome == "needs_input"
    assert not recordings_db


def test_selected_reports_honor_period_and_hospital_without_legacy_phrasing(recordings_db):
    route = WeeklyRecordingsSummaryAssistantRoute()
    now = datetime(2026, 9, 16, 12, tzinfo=ZoneInfo("Asia/Seoul"))
    with patch("boxer_company.recordings.reports.weekly_route._coerce_weekly_recordings_report_now", return_value=now):
        week = route.answer_selected(request("지난주엔 몇 건 찍혔어?"), route.name)
        trend = route.answer_selected(request("A병원에서 최근 4주 사이에 얼마나 달라졌어?"), "recordings_trend")
    assert "2026-09-07 ~ 2026-09-13" in week.messages[0].body
    assert "2026-08-17 ~ 2026-09-13" in trend.messages[0].body
    assert "**대상 병원** A병원" in trend.messages[0].body
    assert week.outcome == trend.outcome == "answered"
    assert not week.files and not trend.files


@pytest.fixture
def recordings_db():
    # 실제 SQL을 실행해 첫 촬영의 전역 범위, 동시각 중복, 진료실 이동과 KST 경계를 검증한다.
    db = sqlite3.connect(":memory:", check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE hospitals (seq INTEGER, hospitalName TEXT);
        CREATE TABLE hospital_rooms (seq INTEGER, hospitalSeq INTEGER, roomName TEXT);
        CREATE TABLE recordings (seq INTEGER PRIMARY KEY, hospitalSeq INTEGER,
            hospitalRoomSeq INTEGER, deviceSeq INTEGER, fullBarcode TEXT,
            recordedAt TEXT, createdAt TEXT, deleteFlag INTEGER);
        INSERT INTO hospitals VALUES (1, 'A병원'), (2, 'B병원');
        INSERT INTO hospital_rooms VALUES (11, 1, '1진료실'), (12, 1, '2진료실'), (21, 2, '1진료실');
    """)

    def add(barcode, at, hospital=1, room=11, deleted=0, device=101):
        db.execute("INSERT INTO recordings VALUES (NULL, ?, ?, ?, ?, ?, '2026-09-17 00:00:00', ?)",
                   (hospital, room, device, barcode, at, deleted))

    for i in range(3):
        add(f"3000000000{i}", "2026-08-21 15:00:00")
    for i in range(6):
        add(f"4000000000{i}", "2026-08-25 00:00:00", room=12)
    # 뒤늦게 등록한 다른 병원의 삭제된 이력도 촬영 시각이 더 이르면 최초가 된다.
    add("10000000001", "2026-09-01 00:00:00")
    add("10000000001", "2025-01-01 00:00:00", hospital=2, room=21, deleted=1)
    add("30000000000", "2026-09-01 00:00:00", device=102)
    add("40000000000", "2026-09-01 00:00:00", hospital=2, room=21)
    # 동일 시각에는 작은 seq만 집계하고, 촬영 시각이 없는 이력은 건너뛴다.
    add("20000000001", "2026-08-31 15:00:00", deleted=1)
    add("20000000001", "2026-08-31 15:00:00", hospital=2, room=21)
    add("20000000002", None, hospital=2, room=21)
    add("20000000002", "2026-09-10 14:59:59")
    add("20000000003", "2026-09-10 15:00:00")
    add("20000000004", "2026-09-05 00:00:00", hospital=2, room=21)
    add("", "2026-09-05 00:00:00")
    add(None, "2026-09-05 00:00:00")
    add("20000000005", "2026-09-05 00:00:00", room=None)
    executed = []

    class Connection:
        @contextmanager
        def cursor(self):
            class Cursor:
                def execute(self, sql, params):
                    executed.append((sql, params))
                    values = tuple(v.isoformat(sep=" ") if isinstance(v, datetime) else v for v in params)
                    self.result = db.execute(sql.replace("%s", "?"), values)

                def fetchall(self):
                    return [dict(row) for row in self.result.fetchall()]

                def fetchone(self):
                    row = self.result.fetchone()
                    return dict(row) if row is not None else None
            yield Cursor()

        def close(self):
            pass

    with patch.object(report, "_create_db_connection", side_effect=lambda timeout: Connection()):
        yield executed
    db.close()


def test_counts_first_recording_once_and_compares_equal_periods(recordings_db):
    summary = report._build_weekly_recordings_report_summary(
        start_date=date(2026, 9, 1), end_date=date(2026, 9, 10), include_new_barcodes=True,
    )
    assert summary["weekStartDate"] == "2026-09-01"
    assert summary["weekEndDate"] == "2026-09-10"
    assert summary["previousWeekStartDate"] == "2026-08-22"
    assert summary["previousWeekEndDate"] == "2026-08-31"
    assert (summary["previousTotalCount"], summary["totalCount"]) == (9, 10)
    # 전체 합계가 늘어도 단일 병실의 감소는 보인다. 여러 장비에서 찍은 같은 병실은 한 번만 집계한다.
    assert [(r["hospitalRoomSeq"], r["previousCount"], r["currentCount"])
            for r in summary["roomDropRows"]] == [(12, 6, 0)]
    new = summary["newBarcodes"]
    assert (new["previousTotalCount"], new["totalCount"]) == (9, 4)
    assert new["hospitalCount"] == 2
    assert [(r["hospitalSeq"], r["rowCount"]) for r in new["topRows"]] == [(1, 3), (2, 1)]
    assert (new["dropRows"][0]["previousCount"], new["dropRows"][0]["currentCount"]) == (9, 3)
    assert [(r["hospitalRoomSeq"], r["previousCount"], r["currentCount"])
            for r in new["roomDropRows"]] == [(12, 6, 0)]


def render_authenticated_report(question):
    # 한 번의 인증된 API 응답을 그대로 슬랙에서 검증한다. 별도로 보고서를 다시 조회하지 않는다.
    token = "t" * 48
    settings = CompanyApiSettings(host="127.0.0.1", port=8010, callers=(CompanyApiCallerSettings(
        caller_id="period-test", token=token, tenant_ids=frozenset({"T1"}),
        channels=frozenset({"slack"}), actor_ids=frozenset({"U1"}),
        capabilities=frozenset({"assistant.turn.read"}),
    ),))
    with patch("boxer_company.assistant.factory.core_settings.LLM_PROVIDER", ""):
        runtime = create_company_assistant_runtime()
    app = create_company_api_app(settings=settings, assistant_runtime=runtime, readiness_probe=lambda: True)
    payload = {"tenantId": "T1", "actorId": "U1", "channel": "slack",
               "conversationId": "1.0", "question": question,
               "routeGroup": "structured", "locale": "ko"}
    with TestClient(app) as client:
        denied = client.post("/internal/v1/assistant/turns", json=payload,
                             headers={"X-Request-ID": "period-http-denied"})
        response = client.post("/internal/v1/assistant/turns", json=payload,
                               headers={"Authorization": f"Bearer {token}", "X-Request-ID": "period-http-1"})
    assert denied.status_code == 401 and "files" not in denied.json()
    assert response.status_code == 200, response.text
    result = _deserialize_result_payload(response.json(), "period-http-1")
    assert result.route == WEEKLY_RECORDINGS_SUMMARY_ROUTE
    assert result.outcome == "answered" and not result.used_llm
    assert len(result.messages) == 4
    api = Mock()
    api.answer.return_value = result
    service = SlackAssistantTurns(api, logging.getLogger(__name__))
    assert service.read(request(question), "structured") == result
    api.answer.assert_called_once_with(request(question), route_group="structured")
    reply = Mock()
    assert render_company_assistant_result(
        result, reply=reply, actor_id="U1", client=None, logger=logging.getLogger(__name__),
    ) == reply.call_count
    return result, reply


def test_ambiguous_hospital_never_falls_back_to_all(recordings_db):
    result = WeeklyRecordingsSummaryAssistantRoute().handle(request("2026-09-01 ~ 2026-09-10 병원: 병원"))
    assert result.outcome == "needs_input"
    assert result.fallback_reason == "invalid_report_options"
    assert len(recordings_db) == 1
    sql, params = recordings_db[0]
    assert "FROM hospitals" in sql and "%s" in sql
    assert params == ("%병원%",)


def test_next_monday_cycle_uses_real_queries_and_renders_four_week_trend(recordings_db):
    # 실제 월요일 일정 → DB 집계 → 중립 delivery → Slack mock까지 한 번에 검증한다.
    monday = datetime(2026, 9, 21, 9, tzinfo=ZoneInfo("Asia/Seoul"))
    config = AutomationScheduleConfig()
    assert not plan_automation_cycle(
        "weekly_recordings", now=monday.replace(hour=8, minute=59), config=config,
    ).due
    plan = plan_automation_cycle("weekly_recordings", now=monday, config=config)
    assert plan.due and plan.cycle_key == "weekly:2026-09-14"
    result = WeeklyRecordingsCycleHandler().run(AutomationCycleRequest(
        request_id="weekly-next-monday", tenant_id="T1", cycle="weekly_recordings",
        scheduled_at=plan.scheduled_at,
    ))
    assert len(recordings_db) == 7
    summary = result.deliveries[0].payload
    assert summary["weekStartDate"] == "2026-09-14" and summary["weekEndDate"] == "2026-09-20"
    assert summary["previousWeekStartDate"] == "2026-09-07"
    assert summary["previousWeekEndDate"] == "2026-09-13"
    assert summary["newBarcodes"]["previousTotalCount"] == 2
    assert summary["newBarcodes"]["totalCount"] == 0
    assert summary["queryOptions"]["hospitalRecordingMinimumDrop"] == 3
    expected_weeks = [
        ("2026-08-24", "2026-08-30", 6, 6),
        ("2026-08-31", "2026-09-06", 9, 3),
        ("2026-09-07", "2026-09-13", 2, 2),
        ("2026-09-14", "2026-09-20", 0, 0),
    ]
    assert summary["fourWeekTrend"] == [
        {"weekStartDate": start, "weekEndDate": end, "recordingCount": recordings, "newBarcodeCount": barcodes}
        for start, end, recordings, barcodes in expected_weeks
    ]
    # 두 지표 모두 기준 주 대비 급감과 중간 반등이 함께 있는 사례다.
    assert summary["fourWeekTrendAnalysis"] == {
        "baselineWeek": {
            "weekStartDate": "2026-08-17",
            "weekEndDate": "2026-08-23",
            "recordingCount": 3,
            "newBarcodeCount": 3,
        },
        "recordingCount": {"streak": None, "cumulative": "drop"},
        "newBarcodeCount": {"streak": None, "cumulative": "drop"},
    }
    batch = AutomationRemoteDeliveryBatch(
        batch_id="batch:" + "a" * 64, tenant_id="T1", cycle="weekly_recordings",
        cycle_key=plan.cycle_key, scheduled_at=monday, channel_id="C035M22H5TR",
        deliveries=result.deliveries,
    )
    client = Mock()
    client.chat_postMessage.side_effect = [{"ts": f"1723000000.{i:06d}"} for i in range(1, 7)]
    with (patch.object(weekly, "flush_automation_deliveries"),
          patch.object(weekly, "remember_automation_delivery") as remember):
        assert weekly._run_weekly_recordings_report_if_due(
            client, logging.getLogger(__name__), now=monday,
            automation_client=Mock(pull_pending=Mock(return_value=batch)),
        )
    sent = [call.kwargs for call in client.chat_postMessage.call_args_list]
    assert len(sent) == 6 and all(message["channel"] == "C035M22H5TR" for message in sent)
    assert sent[0]["text"] == (
        "주간 초음파 녹화 & 신규 바코드 요약\n2026-09-14 ~ 2026-09-20"
    )
    assert all(message["thread_ts"] == "1723000000.000001" for message in sent[1:])
    trend_text = sent[1]["text"]
    assert "2026-08-24 ~ 2026-08-30" in trend_text
    assert "2026-09-14 ~ 2026-09-20" in trend_text
    assert "-100.0%" in trend_text
    # 추이 댓글이 추가되어도 기존 네 댓글의 재전송 ID는 유지한다.
    for section_index, message in enumerate(sent[2:]):
        assert message["client_msg_id"] == weekly.build_automation_delivery_client_msg_id(
            cycle=batch.cycle, cycle_key=batch.cycle_key,
            delivery_id=result.deliveries[0].delivery_id, part=f"report:v2:{section_index}:0",
        )
    assert len({message["client_msg_id"] for message in sent}) == 6
    remember.assert_called_once()
    assert remember.call_args.kwargs["delivery"].external_message_id == "1723000000.000006"
