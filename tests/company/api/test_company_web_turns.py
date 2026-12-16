"""웹 전용 호출과 장비 범위의 실제 API 경계를 확인한다."""

from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

from fastapi.testclient import TestClient

from boxer.answering import AnswerResult
from boxer.core import settings as core_settings
from boxer_company.recordings import web_read
from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import CompanyApiCallerSettings, CompanyApiSettings
from tests.company.api.test_agent_investigation import records, runtime

_SNAPSHOT = "a" * 32


def _client(runtime):
    # 읽기 전용 웹 호출자의 조직과 기능 범위를 고정한다.
    token = "w" * 48
    app = create_company_api_app(
        settings=CompanyApiSettings(
            host="127.0.0.1", port=8010,
            callers=(CompanyApiCallerSettings(
                caller_id="web-test", token=token,
                tenant_ids=frozenset({"T1"}), channels=frozenset({"web"}),
                actor_ids=frozenset({"U1", "U2"}),
                capabilities=frozenset({"assistant.turn.read", "assistant.dashboard.read"}),
            ),),
            dashboard_enabled=True, natural_language_read_enabled=True,
        ),
        assistant_runtime=runtime, readiness_probe=lambda: True,
    )
    return TestClient(app, headers={
        "Authorization": f"Bearer {token}", "X-Boxer-Country": "kr",
    })


def _turn(client, question, *, sequence=1, actor="U1", device=None, **changes):
    context = {
        "sequence": sequence,
        "deadlineAt": (datetime.now(timezone.utc) + timedelta(seconds=40)).isoformat(),
    }
    if device:
        context.update(deviceSeq=device, snapshotId=_SNAPSHOT)
    return client.post(
        "/internal/v1/assistant/turns",
        headers={"X-Request-ID": f"web-test-{actor}-{sequence}"},
        json={
            "tenantId": "T1", "actorId": actor, "channel": "web",
            "conversationId": "conversation", "locale": "ko", "routeGroup": "natural_language_read",
            "question": question, "webContext": context, **changes,
        },
    )


def test_selected_device_followup_queries_a_new_day_in_korea(records, runtime, monkeypatch):
    monkeypatch.setattr(core_settings, "DB_QUERY_ENABLED", True)
    model = Mock(return_value=AnswerResult(
        '{"action":"read","tools":["video_count","last_recorded_at"]}', "ollama", True,
    ))
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", model)
    load = Mock(side_effect=(
        {61: {"recordingCount": 1, "lastRecordedAt": "2026-12-16T10:20:31+09:00"}},
        {61: {"recordingCount": 0, "lastRecordedAt": None}},
    ))
    monkeypatch.setattr(web_read, "load_device_recording_summaries", load)
    with _client(runtime) as client:
        resolve = Mock(return_value={"deviceName": "MB2-X00001"})
        monkeypatch.setattr(client.app.state.device_dashboard, "resolve", resolve)
        first = _turn(client, "오늘 몇 건이고 마지막은 언제야?", device=61)
        assert first.status_code == 200
        assert first.json()["evidence"][0]["count"] == 1
        assert "10:20:31" in first.json()["messages"][0]["body"]
        second = _turn(client, "그럼 어제는?", device=61, sequence=2)
        assert second.status_code == 200
        assert second.json()["evidence"][0]["count"] == 0
        today, yesterday = [call.args[1] for call in load.call_args_list]
        assert today - yesterday == timedelta(days=1)
        assert [call.args for call in resolve.call_args_list] == [
            ("T1", 61, _SNAPSHOT), ("T1", 61, None),
        ]
        other_actor = _turn(client, "그럼 어제는?", device=61, actor="U2")
        assert other_actor.json()["outcome"] == "needs_input"
        duplicate = _turn(client, "그럼 어제는?", device=61, sequence=2)
        assert duplicate.status_code == 409
        assert load.call_count == 2
        model.assert_called_once()


def test_web_caller_uses_only_the_scoped_recording_tools(records, runtime, monkeypatch):
    monkeypatch.setattr(core_settings, "DB_QUERY_ENABLED", True)
    model = Mock(return_value=AnswerResult(
        '{"action":"read","tools":["video_count","last_recorded_at"]}', "ollama", True,
    ))
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", model)
    with _client(runtime) as client:
        question = "81000000000 2026-12-03 영상 수와 마지막 시각은?"
        assert _turn(client, question, tenantId="T2").status_code == 403
        assert _turn(client, question, webContext=None).status_code == 403
        assert _turn(client, "MB2-X00001 장비 업데이트해 줘").status_code == 403
        model.assert_not_called()
        records[0].assert_not_called()
        permitted = _turn(client, question)
        assert permitted.status_code == 200
        evidence, = permitted.json()["evidence"]
        assert evidence["count"] == 1
        assert evidence["lastRecordedAt"].endswith("09:40:31+09:00")
        model.assert_called_once()
        records[0].assert_called_once()
