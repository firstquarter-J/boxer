"""웹 전용 호출과 장비 범위의 실제 API 경계를 확인한다."""

from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

from boxer.answering import AnswerResult
from boxer.core import settings as core_settings
from boxer_company.recordings import web_read

_SNAPSHOT = "a" * 32


@pytest.fixture
def web_session(records, runtime, monkeypatch, web_client):
    monkeypatch.setattr(core_settings, "DB_QUERY_ENABLED", True)
    model = Mock()
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", model)
    with web_client(assistant=runtime) as client:
        yield client, model


def _turn(client, question, *, sequence=1, actor="U1", device=None, **changes):
    context = {
        "sequence": sequence,
        "deadlineAt": (datetime.now(UTC) + timedelta(seconds=40)).isoformat(),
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


def test_web_deadline_stops_before_starting_a_model_call(web_session, records):
    client, model = web_session
    response = _turn(client, "81000000000 오늘 몇 건이야?", webContext={
        "sequence": 1, "deadlineAt": (datetime.now(UTC) + timedelta(seconds=2)).isoformat(),
    })
    assert response.json()["outcome"] == "failed"
    model.assert_not_called()
    records[0].assert_not_called()


def test_selected_device_followup_queries_a_new_day_in_korea(web_session, monkeypatch):
    client, model = web_session
    today = datetime.now(web_read.KST).date()
    model.side_effect = [
        AnswerResult('{"action":"read","tools":["video_count","last_recorded_at"]}', "ollama", True),
        AnswerResult(f"녹화 1건, 마지막 녹화는 {today} 10:20:31이에요.", "ollama", True),
    ]
    load = Mock(side_effect=(
        {"recordingCount": 1, "lastRecordedAt": f"{today}T10:20:31+09:00"},
        {"recordingCount": 0, "lastRecordedAt": None},
        OSError(),
    ))
    monkeypatch.setattr(web_read, "load_recording_summary", load)
    resolve = Mock(return_value={"deviceName": "MB2-X00001"})
    monkeypatch.setattr(client.app.state.device_dashboard, "resolve", resolve)
    first = _turn(client, "이 장비 오늘 몇 건이고 마지막은 언제야?", device=61)
    assert first.status_code == 200
    evidence, = first.json()["evidence"]
    assert evidence["count"] == 1 and evidence["deviceSeq"] == 61 and evidence["deviceName"] == "MB2-X00001"
    assert "녹화 1건, 마지막 녹화는" in first.json()["messages"][0]["body"]
    assert "MB2-X00001" not in str(model.call_args_list)
    second = _turn(client, "그럼 어제는?", device=61, sequence=2)
    assert second.status_code == 200
    assert second.json()["evidence"][0]["count"] == 0
    assert second.json()["messages"][0]["body"].count("촬영 시도 여부") == 1
    assert not second.json()["usedLlm"]
    assert [call.args for call in load.call_args_list] == [([61], today), ([61], today - timedelta(days=1))]
    assert [call.args for call in resolve.call_args_list] == [
        ("T1", 61, _SNAPSHOT), ("T1", 61, None),
    ]
    other_actor = _turn(client, "그럼 어제는?", device=61, actor="U2")
    assert other_actor.json()["outcome"] == "needs_input"
    duplicate = _turn(client, "그럼 어제는?", device=61, sequence=2)
    assert duplicate.status_code == 409
    # DB 오류는 빈 집계로 표시하지 않고, 같은 요청의 두 번째 스킬도 재시도하지 않는다.
    failed = _turn(client, "그럼 오늘은?", device=61, sequence=3).json()
    assert failed["outcome"] == "failed" and not failed["evidence"]
    assert load.call_count == 3
    # 첫 질문의 계획과 답변 작성만 호출하고 날짜만 바꾼 후속 질문은 다시 조회만 한다.
    assert model.call_count == 2


def test_web_caller_uses_only_the_scoped_recording_tools(web_session, records):
    client, model = web_session
    question = "81000000000 2026-12-03 이미 녹화된 영상 수와 마지막 시각은?"
    assert _turn(client, question, tenantId="T2").status_code == 403
    assert _turn(client, question, webContext=None).status_code == 403
    assert _turn(client, "MB2-X00001 장비 업데이트해 줘").status_code == 403
    # 선택한 장비가 없거나 집계에서 처리하지 못하는 조건이 있으면 전체 기록으로 넓히지 않는다.
    unselected = _turn(client, "81000000000 이 장비의 영상 몇 개?", actor="U2")
    filtered = _turn(client, "81000000000 업로드가 되지 않은 영상 몇 개?", actor="U2", sequence=2)
    assert unselected.json()["outcome"] == filtered.json()["outcome"] == "needs_input"
    model.assert_not_called()
    # 권한 밖의 스킬이 섞이면 허용된 집계까지 실행 전에 거부한다.
    model.side_effect = [
        AnswerResult('{"action":"read","tools":["video_count","device_connection"]}', "ollama", True),
        AnswerResult('{"action":"inspect","tools":["video_count"]}', "ollama", True),
        AnswerResult('{"action":"read","tools":["last_recorded_at"]}', "ollama", True),
        AnswerResult("녹화는 1건이며 마지막은 2026-12-03 09:40:31이에요.", "ollama", True),
        AnswerResult('{"action":"read","tools":["video_count"]}', "ollama", True),
        AnswerResult("2026-12-03 녹화는 1건이에요.", "ollama", True),
    ]
    assert _turn(client, question, actor="U2", sequence=3).json()["outcome"] == "failed"
    records[0].assert_not_called()
    # 같은 요청의 두 단계에서 모두 웹용 스킬만 사용하고 하나의 집계를 공유한다.
    permitted = _turn(client, question)
    assert permitted.status_code == 200
    evidence, = permitted.json()["evidence"]
    assert evidence["count"] == 1
    assert evidence["lastRecordedAt"].endswith("09:40:31+09:00")
    assert "녹화는 1건이며 마지막은 2026-12-03 09:40:31" in permitted.json()["messages"][0]["body"]
    second = model.call_args_list[2].args[0]
    observation = second.evidence["observations"]["video_count"]
    assert observation["source"] == "recordings" and observation["facts"]["count"] == 1
    final = model.call_args.args[0].evidence
    assert final["video_count"] == observation
    assert final["last_recorded_at"]["facts"]["lastRecordedAt"] == "2026-12-03 09:40:31"
    assert "81000000000" not in str(model.call_args_list)
    records[0].assert_called_once()

    # 날짜만 이어받고 새 질문에 없는 마지막 시각은 본문에 덧붙이지 않는다.
    followup = _turn(client, "같은 바코드 그 날 녹화 몇 개?", sequence=2).json()
    assert followup["evidence"][0]["startDate"] == "2026-12-03"
    assert "마지막" not in followup["messages"][0]["body"]
    changed = _turn(client, "82000000000 그 날 녹화 몇 개?", sequence=3)
    assert changed.json()["outcome"] == "needs_input"
    assert records[0].call_count == 2
