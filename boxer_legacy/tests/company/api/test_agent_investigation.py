"""실제 슬랙 요청에서 회사 API, 모델 도구 실행과 최종 근거까지 합성 데이터로 재생한다."""

from dataclasses import replace
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from boxer.answering import AnswerResult
from boxer_company.assistant import factory
from boxer_company.config import settings
from boxer_company_adapter_slack.api.client import (
    CompanyAssistantApiClient,
    _serialize_request,
)
from boxer_company_api.app import create_company_api_app
from boxer_company_api.assistant.schemas import AssistantTurnInput
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)
from tests.company.recordings import validation_fixtures
from tests.company.slack import agent_fixtures
from tests.company.slack.agent_fixtures import (
    AGENT_ANSWER,
    INCIDENT_ANSWER,
    INCIDENT_THREAD,
    REPEATED_QUESTION,
    incident_history,
)

records = validation_fixtures.records
send = agent_fixtures.send
_TOKEN = "q" * 48


def client_for(runtime, *, privileged=True):
    capabilities = {"assistant.turn.read"}
    if privileged:
        capabilities.add("assistant.operation.execute")
    app = create_company_api_app(
        settings=CompanyApiSettings(
            host="127.0.0.1",
            port=8010,
            callers=(
                CompanyApiCallerSettings(
                    caller_id="agent-test",
                    token=_TOKEN,
                    tenant_ids=frozenset({"T1"}),
                    channels=frozenset({"slack"}),
                    actor_ids=frozenset({"U1", "U2"}),
                    capabilities=frozenset(capabilities),
                ),
            ),
            natural_language_read_enabled=True,
            operations_enabled=True,
            live_device_enabled=False,
        ),
        assistant_runtime=runtime,
        readiness_probe=lambda: True,
    )
    return TestClient(app, headers={"Authorization": f"Bearer {_TOKEN}"})


@pytest.fixture
def runtime(monkeypatch):
    monkeypatch.setattr(settings, "AGENT_ENABLED", True)
    monkeypatch.setattr(factory.core_settings, "LLM_PROVIDER", "ollama")
    monkeypatch.setattr(factory, "_build_s3_client", Mock(return_value=object()))
    return factory.create_company_assistant_runtime(natural_language_read_enabled=True)


def turn(client, request, group):
    return client.post(
        "/internal/v1/assistant/turns",
        headers={"X-Request-ID": request.request_id},
        json=_serialize_request(request, route_group=group),
    )


# 전체 스레드는 유지하고 첫 질문, 번호를 생략한 재질문, 다른 작성자의 후속 질문을 재생한다.
@pytest.mark.parametrize("index", [0, 3, 5], ids=["initial", "retry", "second-actor"])
def test_morning_conversation(index, records, send, runtime, monkeypatch):
    db, history, logs, _, _ = records
    previous = incident_history(index)
    actor, question = INCIDENT_THREAD[index]
    (call,), answer = send(question, INCIDENT_ANSWER, actor=actor, context=previous)
    assert answer == INCIDENT_ANSWER
    assert call.kwargs["route_group"] == "operations"
    assert call.args[0].context_entries == tuple(previous)
    plans = Mock(
        side_effect=[
            AnswerResult(
                '{"action":"inspect","tools":["scan_validation","restriction_history"]}',
                "ollama",
                True,
            ),
            AnswerResult('{"action":"read","tools":["sync_history"]}', "ollama", True),
        ]
    )
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", plans)
    with client_for(runtime) as client:
        reply = turn(client, call.args[0], call.kwargs["route_group"])
    assert reply.status_code == 200
    data = reply.json()
    assert (
        data["route"] == INCIDENT_ANSWER.route
        and data["outcome"] == "answered"
        and data["usedLlm"]
    )
    body = data["messages"][0]["body"]
    assert all(
        s in body
        for s in (
            "NOT_REGISTERED",
            "FREE",
            "2026-12-01",
            "2026-11-26",
            "녹화를 허용",
            "시작일",
            "미확정",
        )
    )
    assert "82000000000" not in body and "do-not-display" not in body
    assert db.call_count == history.call_count == 1 and logs.call_count == 3
    assert plans.call_count == 2
    assert (
        "NOT_REGISTERED"
        in plans.call_args.args[0].evidence["observations"]["scan_validation"]
    )
    assert "81000000000" not in str(plans.call_args_list) and "MB2-X00001" not in str(
        plans.call_args_list
    )


def test_privilege_boundary_precedes_agent(runtime, records, send, monkeypatch):
    (call,), _ = send(INCIDENT_THREAD[0][1], INCIDENT_ANSWER)
    plan = Mock()
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", plan)
    with client_for(runtime, privileged=False) as client:
        assert turn(client, call.args[0], "operations").status_code == 403
    with client_for(runtime) as client:
        plain = replace(call.args[0], metadata={})
        assert turn(client, plain, "natural_language_read").status_code == 422
    plan.assert_not_called()
    for provider in records[:3]:
        provider.assert_not_called()


def test_unavailable_planner_in_verified_investigation_only(
    runtime, records, send, monkeypatch
):
    (call,), _ = send(INCIDENT_THREAD[0][1], INCIDENT_ANSWER)
    model = Mock(return_value=AnswerResult("", "claude", False, "timeout"))
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", model)
    with client_for(runtime) as client:
        response = turn(client, call.args[0], "operations")
    data = response.json()
    assert data["outcome"] == "answered" and not data["usedLlm"]
    assert (
        data["fallbackReason"] == "timeout"
        and "NOT_REGISTERED" in data["messages"][0]["body"]
    )
    assert records[2].call_count == 3
    model.assert_called_once()


def test_multitool_summary_and_thread_change_date(runtime, records, send, monkeypatch):
    # 하나의 요청에선 같은 집계 한 번, 날짜를 바꾼 새 턴에서는 다시 조회한다.
    plan = Mock(
        side_effect=[
            AnswerResult(
                '{"action":"read","tools":["video_count","last_recorded_at"]}',
                "claude",
                True,
            ),
            AnswerResult('{"action":"read","tools":["video_count"]}', "claude", True),
            AnswerResult('{"action":"read","tools":["video_count"]}', "claude", True),
        ]
    )
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", plan)
    previous = []
    with client_for(runtime, privileged=False) as client:
        for i, question in enumerate(
            (
                "81000000000 2026-12-03 영상 수와 마지막 시각은?",
                "그날 녹화가 몇 건이라고?",
                "2026-12-04는?",
            )
        ):
            (call,), _ = send(question, AGENT_ANSWER, context=previous)
            response = turn(client, call.args[0], call.kwargs["route_group"])
            data = response.json()
            assert (
                response.status_code == 200
                and data["route"] == "agent_read"
                and data["outcome"] == "answered"
            )
            body = data["messages"][0]["body"]
            assert ("2026-12-04" if i == 2 else "2026-12-03") in body and "1건" in body
            if not i:
                assert "09:40:31" in body
            assert records[0].call_count == i + 1
            previous.append(
                {
                    "kind": "message",
                    "source": "slack",
                    "author_id": "U1",
                    "text": question,
                }
            )
    records[1].assert_not_called()
    records[2].assert_not_called()


def test_previous_admin_request_cannot_supply_barcode(
    runtime, records, send, monkeypatch
):
    previous = [
        {
            "kind": "message",
            "source": "slack",
            "author_id": "U1",
            "text": "DB 조회 SELECT '81000000000 녹화'",
        },
    ]
    model = Mock(
        return_value=AnswerResult(
            '{"action":"read","tools":["video_count"]}', "claude", True
        )
    )
    monkeypatch.setattr(runtime._deps.read_agent.engine, "answer", model)
    (call,), _ = send("그럼 몇 건이야?", AGENT_ANSWER, context=previous)
    with client_for(runtime, privileged=False) as client:
        response = turn(client, call.args[0], call.kwargs["route_group"])
    assert response.status_code == 200
    assert response.json()["outcome"] == "needs_input"
    assert "SELECT" not in str(model.call_args_list)
    for provider in records[:3]:
        provider.assert_not_called()


def test_investigation_requires_matching_client_and_server_before_live_gate(send, monkeypatch):
    (call,), _ = send(REPEATED_QUESTION, INCIDENT_ANSWER)
    marked = call.args[0]
    legacy = replace(marked, metadata={k: v for k, v in marked.metadata.items() if k != "agent_route"})
    runtime = Mock()
    with client_for(runtime) as client:
        # 구버전 Slack은 조사 응답을 표시할 수 없다. 같은 operations 그룹에
        # 속한 다른 명령으로 바뀌어도 실시간 기능 gate에 도달하면 안 된다.
        assert turn(client, legacy, "operations").status_code == 422
        probe = replace(marked, question="MB2-X00001 PM2 상태 확인")
        assert turn(client, probe, "operations").status_code == 422
        monkeypatch.setattr(settings, "AGENT_ENABLED", False)
        assert turn(client, marked, "operations").status_code == 422
    assert not runtime.method_calls


def test_delivery_receipt_does_not_replay_the_investigation(send):
    (call,), _ = send(REPEATED_QUESTION, INCIDENT_ANSWER)
    api = Mock()
    CompanyAssistantApiClient.acknowledge_request_log_delivery(
        api, call.args[0], delivered=True, reply_count=1, first_replied_at_utc="2026-12-03T11:26:00Z",
    )
    ack = api.answer.call_args.args[0]
    payload = _serialize_request(ack, route_group="operations")
    assert "agentRoute" not in payload
    assert AssistantTurnInput.model_validate(payload).operationAction.name == "request_log_delivery"
