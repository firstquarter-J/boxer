"""Slack과 API의 버전 및 기능 설정이 다를 때도 조회 범위를 유지한다."""

from dataclasses import replace
from unittest.mock import Mock

from boxer_company.config import settings
from boxer_company_adapter_slack.api.client import (
    CompanyAssistantApiClient,
    _serialize_request,
)
from boxer_company_api.assistant.schemas import AssistantTurnInput
from tests.company.api.test_agent_investigation import client_for, turn
from tests.company.slack import test_agent_routing as replay

send = replay.send


def test_investigation_requires_matching_client_and_server_before_live_gate(send, monkeypatch):
    (call,), _ = send(replay._REPEATED, replay._INCIDENT)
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


def test_unmarked_slack_uses_previous_interpreter_only(send, monkeypatch):
    (call,), _ = send("81000000000 어제 영상 몇 개야?", replay._AGENT)
    marked = call.args[0]
    group = call.kwargs["route_group"]
    assert _serialize_request(marked, route_group=group)["agentRoute"] == replay._AGENT.route
    runtime = Mock()
    interpreter = runtime.answer_natural_language_read
    interpreter.return_value = None
    with client_for(runtime, privileged=False) as client:
        legacy = replace(marked, metadata={})
        assert turn(client, legacy, group).status_code == 200
        assert interpreter.call_args.args[0].metadata["legacy_natural_language_read"] is True
        assert turn(client, marked, group).status_code == 200
        assert "legacy_natural_language_read" not in interpreter.call_args.args[0].metadata
        monkeypatch.setattr(settings, "AGENT_ENABLED", False)
        assert turn(client, marked, group).status_code == 422
    assert interpreter.call_count == 2


def test_delivery_receipt_does_not_replay_the_investigation(send):
    (call,), _ = send(replay._REPEATED, replay._INCIDENT)
    api = Mock()
    CompanyAssistantApiClient.acknowledge_request_log_delivery(
        api, call.args[0], delivered=True, reply_count=1, first_replied_at_utc="2026-12-03T11:26:00Z",
    )
    ack = api.answer.call_args.args[0]
    payload = _serialize_request(ack, route_group="operations")
    assert "agentRoute" not in payload
    assert AssistantTurnInput.model_validate(payload).operationAction.name == "request_log_delivery"
