from __future__ import annotations

from boxer_company_api.assistant.schemas import AssistantTurnInput
from boxer_company_api.transport.request_guard import MutationRequestGuard


def _turn(*, question: str, route_group: str = "operations") -> AssistantTurnInput:
    return AssistantTurnInput.model_validate(
        {
            "tenantId": "TENANT-1",
            "actorId": "ACTOR-1",
            "channel": "slack",
            "conversationId": "THREAD-1",
            "question": question,
            "locale": "ko",
            "contextEntries": [],
            "routeGroup": route_group,
        }
    )


def test_uncertain_mutation_never_expires_during_process_lifetime() -> None:
    now = [0.0]
    guard = MutationRequestGuard(
        clock=lambda: now[0],
    )
    first = guard.reserve(
        caller_id="slack-prod",
        request_id="REQ-1",
        turn=_turn(question="MB2-C00419 장비 종료해줘"),
        mutation_capable=True,
    )
    assert first.reservation is not None
    guard.mark_uncertain(first.reservation)

    now[0] = 1_000_000.0
    same_request = guard.reserve(
        caller_id="slack-prod",
        request_id="REQ-1",
        turn=_turn(question="MB2-C00419 장비 종료해줘"),
        mutation_capable=True,
    )
    new_request = guard.reserve(
        caller_id="slack-prod",
        request_id="REQ-2",
        turn=_turn(question="MB2-C00570 장비 종료해줘"),
        mutation_capable=True,
    )
    read_only_request = guard.reserve(
        caller_id="slack-prod",
        request_id="REQ-3",
        turn=_turn(question="12345678910 유저 조회"),
        mutation_capable=False,
    )

    assert same_request.status == "busy"
    assert new_request.status == "reserved"
    assert read_only_request.status == "bypass"
