from typing import Any

from boxer_company_api.scheduling.coordinator import JsonAutomationCycleStateStore


def replace_cycle_state(
    store: JsonAutomationCycleStateStore,
    key: str,
    state: dict[str, Any],
) -> None:
    """테스트 fixture도 production의 atomic cycle mutation만 사용한다."""

    store.mutate_cycle(
        key,
        lambda _exists, _current: (state, None),
    )
