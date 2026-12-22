from __future__ import annotations

import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from boxer_company.access.membership import (
    BaseAccessSeedMember,
    ConflictError,
    LocalFileBaseAccessStore,
    StoreUnavailable,
    slack_ts_to_ordering_key,
)

WORKSPACE_ID = "T-WORKSPACE"
USER_ID = "U-USER"
NOW = datetime(2026, 8, 11, 3, 0, tzinfo=UTC)


def _store(path: Path) -> LocalFileBaseAccessStore:
    return LocalFileBaseAccessStore(state_path=path, now=lambda: NOW)


def _members() -> list[BaseAccessSeedMember]:
    return [
        BaseAccessSeedMember(user_id="U-HYUN", display_name="Hyun"),
        BaseAccessSeedMember(user_id=USER_ID, display_name="Rosa"),
    ]


def _seed(path: Path) -> LocalFileBaseAccessStore:
    store = _store(path)
    assert store.seed_members(WORKSPACE_ID, _members(), "U-HYUN") is True
    return store


@pytest.mark.parametrize("broken_content", ["{", "[]", '{"version": 2, "workspaces": {}}'])
def test_missing_or_malformed_file_fails_closed(
    tmp_path: Path,
    broken_content: str,
) -> None:
    state_path = tmp_path / "access.json"
    store = _store(state_path)
    with pytest.raises(StoreUnavailable):
        store.is_allowed(WORKSPACE_ID, USER_ID)

    state_path.write_text(broken_content, encoding="utf-8")
    os.chmod(state_path, 0o600)
    with pytest.raises(StoreUnavailable):
        store.is_allowed(WORKSPACE_ID, USER_ID)


def test_file_with_broad_permissions_fails_closed(tmp_path: Path) -> None:
    state_path = tmp_path / "access.json"
    store = _seed(state_path)
    os.chmod(state_path, 0o644)

    with pytest.raises(StoreUnavailable):
        store.is_allowed(WORKSPACE_ID, USER_ID)


def test_replay_conflict_and_stale_operation_do_not_overwrite_current_state(
    tmp_path: Path,
) -> None:
    state_path = tmp_path / "access.json"
    store = _seed(state_path)
    current_key = slack_ts_to_ordering_key("1720580002.000001")
    store.set_allowed(
        WORKSPACE_ID,
        USER_ID,
        False,
        "Rosa",
        "U-HYUN",
        current_key,
    )

    replay = store.set_allowed(
        WORKSPACE_ID,
        USER_ID,
        False,
        "Rosa",
        "U-HYUN",
        current_key,
    )
    assert (replay.allowed, replay.changed, replay.stale) == (False, False, False)

    with pytest.raises(ConflictError):
        store.set_allowed(
            WORKSPACE_ID,
            USER_ID,
            True,
            "Rosa",
            "U-HYUN",
            current_key,
        )

    stale = store.set_allowed(
        WORKSPACE_ID,
        USER_ID,
        True,
        "Rosa",
        "U-HYUN",
        slack_ts_to_ordering_key("1720580001.000001"),
    )
    assert (stale.allowed, stale.changed, stale.stale) == (False, False, True)


def test_seed_rerun_is_noop_even_after_member_was_revoked(tmp_path: Path) -> None:
    state_path = tmp_path / "access.json"
    store = _seed(state_path)
    store.set_allowed(
        WORKSPACE_ID,
        USER_ID,
        False,
        "Rosa",
        "U-HYUN",
        slack_ts_to_ordering_key("1720580001.000001"),
    )

    assert store.seed_members(WORKSPACE_ID, _members(), "U-HYUN") is False
    assert store.is_allowed(WORKSPACE_ID, USER_ID) is False
