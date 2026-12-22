from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from boxer_company.sms.delivery_cycle import (
    initialize_automatic_sms_recovery_state,
)

_NOW = datetime(2026, 8, 20, 1, 0, tzinfo=UTC)


def test_initializer_rejects_existing_claims_without_outbox(tmp_path: Path) -> None:
    outbox = tmp_path / "sms-outbox.json"
    claims = outbox.with_name(f"{outbox.name}.automatic-claims.json")
    existing_raw = b'{"version":2,"claims":{}}\n'
    claims.write_bytes(existing_raw)
    claims.chmod(0o600)

    with pytest.raises(ValueError, match="부분 초기화"):
        initialize_automatic_sms_recovery_state(
            outbox_path=outbox,
            expected_outbox_path=outbox,
            now=_NOW,
        )

    assert claims.read_bytes() == existing_raw
    assert not outbox.exists()
