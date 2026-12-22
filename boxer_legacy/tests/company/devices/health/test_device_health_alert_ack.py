from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

from boxer_company.devices.health.acknowledgement import (
    claim_device_health_alert_acknowledgement,
    ensure_device_health_alert_ack_schema,
)


def _target() -> dict[str, object]:
    return {
        "hospitalSeq": 84,
        "hospitalName": "한국의료재단(영등포)",
        "hospital": "#84 한국의료재단(영등포)",
        "room": "4층 초음파실9",
        "device": "MB2-A00140",
        "issue": "녹화 파일 증가 정지가 120초 동안 지속됐어",
    }


def test_concurrent_claims_create_exactly_one_acknowledgement(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "request_log.db"
    ensure_device_health_alert_ack_schema(db_path)
    worker_count = 8
    barrier = threading.Barrier(worker_count)

    def claim(index: int):
        # 모든 worker가 같은 카드의 write transaction에 함께 진입하도록 맞춰
        # unique claim의 first-writer-wins 보장을 실제 SQLite에서 검증한다.
        barrier.wait(timeout=5)
        return claim_device_health_alert_acknowledgement(
            workspace_id="T-LIFEX",
            channel_id="C-DEVICE-ALERT",
            message_ts="1788134832.709819",
            target=_target(),
            db_path=db_path,
            actor_user_id=f"U-{index}",
            acknowledged_at=datetime(
                2026,
                8,
                31,
                0,
                12,
                index,
                tzinfo=UTC,
            ),
        )

    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        results = list(executor.map(claim, range(worker_count)))

    created = [result for result in results if result.created]
    assert len(created) == 1
    winner = created[0]
    assert all(result.actor_user_id == winner.actor_user_id for result in results)
    assert all(
        result.acknowledged_at == winner.acknowledged_at
        for result in results
    )
