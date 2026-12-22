"""API와 녹화 조사 테스트에서 같은 DB 이력과 장비 로그를 사용한다."""

import json
from datetime import datetime
from unittest.mock import MagicMock, Mock

import pytest

from boxer_company.accounts import barcode_validation
from boxer_company.integrations import box_db
from boxer_company.recordings import validation_investigation as mod

_BARCODE = "81000000000"
_DAY = "2026-12-03"
_RECORDED = datetime(2026, 12, 3, 0, 40, 31)
_PRIVATE = "do-not-display-00000000001"
_SERVER = datetime(2026, 12, 1, 4, 40, 51)


def _cfg(when: str, cursor="2026-11-26", check=1, version="2.11.317") -> str:
    payload = [
        {"cfg1_barcode_sync_date": cursor},
        {"cfg1_check_pink_barcode": check},
        {"BOX_VERSION": version},
        {"unrelated": _PRIVATE},
    ]
    return f"{when}.000 [app] info: All Configs: {json.dumps(payload)}"


@pytest.fixture
def records(monkeypatch):
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "kr")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Seoul")
    monkeypatch.setenv("AWS_REGION", "ap-northeast-2")
    monkeypatch.setattr(mod, "report_local_datetime", lambda: datetime(2026, 12, 15))
    for key in ("DB_HOST", "DB_USERNAME", "DB_PASSWORD", "DB_DATABASE"):
        monkeypatch.setattr(mod.core, key, "synthetic")
    monkeypatch.setattr(mod.core, "S3_QUERY_ENABLED", True)
    monkeypatch.setattr(mod.settings, "S3_LOG_BUCKET", "synthetic")
    db = MagicMock()
    monkeypatch.setattr(box_db, "_create_db_connection", db)
    history = MagicMock()
    monkeypatch.setattr(barcode_validation, "_create_db_connection", history)
    row = {"recordingCount": 1, "firstRecordedAt": _RECORDED, "lastRecordedAt": _RECORDED}
    db.return_value.cursor.return_value.__enter__.return_value.fetchone.return_value = row
    history_cursor = history.return_value.cursor.return_value.__enter__.return_value
    history_cursor.fetchone.side_effect = [
        {"type": "FREE", "createdAt": _SERVER, "updatedAt": _SERVER, "reason": _PRIVATE},
        None,
    ]
    daily = {
        "2026-12-02": [_cfg("2026-12-02_17:47:37")],
        _DAY: [
            "2026-12-03_09:40:21.003 [app] info: Scanned : 00000000001",
            "2026-12-03_09:40:21.004 [app] info: Barcode validation result: barcode=00000000001, result=EXPIRED",
            f"2026-12-03_09:40:31.188 [app] info: Scanned : {_BARCODE}",
            f"2026-12-03_09:40:31.190 [app] info: Barcode validation result: barcode={_BARCODE}, result=NOT_REGISTERED",
            f"2026-12-03_09:41:03.346 [Recorder] info: Started recording : {_PRIVATE} | {_BARCODE} ||| segment : 0",
            _cfg("2026-12-03_15:12:09"),
        ],
        "2026-12-04": [_cfg("2026-12-04_03:14:18", cursor=_DAY)],
    }
    fetch = Mock(side_effect=lambda client, device, day, tail_only: {"found": True, "lines": daily[day]})
    monkeypatch.setattr(mod, "_fetch_s3_device_log_lines", fetch)
    return db, history, fetch, daily, row
