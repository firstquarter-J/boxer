"""합성 DB 및 저장 로그로 스캔 시점, 동기화 경계와 근거 격리를 확인한다."""

from datetime import datetime
from unittest.mock import Mock

import pytest

from boxer_company.recordings import validation_investigation as mod
from tests.company.recordings import validation_fixtures
from tests.company.recordings.validation_fixtures import (
    _BARCODE,
    _DAY,
    _PRIVATE,
    _RECORDED,
    _SERVER,
    _cfg,
)

records = validation_fixtures.records
_DEVICE = "MB2-X00001"


def _case(day=_DAY):
    return mod.ValidationInvestigation(_BARCODE, _DEVICE, day, get_s3_client=Mock(return_value="s3"))


def test_db_query_errors_and_sync_failures_are_distinct(records):
    _, history, _, daily, _ = records
    cursor = history.return_value.cursor.return_value.__enter__.return_value
    cursor.fetchone.side_effect = [None, {"createdAt": _SERVER, "updatedAt": _SERVER, "deletedAt": _RECORDED}]
    daily[_DAY].insert(
        3, f"2026-12-03_09:40:31.189 [app] error: Error querying barcode {_BARCODE}: {_PRIVATE}"
    )
    daily[_DAY].extend(
        [
            "2026-12-03_23:54:02 [app] info: Barcode sync iteration 1/3 started. requestSyncDate=2026-11-26",
            f"2026-12-03_23:54:05 [app] error: Scheduled barcode sync failed: {_PRIVATE}",
        ]
    )
    case = _case()
    restriction = case.lookup("restriction_history")
    assert "현재 등록 기록 없음" in restriction.notice and "해제 2026-12-03 09:40:31" in restriction.notice
    sync = case.lookup("sync_history")
    assert case.verified_version is None
    scan = case.lookup("scan_validation")
    assert scan.outcome == "answered" and scan.facts["deviceQueryError"] is True
    assert "장비 DB 조회 오류로" in scan.notice and "목록 누락 여부는 미확정" in scan.notice
    assert "증분 요청 2026-11-26" in sync.notice and "동기화 실패" in sync.notice
    assert _PRIVATE not in str((scan, sync))


@pytest.mark.parametrize(
    ("count", "last", "ask"),
    [(0, None, False), (2, _RECORDED, True)],
)
def test_empty_or_ambiguous_device_match_never_reads_device_logs(count, last, ask, records):
    db, _, fetch, _, row = records
    row.update(recordingCount=count, lastRecordedAt=last)
    case = _case(None)
    scan = case.lookup("scan_validation")
    assert case.lookup("sync_history") == scan
    assert scan.outcome == ("needs_input" if ask else "no_evidence")
    assert case.resolved_date is None
    db.assert_called_once()
    fetch.assert_not_called()


@pytest.mark.parametrize("changed", ["other_scan", "wrong_day", "wrong_barcode"])
def test_scan_validation_does_not_borrow_next_scan_or_other_date(changed, records):
    *_, daily, _ = records
    if changed == "other_scan":
        daily[_DAY].insert(3, f"2026-12-03_11:25:15 [app] info: Scanned : {_BARCODE}")
    elif changed == "wrong_day":
        daily[_DAY][2] = daily[_DAY][2].replace(_DAY, "2026-12-01")
    else:
        daily[_DAY][3] = daily[_DAY][3].replace(_BARCODE, "00000000001")
    case = _case()
    answer = case.lookup("scan_validation")
    assert answer.outcome == "no_evidence" and not answer.facts and "확인할 수 없어" in answer.notice


def test_unknown_firmware_does_not_borrow_another_versions_policy(records):
    _, _, _, daily, _ = records
    daily["2026-12-02"] = [_cfg("2026-12-02_17:47:37", version="2.10.1")]
    case = _case()
    scan = case.lookup("scan_validation")
    assert case.verified_version is None
    assert scan.facts["result"] == "NOT_REGISTERED" and "정책은 확인이 필요" in scan.notice
    assert "녹화를 허용" not in scan.notice


def test_us_deployment_cannot_read_korean_restriction_evidence(monkeypatch, records):
    db, history, fetch, _, _ = records
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    case = _case()
    case.lookup("scan_validation")
    case.lookup("sync_history")
    case.lookup("restriction_history")
    assert case.resolved_date is None
    db.assert_not_called()
    history.assert_not_called()
    fetch.assert_not_called()


def test_provider_exceptions_and_missing_logs_never_leak_raw_details(records):
    _, history, fetch, _, _ = records
    history.side_effect = RuntimeError(_PRIVATE)
    fetch.side_effect = RuntimeError(_PRIVATE)
    case = _case()
    restriction = case.lookup("restriction_history")
    scan = case.lookup("scan_validation")
    sync = case.lookup("sync_history")
    assert all(result.outcome == "failed" and not result.facts for result in (restriction, scan, sync))
    assert "오류" in restriction.notice and "확인할 수 없어" in scan.notice and "로그 확인 불가" in sync.notice
    assert _PRIVATE not in str((restriction, scan, sync))


@pytest.mark.parametrize("variant", ["later", "exception", "disabled", "error"])
def test_unknown_scan_policy_or_different_server_history_does_not_claim_sync_lag(variant, records):
    _, history, _, daily, _ = records
    if variant in {"later", "exception"}:
        future = datetime(2026, 12, 5)
        cursor = history.return_value.cursor.return_value.__enter__.return_value
        cursor.fetchone.side_effect = [
            {
                "type": "FREE",
                "createdAt": future if variant == "later" else _SERVER,
                "updatedAt": future if variant != "exception" else _SERVER,
            },
            {"createdAt": _SERVER} if variant == "exception" else None,
        ]
    elif variant == "disabled":
        daily[_DAY][-1] = _cfg("2026-12-03_15:12:09", check=0)
    elif variant == "error":
        daily[_DAY].insert(
            3, f"2026-12-03_09:40:31.189 [app] error: Error querying barcode {_BARCODE}: database unavailable"
        )
    case = _case()
    for tool in ("scan_validation", "restriction_history", "sync_history"):
        case.lookup(tool)
    result = case.conclusion()
    assert "반영이 늦었을 가능성" not in result
    if variant == "later":
        assert "녹화 후 생성" in result
    if variant == "error":
        assert "장비 DB 조회 오류" in result
