"""합성 DB 및 저장 로그로 스캔 시점, 동기화 경계와 근거 격리를 확인한다."""

import json
from datetime import datetime
from unittest.mock import MagicMock, Mock, call

import pytest

from boxer_company.accounts import barcode_validation
from boxer_company.integrations import box_db
from boxer_company.recordings import validation_investigation as mod

_BARCODE = "81000000000"
_DEVICE = "MB2-X00001"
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


def _case(day=_DAY):
    return mod.ValidationInvestigation(_BARCODE, _DEVICE, day, get_s3_client=Mock(return_value="s3"))


@pytest.mark.parametrize("day", [_DAY, None])
def test_direct_and_implicit_unique_day_use_same_checked_recordings_scope(day, records):
    db, history, fetch, _, _row = records
    case = _case(day)
    db.assert_not_called()
    history.assert_not_called()
    restriction = case.lookup("restriction_history")
    assert "FREE" in restriction and "2026-12-01 13:40:51" in restriction
    assert "핑크 예외 이력 없음" in restriction
    fetch.assert_not_called()
    scan = case.lookup("scan_validation")
    assert "NOT_REGISTERED" in scan and "미등록으로 판정하면 녹화를 허용" in scan
    assert "오류 기록은 없어" in scan and "09:41:03" in scan and "EXPIRED" not in scan
    sync = case.lookup("sync_history")
    assert "2026-11-26" in sync and "증분 기준일 2026-12-03" in sync
    assert "시작일" in sync and "실행 여부는 미확인" in sync
    assert "핑크 검사 켜짐" in sync
    assert case.has_scan_evidence and case.has_evidence and not case.needs_input
    assert case.verified_version == "2.11.317"
    assert case.resolved_date == _DAY
    assert case.lookup("scan_validation") == scan
    assert case.lookup("sync_history") == sync
    assert case.lookup("restriction_history") == restriction
    for hidden in (_PRIVATE, "00000000001", _BARCODE, "All Configs:"):
        assert hidden not in restriction + scan + sync
    fetch.assert_has_calls(
        [
            call("s3", _DEVICE, "2026-12-02", tail_only=False),
            call("s3", _DEVICE, _DAY, tail_only=False),
            call("s3", _DEVICE, "2026-12-04", tail_only=False),
        ]
    )
    assert fetch.call_count == 3
    db.assert_called_once()
    history.assert_called_once()
    cursor = db.return_value.cursor.return_value.__enter__.return_value
    sql, params = cursor.execute.call_args.args
    assert "JOIN devices d ON d.seq = r.deviceSeq" in sql and "d.deviceName = %s" in sql
    assert _DEVICE in params and _BARCODE in params and _DEVICE not in sql
    if day:
        assert params[-2:] == (datetime(2026, 12, 2, 15), datetime(2026, 12, 3, 15))
    history_cursor = history.return_value.cursor.return_value.__enter__.return_value
    for (sql, params), _kwargs in history_cursor.execute.call_args_list:
        assert sql.startswith("SELECT ") and "reason" not in sql and "createdBy" not in sql
        assert params == (_BARCODE,)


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
    assert "현재 등록 기록 없음" in restriction and "해제 2026-12-03 09:40:31" in restriction
    sync = case.lookup("sync_history")
    scan = case.lookup("scan_validation")
    assert "장비 DB 조회 오류로" in scan and "목록 누락 여부는 미확정" in scan
    assert "증분 요청 2026-11-26" in sync and "동기화 실패" in sync
    assert _PRIVATE not in scan + sync


@pytest.mark.parametrize(
    ("count", "last", "ask"),
    [(0, None, False), (2, datetime(2026, 12, 4), True), (2, _RECORDED, True)],
)
def test_empty_or_ambiguous_device_match_never_reads_device_logs(count, last, ask, records):
    db, _, fetch, _, row = records
    row.update(recordingCount=count, lastRecordedAt=last)
    case = _case(None)
    assert case.lookup("sync_history") == case.lookup("scan_validation")
    assert case.needs_input == ask and not case.has_scan_evidence and not case.has_evidence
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
    assert "NOT_REGISTERED" not in answer and "확인할 수 없어" in answer
    assert not case.has_scan_evidence


def test_unknown_firmware_does_not_borrow_another_versions_policy(records):
    _, _, _, daily, _ = records
    daily["2026-12-02"] = [_cfg("2026-12-02_17:47:37", version="2.10.1")]
    case = _case()
    scan = case.lookup("scan_validation")
    assert case.verified_version is None
    assert "NOT_REGISTERED" in scan and "정책은 확인이 필요" in scan
    assert "녹화를 허용" not in scan


@pytest.mark.parametrize("disabled", ["database", "logs", "us", "bad_device", "bad_date"])
def test_configuration_guards_precede_external_access(monkeypatch, disabled, records):
    db, history, fetch, _, _ = records
    case = _case()
    if disabled == "database":
        monkeypatch.setattr(mod.core, "DB_HOST", "")
    elif disabled == "logs":
        monkeypatch.setattr(mod.core, "S3_QUERY_ENABLED", False)
    elif disabled == "us":
        monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "us")
        monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "America/Los_Angeles")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
    elif disabled == "bad_device":
        case = mod.ValidationInvestigation(_BARCODE, "../ignored", _DAY, get_s3_client=Mock())
    else:
        case = _case("2026-02-30")
    with pytest.raises(ValueError):
        case.lookup("admin")
    case.lookup("scan_validation")
    case.lookup("sync_history")
    if disabled != "logs":
        case.lookup("restriction_history")
    assert not case.has_evidence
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
    assert "오류" in restriction and "확인할 수 없어" in scan and "로그 확인 불가" in sync
    assert _PRIVATE not in restriction + scan + sync
    assert not case.has_scan_evidence


def test_failed_scope_lookup_is_not_retried_by_another_tool(records):
    db, _, fetch, _, _ = records
    db.side_effect = RuntimeError(_PRIVATE)
    case = _case()
    assert case.lookup("scan_validation") == case.lookup("sync_history")
    assert _PRIVATE not in case.lookup("scan_validation")
    db.assert_called_once()
    fetch.assert_not_called()


@pytest.mark.parametrize(
    "order",
    [
        ("restriction_history", "scan_validation", "sync_history"),
        ("sync_history", "scan_validation", "restriction_history"),
    ],
)
def test_conclusion_uses_only_already_selected_tool_evidence(order, records):
    db, history, fetch, _, _ = records
    case = _case()
    assert "미확정" in case.conclusion()
    db.assert_not_called()
    history.assert_not_called()
    fetch.assert_not_called()
    for tool in order:
        assert "가능성" not in case.conclusion()
        case.lookup(tool)
    assert "장비는 미등록으로 판정해 녹화를 허용" in case.conclusion()
    assert "가능성이 있지만 지연 원인은 미확정" in case.conclusion()
    assert fetch.call_count == 3
    db.assert_called_once()
    history.assert_called_once()


@pytest.mark.parametrize("variant", ["later", "updated", "exception", "disabled", "error", "missing"])
def test_unknown_scan_policy_or_different_server_history_does_not_claim_sync_lag(variant, records):
    _, history, _, daily, _ = records
    if variant in {"later", "updated", "exception"}:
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
    elif variant == "missing":
        daily["2026-12-02"].clear()
    case = _case()
    for tool in ("scan_validation", "restriction_history", "sync_history"):
        case.lookup(tool)
    result = case.conclusion()
    assert "반영이 늦었을 가능성" not in result
    if variant == "later":
        assert "녹화 후 생성" in result
    if variant == "error":
        assert "장비 DB 조회 오류" in result
