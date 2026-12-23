"""같은 녹화 건의 서버 제한 이력과 당시 장비 검증 근거를 조회한다."""

from __future__ import annotations

import json
import re
from collections import deque
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timedelta
from functools import cached_property
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError
from pymysql import MySQLError

from boxer.core import settings as core
from boxer_company.accounts.barcode_validation import (
    _BLOCKING_SPECIAL_TYPE_LABELS,
    _format_local_datetime,
    _load_restriction_history,
    _normalize_special_barcode_type,
)
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.config import settings
from boxer_company.config.deployment import (
    get_deployment_profile,
    report_local_datetime,
)
from boxer_company.integrations.box_db import (
    _load_recordings_timeline_summary_by_barcode,
    _local_date_to_utc_range,
    _to_local_datetime,
)
from boxer_company.integrations.s3 import _fetch_s3_device_log_lines
from boxer_company.recordings.barcode_log import (
    _BARCODE_VALIDATION_RESULT_PATTERN,
    _BLOCKING_BARCODE_RESULTS,
    _SCAN_ONLY_BLOCK_LOOKAHEAD_LINES,
    _extract_scan_events_with_line_no,
    _extract_time_label_from_line,
    _scan_event_matches_barcode,
    _time_label_to_seconds,
)

_SYNC_DATE = re.compile(r"(?:requestSyncDate=|Barcode sync date saved: )(\d{4}-\d{2}-\d{2})")
_SYNC_FAILURE = re.compile(
    r"Sync Barcode (?:Partial Failure|Error)|Invalid barcode sync response|"
    r"Scheduled barcode sync failed|Initial barcode sync (?:failed|did not complete)"
)
_KNOWN_RESULTS = _BLOCKING_BARCODE_RESULTS | {"EXPIRED", "VALID", "NOT_REGISTERED"}


def _failure(source: str, notice: str = "조회 중 오류가 발생해 해당 근거를 확인하지 못했어.") -> SkillResult:
    """공급자 예외나 접근 제한을 정상 조회 후 근거가 없는 경우와 구분한다."""
    return SkillResult(source=source, outcome="failed", notice=notice, reason="validation_lookup_failed")


@dataclass(frozen=True)
class _Config:
    stamp: str = field(compare=False)
    version: str
    check: str
    cursor: str

    def describe(self, also: str | None = None) -> str:
        when = f"{self.stamp}, {also} 모두" if also else self.stamp
        return f"{when} 핑크 검사 {self.check}, 증분 기준일 {self.cursor}, 앱 {self.version}."


@dataclass(frozen=True)
class _Scan:
    recorded_at: datetime
    result: str
    query_error: bool
    version: str | None


def _config(stamp: str, payload: str) -> _Config | None:
    # All Configs에는 인증 정보도 섞여 있다. 필요한 세 필드만 형식 검증 후 남긴다.
    try:
        obj = json.loads(payload)
    except (ValueError, RecursionError):
        return None
    if isinstance(obj, list):
        obj = {key: value for row in obj if isinstance(row, dict) for key, value in row.items()}
    if not isinstance(obj, dict):
        return None
    version = str(obj.get("BOX_VERSION", ""))
    if not re.fullmatch(r"\d{1,3}\.\d{1,3}\.\d{1,4}", version):
        version = "미확인"
    check = {"0": "꺼짐", "1": "켜짐"}.get(str(obj.get("cfg1_check_pink_barcode")), "미확인")
    try:
        cursor = date.fromisoformat(str(obj.get("cfg1_barcode_sync_date"))).isoformat()
    except ValueError:
        cursor = "미확인"
    return _Config(stamp, version, check, cursor)


def _sync_event(line: str) -> tuple[str, str | None] | None:
    """서버 표시 문장을 재해석할 필요 없이 이벤트 종류와 기준일만 분리한다."""
    if _SYNC_FAILURE.search(line):
        return "동기화 실패", None
    if "Barcode sync stopped without date progress" in line:
        return "기준일 미전진", None
    if "Scheduled barcode sync completed" in line:
        return "예약 동기화 종료", None
    match = _SYNC_DATE.search(line)
    if match:
        event = "증분 요청" if "requestSyncDate=" in line else "기준일 저장"
        return event, match[1]
    return None


def _log_clock(line: str, date_label: str) -> str | None:
    # 시각만 있는 옛 로그는 파일 날짜를 따른다. 본문 안에 찍힌 시각이나 다른 날짜는 제외한다.
    if not line.startswith(("[", date_label)):
        return None
    clock = _extract_time_label_from_line(line[:19])
    return clock.zfill(8) if _time_label_to_seconds(clock) is not None else None


def _scan_result(lines: list[str], barcode: str, recorded_at: datetime) -> tuple[str, bool, str]:
    # 같은 날의 다른 스캔 결과가 섞이지 않게 DB recordedAt(스캔 시각)과 바코드를 모두 대조한다.
    events = _extract_scan_events_with_line_no(lines)
    day = recorded_at.date().isoformat()
    matches = [
        e
        for e in events
        if _scan_event_matches_barcode(e, barcode)
        and _log_clock(lines[e["line_no"] - 1], day) == recorded_at.strftime("%H:%M:%S")
    ]
    if len(matches) != 1:
        return "", False, ""
    start = matches[0]["line_no"]
    stop = next((e["line_no"] - 1 for e in events if e["line_no"] > start), len(lines))
    result, query_error, started = "", False, ""
    for i in range(start, stop):
        line = lines[i]
        if not line.startswith(("[", day)):
            continue
        if i < start + _SCAN_ONLY_BLOCK_LOOKAHEAD_LINES:
            if f"Error querying barcode {barcode}:" in line:
                query_error = True
            match = _BARCODE_VALIDATION_RESULT_PATTERN.search(line)
            if match and match[1] == barcode and match[2] in _KNOWN_RESULTS:
                if result and result != match[2]:
                    return "", False, ""
                result = match[2]
        if "Started recording" in line and f"| {barcode} |" in line:
            started = _log_clock(line, day) or ""
            break
    return result, query_error, started


class ValidationInvestigation:
    """한 질문의 검증된 바코드와 장비만 사용한다. 도구 호출 인자로 범위를 바꿀 수 없다."""

    def __init__(
        self, barcode: str, device_name: str, log_date: str | None, *, get_s3_client: Callable[[], Any]
    ) -> None:
        self._barcode = barcode
        self._device = device_name
        self._date = log_date
        self._get_s3_client = get_s3_client
        self._configs: list[_Config] = []
        # 출력과 모델이 함께 쓰는 최근 세 건만 보관한다. 동기화 재시도 횟수만큼 메모리가 늘지 않는다.
        self._sync: deque[dict[str, str | None]] = deque(maxlen=3)
        self._missing: list[str] = []
        self._failed_days: list[str] = []
        self._answers: dict[str, SkillResult] = {}
        self._scan_evidence: _Scan | None = None
        self._registration: datetime | None = None
        self._updated: datetime | None = None
        self._pink_without_exception = False
        self._checked_sync = False
        self._clarification: SkillResult | None = None
        self.resolved_date: str | None = None

    @property
    def needs_input(self) -> bool:
        return bool(self._clarification)

    @property
    def verified_version(self) -> str | None:
        return self._scan_evidence.version if self._scan_evidence else None

    def _clarify(self, message: str) -> SkillResult:
        self._clarification = SkillResult(outcome="needs_input", notice=message, reason="scan_target_required")
        return self._clarification

    def conclusion(self) -> str:
        """이미 조회한 관찰값만 대조한다. 모델의 계획과 무관하게 추가 DB/S3 호출을 하지 않는다."""
        if self._clarification:
            return self._clarification.notice
        scan = self._scan_evidence
        if not scan:
            return "해당 녹화의 장비 검증 판정을 확인하지 못해 허용 원인은 미확정이야."
        if scan.result == "VALID":
            return "장비가 VALID로 판정했어. 이 판정만으로 검사 설정이나 동기화 상태를 확정할 수 없어."
        if scan.result != "NOT_REGISTERED":
            return "장비의 차단 판정과 녹화 기록이 일치하지 않아. 같은 스캔에서 녹화됐는지 확인이 필요해."
        if not scan.version:
            return "장비는 미등록으로 판정했어. 당시 앱 버전의 녹화 허용 정책은 확인이 필요해."
        if scan.query_error:
            return "장비 DB 조회 오류로 미등록 판정 후 녹화가 허용됐어. 동기화 지연 여부는 알 수 없어."
        registered, updated = self._registration, self._updated
        if registered and registered > scan.recorded_at:
            return "장비는 미등록으로 판정해 녹화를 허용했어. 현재 서버 제한 기록은 녹화 후 생성됐어."
        # 현재 유형이 녹화 뒤 바뀌었거나 예외 이력이 있으면 당시 차단 대상이었다고 가정하지 않는다.
        if not (
            self._pink_without_exception
            and registered
            and updated
            and registered <= updated < scan.recorded_at
        ):
            return "장비는 미등록으로 판정해 녹화를 허용했어. 당시 서버의 핑크 제한 적용 여부는 미확정이야."
        answer = "서버에 핑크바코드로 등록된 뒤에도 장비는 미등록으로 판정해 녹화를 허용했어."
        before, after = self._bracket(scan.recorded_at)
        if (
            self._checked_sync
            and before
            and after
            and before.check == after.check == "켜짐"
            and before.cursor != "미확인"
            and before.cursor == after.cursor < registered.date().isoformat()
        ):
            return (
                answer
                + " 스캔 전후 증분 기준일이 등록일보다 이전이라 목록 반영이 늦었을 가능성이 있지만 지연 원인은 미확정이야."
            )
        return answer + " 장비의 목록 반영 시점은 확인이 필요해."

    def lookup(self, tool: str) -> SkillResult:
        """도구별 관측값과 서버 표시를 분리한다. 실패한 조회도 같은 요청 안에서 재시도하지 않는다."""
        if tool not in {"restriction_history", "scan_validation", "sync_history"}:
            raise ValueError("unknown_validation_tool")
        if self._clarification:
            return self._clarification
        if tool not in self._answers:
            try:
                self._answers[tool] = self._lookup(tool)
            except (KeyError, MySQLError, OSError, OverflowError, RuntimeError, ValueError):
                # 외부 예외에는 SQL, 연결 정보나 S3 키가 포함될 수 있다.
                self._answers[tool] = _failure("DB" if tool == "restriction_history" else "DB+S3")
        return self._answers[tool]

    def _lookup(self, tool: str) -> SkillResult:
        # 한국용 마미박스 검증 정책과 장비 로그 시각을 다른 배포에 적용하지 않는다.
        profile = get_deployment_profile()
        if profile.country != "kr" or profile.timezone_name != "Asia/Seoul":
            return SkillResult(
                outcome="no_evidence", notice="이 바코드 검증 분석은 한국 장비만 지원해.", reason="unsupported_country",
            )
        if not re.fullmatch(r"[0-9]{11}", self._barcode) or not re.fullmatch(
            r"MB2-[A-Z0-9]{1,32}", self._device
        ):
            return self._clarify("11자리 바코드와 정확한 장비명을 알려줘.")
        if self._date is not None:
            try:
                if date.fromisoformat(self._date).isoformat() != self._date:
                    raise ValueError
            except ValueError:
                return self._clarify("녹화 날짜를 YYYY-MM-DD 형식으로 알려줘.")
        if not all((core.DB_HOST, core.DB_USERNAME, core.DB_PASSWORD, core.DB_DATABASE)):
            return _failure("DB", "DB 설정이 없어 이력을 확인할 수 없어.")
        if tool == "restriction_history":
            return self._restriction()
        if not core.S3_QUERY_ENABLED or not settings.S3_LOG_BUCKET:
            return _failure("S3", "저장 로그 조회가 비활성화되어 장비 판정을 확인할 수 없어.")
        if isinstance(self._target, SkillResult):
            return self._target
        if tool == "scan_validation":
            return self._scan(self._target)
        return self._sync_history(self._target)

    def _restriction(self) -> SkillResult:
        row, exception = _load_restriction_history(self._barcode)
        parts = ["서버 제한 목록(KST)"]
        facts: dict[str, object] = {}
        if row:
            kind = _normalize_special_barcode_type(row.get("type"))
            label = kind if kind in _BLOCKING_SPECIAL_TYPE_LABELS else "기타"
            self._registration = _to_local_datetime(row.get("createdAt"))
            self._updated = _to_local_datetime(row.get("updatedAt"))
            self._pink_without_exception = kind == "FREE" and not exception
            registered = _format_local_datetime(row.get("createdAt"))
            updated = _format_local_datetime(row.get("updatedAt"))
            # 사유, 등록자나 바코드는 제외하고 현재 유형과 변경 이력만 대조한다.
            facts["restriction"] = {"type": label, "createdAt": registered, "updatedAt": updated}
            if self._registration and self._registration == self._updated:
                parts.append(f"{label} 등록과 최종 갱신 {registered}.")
            else:
                parts.append(f"현재 {label}, 등록 {registered}, 최종 갱신 {updated}.")
        else:
            parts.append("현재 등록 기록 없음.")
        if exception:
            dates = {
                key: _format_local_datetime(exception.get(key)) for key in ("createdAt", "updatedAt", "deletedAt")
            }
            facts["exception"] = dates
            parts.append(
                f"핑크 예외 등록 {dates['createdAt']}, 변경 {dates['updatedAt']}, 해제 {dates['deletedAt']}."
            )
        else:
            parts.append("핑크 예외 이력 없음.")
        return SkillResult(
            source="DB", outcome="answered" if facts else "no_evidence", facts=facts, notice=" ".join(parts),
        )

    @cached_property
    def _target(self) -> datetime | SkillResult:
        # 날짜가 없을 때 최신 30건이나 첫 녹화 장비로 추정하지 않는다.
        start, end = _local_date_to_utc_range(self._date) if self._date else (None, None)
        try:
            row = _load_recordings_timeline_summary_by_barcode(
                self._barcode,
                device_name=self._device,
                utc_start=start,
                utc_end=end,
            )
        except (MySQLError, OSError, RuntimeError):
            # 두 로그 도구의 공통 선행 조회 실패도 캐시해 한 요청에서 재접속하지 않는다.
            return _failure("DB")
        count = int(row["recordingCount"])
        if not count:
            return SkillResult(
                source="DB", outcome="no_evidence", reason="missing_scan_result",
                notice="지정한 바코드와 장비에 일치하는 녹화 DB 기록이 없어 장비 로그는 조회하지 않았어.",
            )
        first = _to_local_datetime(row.get("firstRecordedAt"))
        last = _to_local_datetime(row.get("lastRecordedAt"))
        if not first or not last or (self._date and first.date().isoformat() != self._date):
            return SkillResult(
                source="DB", outcome="no_evidence", reason="missing_scan_result",
                notice="녹화 시각이 확인되지 않아 장비 로그는 조회하지 않았어.",
            )
        if first.date() != last.date():
            return self._clarify("해당 장비에서 같은 바코드가 여러 날 녹화됐어. 조사할 날짜를 알려줘.")
        if count > 1:
            return self._clarify("같은 날 녹화가 여러 건이야. 어느 녹화인지 추가 확인이 필요해.")
        self.resolved_date = first.date().isoformat()
        return first

    @cached_property
    def _s3(self) -> Any:
        return self._get_s3_client()

    def _day(self, day: date) -> list[str]:
        label = day.isoformat()
        try:
            data = _fetch_s3_device_log_lines(self._s3, self._device, label, tail_only=False)
        except (BotoCoreError, ClientError, OSError, RuntimeError, ValueError):
            self._failed_days.append(label)
            return []
        # GetObject 전용 권한으로 파일 부재와 접근 제한을 구분할 수 없을 때도 실패로 둔다.
        if data.get("lookup_status") == "not_found_or_forbidden":
            self._failed_days.append(label)
            return []
        if not data.get("found") or not data.get("lines"):
            self._missing.append(label)
            return []
        lines = data["lines"]
        for line in lines:
            if "All Configs:" not in line and "sync" not in line.lower():
                continue
            clock = _log_clock(line, label)
            if not clock:
                continue
            stamp = f"{label} {clock}"
            if "All Configs:" in line:
                cfg = _config(stamp, line.partition("All Configs:")[2])
                if cfg:
                    self._configs.append(cfg)
            elif event := _sync_event(line):
                self._sync.append({"at": stamp, "kind": event[0], "cursor": event[1]})
        return lines

    @cached_property
    def _observation(self) -> tuple[str, bool, str]:
        target = self._target
        assert isinstance(target, datetime)
        # 스캔 전후 설정을 최대 하루씩 확인한다. 원문은 파싱 직후 버리고 관찰값만 요청 안에서 공유한다.
        self._day(target.date() - timedelta(days=1))
        result = _scan_result(self._day(target.date()), self._barcode, target)
        if target.date() < report_local_datetime().date():
            self._day(target.date() + timedelta(days=1))
        return result

    def _bracket(self, target: datetime) -> tuple[_Config | None, _Config | None]:
        stamp = target.strftime("%Y-%m-%d %H:%M:%S")
        before = next((c for c in reversed(self._configs) if c.stamp < stamp), None)
        after = next((c for c in self._configs if c.stamp >= stamp), None)
        return before, after

    def _scan(self, target: datetime) -> SkillResult:
        """녹화 당일의 판정만 성공으로 본다. 전후 로그의 누락은 앱 버전 판정에만 영향을 준다."""
        result, failure, started = self._observation
        parts = [f"녹화 DB(KST) {target:%Y-%m-%d %H:%M:%S}."]
        if not result:
            if target.date().isoformat() in self._failed_days:
                return _failure("S3", f"{parts[0]} 당일 로그 조회 실패로 장비 스캔 판정을 확인할 수 없어.")
            return SkillResult(
                source="DB+S3", outcome="no_evidence", reason="missing_scan_result",
                notice=f"{parts[0]} 같은 시각의 장비 스캔 판정을 확인할 수 없어.",
            )
        parts.append(f"스캔 판정 {result}.")
        before, after = self._bracket(target)
        # v2.11.314~322의 BarcodeManager.isValidBarcode와 app.js에서 확인한 정책이다.
        version = (
            before.version
            if (
                before
                and after
                and before.version == after.version
                and re.fullmatch(r"2\.11\.(?:31[4-9]|32[0-2])", before.version)
            )
            else None
        )
        self._scan_evidence = _Scan(target, result, failure, version)
        if result == "NOT_REGISTERED":
            if failure:
                parts.append("장비 DB 조회 오류로 미등록 판정이 나와 실제 목록 누락 여부는 미확정이야.")
            else:
                parts.append("장비 DB 조회 오류 기록은 없어.")
            if version:
                parts.append(f"스캔 전후 앱 v{version}에서는 미등록으로 판정하면 녹화를 허용해.")
            else:
                parts.append("스캔 당시 버전의 미등록 처리 정책은 확인이 필요해.")
        if started:
            parts.append(f"장비 녹화 시작 {started}.")
        # 장비 자체의 바코드 DB 조회 오류는 실제 스캔에서 관측한 사건이다.
        # 박서가 S3 조회에 실패한 경우와 구분해서 모델의 추가 조사 근거로 전달한다.
        return SkillResult(
            source="DB+S3", notice=" ".join(parts),
            facts={
                "recordedAt": target.isoformat(), "result": result, "deviceQueryError": failure,
                "verifiedVersion": version, "recordingStartedAt": started or None,
            },
        )

    def _sync_history(self, target: datetime) -> SkillResult:
        """스캔 전후 설정과 최근 동기화만 공유한다. 일부 날짜에 실패해도 확인한 관측값은 보존한다."""
        _ = self._observation
        before, after = self._bracket(target)
        configs = [c for c in (before, after) if c]
        parts = ["장비 설정과 동기화 이력(KST)"]
        if before and after and before == after:
            parts.append(before.describe(after.stamp))
        else:
            parts.extend(c.describe() for c in configs)
        if after:
            changed = next(
                (c for c in self._configs if c.stamp > after.stamp and c.cursor != after.cursor), None
            )
            if changed:
                configs.append(changed)
                parts.append(changed.describe())
        events = list(self._sync)
        # 빈 설정도 스캔과 가장 가까운 시점이면 보존해야 낡은 앱 버전을 대신 쓰지 않는다.
        # 다만 시각만 있고 세 항목이 전부 미확인이면 동기화 근거가 확보된 것은 아니다.
        self._checked_sync = bool(events) or any(
            value != "미확인" for config in configs for value in (config.version, config.check, config.cursor)
        )
        for event in events:
            cursor = f" {event['cursor']}" if event["cursor"] else ""
            parts.append(f"{event['at']} {event['kind']}{cursor}.")
        if not events:
            parts.append("증분 요청과 결과 기록을 확인하지 못해 실행 여부는 미확인.")
        if self._missing:
            parts.append(f"로그 미수집 {', '.join(self._missing)}.")
        if self._failed_days:
            parts.append(f"로그 확인 불가(조회 실패) {', '.join(self._failed_days)}.")
        parts.append(
            "cfg1_barcode_sync_date는 다음 증분 조회 시작일(당일 포함)이야. "
            "마지막 성공 시각이나 그날까지 전체 반영을 뜻하지 않아."
        )
        notice = "\n".join(parts)
        if not self._checked_sync:
            if self._failed_days:
                return _failure("S3", notice)
            return SkillResult(source="S3", outcome="no_evidence", notice=notice)
        return SkillResult(
            source="S3", notice=notice,
            facts={
                "configs": [asdict(config) for config in configs], "events": events,
                "missingDays": self._missing, "failedDays": self._failed_days,
            },
        )
