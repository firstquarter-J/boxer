"""같은 질문의 수량, 녹화 여부, 마지막 시각은 같은 DB 집계에서 꺼낸다."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date, datetime

from pymysql import MySQLError

from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import SUMMARY_TOOLS
from boxer_company.assistant.natural_language_read import NaturalLanguageReadDecision
from boxer_company.config.deployment import get_timezone_label
from boxer_company.integrations import box_db
from boxer_company.recordings.context import RequestScopedRecordingsContext
from boxer_company.recordings.device_summary import RecordingSummary as SummaryRow


def load_barcode_summary(barcode: str, start: date | None, end: date | None) -> SummaryRow:
    """전체 기간 또는 현지 날짜 경계로 한 번 조회해 장비 집계와 같은 현지 시각으로 맞춘다."""
    if start is None:
        row = box_db._load_recordings_timeline_summary_by_barcode(barcode)
    else:
        row = box_db._dated_recordings_summary(barcode, start.isoformat(), end.isoformat() if end else None)
    count = row.get("recordingCount") if row else None
    if type(count) is not int or count < 0:
        raise ValueError("invalid_recording_count")
    last = box_db._to_local_datetime(row.get("lastRecordedAt"))
    return {
        "recordingCount": count,
        "lastRecordedAt": last.isoformat(timespec="seconds") if last else None,
    }


def summary_result(
    name: str, *, start: date | None, end: date | None, count: int,
    last: str | None, label: str = "",
) -> SkillResult:
    """선택한 집계만 공개한다. 장비명, 바코드와 조회 시각은 모델 근거에 넣지 않는다."""
    facts: dict[str, object] = {
        "startDate": start.isoformat() if start else None,
        "endDate": end.isoformat() if end else None,
        "timezone": get_timezone_label(),
    }
    # 0건이면 시각도 존재하지 않는다. 기록은 있지만 시각이 누락된 경우와 구별한다.
    if name == "last_recorded_at" and count:
        if not last:
            return SkillResult(
                source="recordings", outcome="no_evidence", label=label, facts=facts,
                notice="마지막 녹화 시각은 확인되지 않아." if label else "마지막 녹화 시각은 확인할 수 없어요.",
            )
        facts["lastRecordedAt"] = datetime.fromisoformat(last).strftime("%Y-%m-%d %H:%M:%S")
    else:
        facts["count"] = count
    return SkillResult(source="recordings", label=label, facts=facts)


def render_summary(result: SkillResult, *, web: bool) -> str:
    """모델을 쓰지 않는 경로와 검증 실패 시 서버가 확인한 값만 표시한다."""
    facts = result.facts
    # 웹에서는 최종 응답에 대상과 기간이 한 번만 붙는다.
    prefix = ""
    if not web and result.label:
        start, end = facts["startDate"], facts["endDate"]
        period = f"{start} ~ {end}" if end else start or "전체 기간"
        prefix = f"{result.label} {period}({facts['timezone']}) "
    if result.notice:
        return prefix + result.notice
    if facts.get("count") == 0:
        if web:
            return "녹화 기록은 0건이에요. 촬영 시도 여부는 기록만으로 확인할 수 없어요."
        return prefix + "녹화 기록은 0건이야. 실제 촬영 시도 여부는 로그 확인이 필요해."
    if "lastRecordedAt" in facts:
        body = f"마지막 녹화 시각은 {facts['lastRecordedAt']}"
    else:
        body = f"녹화 기록은 {facts['count']:,}건" if web else f"녹화 기록은 {facts['count']}건"
    return prefix + body + ("이에요." if web else "이야.")


def valid_summary_answer(text: str, results: dict[str, SkillResult]) -> bool:
    """같은 조회 범위에서 얻은 집계의 기간 순서, 건수 단위, 마지막 시각을 보존한다."""
    plain = text.replace("**", "").replace("`", "")
    counts = {n.replace(",", "") for n in re.findall(r"(?<![\d.,])([+−-]?\d+(?:,\d{3})*)\s*건", plain)}
    dates = list(dict.fromkeys(re.findall(r"\d{4}-\d{2}-\d{2}", plain)))
    times = set(re.findall(r"\d{2}:\d{2}:\d{2}", plain))
    zones = set(re.findall(
        r"(?<![a-zA-Z])(?:KST|UTC|GMT|[ECMP][SD]T|(?:America|Asia|Pacific)/[a-zA-Z_/]+)(?![a-zA-Z])", plain,
    ))
    facts = {key: value for result in results.values() for key, value in result.facts.items()}
    last = str(facts.get("lastRecordedAt", ""))
    last_day, _, last_time = last.partition(" ")
    # 기간 조회는 같은 시각이 여러 날에 존재할 수 있어 마지막 날짜와 시각을 함께 검증한다.
    if last and facts.get("endDate") and last not in plain:
        return False
    # 1일 조회와 마지막 녹화일이 같으면 날짜는 한 번만 써도 된다.
    expected_dates = (facts.get("startDate"), facts.get("endDate"), last_day)
    return (
        counts == ({str(facts["count"])} if "count" in facts else set())
        and dates == list(dict.fromkeys(d for d in expected_dates if d))
        and times == ({last_time} if last else set())
        and zones <= {facts.get("timezone")}
    )


@dataclass(slots=True)
class RecordingSummary:
    recordings: RequestScopedRecordingsContext
    _cache: dict[tuple[date | None, date | None], SummaryRow | None] = field(
        default_factory=dict
    )

    def read(self, decision: NaturalLanguageReadDecision) -> SkillResult:
        """검증된 한 바코드에서 기간별 집계를 재사용한다. 실패도 다음 요청까지만 기억한다."""
        barcode = decision.barcode
        if (
            not barcode
            or barcode != self.recordings.barcode
            or decision.intent not in SUMMARY_TOOLS
        ):
            raise ValueError("invalid_recording_scope")
        self.recordings.validate_barcode(barcode)
        start, end = key = (decision.target_date, decision.end_date)
        if key not in self._cache:
            # 같은 턴에서 다음 도구가 같은 집계를 요청해도 실패한 DB 요청을 반복하지 않는다.
            self._cache[key] = None
            try:
                self._cache[key] = load_barcode_summary(barcode, start, end)
            except (MySQLError, OSError, RuntimeError, ValueError):
                pass
        data = self._cache[key]
        if data is None:
            return SkillResult(
                source="recordings", outcome="failed", notice="녹화 기록을 조회할 수 없어.",
                reason="recording_summary_failed",
            )
        return summary_result(
            decision.intent, start=start, end=end, count=data["recordingCount"],
            last=data["lastRecordedAt"], label=f"`{barcode}`",
        )
