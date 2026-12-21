"""같은 질문의 수량, 녹화 여부, 마지막 시각은 같은 DB 집계에서 꺼낸다."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any

from pymysql import MySQLError

from boxer_company.assistant.agent.skills import SUMMARY_TOOLS
from boxer_company.assistant.contracts import (
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import NaturalLanguageReadDecision
from boxer_company.config.deployment import get_timezone_label
from boxer_company.integrations import box_db
from boxer_company.recordings.context import RequestScopedRecordingsContext


def load_barcode_summary(barcode: str, start: date | None, end: date | None) -> dict[str, Any]:
    """슬랙과 웹 모두 같은 현지 날짜 경계로 전체 기간 또는 날짜별 집계를 한 번 읽는다."""
    if start is None:
        return box_db._load_recordings_timeline_summary_by_barcode(barcode)
    return box_db._dated_recordings_summary(barcode, start.isoformat(), end.isoformat() if end else None)


@dataclass(slots=True)
class RecordingSummary:
    recordings: RequestScopedRecordingsContext
    _cache: dict[tuple[date | None, date | None], dict[str, Any] | None] = field(
        default_factory=dict
    )

    def read(self, decision: NaturalLanguageReadDecision) -> CompanyAssistantResult:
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
        if not data or data.get("recordingCount") is None:
            return build_message_result(
                route=decision.intent,
                outcome="failed",
                body="녹화 기록을 조회할 수 없어.",
                fallback_reason="recording_summary_failed",
            )
        count = int(data["recordingCount"])
        period = (f"{start} ~ {end}" if end else str(start)) if start else "전체 기간"
        label = f"`{barcode}` {period}({get_timezone_label()})"
        if not count:
            text = f"{label} 녹화 기록은 0건이야. 실제 촬영 시도 여부는 로그 확인이 필요해."
        elif decision.intent == "last_recorded_at":
            last = data.get("lastRecordedAt")
            if not last:
                return build_message_result(
                    route=decision.intent,
                    outcome="no_evidence",
                    body=f"{label} 마지막 녹화 시각은 확인되지 않아.",
                )
            text = f"{label} 마지막 녹화 시각은 {box_db._format_recorded_at_local(last)}이야."
        else:
            text = f"{label} 녹화 기록은 {count}건이야."
        return build_message_result(
            route=decision.intent, outcome="answered", body=text
        )
