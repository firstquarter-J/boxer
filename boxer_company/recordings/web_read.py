"""웹 녹화 조회의 범위 확정과 공통 집계 응답."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import re
from typing import Callable, Literal, TypedDict
from zoneinfo import ZoneInfo

from pymysql import MySQLError

from boxer.core import settings as core_settings
from boxer_company.assistant.agent.context import model_text
from boxer_company.assistant.agent.planner import Plan
from boxer_company.assistant.natural_language_read import NaturalLanguageReadError, _barcodes
from boxer_company.assistant.prompt_security import is_prompt_exfiltration_attempt
from boxer_company.assistant.routing.common import _DEVICE_NAME_TOKEN_PATTERN
from boxer_company.integrations import box_db
from boxer_company.recordings.agent_summary import SUMMARY_TOOLS
from boxer_company.recordings.device_summary import load_device_recording_summaries
from boxer_company.recordings.query_dates import recording_count_dates

KST = ZoneInfo("Asia/Seoul")
_FOLLOW_UP = re.compile(r"(?:그럼\s*|그러면\s*)?(?:은|는|도)?\s*[?!.]*", re.IGNORECASE)
_SAME_DAY = re.compile(r"(?:그럼\s*)?(?:그\s*날|같은\s*날)(?:은|는|도)?\s*[?!.]*")
_BARCODE_REFERENCE = re.compile(r"(?:그|같은|해당)\s*바코드")


@dataclass(frozen=True, slots=True)
class WebRecordingScope:
    device_seq: int | None
    device_name: str | None
    barcode: str | None
    start_date: date | None
    end_date: date | None
    tools: tuple[str, ...]


class RecordingEvidence(TypedDict):
    source: Literal["recordings"]
    deviceSeq: int | None
    deviceName: str | None
    startDate: str | None
    endDate: str | None
    queriedAt: str
    count: int
    lastRecordedAt: str | None


@dataclass(frozen=True, slots=True)
class WebRecordingAnswer:
    outcome: Literal["answered", "needs_input", "failed", "denied"]
    body: str
    scope: WebRecordingScope | None = None
    evidence: RecordingEvidence | None = None
    used_llm: bool = False


def answer_web_recording(
    question: str,
    *,
    device: tuple[int, str] | None,
    previous: WebRecordingScope | None,
    plan: Callable[[dict], Plan | None],
    received_at: datetime,
    deadline: datetime,
    clock: Callable[[], datetime],
) -> WebRecordingAnswer:
    if is_prompt_exfiltration_attempt(question):
        return WebRecordingAnswer("denied", "녹화 기록 조회 질문만 지원해요.")
    if clock() >= deadline:
        return WebRecordingAnswer("failed", "질문 처리 시간이 초과됐어요.")
    device_seq, device_name = device or (None, None)
    names = {name.casefold() for name in _DEVICE_NAME_TOKEN_PATTERN.findall(question)}
    if names and (device_name is None or names != {device_name.casefold()}):
        return WebRecordingAnswer("needs_input", "장비 현황에서 확인할 장비를 선택해 주세요.")

    barcodes = _barcodes(question)
    if len(barcodes) > 1:
        return WebRecordingAnswer("needs_input", "바코드 한 개를 입력해 주세요.")
    if device and barcodes:
        return WebRecordingAnswer("needs_input", "바코드별 조회는 장비 선택 없이 새 대화에서 시작해 주세요.")

    date_text = _DEVICE_NAME_TOKEN_PATTERN.sub(" ", question)
    local_day = received_at.astimezone(KST).date()
    selected_dates = recording_count_dates(date_text, local_day)
    date_only = bool(
        selected_dates.target_date
        and selected_dates.text
        and _FOLLOW_UP.fullmatch(date_text.replace(selected_dates.text, " ", 1).strip())
    )
    same_day = bool(_SAME_DAY.fullmatch(question))
    continuing = date_only or same_day
    if continuing and previous is None:
        return WebRecordingAnswer("needs_input", "어느 녹화 기록을 확인할지 알려 주세요.")

    barcode = barcodes[0] if barcodes else None
    if previous and (continuing or _BARCODE_REFERENCE.search(question)):
        barcode = barcode or previous.barcode

    used_llm = False
    if continuing and previous:
        # 날짜만 바꾼 후속 질문은 성공한 조회의 도구를 그대로 쓰고 다시 집계한다.
        tools = previous.tools
    else:
        try:
            selected = plan({
                "question": model_text(question),
                "selected_device": device is not None,
                "barcode_confirmed": barcode is not None,
            })
        except NaturalLanguageReadError:
            return WebRecordingAnswer("failed", "질문의 조회 범위를 해석할 수 없어요. 다시 시도해 주세요.")
        if selected is None:
            return WebRecordingAnswer("failed", "질문 해석을 이용할 수 없어요.")
        used_llm = True
        if (
            selected.action not in {"read", "inspect"}
            or not selected.tools
            or not set(selected.tools) <= SUMMARY_TOOLS
        ):
            return WebRecordingAnswer(
                "needs_input", "녹화 건수나 마지막 녹화 시각을 확인할 질문을 입력해 주세요.",
                used_llm=used_llm,
            )
        tools = selected.tools

    if not (device or barcode):
        return WebRecordingAnswer(
            "needs_input", "장비를 선택하거나 11자리 바코드를 입력해 주세요.", used_llm=used_llm,
        )

    start, end = selected_dates.target_date, selected_dates.end_date
    if same_day and previous:
        start, end = previous.start_date, previous.end_date
    if selected_dates.ambiguous or (device and end is not None) or (
        ("recorded_on_date" in tools or device or same_day) and start is None
    ) or (start and (start > local_day or (end and end > local_day))):
        return WebRecordingAnswer(
            "needs_input", "확인할 녹화 날짜를 알려 주세요. 장비별 조회는 하루 단위로 지원해요.",
            used_llm=used_llm,
        )

    if not core_settings.DB_QUERY_ENABLED:
        return WebRecordingAnswer("failed", "녹화 기록을 조회할 수 없어요.", used_llm=used_llm)
    if clock() >= deadline:
        return WebRecordingAnswer("failed", "질문 처리 시간이 초과됐어요.", used_llm=used_llm)
    try:
        if device and start is not None:
            row = load_device_recording_summaries([device[0]], start)[device[0]]
            last = row["lastRecordedAt"]
        else:
            assert barcode is not None
            row = (
                box_db._dated_recordings_summary(barcode, start.isoformat(), end.isoformat() if end else None)
                if start else box_db._load_recordings_timeline_summary_by_barcode(barcode)
            )
            recorded_at = row.get("lastRecordedAt")
            last = None
            if isinstance(recorded_at, datetime):
                instant = recorded_at if recorded_at.tzinfo else recorded_at.replace(tzinfo=timezone.utc)
                last = instant.astimezone(KST).isoformat(timespec="seconds")
        count = int(row["recordingCount"])
    except (MySQLError, OSError, RuntimeError, ValueError, KeyError, TypeError):
        return WebRecordingAnswer("failed", "녹화 기록을 조회할 수 없어요.", used_llm=used_llm)

    queried_at = clock()
    if queried_at >= deadline:
        return WebRecordingAnswer("failed", "질문 처리 시간이 초과됐어요.", used_llm=used_llm)

    period = f"{start} ~ {end}" if end else str(start) if start else "전체 기간"
    prefix = f"{device_name or barcode} / {period} (한국 시간)"
    if not count:
        text = "녹화 기록은 0건이에요. 촬영 시도 여부는 기록만으로 확인할 수 없어요."
    else:
        sentences = []
        if {"video_count", "recorded_on_date"}.intersection(tools):
            sentences.append(f"녹화 기록은 {count:,}건이에요.")
        if "last_recorded_at" in tools:
            shown_last = datetime.fromisoformat(last).strftime("%Y-%m-%d %H:%M:%S") if last else None
            sentences.append(
                f"마지막 녹화 시각은 {shown_last}이에요." if shown_last else "마지막 녹화 시각은 확인할 수 없어요."
            )
        text = " ".join(sentences)

    return WebRecordingAnswer(
        outcome="answered",
        body=f"{prefix}\n{text}",
        scope=WebRecordingScope(device_seq, device_name, barcode, start, end, tools),
        evidence={
            "source": "recordings",
            "deviceSeq": device_seq,
            "deviceName": device_name,
            "startDate": start.isoformat() if start else None,
            "endDate": (end or start).isoformat() if start else None,
            "queriedAt": queried_at.astimezone(KST).isoformat(timespec="seconds"),
            "count": count,
            "lastRecordedAt": last,
        },
        used_llm=used_llm,
    )
