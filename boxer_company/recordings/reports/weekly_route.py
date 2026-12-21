from __future__ import annotations

import logging
import re
from datetime import date, datetime

import pymysql

from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    AssistantFile,
    AssistantMessage,
    AssistantOutcome,
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.assistant.natural_language_read import _clean_message
from boxer_company.assistant.routing.common import _metadata_text

# 주간 read matcher와 날짜 해석은 transport와 공유하는 순수 정본을 쓴다.
from boxer_company.assistant.routing.read import (
    _REPORT_WEEK,
    WEEKLY_RECORDINGS_SUMMARY_ROUTE,
    AssistantRequestScopeMismatch,
    _extract_recordings_report_date_range,
    _is_weekly_recordings_report_request,
    _supports_recordings_report_scope,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.recordings.query_dates import recording_count_dates
from boxer_company.recordings.reports.options import (
    RecordingsReportOptionsError,
    parse_recordings_report_options,
)
from boxer_company.recordings.reports.summary_format import (
    format_recordings_report_sections,
)
from boxer_company.recordings.reports.trend import build_recordings_trend_report
from boxer_company.recordings.reports.trend_excel import (
    ReportFileTooLargeError,
    build_recordings_trend_excel,
)
from boxer_company.recordings.reports.trend_format import format_recordings_trend
from boxer_company.recordings.reports.trend_query import (
    has_recordings_trend_intent,
    parse_recordings_trend_query,
    strip_recordings_export_words,
    strip_trend_periods,
)
from boxer_company.recordings.reports.weekly import (
    _build_weekly_recordings_report_summary,
    _coerce_weekly_recordings_report_now,
    _format_weekly_recordings_report,
    _resolve_weekly_recordings_report_question_target_date,
)


class WeeklyRecordingsSummaryAssistantRoute:
    """주간 recordings DB 집계를 채널 중립 CommonMark 응답으로 변환한다."""

    name = WEEKLY_RECORDINGS_SUMMARY_ROUTE

    def __init__(self, *, logger: logging.Logger | None = None) -> None:
        self._logger = logger or logging.getLogger(__name__)

    def handle(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        """구버전 단계 순회에서만 보고서 의도와 집계 방식을 분류한다."""
        return self._answer(request, skill=None)

    def answer_selected(self, request: CompanyAssistantRequest, skill: str) -> CompanyAssistantResult | None:
        """선택한 집계는 바꾸지 않고 원문의 기간과 지원하는 조회 조건만 검증한다."""
        if skill not in {self.name, "recordings_trend"}:
            return _result(outcome="denied", body="지원하지 않는 보고서야.", fallback_reason="unsupported_report")
        return self._answer(request, skill=skill)

    def _answer(self, request: CompanyAssistantRequest, *, skill: str | None) -> CompanyAssistantResult | None:
        """구버전과 모델 선택 경로 모두 검증한 대상과 기간만 공통 집계에 전달한다."""
        try:
            scope = resolve_assistant_request_scope(request)
        except AssistantRequestScopeMismatch as mismatch:
            return build_scope_mismatch_result(mismatch)

        # 링크나 Slack 표기는 모델에 보여준 질문에 없으므로 기간과 첨부 요청의 근거로 삼지 않는다.
        question = _clean_message(request.question) if skill else request.question
        explicit_trend = has_recordings_trend_intent(question)
        if skill is None:
            if not _is_weekly_recordings_report_request(question, barcode=scope.barcode):
                return None
            is_trend = explicit_trend
        else:
            is_trend = skill == "recordings_trend"
        without_export = strip_recordings_export_words(question)
        export_requested = without_export != question
        # 개별 조회나 작업을 전체 병원 집계로 확장하지 않는다. 엑셀은 주별 추이만 지원한다.
        if (
            scope.barcode or scope.device_name
            or _metadata_text(request, "room_name", "roomName", "phase2_room_name", "phase2RoomName")
            or (not is_trend and (export_requested or explicit_trend))
            or (skill is not None and not _supports_recordings_report_scope(without_export, trend=is_trend))
        ):
            return _result(
                outcome="needs_input", fallback_reason="unsupported_recordings_scope",
                body="집계할 병원과 기간을 알려줘. 개별 장비, 진료실, 바코드 조건은 지원하지 않아.",
            )
        # 기존 추이와 연속 감소 요청은 자동 첨부를 유지한다. 모델의 선택만으로
        # 파일을 생성하지 않고 표시용 결과와 같은 범위의 자료만 전달한다.
        attach_excel = is_trend and (export_requested or explicit_trend)
        local_now = _coerce_weekly_recordings_report_now()
        options_text = strip_trend_periods(question) if is_trend else question
        try:
            if is_trend:
                # 추이 파서가 이해한 기간을 빼고도 날짜가 남으면 첫 기간이나 기본 4주로 대체하지 않는다.
                remaining = recording_count_dates(options_text, local_now.date())
                if remaining.target_date or remaining.ambiguous:
                    raise ValueError("주별 추이를 비교할 기간을 하나만 지정해줘.")
            else:
                target_date, date_range = _weekly_period(question, local_now)
        except ValueError as exc:
            return _result(
                outcome="needs_input",
                body=f"녹화와 신규 바코드 요약 기간을 확인해줘. {exc}",
                fallback_reason="invalid_date",
            )

        try:
            # 조회와 표시의 주간 경계가 요청 도중 갈리지 않도록 기준 시각을 공유한다.
            options = parse_recordings_report_options(options_text)
            hospital = _metadata_text(
                request, "hospital_name", "hospitalName", "phase2_hospital_name", "phase2HospitalName",
            )
            if hospital and options.hospitals != (hospital,):
                return build_scope_mismatch_result(AssistantRequestScopeMismatch("hospital_room"))
            if is_trend:
                query = parse_recordings_trend_query(question, now=local_now, allow_default=explicit_trend)
                summary = build_recordings_trend_report(query, now=local_now, options=options)
                bodies = format_recordings_trend(summary, now=local_now)
            else:
                summary = _build_weekly_recordings_report_summary(
                    target_date=target_date,
                    now=local_now,
                    include_new_barcodes=True,
                    options=options,
                    **({"start_date": date_range[0], "end_date": date_range[1]} if date_range else {}),
                )
                if "newBarcodes" in summary:
                    bodies = format_recordings_report_sections(summary, now=local_now)
                else:
                    # 구 summary를 주입하는 호출도 기존 응답 형식으로 처리한다.
                    bodies = (slack_mrkdwn_to_commonmark(
                        _format_weekly_recordings_report(summary, now=local_now)
                    ),)
        except RecordingsReportOptionsError as exc:
            # 잘못된 조건이나 모호한 병원명을 전체 병원·기본 조건 조회로 바꾸지 않는다.
            return _result(
                outcome="needs_input", body=f"녹화·신규 바코드 조회 조건을 확인해줘: {exc}",
                fallback_reason="invalid_report_options",
            )
        except (pymysql.MySQLError, RuntimeError) as exc:
            self._logger.warning(
                "Weekly recordings summary dependency failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return _result(
                outcome="failed",
                body=(
                    "녹화·신규 바코드 요약 조회 중 오류가 발생했어. "
                    "DB 연결 정보와 네트워크 상태를 확인해줘"
                ),
                fallback_reason="dependency_error",
            )
        except Exception as exc:
            # 원문 예외는 사용자 응답에 싣지 않고 request id로만 운영 로그와 연결한다.
            self._logger.exception(
                "Weekly recordings summary failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return _result(
                outcome="failed",
                body=(
                    "녹화·신규 바코드 요약 조회 중 오류가 발생했어. "
                    "잠시 후 다시 시도해줘"
                ),
                fallback_reason="query_error",
            )

        # 이번 주 전체가 0건이어도 전주 대비 진료실 급감은 조회된 근거가 있는 답변이다.
        has_evidence = (
            int(summary.get("totalCount") or 0) > 0
            or int(summary.get("previousTotalCount") or 0) > 0
            or bool(summary.get("roomDropRows"))
        )
        files: tuple[AssistantFile, ...] = ()
        if attach_excel:
            # 표시용 목록을 재조회하거나 잘라서 내보내지 않고 동일 집계의 전체 행을 사용한다.
            try:
                files = (build_recordings_trend_excel(summary, now=local_now),)
            except Exception as exc:  # noqa: BLE001 - 파일 생성 실패가 성공한 DB 분석을 없애지 않도록 격리한다.
                self._logger.warning("Recordings trend export failed request_id=%s error_type=%s",
                                     request.request_id, type(exc).__name__)
                notice = ("엑셀 파일 크기 제한을 넘었어. 병원이나 기간을 좁혀서 다시 요청해줘."
                          if isinstance(exc, ReportFileTooLargeError)
                          else "엑셀 파일을 생성하지 못했어. 분석 결과는 아래에서 확인하고 파일은 다시 요청해줘.")
                bodies = (notice + "\n\n" + bodies[0], *bodies[1:])
        return _result(
            outcome="answered" if has_evidence else "no_evidence",
            bodies=bodies,
            fallback_reason=None if has_evidence else "recordings_not_found",
            files=files,
        )


def _weekly_period(question: str, now: datetime) -> tuple[date | None, tuple[date, date] | None]:
    """명시한 두 날짜는 그대로 사용하고 단일 날짜는 주간을 요청한 경우에만 허용한다."""
    date_range = _extract_recordings_report_date_range(question)
    weeks = list(_REPORT_WEEK.finditer(question))
    relative_weeks = sum(bool(week["relative"]) for week in weeks)
    # 주 단위를 제거하고 남은 날짜 조건을 공통 파서로 검증한다. '지난달 주간 요약'을
    # 기본값인 지난주로 바꾸거나 서로 다른 두 기간 중 하나만 집계하지 않는다.
    dates = recording_count_dates(_REPORT_WEEK.sub(" ", question), now.date())
    if (
        dates.ambiguous or relative_weeks > 1 or (relative_weeks and dates.target_date)
        or re.search(r"\d+\s*주|일별|월별", question)
    ):
        raise ValueError("집계할 기간을 하나만 지정해줘.")
    if date_range:
        return None, date_range
    if not weeks or dates.end_date:
        raise ValueError("주간 집계는 기준 주 또는 시작일과 종료일을 알려줘.")
    target_date = _resolve_weekly_recordings_report_question_target_date(
        question, explicit_target_date=dates.target_date, now=now,
    )
    return target_date, None


def _result(
    *,
    outcome: AssistantOutcome,
    body: str = "",
    bodies: tuple[str, ...] = (),
    fallback_reason: str | None = None,
    files: tuple[AssistantFile, ...] = (),
) -> CompanyAssistantResult:
    return CompanyAssistantResult(
        route=WEEKLY_RECORDINGS_SUMMARY_ROUTE,
        outcome=outcome,
        messages=tuple(
            AssistantMessage(
                body=message_body,
                mention_actor=False,
                format="commonmark",
            )
            for message_body in (bodies or (body,))
        ),
        fallback_reason=fallback_reason,
        files=files,
    )


__all__ = [
    "WeeklyRecordingsSummaryAssistantRoute",
]
