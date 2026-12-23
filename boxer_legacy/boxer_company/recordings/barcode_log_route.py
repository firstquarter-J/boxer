from __future__ import annotations

import logging
from collections.abc import Callable
from functools import partial
from typing import Any, Literal

import pymysql
from botocore.exceptions import BotoCoreError, ClientError

from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    AssistantMessage,
    AssistantOutcome,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.dependency_errors import (
    build_dependency_failure_message,
)
from boxer_company.assistant.routing.read import (
    AssistantRequestScopeMismatch,
    _resolve_barcode_log_barcode,
    match_barcode_log_route,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import (
    build_scope_mismatch_result,
)
from boxer_company.config import settings as cs
from boxer_company.recordings.analysis_scope import (
    InterpretedAnalysisScope,
    legacy_analysis_day,
    resolve_daily_log_targets,
)
from boxer_company.recordings.barcode_log import (
    _analyze_barcode_log_errors,
    _analyze_barcode_log_phase1_window,
    _analyze_barcode_log_scan_events,
    _build_phase2_scope_request_message,
    _is_normal_video_status,
)
from boxer_company.recordings.context import (
    RecordingsContextBarcodeMismatch,
    RequestScopedRecordingsContext,
)
from boxer_company.recordings.failure_analysis import (
    _build_cause_line,
    _clone_record_for_session,
    _get_top_error_group,
    log_analysis_facts,
)

ConfigCheck = Callable[[], bool]
GetS3Client = Callable[[], Any]
# 기존 직접 호출의 오류 분석은 스캔 타임라인까지 보여 주는 응답 계약을 유지한다.
LogMode = Literal["scan", "errors", "legacy_errors"]


def _legacy_log_mode(question: str) -> LogMode:
    """모델이 선택하기 전의 구버전 요청에서만 날짜별 분석 방식을 구분한다."""
    lowered = question.lower()
    if any(key in lowered for key in cs.LOG_ERROR_KEYWORDS) and not any(
        hint in lowered for hint in cs.SCAN_FOCUSED_HINTS
    ):
        return "legacy_errors"
    return "scan"


class PartialResultDeliveryError(RuntimeError):
    """부분 결과 전달 실패를 조회·분석 실패와 구분한다."""


class BarcodeLogAssistantRoute:
    """바코드 기준 DB/S3 로그 분석을 채널 중립 결과로 반환한다."""

    name = "barcode_log_analysis"

    def __init__(
        self,
        recordings: RequestScopedRecordingsContext,
        get_s3_client: GetS3Client,
        *,
        s3_query_enabled: ConfigCheck = cs.is_s3_query_enabled,
        db_configured: ConfigCheck = cs.has_db_connection_settings,
        live_enrichment_enabled: bool = False,
        explicit_date_required: bool = False,
        logger: logging.Logger | None = None,
    ) -> None:
        self._recordings = recordings
        self._get_s3_client = get_s3_client
        self._s3_query_enabled = s3_query_enabled
        self._db_configured = db_configured
        self._live_enrichment_enabled = live_enrichment_enabled
        self._explicit_date_required = explicit_date_required
        self._logger = logger or logging.getLogger(__name__)

    def handle_with_progress(
        self,
        request: CompanyAssistantRequest,
        on_partial_result: Callable[[CompanyAssistantResult], None],
    ) -> CompanyAssistantResult | None:
        return self.handle(
            request,
            on_partial_result=on_partial_result,
        )

    def handle(
        self,
        request: CompanyAssistantRequest,
        *,
        interpreted: InterpretedAnalysisScope | None = None,
        on_partial_result: Callable[[CompanyAssistantResult], None] | None = None,
    ) -> CompanyAssistantResult | None:
        """구버전 단일 조회는 같은 근거의 서버 확정 본문과 부분 전달 계약을 유지한다."""
        result = self.read_evidence(request, interpreted=interpreted, on_partial_result=on_partial_result)
        return result.response if result else None

    def read_evidence(
        self,
        request: CompanyAssistantRequest,
        *,
        interpreted: InterpretedAnalysisScope | None,
        on_partial_result: Callable[[CompanyAssistantResult], None] | None = None,
    ) -> SkillResult | None:
        """공통 에이전트는 검증한 범위를 전달한다. 구버전 직접 요청만 원문에서 분류한다."""
        try:
            scope = resolve_assistant_request_scope(request)
        except AssistantRequestScopeMismatch as mismatch:
            return SkillResult.direct(build_scope_mismatch_result(mismatch))
        if interpreted is not None:
            prepared = interpreted.prepare_request(
                request, scope, route=self.name,
                live_enrichment_enabled=self._live_enrichment_enabled,
            )
            if isinstance(prepared, CompanyAssistantResult):
                return SkillResult.direct(prepared)
            request, _ = prepared
            barcode = interpreted.barcode
            mode: LogMode = "errors" if interpreted.skill == "barcode_log_errors" else "scan"
        else:
            # 구버전에서만 직접 요청과 이전 로그 요청의 2차 범위 입력을 구분한다.
            if match_barcode_log_route(request) is None:
                return None
            barcode = scope.barcode or _resolve_barcode_log_barcode(request)
            mode = _legacy_log_mode(request.question)

        try:
            self._recordings.validate_barcode(barcode)
        except RecordingsContextBarcodeMismatch:
            return SkillResult.direct(build_scope_mismatch_result(AssistantRequestScopeMismatch("barcode")))

        if not self._s3_query_enabled():
            return _result(
                outcome="failed",
                body=(
                    "로그 분석 기능이 꺼져 있어. "
                    ".env에서 S3_QUERY_ENABLED=true로 설정해줘"
                ),
                fallback_reason="s3_query_disabled",
            )
        if not self._db_configured():
            return _result(
                outcome="failed",
                body=(
                    "바코드 로그 분석을 위해 "
                    "DB 접속 정보(DB_*)가 필요해"
                ),
                fallback_reason="db_not_configured",
            )

        try:
            log_date, has_requested_date = (
                interpreted.log_date()
                if interpreted is not None
                else legacy_analysis_day(request, scope)
            )
            if self._explicit_date_required and not has_requested_date:
                return _result(
                    outcome="needs_input",
                    body=(
                        "공통 API 로그 분석은 날짜를 YYYY-MM-DD로 "
                        "지정해줘"
                    ),
                    fallback_reason="explicit_date_required",
                )
            result_text, analysis_payload = self._analyze(
                mode=mode,
                barcode=barcode or "",
                log_date=log_date,
                has_requested_date=has_requested_date,
                device_name=scope.device_name,
                hospital_name=scope.hospital_name,
                room_name=scope.room_name,
            )
            scope_reason = _scope_guidance_reason(result_text)
            if scope_reason is not None:
                return _result(
                    outcome="needs_input",
                    body=_to_commonmark(result_text),
                    fallback_reason=scope_reason,
                )

            main_result = build_message_result(
                route=self.name,
                outcome="answered",
                body=_to_commonmark(result_text),
            )
            if on_partial_result is not None:
                # 부분 전달한 DB/S3 본문은 최종 응답에 다시 넣지 않는다.
                try:
                    on_partial_result(main_result)
                except Exception as exc:
                    raise PartialResultDeliveryError(
                        "부분 결과 전달에 실패했어"
                    ) from exc

            # 상세 타임라인과 세션별 오류는 서버에서만 표시한다. 세션 수와 무관하게
            # 공통 답변 단계는 아래에서 추린 기록의 통계만 한 번 받는다.
            messages = main_result.messages if on_partial_result is None else ()
            if summary := _render_barcode_log_error_summary(analysis_payload):
                messages += (AssistantMessage(body=_to_commonmark(summary), mention_actor=False),)
            response = CompanyAssistantResult(route=self.name, outcome="answered", messages=messages)
            facts = log_analysis_facts(analysis_payload)
            if not facts:
                return SkillResult.direct(response)
            return SkillResult(source="box_db+s3", facts=facts, response=response)
        except PartialResultDeliveryError:
            # 전송 실패를 조회 형식이나 의존성 오류로 오분류하지 않는다.
            raise
        except ValueError as exc:
            return _result(
                outcome="needs_input",
                body=f"로그 분석 요청 형식 오류: {exc}",
                fallback_reason="invalid_request",
            )
        except (BotoCoreError, ClientError, pymysql.MySQLError, RuntimeError) as exc:
            self._logger.warning(
                "Barcode log assistant dependency failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return _result(
                outcome="failed",
                body=build_dependency_failure_message(
                    "바코드 로그 분석",
                    exc,
                ),
                fallback_reason="dependency_error",
            )
        except Exception as exc:
            # 예상 밖 분석 오류는 사용자 응답과 분리해 내부 traceback을 남긴다.
            self._logger.exception(
                "Barcode log assistant analysis failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return _result(
                outcome="failed",
                body=(
                    "바코드 로그 분석 중 오류가 발생했어. "
                    "잠시 후 다시 시도해줘"
                ),
                fallback_reason="analysis_error",
            )

    def _analyze(
        self,
        *,
        mode: LogMode,
        barcode: str,
        log_date: str,
        has_requested_date: bool,
        device_name: str | None,
        hospital_name: str | None,
        room_name: str | None,
    ) -> tuple[str, dict[str, Any] | None]:
        """날짜가 없으면 기존 탐색 기간을 사용하고, 지정된 하루는 검증한 장비만 분석한다."""
        if not has_requested_date:
            return _analyze_barcode_log_phase1_window(
                self._get_s3_client(),
                barcode,
                recordings_context=self._recordings.get(requested_barcode=barcode),
                max_days=cs.LOG_PHASE1_MAX_DAYS,
                errors_only=mode == "errors",
                include_live_enrichment=self._live_enrichment_enabled,
            )
        targets = resolve_daily_log_targets(
            self._recordings,
            barcode=barcode,
            log_date=log_date,
            device_name=device_name,
            hospital_name=hospital_name,
            room_name=room_name,
        )
        if reason := targets.missing_reason:
            return _build_phase2_scope_request_message(
                barcode, reason, "*로그 분석 결과 (2차 수동 범위)*",
            ), None

        analyzer = _analyze_barcode_log_scan_events
        if mode != "scan":
            analyzer = partial(_analyze_barcode_log_errors, errors_only=mode == "errors")
        return analyzer(
            self._get_s3_client(),
            barcode,
            log_date,
            recordings_context=targets.recordings,
            device_contexts=targets.devices,
            allow_hospital_expansion=not targets.is_explicit,
            include_live_enrichment=self._live_enrichment_enabled,
        )


def _scope_guidance_reason(result_text: str) -> str | None:
    normalized = result_text or ""
    if "2차 조회를 위해" not in normalized:
        return None
    if "상한" in normalized and "초과" in normalized:
        return "analysis_range_exceeded"
    if "찾지 못했어" in normalized:
        return "scope_not_found"
    return "scope_required"


def _render_barcode_log_error_summary(payload: dict[str, Any] | None) -> str:
    """분석할 오류가 있는 경우에만 기존 세션별 본문을 덧붙인다."""
    summary = (payload or {}).get("summary") or {}
    if not payload or not any(
        _safe_int(summary.get(key)) > 0
        for key in ("errorLineCount", "abnormalSessionCount", "restartEventCount")
    ):
        return ""

    request = payload.get("request") or {}
    entries = [
        {
            "barcode": request.get("barcode"),
            "hospitalName": record.get("hospitalName"),
            "roomName": record.get("roomName"),
            "date": record.get("date") or request.get("date"),
            "recordingsOnDateCount": record.get("recordingsOnDateCount"),
            "detail": detail,
        }
        for record in payload.get("records") or ()
        for detail in record.get("sessionDetails") or ()
    ]
    if not entries:
        return ""

    # 개별 세션으로 좁힐 수 없는 장비 단위 오류는 전체 세션을 표시한다.
    interesting = [entry for entry in entries if _is_interesting_barcode_log_error_session(entry)]
    lines = ["*세션별 에러 분석*"]
    for entry in interesting or entries:
        lines.extend(("", *_build_barcode_log_error_session_section(entry)))
    return "\n".join(lines)


def _is_interesting_barcode_log_error_session(
    session_entry: dict[str, Any],
) -> bool:
    detail = (
        session_entry.get("detail")
        if isinstance(session_entry, dict)
        else {}
    )
    if not isinstance(detail, dict):
        return False
    video_status = str(
        detail.get("videoStatus") or detail.get("recordingResult") or ""
    ).strip()
    return bool(
        detail.get("restartDetected")
        or not bool(detail.get("normalClosed"))
        or _safe_int(detail.get("errorLineCount")) > 0
        or (video_status and not _is_normal_video_status(video_status))
    )


def _build_barcode_log_error_session_section(
    session_entry: dict[str, Any],
) -> list[str]:
    detail = (
        session_entry.get("detail")
        if isinstance(session_entry, dict)
        else {}
    )
    if not isinstance(detail, dict):
        return []

    session_index = detail.get("index")
    barcode = str(session_entry.get("barcode") or "미확인").strip()
    barcode = barcode or "미확인"
    hospital_name = str(
        session_entry.get("hospitalName") or "미확인"
    ).strip() or "미확인"
    room_name = str(
        session_entry.get("roomName") or "미확인"
    ).strip() or "미확인"
    date_label = str(
        session_entry.get("date") or "미확인"
    ).strip() or "미확인"
    # 해당 세션의 0건은 같은 날 다른 세션에서 저장한 영상 수로 대체하지 않는다.
    session_recordings_count = _safe_int(detail.get("sessionRecordingsCount", session_entry["recordingsOnDateCount"]))
    start_time = str(
        detail.get("startTime") or "시간미상"
    ).strip() or "시간미상"
    stop_time = str(
        detail.get("stopTime") or "미확인"
    ).strip() or "미확인"
    normal_closed = bool(detail.get("normalClosed"))
    restart_detected = bool(detail.get("restartDetected"))
    termination_status = str(
        detail.get("terminationStatus")
        or ("정상 종료" if normal_closed else "비정상 종료")
    ).strip() or "미확인"
    recording_result = str(
        detail.get("videoStatus")
        or detail.get("recordingResult")
        or "추가 확인 필요"
    ).strip() or "추가 확인 필요"
    session_record = _clone_record_for_session({"recordingsOnDateCount": session_recordings_count}, detail)
    tags = set(session_record.get("classificationTags") or [])
    error_line_count = _safe_int(session_record.get("errorLineCount"))
    error_groups = (
        session_record.get("errorGroups")
        if isinstance(session_record.get("errorGroups"), list)
        else []
    )
    top_group = _get_top_error_group(session_record)
    top_component = str(
        top_group.get("component") or "미확인"
    ).strip() or "미확인"
    top_signature = str(
        top_group.get("signature") or "미확인"
    ).strip() or "미확인"
    top_count = _safe_int(top_group.get("count"))
    first_ffmpeg_error = (
        session_record.get("firstFfmpegError")
        if isinstance(session_record.get("firstFfmpegError"), dict)
        else {}
    )
    ffmpeg_time = str(first_ffmpeg_error.get("timeLabel") or "").strip()
    session_diagnostic = (
        detail.get("sessionDiagnostic")
        if isinstance(detail.get("sessionDiagnostic"), dict)
        else {}
    )
    diagnostic_severity = str(
        session_diagnostic.get("severity") or ""
    ).strip()
    pre_recording_stop_detected = bool(
        detail.get("preRecordingStopDetected")
    )
    pre_recording_stop_label = (
        str(
            detail.get("preRecordingStopLabel")
            or "모션 감지 단계에서 종료 스캔"
        ).strip()
        or "모션 감지 단계에서 종료 스캔"
    )

    first_ffmpeg_text = " ".join(
        str(first_ffmpeg_error.get(key) or "").strip().lower()
        for key in ("message", "raw")
    )
    is_ffmpeg_error = "ffmpeg_error" in tags
    is_standby_ffmpeg_error = (
        "standby error" in first_ffmpeg_text
        or any(
            "standby error"
            in str(group.get("signature") or "").strip().lower()
            for group in error_groups
            if isinstance(group, dict)
        )
    )
    is_ffmpeg_timestamp_error = "ffmpeg_timestamp_error" in tags
    is_recording_stalled = "recording_stalled" in tags
    all_network_side_effect_errors = "status_network_error" in tags

    if restart_detected:
        cause_line = (
            "• 핵심 원인: 세션 중 장비 재시작이 확인돼 "
            "정상 녹화 실패로 판단해"
        )
        impact_line = (
            "• 영향: 세션 중 장비 재시작으로 정상 녹화 실패가 "
            "발생한 것으로 봐야 해"
        )
    elif pre_recording_stop_detected:
        if "device_busy" in tags:
            cause_line = (
                f"• 핵심 원인: {pre_recording_stop_label}돼 "
                "녹화 취소로 끝났고, 직전 `/dev/video0` 점유 오류가 "
                "있어 녹화 전환이 막힌 정황이야"
            )
        elif is_ffmpeg_error:
            cause_line = (
                f"• 핵심 원인: {pre_recording_stop_label}돼 "
                "녹화 취소로 끝났고, 세션 초반 ffmpeg 오류로 "
                "본 녹화 전환이 안 된 정황이야"
            )
        else:
            cause_line = (
                f"• 핵심 원인: {pre_recording_stop_label}돼 "
                "녹화 취소로 끝났고 실녹화가 시작되지 않았어"
            )
        impact_line = (
            "• 영향: 종료 스캔은 있었지만 본 녹화 시작 전이라 "
            "정상 녹화 실패로 봐야 해"
        )
    elif not normal_closed:
        cause_line = (
            "• 핵심 원인: 종료 스캔이 없어 세션이 비정상 종료됐어"
        )
        impact_line = (
            "• 영향: 종료 처리가 끝나지 않아 정상 녹화 실패로 봐야 해"
        )
    elif detail.get("recordingsMatchAmbiguous"):
        cause_line = "• 핵심 원인: 녹화 시각만으로 이 세션의 DB 영상을 특정할 수 없어"
        impact_line = "• 영향: 이 세션의 영상 저장과 업로드 여부는 추가 확인이 필요해"
    elif session_recordings_count <= 0 and (
        is_ffmpeg_error
        or is_recording_stalled
        or diagnostic_severity == "high"
    ):
        if is_recording_stalled and is_ffmpeg_error:
            cause_line = (
                "• 핵심 원인: 녹화 중 파일 증가율 저하(stall)와 "
                "ffmpeg 종료가 함께 확인됐고 세션 기준 DB 영상 기록이 "
                "없어 녹화 & 업로드 실패로 판단해. 캡처보드 이상 또는 "
                "캡처보드 연결 불량을 우선 의심해"
            )
        elif is_recording_stalled:
            cause_line = (
                "• 핵심 원인: 녹화 중 파일 증가율 저하(stall)가 "
                "반복됐고 세션 기준 DB 영상 기록이 없어 "
                "녹화 & 업로드 실패로 판단해. 캡처보드 이상 또는 "
                "캡처보드 연결 불량을 우선 의심해"
            )
        else:
            cause_line = f"• 핵심 원인: {_build_cause_line(session_record)}"
        impact_line = (
            "• 영향: 세션 기준 DB 영상 기록이 "
            f"`{session_recordings_count}개`라 녹화 파일 저장/업로드가 "
            "실패한 상태야"
        )
    elif (
        all_network_side_effect_errors
        and normal_closed
        and diagnostic_severity != "high"
    ):
        if session_recordings_count > 0:
            cause_line = (
                "• 핵심 원인: JWT 갱신/상태 전송/업로드 통신 오류가 "
                "있었지만 녹화 실패 원인이라기보다 네트워크/DNS 통신 "
                "이상으로 봐야 해"
            )
            impact_line = (
                "• 영향: 세션 기준 DB 영상 기록 "
                f"`{session_recordings_count}개`가 있어 녹화는 성공했고 "
                "통신 오류는 별도야"
            )
        else:
            cause_line = (
                "• 핵심 원인: 업로드/상태 전송 통신 오류가 반복됐고 "
                "세션 기준 DB 영상 기록이 없어 업로드 실패 가능성이 있어"
            )
            impact_line = (
                "• 영향: 녹화 흐름은 종료됐지만 업로드/상태 전송 단계 "
                "실패 가능성이 있어"
            )
    elif diagnostic_severity == "high":
        cause_line = (
            "• 핵심 원인: 종료 처리 지연과 종료 후 장치 오류가 이어져 "
            "실제 영상 손상 가능성이 높아"
        )
        impact_line = (
            f"• 영향: 종료는 됐지만 `{recording_result}` 상태로 봐야 해"
        )
    elif is_standby_ffmpeg_error and normal_closed:
        cause_line = (
            "• 핵심 원인: standby ffmpeg 오류가 확인돼 영상 손상 "
            "가능성을 의심해야 하고 캡처보드 이상을 우선 점검해야 해"
        )
        impact_line = (
            f"• 영향: 종료는 정상이어도 `{recording_result}` 상태로 봐야 해"
        )
    elif is_ffmpeg_timestamp_error:
        cause_line = (
            "• 핵심 원인: ffmpeg DTS/PTS 타임스탬프 이상이 확인돼 "
            "캡처보드 연결 불량 또는 캡처보드 고장을 우선 의심해"
        )
        impact_line = (
            f"• 영향: 종료는 됐지만 `{recording_result}` 상태로 봐야 해"
        )
    elif top_signature != "미확인" and top_count >= 2:
        cause_line = (
            f"• 핵심 원인: `{top_component}` 오류가 반복돼 "
            "원인 점검이 필요해"
        )
        impact_line = (
            f"• 영향: error 라인 `{error_line_count}줄`이 확인됐고 "
            f"`{recording_result}` 상태야"
        )
    elif top_signature != "미확인" and top_count == 1:
        cause_line = (
            f"• 핵심 원인: `{top_component}` 오류가 1회 확인돼 "
            "영향 여부 점검이 필요해"
        )
        impact_line = (
            f"• 영향: 종료 상태는 `{termination_status}`인데 영상 "
            f"상태는 `{recording_result}`야"
        )
    else:
        cause_line = "• 핵심 원인: 운영 근거상 추가 확인이 필요해"
        impact_line = f"• 영향: 현재 판정은 `{recording_result}`이야"

    action_lines: list[str] = []
    if restart_detected:
        action_lines.append("전원 차단/전원 버튼 오입력 여부 확인")
    if pre_recording_stop_detected:
        action_lines.append("종료 스캔 시점과 녹화 취소 안내 여부 확인")
    if (
        is_recording_stalled
        or is_ffmpeg_timestamp_error
        or is_standby_ffmpeg_error
        or is_ffmpeg_error
    ):
        action_lines.append("캡처보드 연결 상태와 입력 신호 점검")
    if is_recording_stalled:
        action_lines.append("저장 경로 쓰기 상태와 파일 증가율 저하 원인 확인")
    if top_signature != "미확인":
        action_lines.append(f"{top_component} 관련 장치/프로세스 상태 확인")
    if not action_lines:
        action_lines.append("동일 시각 장비 상태와 관련 프로세스 로그 확인")

    time_label = (
        f"{start_time} ~ {stop_time}"
        if stop_time != "미확인"
        else start_time
    )
    if ffmpeg_time:
        time_label = f"{time_label} (첫 ffmpeg 오류 {ffmpeg_time})"
    lines = [
        (
            f"• 바코드: `{barcode}` | 병원: `{hospital_name}` | "
            f"병실: `{room_name}` | 날짜: `{date_label}` | "
            f"시간: `{time_label}`"
        ),
        cause_line,
        impact_line,
        f"• 조치: {' / '.join(action_lines[:3])}",
    ]
    normalized_index = _safe_int(session_index)
    if normalized_index > 0:
        return [f"*세션 {normalized_index}*", *lines]
    return lines


def _safe_int(value: Any, *, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _to_commonmark(text: str) -> str:
    return slack_mrkdwn_to_commonmark(str(text or ""))


def _result(
    *,
    outcome: AssistantOutcome,
    body: str,
    fallback_reason: str | None,
) -> SkillResult:
    response = build_message_result(
        route=BarcodeLogAssistantRoute.name,
        outcome=outcome,
        body=body,
        fallback_reason=fallback_reason,
    )
    return SkillResult.direct(response)


__all__ = [
    "BarcodeLogAssistantRoute",
]
