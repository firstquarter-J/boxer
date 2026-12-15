"""자연어로 요청한 녹화 실패와 바코드 로그 분석의 범위를 검사한다."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.routing.common import (
    AssistantRequestScope,
    _current_local_date,
)
from boxer_company.assistant.routing.read import has_structured_location_filter
from boxer_company.recordings.failure_analysis import _extract_session_selector
from boxer_company.recordings.query_dates import _VAGUE_RECENCY


@dataclass(frozen=True, slots=True)
class InterpretedAnalysisScope:
    """서버가 원문에서 확정한 바코드와 선택적인 하루만 로그 분석에 전달한다."""

    barcode: str
    target_date: date | None

    def prepare_request(
        self,
        request: CompanyAssistantRequest,
        scope: AssistantRequestScope,
        *,
        route: str,
        live_enrichment_enabled: bool,
    ) -> CompanyAssistantRequest | CompanyAssistantResult:
        # 수동 장비 지정과 병원/병실 추가 입력은 기존 명시적 분석 경로가 처리한다.
        if live_enrichment_enabled or not self.barcode or self.barcode != scope.barcode:
            return build_message_result(
                route=route,
                outcome="denied",
                body="바코드 기준의 저장된 녹화 기록과 로그만 분석할 수 있어",
                fallback_reason="unsupported_analysis_scope",
            )
        if (
            scope.device_name
            or scope.hospital_name
            or scope.room_name
            or has_structured_location_filter(request.question)
            or _extract_session_selector(request.question) is not None
            or _VAGUE_RECENCY.search(request.question)
        ):
            # 누락된 조건으로 여러 장비나 세션을 조회하기 전에 지원 범위를 안내한다.
            return build_message_result(
                route=route,
                outcome="needs_input",
                body="분석할 바코드 하나와 날짜 하루를 알려줘. 병원, 장비, 세션 조건은 빼줘.",
                fallback_reason="unsupported_analysis_filter",
            )
        # 다른 발화나 전송 메타데이터로 장비, 일자, 세션 선택을 덮어쓰지 않는다.
        return replace(request, metadata={"barcode": self.barcode}, context_entries=())

    def log_date(self) -> tuple[str, bool]:
        # 날짜가 없으면 지정일 조회 대신 기존의 탐색 일수 제한을 적용한다.
        log_date = self.target_date or _current_local_date()
        return log_date.isoformat(), self.target_date is not None
