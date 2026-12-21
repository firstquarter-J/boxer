from __future__ import annotations

import logging
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from urllib.parse import parse_qsl, urlsplit

from boxer_company.assistant.contracts import (
    AssistantMessage,
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.assistant.routing.read import (
    BARCODE_TIMELINE_ROUTES,
    _looks_like_company_notion_search,
    is_safe_baby_magic_source_uri,
    match_barcode_evidence_freeform_route,
    match_barcode_log_route,
    match_barcode_query_route,
    match_barcode_timeline_route,
    match_common_api_barcode_query_route,
    match_company_freeform_route,
    match_device_detail_route,
    match_device_read_route,
    match_notion_playbook_route,
    match_recording_failure_route,
    match_structured_device_count_route,
    match_structured_read_route,
    match_usage_help_rollout_route,
    match_weekly_recordings_summary_route,
)
from boxer_company.assistant.transport_contracts import (
    AGENT_READ_ROUTE,
    BARCODE_RECORDING_INVESTIGATION_ROUTE,
    AssistantRouteGroup,
    company_operation_route_names,
)
from boxer_company.config import settings as cs
from boxer_company.memory.conversation_count import parse_conversation_count_query
from boxer_company_adapter_slack.api.client import (
    CompanyApiAmbiguousTimeoutError,
    CompanyApiAvailabilityError,
    CompanyApiClientError,
    CompanyApiContractError,
    CompanyApiPolicyError,
    CompanyAssistantApiClient,
    normalize_request_id,
)

# Slack은 API가 고른 조회 결과의 형식만 검증한다. 아래 목록에는 별도 권한이
# 필요한 장비 상세와 작업 결과를 넣지 않는다.
_NOTION = frozenset({"company_notion_search", "company_notion_qa"})
_STRUCTURED = frozenset(
    {
        "hospitals_filter",
        "hospital_rooms_filter",
        "ultrasound_captures_filter",
        "recordings_filter",
    }
)
_BARCODE = frozenset(
    {
        "barcode_video_count",
        "barcode_video_info",
        "barcode_video_list",
        "barcode_video_length",
        "barcode_all_recorded_dates",
    }
)
_BABY_AI = frozenset({"baby_ai_list", "barcode_baby_ai_list"})
_DETERMINISTIC = (
    _STRUCTURED
    | _BARCODE
    | _BABY_AI
    | {
        "device_led_log_analysis",
        "devices_filter",
        "weekly_recordings_summary",
        "company_conversation_count",
        "usage_help",
    }
)
_NOTION_SOURCES = _NOTION | {"notion_playbook_qa", "device_led_pattern_guide"}
_QUESTION_RESULTS = (
    _DETERMINISTIC
    | _NOTION_SOURCES
    | BARCODE_TIMELINE_ROUTES
    | {
        "recording_failure_analysis",
        "barcode_log_analysis",
        "barcode_evidence_freeform",
        "company_freeform",
        "company_team_fun",
        "natural_language_read",
        AGENT_READ_ROUTE,
    }
)
_LEGACY_NATURAL_READ = frozenset(
    {
        "hospitals_filter",
        "hospital_rooms_filter",
        "devices_filter",
        "recording_failure_analysis",
        "barcode_log_analysis",
        *BARCODE_TIMELINE_ROUTES,
        "barcode_video_count",
        "natural_language_read",
        "notion_playbook_qa",
        "unhandled",
    }
)

# 봇이나 비활성 설정에서는 작업 단계 사이의 기존 조회 순서만 유지한다.
# matcher가 허용한 결과와 실제 응답이 같아야 다음 전달 단계로 넘어간다.
_LEGACY_READS = {
    "device": (
        (
            match_device_read_route,
            "device",
            {"device_led_log_analysis", "device_led_pattern_guide"},
        ),
    ),
    "failure": (
        (match_recording_failure_route, "failure", {"recording_failure_analysis"}),
    ),
    "log": ((match_barcode_log_route, "log", {"barcode_log_analysis"}),),
    "structured": (
        (
            match_weekly_recordings_summary_route,
            "structured",
            {"weekly_recordings_summary"},
        ),
        (
            match_device_detail_route,
            "device_detail",
            {"device_detail", "devices_filter"},
        ),
        (match_structured_device_count_route, "structured", {"devices_filter"}),
        (match_structured_read_route, "structured", _STRUCTURED),
    ),
    "barcode": (
        (match_barcode_timeline_route, "barcode", BARCODE_TIMELINE_ROUTES),
        (match_common_api_barcode_query_route, "barcode", _BABY_AI),
        (match_barcode_query_route, "barcode", _BARCODE),
    ),
    "knowledge": (
        (match_usage_help_rollout_route, "freeform", {"usage_help"}),
        (
            match_barcode_evidence_freeform_route,
            "knowledge",
            {"barcode_evidence_freeform"},
        ),
        (match_notion_playbook_route, "knowledge", {"notion_playbook_qa"}),
    ),
}

_NOTION_SOURCE_HOSTS = frozenset({"app.notion.com", "notion.so", "www.notion.so"})
_MEMORY_SOURCE_ID_PATTERN = re.compile(r"src_[a-f0-9]{64}")
_SLACK_MEMORY_HOST_PATTERN = re.compile(
    r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+slack\.com"
)
_SLACK_MEMORY_PATH_PATTERN = re.compile(r"/archives/([CGD][A-Z0-9]+)/p[0-9]+")
_SLACK_MEMORY_THREAD_TS_PATTERN = re.compile(r"[0-9]{1,20}\.[0-9]{1,9}")


@dataclass(frozen=True, slots=True)
class SlackAssistantTurns:
    """사람의 일반 질문과 전용 작업을 같은 HTTP 클라이언트로 전송한다."""

    api_client: CompanyAssistantApiClient
    logger: logging.Logger

    def read(
        self,
        request: CompanyAssistantRequest,
        stage: str = "question",
        *,
        natural_language_read: bool = False,
    ) -> CompanyAssistantResult | None:
        """일반 질문은 항상 한 번 호출한다. 기존 단계에서만 미일치를 None으로 반환한다."""
        if stage == "question":
            return self._call(request, "question", _QUESTION_RESULTS)
        if stage == "device_detail":
            route = match_device_detail_route(request)
            return self._call(request, stage, frozenset({route})) if route else None
        if stage == "notion" and _looks_like_company_notion_search(request.question):
            return self._call(request, "notion", _NOTION)
        for match, group, allowed in _LEGACY_READS.get(stage, ()):
            route = match(request)
            if route in allowed:
                return self._call(request, group, frozenset({route}))
        if stage != "knowledge":
            return None

        # 에이전트 비활성 설정에서만 검증된 미일치를 기존 자유 답변으로 넘긴다.
        if natural_language_read:
            result = self._call(request, "natural_language_read", _LEGACY_NATURAL_READ)
            if result.route != "unhandled":
                return result
        scoped = replace(
            request, metadata={**request.metadata, "route_group": "freeform"}
        )
        if match_company_freeform_route(scoped) != "company_freeform":
            return None
        stamp = str((request.memory_context or {}).get("currentMessageTs") or "")
        route = (
            "company_conversation_count"
            if parse_conversation_count_query(request.question, stamp)
            else "company_freeform"
        )
        return self._call(request, "freeform", frozenset({route}))

    def operation(
        self,
        request: CompanyAssistantRequest,
        *,
        expected_route: str,
        on_partial_result: Callable[[CompanyAssistantResult], None] | None = None,
    ) -> CompanyAssistantResult:
        """감사 정보와 스레드 보강 후에도 원래 승인한 작업이어야 한다."""
        expected_marker = (
            BARCODE_RECORDING_INVESTIGATION_ROUTE
            if expected_route == BARCODE_RECORDING_INVESTIGATION_ROUTE
            else None
        )
        if (
            expected_route not in company_operation_route_names()
            or match_company_operation_route(request) != expected_route
            or request.metadata.get("agent_route") != expected_marker
        ):
            return self._fail_closed(request, "operations", "route_mismatch")
        return self._call(
            request, "operations", frozenset({expected_route}), on_partial_result
        )

    def _call(
        self,
        request: CompanyAssistantRequest,
        group: AssistantRouteGroup,
        allowed: frozenset[str],
        on_partial_result: Callable[[CompanyAssistantResult], None] | None = None,
    ) -> CompanyAssistantResult:
        """중간 결과도 최종 응답과 같은 계약을 검증한다. 오류 시 다른 단계로 재전송하지 않는다."""

        def forward(result: CompanyAssistantResult) -> None:
            if on_partial_result is None or _result_error(result, group, allowed):
                raise CompanyApiContractError(
                    "company_api_progress_result_invalid", request_id=request.request_id
                )
            on_partial_result(result)

        try:
            if on_partial_result is None:
                result = self.api_client.answer(request, route_group=group)
            else:
                result = self.api_client.answer_with_progress(
                    request, route_group=group, on_partial_result=forward
                )
            error = _result_error(result, group, allowed)
            if not error:
                return result
        except CompanyApiAmbiguousTimeoutError:
            error = "ambiguous_timeout"
        except CompanyApiAvailabilityError:
            error = "availability"
        except CompanyApiPolicyError:
            error = "policy"
        except CompanyApiContractError:
            error = "contract"
        except CompanyApiClientError:
            error = "client"
        except Exception:  # noqa: BLE001 - 전달이 불명확한 작업도 재시도하거나 본문을 로그에 남기지 않는다.
            error = "unexpected"
        return self._fail_closed(request, group, error)

    def _fail_closed(
        self,
        request: CompanyAssistantRequest,
        group: AssistantRouteGroup,
        reason: str,
    ) -> CompanyAssistantResult:
        self.logger.warning(
            "Company API %s failed closed request_id=%s reason=%s",
            group,
            normalize_request_id(request.request_id) or "unavailable",
            reason,
        )
        body = (
            "작업 요청 상태를 확인할 수 없어. 작업을 다시 실행하지 말고 운영자에게 확인해줘"
            if group == "operations"
            else "답변 서비스 상태를 확인할 수 없어. 잠시 후 다시 시도해줘"
        )
        return CompanyAssistantResult(
            route=group,
            outcome="failed",
            messages=(AssistantMessage(body=body),),
            fallback_reason=f"company_api_{reason}",
        )


def _result_error(
    result: CompanyAssistantResult | None,
    group: AssistantRouteGroup,
    allowed: frozenset[str],
) -> str | None:
    """결과의 경로와 전달 범위, 출처를 확인하고 위반 사유만 반환한다."""
    if result is None or result.route not in allowed:
        return "policy" if result and result.outcome == "denied" else "unexpected_route"
    route = result.route
    if route in {AGENT_READ_ROUTE, BARCODE_RECORDING_INVESTIGATION_ROUTE}:
        # 사건 조사는 작업 권한을 쓰더라도 단일 공개 답변만 전달한다.
        if (
            not cs.AGENT_ENABLED
            or len(result.messages) != 1
            or not result.has_conversation_messages
            or not result.messages[0].body.strip()
            or result.files
            or result.sources
            or result.operation_result is not None
            or result.memory_capture is not None
        ):
            return "unsafe_agent_result"
        return None
    if group == "operations":
        # 전용 작업의 요청자 DM과 typed receipt는 발송 후 OperationDelivery에서 처리한다.
        return None
    if (
        result.operation_result is not None
        or not result.has_conversation_messages
        # HTTP 역직렬화 시 보고서 한 개의 XLSX 형식과 요청자 범위를 이미 검증했다.
        or (result.files and route != "weekly_recordings_summary")
        or (
            result.memory_capture is not None
            and (
                route not in {"company_freeform", "company_team_fun"}
                or result.memory_capture.get("route") != route
            )
        )
    ):
        return "unsafe_read_result"
    if route == "unhandled" and (
        result.outcome != "no_evidence"
        or result.fallback_reason != "no_matching_route"
        or result.used_llm
        or len(result.messages) != 1
    ):
        return "invalid_no_match"
    if route == "natural_language_read" and result.outcome == "answered":
        return "unexpected_outcome"
    if (
        result.used_llm
        and group != "natural_language_read"
        and (route in _DETERMINISTIC or route == "device_detail")
    ):
        return "unexpected_llm"
    if route in {"usage_help", "company_team_fun"} and (
        len(result.messages) != 1 or not result.messages[0].body.strip()
    ):
        return "invalid_presentation"
    if route == "usage_help" and (
        result.outcome != "answered"
        or result.messages[0].mention_actor
        or result.fallback_reason is not None
    ):
        return "invalid_presentation"

    # 기억 인용은 최대 두 개의 Slack 원문 링크, 문서는 Notion, 사진은 지정 CDN만 허용한다.
    if route == "company_freeform":
        if len(result.sources) > 2 or any(
            not isinstance(source.source_id, str)
            or _MEMORY_SOURCE_ID_PATTERN.fullmatch(source.source_id) is None
            or not _is_slack_memory_source_uri(source.uri)
            for source in result.sources
        ):
            return "unsafe_memory_sources"
    elif route in _NOTION_SOURCES:
        if any(not _is_notion_source_uri(source.uri) for source in result.sources):
            return "unsafe_source_host"
    elif route == "barcode_baby_ai_list":
        if any(
            not is_safe_baby_magic_source_uri(source.uri) for source in result.sources
        ):
            return "unsafe_source_host"
    elif result.sources:
        return "unexpected_sources"
    return None


def _is_slack_memory_source_uri(value: object) -> bool:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 2048
        or any(
            character.isspace() or ord(character) < 32 or ord(character) == 127
            for character in value
        )
    ):
        return False
    try:
        parsed = urlsplit(value)
        host = parsed.hostname or ""
        match = _SLACK_MEMORY_PATH_PATTERN.fullmatch(parsed.path.rstrip("/"))
        # 기존 원문 permalink 정책과 같은 HTTPS 기본 포트·query 경계를 유지한다.
        if (
            parsed.scheme.lower() != "https"
            or _SLACK_MEMORY_HOST_PATTERN.fullmatch(host) is None
            or parsed.port not in {None, 443}
            or parsed.username is not None
            or parsed.password is not None
            or "#" in value
            or match is None
            or (parsed.port is None and ":" in parsed.netloc)
        ):
            return False
        pairs = parse_qsl(
            parsed.query, keep_blank_values=True, strict_parsing=True, max_num_fields=2
        )
        params = dict(pairs)
        if len(params) != len(pairs) or set(params) - {"thread_ts", "cid"}:
            return False
        if "cid" in params and params["cid"] != match.group(1):
            return False
        # 출처 시각·권한은 이미 원본에서 확인했다. 여기서는 query 형태만 재검사한다.
        return (
            "thread_ts" not in params
            or _SLACK_MEMORY_THREAD_TS_PATTERN.fullmatch(params["thread_ts"])
            is not None
        )
    except ValueError:
        return False


def _is_notion_source_uri(value: object) -> bool:
    try:
        parsed = urlsplit(str(value or ""))
    except ValueError:
        return False
    return bool(
        parsed.scheme.lower() == "https"
        and parsed.hostname is not None
        and parsed.hostname.rstrip(".").lower() in _NOTION_SOURCE_HOSTS
        and parsed.username is None
        and parsed.password is None
    )
