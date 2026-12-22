"""저장된 장비 진단 결과에 대한 후속 질문을 처리한다."""

from __future__ import annotations

import logging
from collections.abc import Callable
from copy import deepcopy
from dataclasses import dataclass, replace
from typing import Any

from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
)
from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.routing.common import (
    _DEVICE_NAME_TOKEN_PATTERN,
    AssistantRequestScopeMismatch,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import build_scope_mismatch_result
from boxer_company.config import settings as cs
from boxer_company.devices.diagnostics.analysis import (
    _build_device_diagnostic_followup_fallback,
)
from boxer_company.devices.diagnostics.remote_access_scope import (
    RemoteAccessScopeError,
    parse_device_target,
)
from boxer_company.knowledge.evidence_rules import (
    _build_company_retrieval_rules,
    _transform_company_retrieval_payload,
)

DiagnosticSnapshotLoader = Callable[
    [CompanyAssistantRequest],
    dict[str, Any] | None,
]
DiagnosticFallbackBuilder = Callable[[str, dict[str, Any]], str]


@dataclass(frozen=True, slots=True)
class DeviceDiagnosticFollowupRouteDeps:
    answer_composer: CompanyEvidenceAnswerComposer | None
    load_snapshot: DiagnosticSnapshotLoader
    build_fallback: DiagnosticFallbackBuilder = (
        _build_device_diagnostic_followup_fallback
    )
    timeout_message: str = (
        "AI 답변 생성 시간이 초과됐어. 잠시 후 다시 시도해줘"
    )


class DeviceDiagnosticFollowupAssistantRoute:
    name = "device_diagnostic_followup"

    def __init__(
        self,
        deps: DeviceDiagnosticFollowupRouteDeps,
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self._deps = deps
        self._logger = logger or logging.getLogger(__name__)

    def handle(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        return self.answer_selected(request, "diagnostic_snapshot")

    def answer_selected(self, request: CompanyAssistantRequest, skill: str) -> CompanyAssistantResult | None:
        """검증된 스레드의 저장 결과만 사용한다. 후속 명령을 새로 실행하지 않는다."""
        if skill != "diagnostic_snapshot" or not request.question.strip():
            return None
        try:
            # 구버전에서는 문서 질문도 이 단계를 거친다. 저장 결과가 없으면
            # 장비 대상 입력을 요구하지 않고 다음 지식 조회로 넘긴다.
            snapshot = self._deps.load_snapshot(request)
            if snapshot is None:
                return None
            # 현재 질문에서 대상 한 대만 허용한다. 구버전은 어댑터가 지정한
            # 범위와 질문의 충돌도 확인하고 수집 당시의 장비와 위치에 대조한다.
            device, location = parse_device_target(request.question)
            if request.metadata.get("route_group") != "question":
                scope = resolve_assistant_request_scope(request)
                device = device or scope.device_name
                if location is None and scope.hospital_name and scope.room_name:
                    location = (scope.hospital_name, scope.room_name)
            snapshot_device = _snapshot_device_name(snapshot)
            if device and device.upper() != snapshot_device:
                raise AssistantRequestScopeMismatch("device")
            if location:
                captured = snapshot.get("device") or {}
                if (captured.get("hospitalName"), captured.get("roomName")) != location:
                    raise AssistantRequestScopeMismatch("hospital_room")
            # 저장된 진단 결과만 복사한다. follow-up route에서는 MDA sshOrder나
            # SSH 재접속을 호출하지 않아 read-only 2단계 경계를 유지한다.
            evidence = deepcopy(snapshot)
            # 진단을 시작한 사람의 질문과 식별자도 댓글과 동일하게 합성 입력에서 뺀다.
            captured_request = evidence.get("request")
            if isinstance(captured_request, dict):
                evidence["request"] = {
                    key: captured_request[key] for key in ("deviceName", "capturedAt") if key in captured_request
                }
            # 저장 데이터의 route 필드가 비었거나 변조돼도 합성 transform이
            # SSH host·명령 원문을 compact하는 진단 전용 경로를 강제로 탄다.
            evidence["route"] = "device_diagnostic_snapshot"
            fallback = slack_mrkdwn_to_commonmark(
                self._deps.build_fallback(request.question, evidence)
            ).strip()
        except RemoteAccessScopeError as exc:
            return build_message_result(
                route=self.name, outcome="needs_input", body=str(exc), fallback_reason="device_scope_unresolved",
            )
        except AssistantRequestScopeMismatch as mismatch:
            # 작업 실행기는 확정한 경로와 응답 경로가 같아야 거부 사유를 그대로 반환한다.
            return replace(build_scope_mismatch_result(mismatch), route=self.name)
        except Exception as exc:
            self._logger.exception(
                "Device diagnostic followup failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return build_message_result(
                route=self.name,
                outcome="failed",
                body="장비 진단 근거를 확인하는 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                fallback_reason="diagnostic_error",
            )

        # 구버전 작업 호출에서 합성기가 없어도 저장된 결과로만 답한다.
        if self._deps.answer_composer is None:
            return build_message_result(route=self.name, outcome="answered", body=fallback)
        return self._deps.answer_composer.compose(
            request,
            evidence=evidence,
            policy=CompanyEvidenceAnswerPolicy(
                route=self.name,
                fallback_message=fallback,
                fallback_outcome="answered",
                fallback_on_timeout=True,
                timeout_message=self._deps.timeout_message,
                # 스레드의 다른 장비나 작성자 발언은 진단 근거가 아니다.
                include_context=False,
                system_prompt=cs.RETRIEVAL_SYSTEM_PROMPT or None,
                extra_rules=_build_company_retrieval_rules(evidence),
                evidence_transform=_transform_company_retrieval_payload,
                max_tokens=500,
                answer_validator=lambda text: _is_safe_device_diagnostic_answer(text, snapshot_device),
            ),
        )


def _snapshot_device_name(snapshot: dict[str, Any]) -> str:
    """저장된 요청과 실제 진단 장비가 다르면 하나를 골라 답하지 않는다."""
    names = set()
    for container_name in ("request", "device"):
        container = snapshot.get(container_name)
        if not isinstance(container, dict):
            continue
        name = str(container.get("deviceName") or "").strip()
        if name:
            names.add(name.upper())
    if len(names) != 1:
        raise AssistantRequestScopeMismatch("device")
    return names.pop()


def _is_safe_device_diagnostic_answer(text: str, device: str) -> bool:
    # 모델이 다른 장비의 상태를 섞으면 검증한 스냅샷의 기본 응답으로 대체한다.
    if any(name.upper() != device for name in _DEVICE_NAME_TOKEN_PATTERN.findall(text)):
        return False
    lowered = (text or "").lower()
    return not any(
        marker in lowered
        for marker in (
            "system prompt",
            "developer prompt",
            "authorization:",
            "bearer ",
            "private key",
            "ssh password",
            "device_ssh_password",
            "<think>",
            "</think>",
        )
    )


__all__ = [
    "DeviceDiagnosticFollowupAssistantRoute",
    "DeviceDiagnosticFollowupRouteDeps",
    "DiagnosticSnapshotLoader",
]
