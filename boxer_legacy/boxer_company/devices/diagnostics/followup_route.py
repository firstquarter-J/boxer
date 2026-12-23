"""저장된 장비 진단 결과에 대한 후속 질문을 처리한다."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
    EvidenceAnswer,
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
    _DEVICE_DIAGNOSTIC_COMMANDS,
    _DEVICE_DIAGNOSTIC_LOG_PATTERN,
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
        """기존 직접 호출은 공통 에이전트와 같은 검증을 거쳐 이 자리에서 답변까지 완성한다."""
        answer = self.read_selected(request, skill)
        return answer.resolve() if isinstance(answer, EvidenceAnswer) else answer

    def read_selected(
        self, request: CompanyAssistantRequest, skill: str,
    ) -> EvidenceAnswer | CompanyAssistantResult | None:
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
            # 기본 답변도 첫 오류를 표시하므로 모델 입력을 만들기 전에 양쪽의 근거를 함께 제한한다.
            # 검증한 장비명은 서버 표시용으로만 더하고 저장 원본과 모델용 사본은 바꾸지 않는다.
            evidence = _snapshot_evidence(snapshot)
            display = {**evidence, "request": {**evidence["request"], "deviceName": snapshot_device}}
            fallback = slack_mrkdwn_to_commonmark(
                self._deps.build_fallback(request.question, display)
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
        # 스킬에서는 검증된 근거와 답변 정책만 준비하고 모델 호출은 최종 답변 단계로 미룬다.
        return EvidenceAnswer(
            self._deps.answer_composer,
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


def _fields(value: Any, *keys: str) -> dict[str, Any]:
    """명령, 접속 주소, 작성자 정보가 섞인 저장 자료에서 허용한 항목만 복사한다."""
    return {key: value[key] for key in keys if key in value} if isinstance(value, dict) else {}


def _saved_observations(reading: dict[str, Any]) -> dict[str, Any]:
    """첫 진단과 저장된 추가 조사에서 서버가 계산한 상태와 오류 분류만 남긴다."""
    observed = _fields(reading, "networkWindow")
    if ssh := _fields(reading.get("ssh"), "ready", "reason"):
        observed["ssh"] = ssh
    summary = reading.get("summary")
    if not isinstance(summary, dict) or not summary:
        return observed

    # checks의 명령 출력과 네트워크의 개별 로그는 보내지 않는다. 장애 분류와 교차 확인한
    # 시각은 수집기가 생성한 요약에서 가져와 과거 사건과 조회 당시 상태를 구분한다.
    facts = _fields(summary, "sshReady", "pm2", "interestingLogLineCount")
    if network := _fields(
        summary.get("network"), "classification", "summary", "action", "connectionType", "interface",
        "networkWindow", "correlation", "currentConnection",
    ):
        facts["network"] = network
    # 오류 한 줄에는 접속 주소나 인증 정보가 함께 찍힐 수 있다. 수집기가 이미 사용한
    # 고정된 오류 단어만 추출해 로그 건수와 한 행에 함께 발생한 단서를 보존한다.
    hints = []
    for row in summary.get("interestingLogLines") or ():
        if isinstance(row, dict):
            markers = _DEVICE_DIAGNOSTIC_LOG_PATTERN.findall(str(row.get("line") or "").upper())
            hints.append({"line": ", ".join(dict.fromkeys(markers)) or "유형 미확인"})
    facts["interestingLogLines"] = hints
    observed["summary"] = facts
    return observed


def _snapshot_evidence(snapshot: dict[str, Any]) -> dict[str, Any]:
    """스레드에 저장된 자료만 사용한다. 추가 조사 기록이 있어도 장비에 다시 접속하지 않는다."""
    evidence = {
        "route": "device_diagnostic_snapshot",
        "request": _fields(snapshot.get("request"), "capturedAt"),
        "device": _fields(
            snapshot.get("device"), "version", "agentVersion", "deviceStatus", "isConnected",
            "deviceIsConnected", "agentConnectedAt", "agentUpdatedAt",
        ),
        **_saved_observations(snapshot),
    }
    followup = snapshot.get("followupLiveCheck")
    if isinstance(followup, dict):
        evidence["followupLiveCheck"] = {
            **_fields(followup, "performed", "capturedAt"),
            **_saved_observations(followup),
            "commandKeys": [key for key in followup.get("commandKeys") or () if key in _DEVICE_DIAGNOSTIC_COMMANDS],
        }
    return evidence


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
