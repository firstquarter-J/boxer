"""저장된 장비 진단 결과에 대한 후속 질문을 처리한다."""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
import logging
from typing import Any, Callable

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
from boxer_company.assistant.routing.read import (
    AssistantRequestScopeMismatch,
    resolve_assistant_request_scope,
)
from boxer_company.assistant.scope_guard import build_scope_mismatch_result
from boxer_company.config import settings as cs
from boxer_company.devices.diagnostics.analysis import (
    _build_device_diagnostic_followup_fallback,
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
    answer_composer: CompanyEvidenceAnswerComposer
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
        if not request.question.strip():
            return None
        try:
            scope = resolve_assistant_request_scope(request)
            snapshot = self._deps.load_snapshot(request)
            if snapshot is None:
                return None
            snapshot_device = _snapshot_device_name(snapshot)
            if (
                scope.device_name
                and snapshot_device
                and scope.device_name != snapshot_device
            ):
                return build_scope_mismatch_result(
                    AssistantRequestScopeMismatch("device")
                )
            # 저장된 진단 결과만 복사한다. follow-up route에서는 MDA sshOrder나
            # SSH 재접속을 호출하지 않아 read-only 2단계 경계를 유지한다.
            evidence = deepcopy(snapshot)
            # 저장 데이터의 route 필드가 비었거나 변조돼도 합성 transform이
            # SSH host·명령 원문을 compact하는 진단 전용 경로를 강제로 탄다.
            evidence["route"] = "device_diagnostic_snapshot"
            fallback = slack_mrkdwn_to_commonmark(
                self._deps.build_fallback(request.question, evidence)
            ).strip()
        except AssistantRequestScopeMismatch as mismatch:
            return build_scope_mismatch_result(mismatch)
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

        return self._deps.answer_composer.compose(
            request,
            evidence=evidence,
            policy=CompanyEvidenceAnswerPolicy(
                route=self.name,
                fallback_message=fallback,
                fallback_outcome="answered",
                fallback_on_timeout=True,
                timeout_message=self._deps.timeout_message,
                include_context=True,
                system_prompt=cs.RETRIEVAL_SYSTEM_PROMPT or None,
                extra_rules=_build_company_retrieval_rules(evidence),
                evidence_transform=_transform_company_retrieval_payload,
                max_tokens=500,
                answer_validator=_is_safe_device_diagnostic_answer,
            ),
        )


def _snapshot_device_name(snapshot: dict[str, Any]) -> str:
    for container_name in ("request", "device"):
        container = snapshot.get(container_name)
        if not isinstance(container, dict):
            continue
        name = str(container.get("deviceName") or "").strip()
        if name:
            return name
    return ""


def _is_safe_device_diagnostic_answer(text: str) -> bool:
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
