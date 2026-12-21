from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from boxer.context.entries import ContextEntry

AssistantChannel = Literal["slack", "web", "api", "test"]
AssistantOutcome = Literal[
    "answered",
    "no_evidence",
    "needs_input",
    "denied",
    "failed",
]
DeliveryScope = Literal["conversation", "requester"]


@dataclass(frozen=True, slots=True)
class CompanyAssistantRequest:
    request_id: str
    tenant_id: str
    actor_id: str | None
    channel: AssistantChannel
    conversation_id: str
    question: str
    locale: str
    context_entries: tuple[ContextEntry, ...] = field(default_factory=tuple)
    metadata: Mapping[str, Any] = field(default_factory=dict)
    # 출처 확인용 transport와 서버가 검증한 기억을 분리해 라우팅 입력을 보존한다.
    memory_context: Mapping[str, Any] | None = None
    memory_entries: tuple[Mapping[str, Any], ...] = field(default_factory=tuple)


def resolve_request_channel_id(request: CompanyAssistantRequest) -> str:
    """진단 대화와 장비 작업 기록에서 사용할 원본 채널 식별자를 돌려준다."""
    return str(request.metadata.get("channel_id") or request.channel).strip()


@dataclass(frozen=True, slots=True)
class SourceReference:
    source_id: str
    title: str
    uri: str
    score: float | None = None


@dataclass(frozen=True, slots=True)
class AssistantLink:
    """요청자 전용 메시지에만 붙일 수 있는 신뢰된 실행 결과 링크다."""

    label: str
    uri: str


@dataclass(frozen=True, slots=True)
class AssistantMessage:
    body: str
    delivery_scope: DeliveryScope = "conversation"
    mention_actor: bool = True
    format: Literal["commonmark"] = "commonmark"
    private_links: tuple[AssistantLink, ...] = field(default_factory=tuple)


@dataclass(frozen=True, slots=True)
class AssistantFile:
    """API가 생성한 보고서 파일을 요청자에게 전달하는 메모리 전용 DTO다."""

    filename: str
    content: bytes = field(repr=False)
    media_type: str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    delivery_scope: Literal["requester"] = "requester"


@dataclass(frozen=True, slots=True)
class CompanyAssistantResult:
    route: str
    outcome: AssistantOutcome
    messages: tuple[AssistantMessage, ...]
    sources: tuple[SourceReference, ...] = field(default_factory=tuple)
    used_llm: bool = False
    fallback_reason: str | None = None
    # 실행 receipt는 대화 본문에 섞지 않고 adapter의 후속 추적 저장에만 쓴다.
    # transport는 route별 고정 schema로 다시 검증해야 한다.
    operation_result: Mapping[str, Any] | None = None
    files: tuple[AssistantFile, ...] = field(default_factory=tuple)
    # 대화 본문이 아닌 후속 수집 receipt이며 구 client에는 생략한다.
    memory_capture: Mapping[str, Any] | None = None

    @property
    def has_conversation_messages(self) -> bool:
        """모든 본문을 현재 대화에 표시할 수 있는지 확인한다. 파일과 영수증은 별도로 검사한다."""
        return bool(self.messages) and all(
            message.delivery_scope == "conversation" and not message.private_links
            for message in self.messages
        )


def build_message_result(
    *,
    route: str,
    outcome: AssistantOutcome,
    body: str,
    sources: tuple[SourceReference, ...] = (),
    used_llm: bool = False,
    fallback_reason: str | None = None,
) -> CompanyAssistantResult:
    """한 메시지로 끝나는 라우트의 답변, 출처와 대체 응답 사유를 함께 보낸다."""
    return CompanyAssistantResult(
        route=route,
        outcome=outcome,
        messages=(AssistantMessage(body=body),),
        sources=sources,
        used_llm=used_llm,
        fallback_reason=fallback_reason,
    )


__all__ = [
    "AssistantChannel",
    "AssistantFile",
    "AssistantLink",
    "AssistantMessage",
    "AssistantOutcome",
    "CompanyAssistantRequest",
    "CompanyAssistantResult",
    "DeliveryScope",
    "SourceReference",
    "build_message_result",
    "resolve_request_channel_id",
]
