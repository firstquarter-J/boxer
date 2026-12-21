"""한국 사내 웹의 장비 범위와 대화별 조회 조건을 관리한다."""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import Lock
from time import monotonic

from boxer_company.assistant.agent.loop import ReadAgent
from boxer_company.assistant.contracts import CompanyAssistantRequest, build_message_result
from boxer_company.devices.dashboard import DashboardUnavailable, DeviceDashboard, SnapshotExpired
from boxer_company.recordings.web_read import WebRecordingAnswer, WebRecordingScope, answer_web_recording
from boxer_company_api.assistant.schemas import AssistantTurnInput, serialize_result
from boxer_company_api.transport.problems import CompanyApiProblem

_ConversationKey = tuple[str, str, str]
_CONTEXT_SECONDS = 900
_MAX_CONVERSATIONS = 512
_MAX_DEADLINE_SECONDS = 90


@dataclass(slots=True)
class _WebConversation:
    sequence: int
    expires: float
    device_seq: int | None
    device_name: str | None
    pending: bool = True
    previous: WebRecordingScope | None = None


class WebRecordingTurns:
    def __init__(self) -> None:
        self._conversations: OrderedDict[_ConversationKey, _WebConversation] = OrderedDict()
        self._lock = Lock()

    def _begin(
        self, key: _ConversationKey, sequence: int, device_seq: int | None, request_id: str,
    ) -> _WebConversation:
        with self._lock:
            now = monotonic()
            for old_key, item in tuple(self._conversations.items()):
                if not item.pending and item.expires <= now:
                    del self._conversations[old_key]
            prior = self._conversations.get(key)
            if prior:
                if prior.pending or prior.sequence >= sequence or prior.device_seq != device_seq:
                    raise CompanyApiProblem(status=409, code="request_id_conflict", request_id=request_id)
            elif len(self._conversations) >= _MAX_CONVERSATIONS:
                evict = next((k for k, item in self._conversations.items() if not item.pending), None)
                if evict is None:
                    raise CompanyApiProblem(status=503, code="service_not_ready", request_id=request_id)
                del self._conversations[evict]
            # 번호가 건너뛰면 중간 요청의 결과 전달 여부를 확인할 수 없다.
            previous = prior.previous if prior and prior.sequence + 1 == sequence else None
            current = _WebConversation(
                sequence, now + _CONTEXT_SECONDS, device_seq, prior.device_name if prior else None,
                previous=previous,
            )
            self._conversations[key] = current
            self._conversations.move_to_end(key)
            return current

    def execute(
        self,
        turn: AssistantTurnInput,
        *,
        request: CompanyAssistantRequest,
        dashboard: DeviceDashboard,
        agent: ReadAgent,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> dict:
        assert turn.webContext is not None and turn.actorId is not None
        request_id = request.request_id
        ctx = turn.webContext
        now = clock()
        if not now < ctx.deadlineAt <= now + timedelta(seconds=_MAX_DEADLINE_SECONDS):
            raise CompanyApiProblem(status=422, code="validation_failed", request_id=request_id)
        key = (turn.tenantId, turn.actorId, turn.conversationId)
        conversation = self._begin(key, ctx.sequence, ctx.deviceSeq, request_id)
        result = None
        try:
            device = None
            if ctx.deviceSeq is not None:
                # 이미 확인한 대화는 현재 관리 대상에서 다시 확인한다. 최초 요청에는
                # 화면이 선택한 스냅샷도 대조해 다른 위치의 장비를 붙이지 않는다.
                snapshot_id = None if conversation.device_name else ctx.snapshotId
                item = dashboard.resolve(turn.tenantId, ctx.deviceSeq, snapshot_id)
                current_name = item["deviceName"] if item else None
                if not current_name or (conversation.device_name and current_name != conversation.device_name):
                    return _payload(
                        WebRecordingAnswer("needs_input", "장비 현황을 새로고침하고 장비를 다시 선택해 주세요."),
                        request_id,
                    )
                conversation.device_name = current_name
                device = (ctx.deviceSeq, current_name)
            result = answer_web_recording(
                request, agent=agent, device=device, previous=conversation.previous,
                received_at=now, deadline=ctx.deadlineAt, clock=clock,
            )
            return _payload(result, request_id)
        except SnapshotExpired:
            raise CompanyApiProblem(status=409, code="snapshot_expired", request_id=request_id) from None
        except DashboardUnavailable:
            raise CompanyApiProblem(status=503, code="service_not_ready", request_id=request_id) from None
        finally:
            with self._lock:
                # 선행 요청이 취소되거나 기한을 넘기면 그 결과를 다음 질문에 전달하지 않는다.
                if result and result.scope and clock() < ctx.deadlineAt:
                    conversation.previous = result.scope
                else:
                    conversation.previous = None
                conversation.pending = False
                conversation.expires = monotonic() + _CONTEXT_SECONDS


def _payload(result: WebRecordingAnswer, request_id: str) -> dict:
    route = "device_recording_summary" if result.scope and result.scope.device_seq else "web_recording_read"
    response = serialize_result(build_message_result(
        route=route, outcome=result.outcome, body=result.body, used_llm=result.used_llm,
    ), request_id)
    return {**response, "evidence": [result.evidence] if result.evidence else []}
