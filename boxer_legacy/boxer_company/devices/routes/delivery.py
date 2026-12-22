"""장비 작업과 다운로드의 슬랙 전달 확인을 요청별로 한 번만 기록한다."""

from __future__ import annotations

import hashlib
import json
import threading
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from boxer_company.assistant.contracts import (
    AssistantMessage,
    CompanyAssistantRequest,
    CompanyAssistantResult,
    resolve_request_channel_id,
)
from boxer_company.assistant.routing.common import _metadata_text


def delivery_actor_name(request: CompanyAssistantRequest) -> str | None:
    """슬랙이 전달한 표시 이름만 활동 내역에 사용한다."""
    name = _metadata_text(request, "actor_name", "actorName", "user_name", "userName")
    return name[:200] if name else None


class DeliveryReceipts:
    """원 작업과 같은 ID로 들어오는 전달 확인만 별도로 추적한다. 링크는 저장하지 않는다."""

    def __init__(self, route: str, reason_prefix: str) -> None:
        self._route = route
        self._reason_prefix = reason_prefix
        self._lock = threading.Lock()
        self._in_flight: dict[str, bytes] = {}
        self._completed: OrderedDict[str, tuple[bytes, CompanyAssistantResult]] = OrderedDict()

    def record_once(
        self,
        request: CompanyAssistantRequest,
        delivery: dict[str, Any],
        record: Callable[[], CompanyAssistantResult],
    ) -> CompanyAssistantResult:
        """검증한 전달 내용이 같을 때만 완료 응답을 재사용한다. 다른 요청은 동시에 처리한다."""
        request_id = request.request_id.strip()
        # 요청 ID만 비교하면 다른 사람에게 이전 다운로드의 파일 목록까지 돌려줄 수 있다.
        identity = (
            request.tenant_id, request.actor_id, delivery_actor_name(request),
            request.channel, resolve_request_channel_id(request), request.conversation_id,
            request.question, delivery,
        )
        fingerprint = hashlib.sha256(json.dumps(
            identity, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":"),
        ).encode()).digest()

        with self._lock:
            completed = self._completed.get(request_id)
            previous = completed[0] if completed else self._in_flight.get(request_id)
            if previous is not None and previous != fingerprint:
                return self._refuse(conflict=True)
            if completed:
                self._completed.move_to_end(request_id)
                return completed[1]
            if previous is not None:
                return self._refuse(conflict=False)
            self._in_flight[request_id] = fingerprint

        # 외부 호출 중에는 잠금을 풀고, 완료 상태 전환은 다음 요청이 중간에
        # 같은 기록을 만들 수 없도록 한 번에 반영한다. 실패 시 자동 재시도하지 않는다.
        try:
            result = record()
        except Exception:
            with self._lock:
                self._in_flight.pop(request_id)
            raise

        with self._lock:
            self._completed[request_id] = (fingerprint, result)
            self._in_flight.pop(request_id)
            if len(self._completed) > 1_024:
                self._completed.popitem(last=False)
        return result

    def _refuse(self, *, conflict: bool) -> CompanyAssistantResult:
        reason = "conflict" if conflict else "in_progress"
        message = "기존 요청과 전달 내역이 달라" if conflict else "전달 내역을 확인하고 있어"
        return CompanyAssistantResult(
            route=self._route,
            outcome="denied" if conflict else "failed",
            fallback_reason=f"{self._reason_prefix}_{reason}",
            messages=(AssistantMessage(body=message, mention_actor=False),),
        )
