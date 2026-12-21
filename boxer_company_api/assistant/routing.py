from __future__ import annotations

from dataclasses import dataclass, replace

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.assistant.routing.read import (
    match_device_detail_route,
    requires_dedicated_turn,
)


@dataclass(frozen=True, slots=True)
class EffectiveTurnRoute:
    """API가 외부 조회 없이 확정한 turn 보안·실행 범위다."""

    route_group: str | None
    client_hint_mismatch: bool = False
    operation_route: str | None = None


def resolve_effective_turn_route(
    request: CompanyAssistantRequest,
    *,
    client_route_group: str | None,
) -> EffectiveTurnRoute:
    """민감 route는 client hint보다 서버의 순수 matcher 판정을 우선한다."""

    normalized_hint = str(client_route_group or "").strip() or None

    # operation matcher는 typed action과 자연어 작업의 기존 우선순위를 모두
    # 공유한다. device mutation도 상세 조회 matcher와 겹칠 수 있어 먼저 본다.
    operation_route = match_company_operation_route(request)
    if normalized_hint == "question":
        # 이전 진단 시작 문구만으로 새 질문의 장비 접속을 허용하지 않는다.
        if operation_route == "device_diagnostic_followup":
            operation_route = match_company_operation_route(replace(request, context_entries=()))
        if not requires_dedicated_turn(request, operation_route):
            return EffectiveTurnRoute(route_group="question")
        if operation_route is None:
            # 장비 상세 또는 대상 충돌이 이미 확인됐다. 다시 해석해 일반 질문으로
            # 낮추지 않고 호출 계약이 일치하지 않음을 표시한다.
            return _sensitive_route("device_detail", client_route_group=normalized_hint)

    # 요청 로그 전달 확인은 API에서 직접 처리한다. 실행 스킬이 없더라도
    # 영수증의 원문을 장비 상세 조회로 재분류하지 않는다.
    if operation_route is not None or request.metadata.get("operation_action") is not None:
        return _sensitive_route(
            "operations",
            client_route_group=normalized_hint,
            operation_route=operation_route,
        )

    # 비-count 장비 상세·상태·목록은 MDA/SSH와 필요 시 sshOrder(open)을
    # 포함하므로 routeGroup 누락이나 structured/freeform 힌트로 낮출 수 없다.
    device_detail_route = match_device_detail_route(request)
    if device_detail_route is not None:
        return _sensitive_route(
            "device_detail",
            client_route_group=normalized_hint,
        )

    # 나머지 read-only rollout group은 현재 client hint로 실행 범위를 좁히되,
    # capability나 mutation 경계에는 쓰지 않는다.
    return EffectiveTurnRoute(route_group=normalized_hint)


def _sensitive_route(
    route_group: str,
    *,
    client_route_group: str | None,
    operation_route: str | None = None,
) -> EffectiveTurnRoute:
    """민감 분류와 명시적 client hint가 다르면 실행 전 불일치로 표시한다."""

    return EffectiveTurnRoute(
        route_group=route_group,
        operation_route=operation_route,
        client_hint_mismatch=(
            client_route_group is not None
            and client_route_group != route_group
        ),
    )


__all__ = [
    "EffectiveTurnRoute",
    "resolve_effective_turn_route",
]
