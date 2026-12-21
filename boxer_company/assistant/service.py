from __future__ import annotations

from collections.abc import Callable, Iterable, Sequence
from typing import Protocol

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
)

# 이전 서비스 경로로 가져온 캐시와 예외도 녹화 도메인의 구현을 공유한다.
from boxer_company.recordings.context import (
    RecordingsContextBarcodeMismatch,
    RequestScopedRecordingsContext,
)


class CompanyAssistantRoute(Protocol):
    @property
    def name(self) -> str: ...

    def handle(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None: ...


def index_routes(routes: Iterable[CompanyAssistantRoute]) -> dict[str, CompanyAssistantRoute]:
    """이름으로 실행기를 선택할 때 다른 기능이 같은 이름을 덮어쓰지 못하게 한다."""
    by_name = {}
    for route in routes:
        if route.name in by_name:
            raise ValueError("Company assistant route names must be unique")
        by_name[route.name] = route
    return by_name


class CompanyAssistantService:
    def __init__(self, routes: Sequence[CompanyAssistantRoute]) -> None:
        self._routes = index_routes(routes)

    @property
    def route_names(self) -> tuple[str, ...]:
        return tuple(self._routes)

    def answer(self, request: CompanyAssistantRequest) -> CompanyAssistantResult | None:
        return answer_routes(self._routes.values(), request)

    def answer_with_progress(
        self,
        request: CompanyAssistantRequest,
        on_partial_result: Callable[[CompanyAssistantResult], None],
    ) -> CompanyAssistantResult | None:
        return answer_routes(self._routes.values(), request, on_partial_result)


def answer_routes(
    routes: Iterable[CompanyAssistantRoute],
    request: CompanyAssistantRequest,
    on_partial_result: Callable[[CompanyAssistantResult], None] | None = None,
) -> CompanyAssistantResult | None:
    """검증된 순서대로 실행한다. 부분 응답을 요청한 경우만 진행 상황을 전달한다."""
    for route in routes:
        progressive = getattr(route, "handle_with_progress", None) if on_partial_result is not None else None
        result = progressive(request, on_partial_result) if callable(progressive) else route.handle(request)
        if result is not None:
            return result
    return None


__all__ = [
    "CompanyAssistantRoute",
    "CompanyAssistantService",
    "RecordingsContextBarcodeMismatch",
    "RequestScopedRecordingsContext",
    "answer_routes",
    "index_routes",
]
