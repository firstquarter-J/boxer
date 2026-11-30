from __future__ import annotations

from typing import Callable, Protocol, Sequence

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


class CompanyAssistantService:
    def __init__(self, routes: Sequence[CompanyAssistantRoute]) -> None:
        self._routes = tuple(routes)
        names = [route.name for route in self._routes]
        if len(names) != len(set(names)):
            raise ValueError("Company assistant route names must be unique")

    @property
    def route_names(self) -> tuple[str, ...]:
        return tuple(route.name for route in self._routes)

    def answer(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        # 첫 match에서 종료하는 규칙을 service 한 곳에 둬 adapter마다 우선순위가 갈리지 않게 한다.
        for route in self._routes:
            result = route.handle(request)
            if result is not None:
                return result
        return None

    def answer_with_progress(
        self,
        request: CompanyAssistantRequest,
        on_partial_result: Callable[[CompanyAssistantResult], None],
    ) -> CompanyAssistantResult | None:
        """부분 결과를 지원하는 route만 callback으로 먼저 내보내고 최종 결과를 반환한다."""
        for route in self._routes:
            progressive_handler = getattr(
                route,
                "handle_with_progress",
                None,
            )
            if callable(progressive_handler):
                result = progressive_handler(
                    request,
                    on_partial_result,
                )
            else:
                result = route.handle(request)
            if result is not None:
                return result
        return None


__all__ = [
    "CompanyAssistantRoute",
    "CompanyAssistantService",
    "RecordingsContextBarcodeMismatch",
    "RequestScopedRecordingsContext",
]
