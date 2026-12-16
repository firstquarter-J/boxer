"""회사 웹의 장비와 병원 현황 HTTP 계약과 호출자 권한 검사."""

from typing import Callable, Literal

from fastapi import APIRouter, Request
from pydantic import BaseModel, ConfigDict, Field

from boxer_company.devices.dashboard import DashboardUnavailable, DeviceDashboard, SnapshotExpired
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.policies import authorize_web_read
from boxer_company_api.transport.problems import CompanyApiProblem


class DashboardScope(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)

    tenantId: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,255}$")
    actorId: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,255}$")
    channel: Literal["web"]
    snapshotId: str | None = Field(None, pattern=r"^[a-f0-9]{32}$")


class DashboardQuery(DashboardScope):
    search: str = Field("", max_length=150)
    status: Literal["unknown", "attention", "healthy"] | None = None
    page: int = Field(1, ge=1, le=10_000)


def create_dashboard_router(
    dashboard: DeviceDashboard, caller_registry: CallerRegistry, is_ready: Callable[[], bool],
) -> APIRouter:
    router = APIRouter(prefix="/internal/v1/dashboard")

    def authorize(request: Request, scope: DashboardScope) -> None:
        authorize_web_read(
            request, caller_registry, scope.tenantId, scope.actorId, "assistant.dashboard.read",
        )
        if dashboard.tenant_id != scope.tenantId:
            raise CompanyApiProblem(status=403, code="caller_not_allowed")
        if not is_ready():
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True)

    # 조회용 POST로 조직과 사용자의 scope를 쿼리 문자열에 기록하지 않는다.
    @router.post("/devices/query")
    def query_devices(request: Request, query: DashboardQuery) -> dict:
        authorize(request, query)
        try:
            return dashboard.query(
                query.tenantId, search=query.search, status=query.status,
                page=query.page, snapshot_id=query.snapshotId,
            )
        except SnapshotExpired:
            raise CompanyApiProblem(status=409, code="snapshot_expired") from None
        except DashboardUnavailable:
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True) from None

    @router.post("/devices/{device_seq}")
    def device_detail(request: Request, device_seq: int, scope: DashboardScope) -> dict:
        authorize(request, scope)
        try:
            detail = dashboard.detail(scope.tenantId, device_seq, scope.snapshotId)
        except SnapshotExpired:
            raise CompanyApiProblem(status=409, code="snapshot_expired") from None
        except DashboardUnavailable:
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True) from None
        if detail is None:
            raise CompanyApiProblem(status=404, code="not_found")
        return detail

    @router.post("/hospitals/query")
    def query_hospitals(request: Request, scope: DashboardScope) -> dict:
        authorize(request, scope)
        try:
            return dashboard.query_hospitals(scope.tenantId)
        except DashboardUnavailable:
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True) from None

    @router.post("/hospitals/{hospital_seq}")
    def hospital_detail(request: Request, hospital_seq: int, scope: DashboardScope) -> dict:
        authorize(request, scope)
        try:
            detail = dashboard.hospital_detail(scope.tenantId, hospital_seq)
        except DashboardUnavailable:
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True) from None
        if detail is None:
            raise CompanyApiProblem(status=404, code="not_found")
        return detail

    return router
