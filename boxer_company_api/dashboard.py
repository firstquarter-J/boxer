"""회사 웹의 장비와 병원 현황 HTTP 계약과 호출자 권한 검사."""

from collections.abc import Callable
from typing import Literal

from fastapi import APIRouter, Request
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from boxer_company.devices.dashboard import (
    DashboardUnavailable,
    DeviceDashboard,
    SnapshotExpired,
)
from boxer_company.devices.fleet_query import interpret
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.policies import authorize_web_read, validate_request_id
from boxer_company_api.transport.problems import CompanyApiProblem


class DashboardScope(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)

    tenantId: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,255}$")
    actorId: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,255}$")
    channel: Literal["web"]
    snapshotId: str | None = Field(None, pattern=r"^[a-f0-9]{32}$")


class DetailQuery(DashboardScope):
    # 목록 수집, 방문 기록 확인, 대화 시작은 녹화 집계를 실행하지 않는다.
    includeRecordings: bool = False


class HospitalQuery(DashboardScope):
    # 프록시의 병원 목록 POST 한 경로에서 재생 시각 또는 지도 필터 해석만 받는다.
    at: AwareDatetime | None = Field(None, strict=False)
    mapQuestion: str | None = Field(None, min_length=1, max_length=250)

    @field_validator("at", mode="before")
    @classmethod
    def timestamp_only(cls, value):
        if value is not None and (not isinstance(value, str) or "T" not in value):
            raise ValueError("시각과 시간대가 필요합니다.")
        return value


class DashboardQuery(DashboardScope):
    search: str = Field("", max_length=150)
    status: Literal["unknown", "attention", "healthy"] | None = None
    page: int = Field(1, ge=1, le=10_000)


def create_dashboard_router(
    dashboard: DeviceDashboard, caller_registry: CallerRegistry, is_ready: Callable[[], bool], planner: Callable | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/internal/v1/dashboard")

    def read(request: Request, scope: DashboardScope, lookup: Callable[[], dict | None]) -> dict:
        # 목록과 상세 모두 권한 확인 뒤에만 조회하고 같은 HTTP 오류로 변환한다.
        request_id = validate_request_id(request.headers.get("X-Request-ID"))
        principal = caller_registry.authenticate(request.headers.get("Authorization"), request_id)
        authorize_web_read(
            principal, scope.tenantId, scope.actorId, "assistant.dashboard.read",
            country=request.headers.get("X-Boxer-Country"), request_id=request_id,
            deployment_country=dashboard.country,
        )
        if isinstance(scope, HospitalQuery) and scope.mapQuestion is not None:
            authorize_web_read(
                principal, scope.tenantId, scope.actorId, "assistant.turn.read",
                country=request.headers.get("X-Boxer-Country"), request_id=request_id,
                deployment_country=dashboard.country,
            )
        request.state.request_id = request_id
        if dashboard.tenant_id != scope.tenantId:
            raise CompanyApiProblem(status=403, code="caller_not_allowed")
        if not is_ready():
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True)
        try:
            result = lookup()
        except SnapshotExpired:
            raise CompanyApiProblem(status=409, code="snapshot_expired") from None
        except DashboardUnavailable:
            raise CompanyApiProblem(status=503, code="service_not_ready", retryable=True) from None
        if result is None:
            raise CompanyApiProblem(status=404, code="not_found")
        return result

    # 조회용 POST로 조직과 사용자의 scope를 쿼리 문자열에 기록하지 않는다.
    def query_devices(request: Request, query: DashboardQuery) -> dict:
        return read(request, query, lambda: dashboard.query(
            query.tenantId, search=query.search, status=query.status,
            page=query.page, snapshot_id=query.snapshotId,
        ))

    def device_detail(request: Request, device_seq: int, scope: DetailQuery) -> dict:
        return read(request, scope, lambda: dashboard.detail(
            scope.tenantId, device_seq, scope.snapshotId, include_recordings=scope.includeRecordings,
        ))

    # 장비 상세와 대화로 이어지는 기존 화면은 한국 배포에만 노출한다.
    if dashboard.country == "kr":
        router.add_api_route("/devices/query", query_devices, methods=["POST"])
        router.add_api_route("/devices/{device_seq}", device_detail, methods=["POST"])

    @router.post("/hospitals/query")
    def query_hospitals(request: Request, scope: HospitalQuery) -> dict:
        def lookup():
            if scope.mapQuestion:
                if scope.at is not None:
                    raise CompanyApiProblem(status=422, code="validation_failed")
                return interpret(scope.mapQuestion, planner)
            return dashboard.query_hospitals(scope.tenantId, scope.at)
        return read(request, scope, lookup)

    @router.post("/hospitals/{hospital_seq}")
    def hospital_detail(request: Request, hospital_seq: int, scope: DetailQuery) -> dict:
        return read(request, scope, lambda: dashboard.hospital_detail(
            scope.tenantId, hospital_seq, include_recordings=scope.includeRecordings,
        ))

    return router
