from __future__ import annotations

import os
from pathlib import Path
import re
import time
from typing import Any, Callable, Protocol, cast
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from boxer.observability.request_log import (
    _ensure_request_log_schema,
    _initialize_request_log_storage,
    _save_request_log_record,
)
from boxer_company.automation.service import build_default_automation_cycle_service
from boxer_company.config.deployment import FLEET_ONLY_COUNTRIES, DeploymentProfile
from boxer_company.devices.health.acknowledgement import claim_device_health_alert_acknowledgement
from boxer_company.hpa.coordinator import HpaChangeCoordinator, create_hpa_change_coordinator
from boxer_company_api.assistant import request_log
from boxer_company_api.assistant.request_log import (
    _safe_operation_request_log_metadata as _safe_operation_request_log_metadata,
    _secure_request_log_leaf,
)
from boxer_company_api.assistant.schemas import AssistantTurnInput
from boxer_company_api.assistant.streaming import (
    MAX_STREAM_BYTES as _MAX_STREAM_BYTES,
    STREAM_HEARTBEAT_SECONDS as _STREAM_HEARTBEAT_SEC,
)
from boxer_company_api.assistant.turns import (
    AssistantRuntime as _AssistantRuntime,
    execute_assistant_turn,
)
from boxer_company_api.config.runtime_security import validate_company_api_runtime_security
from boxer_company_api.config.settings import (
    CompanyApiSettings,
    company_api_local_readiness,
    is_company_web_read_caller,
    load_company_api_settings,
)
from boxer_company_api.hpa.router import create_hpa_change_router
from boxer_company_api.hpa.transport import HpaChangeTransportService
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.events import emit_api_event
from boxer_company_api.transport.problems import (
    CompanyApiProblem,
    install_problem_handlers,
    problem_response,
)
from boxer_company_api.transport.request_guard import MutationRequestGuard
from boxer_company_api.memory.request_limits import MemoryLiveRequestBodyLimitMiddleware
from boxer_company_api.memory.router import create_memory_router
from boxer_company_api.memory.service import MemoryService
from boxer_company_api.scheduling.coordinator import (
    DurableAutomationCycleCoordinator,
    JsonAutomationCycleStateStore,
)
from boxer_company_api.scheduling.delivery import AutomationDeliveryBroker
from boxer_company_api.scheduling.router import (
    DeliveryBroker as _AutomationDeliveryBroker,
    create_delivery_router,
)


class _AutomationCoordinator(Protocol):
    def run(self, trigger: Any) -> Any:
        ...


ReadinessProbe = Callable[[], bool]

_SERVICE_NAME = "boxer-company-api"
_TURN_PATH = "/internal/v1/assistant/turns"
_RUNTIME_UNSET = object()
_PROBE_UNSET = object()
_AUTOMATION_UNSET = object()
_AUTOMATION_DELIVERY_UNSET = object()
_HPA_CHANGE_UNSET = object()
_REQUEST_ID_PATTERN = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,127}$"
)


def _create_http_app(
    deployment_profile: DeploymentProfile | None,
    is_ready: Callable[[], bool],
    memory_status: Callable[[], Any] | None = None,
) -> FastAPI:
    """국가 경계, 요청 ID와 상태 확인은 지도 전용 배포와 일반 API에서 동일하게 유지한다."""
    app = FastAPI(
        title="Boxer Company API",
        openapi_url=None,
        docs_url=None,
        redoc_url=None,
    )
    install_problem_handlers(app)

    @app.middleware("http")
    async def _transport_headers(
        request: Request,
        call_next: Callable[[Request], Any],
    ) -> Any:
        started_at = time.monotonic()
        supplied_request_id = request.headers.get("X-Request-ID")
        request.state.request_id = (
            supplied_request_id.strip()
            if (
                isinstance(supplied_request_id, str)
                and _REQUEST_ID_PATTERN.fullmatch(
                    supplied_request_id.strip()
                )
            )
            else uuid4().hex
        )
        supplied_country = request.headers.get("X-Boxer-Country")
        if request.url.path.startswith("/internal/") and (
            deployment_profile is None
            or (
                supplied_country is not None
                and supplied_country != deployment_profile.country
            )
            or (
                deployment_profile.country != "kr"
                and supplied_country is None
            )
        ):
            # 인증, payload 해석과 mutation 전에 거부해 잘못 연결된 봇의 실행을 막는다.
            response = problem_response(
                CompanyApiProblem(
                    status=403 if deployment_profile is not None else 503,
                    code=("deployment_country_mismatch" if deployment_profile is not None
                          else "service_not_ready"),
                    request_id=request.state.request_id,
                )
            )
        else:
            response = await call_next(request)
        response.headers["X-Request-ID"] = request.state.request_id
        response.headers["Cache-Control"] = "no-store"
        if deployment_profile is not None:
            response.headers["X-Boxer-Country"] = deployment_profile.country
            response.headers["X-Boxer-Timezone"] = deployment_profile.timezone_name
        traceparent = getattr(request.state, "traceparent", None)
        if isinstance(traceparent, str) and traceparent:
            response.headers["traceparent"] = traceparent
        if response.status_code >= 400:
            emit_api_event(
                "company_api_request_rejected",
                request_id=request.state.request_id,
                status=response.status_code,
                duration_ms=int(
                    (time.monotonic() - started_at) * 1_000
                ),
            )
        return response

    @app.get("/health/live")
    def liveness() -> dict[str, str]:
        # liveness는 프로세스 event loop만 확인하고 dependency probe를 호출하지 않는다.
        return {
            "status": "ok",
            "service": _SERVICE_NAME,
        }

    @app.get("/health/ready")
    def readiness(request: Request) -> dict[str, Any]:
        if not is_ready():
            raise CompanyApiProblem(
                status=503,
                code="service_not_ready",
                request_id=request.state.request_id,
                retryable=True,
            )
        return {
            "status": "ready",
            "service": _SERVICE_NAME,
            "checks": {
                "authentication": "ok",
                "runtime": "ok",
                "configuration": "ok",
                **({"memory": memory_status()} if memory_status else {}),
            },
        }

    return app


def _create_fleet_app(
    settings: CompanyApiSettings, profile: DeploymentProfile | None, allowed: bool,
) -> FastAPI:
    """현지 읽기 전용 API는 병원 조회 두 경로와 상태 확인만 등록한다."""
    from boxer_company.devices.dashboard import DeviceDashboard
    from boxer_company_api.dashboard import create_dashboard_router
    from boxer_company_api.fleet_sampling import register_monitor

    def ready() -> bool:
        return allowed

    app = _create_http_app(profile, ready)
    if profile is None or not allowed:
        return app
    # 검증된 웹 호출자가 가진 단일 조직에만 관측 이력을 묶는다. 대화 모델은 생성하지 않는다.
    caller, = settings.callers
    tenant, = caller.tenant_ids
    dashboard = DeviceDashboard(tenant, profile=profile)
    register_monitor(app, dashboard, settings.fleet_history_path, ready)
    app.include_router(create_dashboard_router(dashboard, CallerRegistry(settings), ready))
    return app


def create_company_api_app(
    *,
    settings: CompanyApiSettings | None = None,
    assistant_runtime: _AssistantRuntime | None | object = _RUNTIME_UNSET,
    readiness_probe: ReadinessProbe | None | object = _PROBE_UNSET,
    automation_coordinator: (
        _AutomationCoordinator | None | object
    ) = _AUTOMATION_UNSET,
    automation_delivery_broker: (
        _AutomationDeliveryBroker | None | object
    ) = _AUTOMATION_DELIVERY_UNSET,
    hpa_change_coordinator: (
        HpaChangeCoordinator | None | object
    ) = _HPA_CHANGE_UNSET,
    memory_service: MemoryService | None = None,
) -> FastAPI:
    """내부 인증 경계와 채널 중립 assistant runtime을 조립한다."""

    api_settings = settings or load_company_api_settings()
    from boxer_company.config.deployment import load_deployment_profile

    # 요청 header는 국가를 선택하는 값이 아니라 고정 배포 국가의 일치 증명이다.
    # 잘못된 설정에서도 health/readiness는 기동해 안전한 503을 제공한다.
    try:
        deployment_profile = load_deployment_profile({
            "BOXER_COMPANY_COUNTRY": api_settings.deployment_country,
            "AWS_REGION": api_settings.deployment_aws_region,
            "BOXER_COMPANY_TIMEZONE": api_settings.deployment_timezone_name,
        })
    except ValueError:
        deployment_profile = None
    # 국가 정책이나 caller 설정이 틀리면 readiness뿐 아니라 보조 provider와
    # 상태 저장소의 조립도 닫는다. 명시 주입된 테스트 provider는 그대로 사용한다.
    default_providers_allowed = (
        api_settings.authentication_configured
        and _deployment_matches_process(api_settings)
    )
    if api_settings.deployment_country in FLEET_ONLY_COUNTRIES:
        return _create_fleet_app(api_settings, deployment_profile, default_providers_allowed)

    runtime, default_runtime_ready = _resolve_runtime(
        api_settings,
        assistant_runtime,
    )
    probe = _resolve_readiness_probe(
        readiness_probe,
        default_runtime_ready=default_runtime_ready,
    )
    caller_registry = CallerRegistry(api_settings)
    memory_runtime = memory_service or (
        _create_memory_service(api_settings)
        if default_providers_allowed
        else MemoryService(None, enabled=False, read_enabled=False)
    )
    if hpa_change_coordinator is _HPA_CHANGE_UNSET:
        hpa_change_runtime: HpaChangeCoordinator | None = (
            create_hpa_change_coordinator() if default_providers_allowed else None
        )
    else:
        hpa_change_runtime = cast(
            HpaChangeCoordinator | None,
            hpa_change_coordinator,
        )
    automation_state_store = (
        JsonAutomationCycleStateStore(api_settings.automation_state_path)
        if api_settings.automation_storage_required and default_providers_allowed
        else None
    )
    if automation_coordinator is _AUTOMATION_UNSET:
        automation_runtime: _AutomationCoordinator | None = (
            DurableAutomationCycleCoordinator(
                build_default_automation_cycle_service(),
                cast(JsonAutomationCycleStateStore, automation_state_store),
            )
            if automation_state_store is not None
            else None
        )
    else:
        automation_runtime = cast(
            _AutomationCoordinator | None,
            automation_coordinator,
        )
    if automation_delivery_broker is _AUTOMATION_DELIVERY_UNSET:
        delivery_runtime: _AutomationDeliveryBroker | None = (
            AutomationDeliveryBroker(
                cast(JsonAutomationCycleStateStore, automation_state_store),
                cast(
                    DurableAutomationCycleCoordinator,
                    automation_runtime,
                ),
            )
            if (
                api_settings.automation_scheduler_enabled
                and automation_state_store is not None
                and automation_runtime is not None
            )
            else None
        )
    else:
        delivery_runtime = cast(
            _AutomationDeliveryBroker | None,
            automation_delivery_broker,
        )
    # Dynamo 같은 새 인프라 없이 현 단일 worker 안에서 Slack redelivery와
    # 같은 장비의 동시 mutation만 막는 최소 중복 억제 경계다.
    mutation_request_guard = MutationRequestGuard()
    # 중앙 request-log는 remote operation의 유일한 감사 저장소다. 기동 때
    # 스키마/쓰기 가능 여부를 확인하고 런타임 장애가 나면 readiness를 latch한다.
    request_log_state = {
        "ready": _initialize_request_log_readiness(
            enabled=api_settings.request_log_enabled,
            db_path=api_settings.request_log_path,
        ) if default_providers_allowed else not api_settings.request_log_enabled,
    }
    def is_ready() -> bool:
        if (
            deployment_profile is None
            or not api_settings.authentication_configured
            or runtime is None
            or api_settings.configuration_error is not None
            or not request_log_state["ready"]
        ):
            return False
        try:
            # 운영 probe는 설정과 조립 상태만 확인하며 외부 데이터 소스를
            # 새로 호출하지 않도록 factory에서 고정된 함수를 넘긴다.
            return bool(probe()) and company_api_local_readiness(
                api_settings
            )
        except Exception:
            return False

    app = _create_http_app(
        deployment_profile, is_ready, memory_runtime.status if api_settings.memory_enabled else None,
    )
    app.add_middleware(MemoryLiveRequestBodyLimitMiddleware)
    app.include_router(create_memory_router(service=memory_runtime, caller_registry=caller_registry))

    if (
        api_settings.dashboard_enabled and default_providers_allowed and deployment_profile is not None
        and (
            deployment_profile.country == "us"
            or (deployment_profile.country == "kr" and deployment_profile.timezone_name == "Asia/Seoul")
        )
    ):
        from boxer_company.devices.dashboard import DeviceDashboard
        from boxer_company_api.dashboard import create_dashboard_router

        country = deployment_profile.country
        tenants = {
            tenant for caller in api_settings.callers if is_company_web_read_caller(caller, country=country)
            for tenant in caller.tenant_ids
        }
        # 각 배포의 단일 조직에만 연결한다. 미국 웹 호출자는 지도 조회만 허용한다.
        if len(tenants) == 1:
            dashboard = DeviceDashboard(tenants.pop(), profile=deployment_profile)
            if country == "kr":
                from boxer_company_api.assistant.web_turns import WebRecordingTurns

                app.state.device_dashboard = dashboard
                app.state.web_recording_turns = WebRecordingTurns()
            if api_settings.fleet_history_path:
                from boxer_company_api.fleet_sampling import register_monitor

                register_monitor(app, dashboard, api_settings.fleet_history_path, is_ready)
            planner = getattr(runtime, "plan_fleet_filter", None) if api_settings.natural_language_read_enabled else None
            app.include_router(create_dashboard_router(dashboard, caller_registry, is_ready, planner))

    if hpa_change_runtime is not None:
        # HPA HTTP route는 Slack payload 수집과 delivery transport만 받고,
        # GitHub credential·SQLite·상태 전이는 이 API runtime이 소유한다.
        app.include_router(
            create_hpa_change_router(
                service=HpaChangeTransportService(hpa_change_runtime),
                caller_registry=caller_registry,
                is_ready=is_ready,
            )
        )
        # SQLite connection은 app shutdown 때 닫고 Slack process에는 복제하지 않는다.
        app.add_event_handler("shutdown", hpa_change_runtime.close)

    @app.post(_TURN_PATH, response_model=None)
    def answer_turn(
        request: Request,
        turn: AssistantTurnInput,
    ) -> JSONResponse | StreamingResponse:
        # 요청마다 현재 앱이 소유한 runtime, 감사 저장소와 스트리밍 제한을 전달한다.
        return execute_assistant_turn(
            request,
            turn,
            caller_registry=caller_registry,
            api_settings=api_settings,
            runtime=runtime,
            memory_runtime=memory_runtime,
            mutation_request_guard=mutation_request_guard,
            request_log_state=request_log_state,
            is_ready=is_ready,
            persist_turn=_persist_turn_request_log,
            persist_delivery=_persist_turn_request_log_delivery,
            emit_event=emit_api_event,
            heartbeat_seconds=_STREAM_HEARTBEAT_SEC,
            max_stream_bytes=_MAX_STREAM_BYTES,
        )

    app.include_router(
        create_delivery_router(
            caller_registry=caller_registry,
            delivery_runtime=delivery_runtime,
            enabled=api_settings.automation_scheduler_enabled,
            is_ready=is_ready,
            emit_event=lambda event, **fields: emit_api_event(event, **fields),
        )
    )
    return app


# 감사 저장 함수는 기존 app 진입점에서 구성한 저장소와 이벤트 기록기를 사용한다.
def _persist_turn_request_log(**kwargs: Any) -> bool:
    return request_log.persist_turn_request_log(
        **kwargs,
        secure_leaf=_secure_request_log_leaf,
        save_record=_save_request_log_record,
        emit_event=emit_api_event,
    )


def _persist_turn_request_log_delivery(**kwargs: Any) -> str:
    return request_log.persist_turn_request_log_delivery(
        **kwargs,
        secure_leaf=_secure_request_log_leaf,
        ensure_schema=_ensure_request_log_schema,
        emit_event=emit_api_event,
    )


def _initialize_request_log_readiness(*, enabled: bool, db_path: str) -> bool:
    return request_log.initialize_request_log_readiness(
        enabled=enabled,
        db_path=db_path,
        secure_leaf=_secure_request_log_leaf,
        ensure_schema=_ensure_request_log_schema,
        initialize_storage=_initialize_request_log_storage,
        emit_event=emit_api_event,
    )


def _resolve_runtime(
    settings: CompanyApiSettings,
    supplied_runtime: _AssistantRuntime | None | object,
) -> tuple[_AssistantRuntime | None, bool]:
    if supplied_runtime is not _RUNTIME_UNSET:
        return cast(_AssistantRuntime | None, supplied_runtime), True
    if not settings.authentication_configured:
        return None, False
    if not _deployment_matches_process(settings):
        # 명시 주입된 설정과 process-global provider의 국가가 다르면 조립하지 않는다.
        return None, False

    try:
        from boxer.core.utils import _validate_tokens
        from boxer_company.assistant.factory import (
            create_company_assistant_runtime,
        )
        from boxer_company.devices.routes.alert_action import (
            DeviceHealthAlertActionRouteDeps,
        )
        from boxer_company.config.settings import (
            validate_company_data_source_settings,
        )
        from boxer_company_api.scheduling.device_updates import (
            DailyAutoUpdateController,
            load_daily_auto_update_defaults,
        )

        # 직접 app factory를 쓰는 실행 경로에서도 운영 credential 정책과
        # 기존 데이터 소스 설정 검증을 startup 전에 동일하게 적용한다.
        validate_company_api_runtime_security()
        _validate_tokens(
            include_llm=True,
            include_data_sources=True,
        )
        validate_company_data_source_settings()

        def claim_mark_done_with_api_storage(**kwargs: Any) -> Any:
            # startup readiness와 실제 claim이 같은 settings 객체의 exact
            # SQLite를 쓰고, startup 뒤 삭제·symlink 교체된 leaf는 기존
            # 감사 저장과 같이 fail-closed해 중복 방지 이력을 초기화하지 않는다.
            request_log_path = Path(settings.request_log_path)
            if (
                not settings.request_log_enabled
                or not _secure_request_log_leaf(request_log_path)
            ):
                raise RuntimeError(
                    "device health alert ack storage is disabled"
                )
            return claim_device_health_alert_acknowledgement(
                **kwargs,
                db_path=request_log_path,
                schema_prepared=True,
            )

        return create_company_assistant_runtime(
            natural_language_read_enabled=settings.natural_language_read_enabled,
            # Slack은 설정 파일에 접근하지 않는다. API와 companion만 동일한
            # 보호 상태 파일을 읽고 scheduler tenant의 override를 적용한다.
            daily_auto_update_control=(
                DailyAutoUpdateController(
                    JsonAutomationCycleStateStore(settings.automation_state_path),
                    tenant_id=os.environ.get(
                        "BOXER_COMPANY_API_AUTOMATION_TENANT_ID", "",
                    ),
                    defaults=load_daily_auto_update_defaults(),
                    daily_enabled=(
                        "daily_device_round" in settings.automation_enabled_cycles
                    ),
                )
                if (
                    settings.automation_scheduler_enabled
                    and settings.automation_storage_required
                )
                else None
            ),
            device_health_alert_action_deps=(
                DeviceHealthAlertActionRouteDeps(
                    claim_mark_done=claim_mark_done_with_api_storage,
                )
            ),
        ), True
    except Exception:
        emit_api_event(
            "company_api_runtime_initialization_failed",
            status=503,
        )
        return None, False


def _deployment_matches_process(settings: CompanyApiSettings) -> bool:
    """설정 snapshot과 실제 env, import된 회사 provider snapshot의 일치를 검증한다."""

    from boxer_company.config.deployment import get_deployment_profile

    expected = (
        settings.deployment_country,
        settings.deployment_aws_region,
        settings.deployment_timezone_name,
    )
    try:
        current = get_deployment_profile()
        current_values = (current.country, current.aws_region, current.timezone_name)
        if current_values != expected:
            return False
        from boxer_company.config import settings as company_settings

        loaded = company_settings._DEPLOYMENT_PROFILE
        if (loaded.country, loaded.aws_region, loaded.timezone_name) != expected:
            return False
        if current.country != "kr":
            from boxer.core import settings as core_settings

            # import 이후 환경만 바뀌어도 다른 국가의 DB나 Redis를 계속 참조하지 않도록 검사한다.
            if (
                core_settings.AWS_REGION != current.aws_region
                or core_settings.DB_HOST != os.environ.get("DB_HOST", "").strip()
                or company_settings.DEVICE_STATE_REDIS_HOST != os.environ.get("DEVICE_STATE_REDIS_HOST", "").strip()
                or company_settings.MDA_GRAPHQL_URL != os.environ.get("MDA_GRAPHQL_URL", "").strip()
            ):
                return False
        return True
    except (AttributeError, ValueError):
        return False


def _create_memory_service(settings: CompanyApiSettings) -> MemoryService:
    # 누락 DB를 자동 생성하지 않는다. 명시 초기화 전에는 기억만 degraded다.
    store = None
    if settings.memory_enabled:
        try:
            from boxer_company.memory.store import MemoryStore
            store = MemoryStore(settings.memory_state_path)
        except Exception:
            emit_api_event("company_api_memory_initialization_failed", status=503)

    def flush_deletions(memory_store: Any) -> Any:
        from boxer_company.memory.backup import MemoryBackup, MemoryBackupSettings
        backup_settings = MemoryBackupSettings.from_env()
        if backup_settings is None:
            raise RuntimeError("memory_backup_not_configured")
        return MemoryBackup(backup_settings).flush_deletions(memory_store)

    return MemoryService(store, enabled=settings.memory_enabled,
                         read_enabled=settings.memory_read_enabled,
                         flush_deletions=flush_deletions)


def _resolve_readiness_probe(
    supplied_probe: ReadinessProbe | None | object,
    *,
    default_runtime_ready: bool,
) -> ReadinessProbe:
    if supplied_probe is _PROBE_UNSET or supplied_probe is None:
        return lambda: default_runtime_ready
    return cast(ReadinessProbe, supplied_probe)


__all__ = ["create_company_api_app"]
