"""자동화 결과 전달의 pull/ACK HTTP 경계."""

from __future__ import annotations

import time
from typing import Any, Callable, Protocol

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from boxer_company.automation.service import AutomationCycleContractError
from boxer_company_api.transport.auth import CallerRegistry
from boxer_company_api.transport.policies import (
    authorize_automation_transport,
    validate_request_id,
    validate_traceparent,
)
from boxer_company_api.transport.problems import CompanyApiProblem
from boxer_company_api.scheduling.coordinator import AutomationCycleUncertainError
from boxer_company_api.scheduling.delivery import (
    AutomationDeliveryAckInput,
    AutomationDeliveryPullInput,
    serialize_automation_delivery_ack,
    serialize_automation_delivery_batch,
)


_AUTOMATION_DELIVERY_PULL_PATH = (
    "/internal/v1/automation/deliveries/pull"
)
_AUTOMATION_DELIVERY_ACK_PATH = (
    "/internal/v1/automation/deliveries/ack"
)


class DeliveryBroker(Protocol):
    def pull(self, *, tenant_id: str, cycle: str | None = None) -> Any:
        ...

    def acknowledge(
        self,
        *,
        request_id: str,
        tenant_id: str,
        batch_id: str,
        receipts: tuple[Any, ...],
    ) -> Any:
        ...


def create_delivery_router(
    *,
    caller_registry: CallerRegistry,
    delivery_runtime: DeliveryBroker | None,
    enabled: bool,
    is_ready: Callable[[], bool],
    emit_event: Callable[..., None],
) -> APIRouter:
    """기본 caller 권한과 자동화 transport 권한을 통과한 결과 전달만 처리한다."""

    router = APIRouter()

    @router.post(_AUTOMATION_DELIVERY_PULL_PATH, response_model=None)
    def pull_automation_delivery(
        request: Request,
        delivery_request: AutomationDeliveryPullInput,
    ) -> JSONResponse:
        request_id, principal = _authenticate_automation_transport_request(
            request,
            caller_registry=caller_registry,
            tenant_id=delivery_request.tenantId,
        )
        if (
            not enabled
            or delivery_runtime is None
            or not is_ready()
        ):
            raise CompanyApiProblem(
                status=503,
                code="service_not_ready",
                request_id=request_id,
                retryable=False,
            )
        started_at = time.monotonic()
        try:
            batch = delivery_runtime.pull(
                tenant_id=delivery_request.tenantId,
                cycle=delivery_request.cycle,
            )
        except AutomationCycleContractError:
            raise CompanyApiProblem(
                status=422,
                code="validation_failed",
                request_id=request_id,
                retryable=False,
            ) from None
        except Exception as exc:
            emit_event(
                "company_api_automation_delivery_pull_failed",
                caller_id=principal.caller_id,
                request_id=request_id,
                error_type=type(exc).__name__,
                status=500,
            )
            raise CompanyApiProblem(
                status=500,
                code="internal_error",
                request_id=request_id,
                retryable=False,
            ) from None
        payload = serialize_automation_delivery_batch(batch, request_id)
        emit_event(
            "company_api_automation_delivery_pulled",
            caller_id=principal.caller_id,
            request_id=request_id,
            cycle=(batch.cycle if batch is not None else ""),
            has_batch=batch is not None,
            status=200,
            duration_ms=int((time.monotonic() - started_at) * 1_000),
        )
        return JSONResponse(content=payload)

    @router.post(_AUTOMATION_DELIVERY_ACK_PATH, response_model=None)
    def acknowledge_automation_delivery(
        request: Request,
        acknowledgement: AutomationDeliveryAckInput,
    ) -> JSONResponse:
        request_id, principal = _authenticate_automation_transport_request(
            request,
            caller_registry=caller_registry,
            tenant_id=acknowledgement.tenantId,
        )
        if (
            not enabled
            or delivery_runtime is None
            or not is_ready()
        ):
            raise CompanyApiProblem(
                status=503,
                code="service_not_ready",
                request_id=request_id,
                retryable=False,
            )
        started_at = time.monotonic()
        try:
            result = delivery_runtime.acknowledge(
                request_id=request_id,
                tenant_id=acknowledgement.tenantId,
                batch_id=acknowledgement.batchId,
                receipts=acknowledgement.to_receipts(),
            )
            payload = serialize_automation_delivery_ack(
                batch_id=acknowledgement.batchId,
                result=result,
                request_id=request_id,
            )
        except AutomationCycleUncertainError:
            raise CompanyApiProblem(
                status=409,
                code="operation_in_progress",
                request_id=request_id,
                retryable=False,
            ) from None
        except AutomationCycleContractError:
            raise CompanyApiProblem(
                status=422,
                code="validation_failed",
                request_id=request_id,
                retryable=False,
            ) from None
        except Exception as exc:
            emit_event(
                "company_api_automation_delivery_ack_failed",
                caller_id=principal.caller_id,
                request_id=request_id,
                error_type=type(exc).__name__,
                status=500,
            )
            raise CompanyApiProblem(
                status=500,
                code="internal_error",
                request_id=request_id,
                retryable=False,
            ) from None
        emit_event(
            "company_api_automation_delivery_acknowledged",
            caller_id=principal.caller_id,
            request_id=request_id,
            acknowledged=bool(payload["acknowledged"]),
            status=200,
            duration_ms=int((time.monotonic() - started_at) * 1_000),
        )
        return JSONResponse(content=payload)

    return router


def _authenticate_automation_transport_request(
    request: Request,
    *,
    caller_registry: CallerRegistry,
    tenant_id: str,
) -> tuple[str, Any]:
    """pull/ACK가 같은 request ID·trace·caller 경계를 공유하게 한다."""

    request_id = validate_request_id(request.headers.get("X-Request-ID"))
    request.state.request_id = request_id
    request.state.traceparent = validate_traceparent(
        request.headers.get("traceparent"),
        request_id,
    )
    principal = caller_registry.authenticate(
        request.headers.get("Authorization"),
        request_id,
    )
    authorize_automation_transport(principal, tenant_id, request_id)
    return request_id, principal
