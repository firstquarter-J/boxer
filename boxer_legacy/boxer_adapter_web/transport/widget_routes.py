from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse

from boxer_adapter_web.conversations.service import ChatService
from boxer_adapter_web.settings import WebSettings
from boxer_adapter_web.transport.realtime import AdminConnectionRegistry, WidgetConnectionRegistry, broadcast_admin_events
from boxer_adapter_web.transport.schemas import (
    ConversationSnapshotDto,
    ErrorPayloadDto,
    HandoffRequestPayload,
    MessageDto,
    MessageSendPayload,
    SocketErrorEventDto,
    WidgetConversationUpdatedEventDto,
    WidgetMessageCreatedEventDto,
    WidgetSessionEndedEventDto,
    WidgetSessionReadyEventDto,
    SessionEndPayload,
    SessionInitPayload,
    WebSocketEvent,
    WorkflowStartPayload,
)
from boxer_adapter_web.transport.security import SlidingWindowRateLimiter, is_origin_allowed


def register_widget_routes(app: FastAPI) -> None:
    """위젯의 설정 API와 이벤트 소켓에 같은 앱의 origin 정책과 대화 서비스를 연결한다."""
    settings: WebSettings = app.state.web_settings
    chat_service: ChatService = app.state.chat_service
    widget_connections: WidgetConnectionRegistry = app.state.widget_connections
    admin_connections: AdminConnectionRegistry = app.state.admin_connections
    widget_rate_limiter = SlidingWindowRateLimiter(limit=settings.ws_rate_limit_per_minute)

    @app.middleware("http")
    async def widget_api_cors(request: Request, call_next):
        if request.url.path != "/api/widget/config":
            return await call_next(request)

        origin = request.headers.get("origin")
        if origin and not is_origin_allowed(origin, settings.widget_allowed_origins):
            return JSONResponse(status_code=403, content={"detail": "Widget origin is not allowed"})
        if request.method == "OPTIONS":
            response = Response(status_code=204)
        else:
            response = await call_next(request)
        if origin:
            # widget config만 서비스 origin에서 읽도록 허용하고 admin API에는 CORS를 열지 않는다.
            response.headers["Access-Control-Allow-Origin"] = origin
            response.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
            response.headers["Access-Control-Allow-Headers"] = "Content-Type"
            response.headers["Vary"] = "Origin"
        return response

    @app.get("/api/widget/config")
    def widget_config() -> dict[str, Any]:
        return {
            "welcomeTitle": settings.welcome_title,
            "welcomeMessage": settings.welcome_message,
            "starterOptions": settings.workflow_catalog.starter_options(),
            "starterEntries": settings.workflow_catalog.to_config_payload(),
            "workflowOptions": settings.workflow_catalog.to_widget_option_payload(),
            "workflowConfigVersion": "1",
            "welcomeTimeZones": {
                "ko": settings.welcome_timezone_ko,
                "en": settings.welcome_timezone_en,
            },
        }

    @app.websocket("/ws/widget")
    async def widget_socket(websocket: WebSocket) -> None:
        if not is_origin_allowed(websocket.headers.get("origin"), settings.widget_allowed_origins):
            await websocket.close(code=1008)
            return

        await websocket.accept()
        active_session_id: str | None = None
        rate_limit_key = _widget_rate_limit_key(websocket)
        try:
            while True:
                raw_event = await websocket.receive_json()
                if not widget_rate_limiter.allow(rate_limit_key):
                    await websocket.send_json(
                        SocketErrorEventDto(
                            payload=ErrorPayloadDto(
                                code="rate_limited",
                                message="Too many widget events. Please slow down.",
                            )
                        ).model_dump()
                    )
                    continue

                event = WebSocketEvent.model_validate(raw_event)
                if event.type == "session.init":
                    payload = SessionInitPayload.model_validate(event.payload)
                    snapshot = chat_service.initialize_session(
                        session_id=payload.sessionId,
                        identity=payload.identity.model_dump() if payload.identity else None,
                        context=payload.context.model_dump() if payload.context else None,
                    )
                    if active_session_id != snapshot.sessionId:
                        widget_connections.unregister(active_session_id, websocket)
                        active_session_id = snapshot.sessionId
                        widget_connections.register(active_session_id, websocket)
                    await websocket.send_json(WidgetSessionReadyEventDto(payload=snapshot).model_dump())
                    continue

                if event.type == "workflow.start":
                    payload = WorkflowStartPayload.model_validate(event.payload)
                    snapshot, created_messages = chat_service.start_workflow(
                        session_id=payload.sessionId,
                        workflow_key=payload.workflowKey,
                    )
                elif event.type == "handoff.request":
                    payload = HandoffRequestPayload.model_validate(event.payload)
                    snapshot, created_messages = chat_service.request_handoff(
                        session_id=payload.sessionId,
                        reason=payload.reason,
                    )
                elif event.type == "session.end":
                    payload = SessionEndPayload.model_validate(event.payload)
                    snapshot, created_messages = chat_service.end_session(
                        session_id=payload.sessionId,
                    )
                elif event.type == "message.send":
                    payload = MessageSendPayload.model_validate(event.payload)
                    snapshot, created_messages = chat_service.handle_user_message(
                        session_id=payload.sessionId,
                        text=payload.text,
                    )
                else:
                    await websocket.send_json(
                        SocketErrorEventDto(
                            payload=ErrorPayloadDto(
                                code="unknown_event",
                                message=f"Unsupported event type: {event.type}",
                            )
                        ).model_dump()
                    )
                    continue

                # 성공한 대화 이벤트는 같은 순서로 위젯과 관리자에게 전송한다.
                session_ended = event.type == "session.end"
                await _send_widget_result(
                    websocket,
                    snapshot=snapshot,
                    created_messages=created_messages,
                    admin_connections=admin_connections,
                    session_ended=session_ended,
                )
                if session_ended:
                    widget_connections.unregister(active_session_id, websocket)
                    active_session_id = None
        except WebSocketDisconnect:
            widget_connections.unregister(active_session_id, websocket)
            return
        except Exception as exc:
            widget_connections.unregister(active_session_id, websocket)
            await websocket.send_json(
                SocketErrorEventDto(
                    payload=ErrorPayloadDto(
                        code="server_error",
                        message=str(exc),
                    )
                ).model_dump()
            )
            await websocket.close()


async def _send_widget_result(
    websocket: WebSocket,
    *,
    snapshot: ConversationSnapshotDto,
    created_messages: list[MessageDto],
    admin_connections: AdminConnectionRegistry,
    session_ended: bool = False,
) -> None:
    for message in created_messages:
        await websocket.send_json(WidgetMessageCreatedEventDto(payload=message).model_dump())
    await websocket.send_json(WidgetConversationUpdatedEventDto(payload=snapshot).model_dump())
    if session_ended:
        await websocket.send_json(WidgetSessionEndedEventDto(payload=snapshot).model_dump())
    await broadcast_admin_events(
        admin_connections,
        snapshot=snapshot,
        created_messages=created_messages,
    )


def _widget_rate_limit_key(websocket: WebSocket) -> str:
    forwarded_for = websocket.headers.get("x-forwarded-for")
    if forwarded_for:
        return forwarded_for.split(",", maxsplit=1)[0].strip()
    if websocket.client:
        return websocket.client.host
    return "unknown"
