from __future__ import annotations

from typing import Any

from fastapi import (
    Cookie,
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Query,
    Response,
    WebSocket,
    WebSocketDisconnect,
)

from boxer_adapter_web.admin.auth import AdminCsrfManager, AdminSessionManager, verify_password
from boxer_adapter_web.conversations.service import ChatService
from boxer_adapter_web.data.knowledge import KnowledgeManager
from boxer_adapter_web.data.store import WebChatStore
from boxer_adapter_web.settings import WebSettings
from boxer_adapter_web.transport.realtime import (
    AdminConnectionRegistry,
    WidgetConnectionRegistry,
    broadcast_admin_events,
    broadcast_conversation_update,
)
from boxer_adapter_web.transport.schemas import (
    AdminLoginInput,
    AdminReplyInput,
    AdminAuthDto,
    AdminReadyEventDto,
    AdminReadyPayloadDto,
    AdminUserDto,
    ConversationListDto,
    PaginationDto,
    WidgetConversationUpdatedEventDto,
    WidgetMessageCreatedEventDto,
)
from boxer_adapter_web.transport.security import is_origin_allowed, is_same_host_origin


def register_admin_routes(app: FastAPI) -> None:
    """앱이 조립한 인증과 저장소를 사용해 관리 화면의 API와 소켓을 연다."""
    settings: WebSettings = app.state.web_settings
    store: WebChatStore = app.state.web_store
    session_manager: AdminSessionManager = app.state.session_manager
    csrf_manager: AdminCsrfManager = app.state.csrf_manager
    knowledge_manager: KnowledgeManager = app.state.knowledge_manager
    chat_service: ChatService = app.state.chat_service
    widget_connections: WidgetConnectionRegistry = app.state.widget_connections
    admin_connections: AdminConnectionRegistry = app.state.admin_connections

    @app.post("/api/admin/auth/login")
    def admin_login(payload: AdminLoginInput, response: Response) -> dict[str, Any]:
        admin_user = store.get_admin_user_by_email(payload.email)
        if not admin_user or not verify_password(payload.password, str(admin_user["password_hash"])):
            raise HTTPException(status_code=401, detail="Invalid email or password")

        token = session_manager.dump(str(admin_user["id"]))
        csrf_token = csrf_manager.issue_token()
        response.set_cookie(
            key=settings.admin_cookie_name,
            value=token,
            httponly=True,
            samesite="lax",
            secure=settings.admin_cookie_secure,
            max_age=settings.admin_session_max_age_sec,
            path="/",
        )
        _set_admin_csrf_cookie(response, settings=settings, csrf_token=csrf_token)
        return AdminAuthDto(
            adminUser=_to_admin_user_dto(admin_user),
            csrfToken=csrf_token,
        ).model_dump()

    @app.post("/api/admin/auth/logout")
    def admin_logout(
        response: Response,
        admin_user: dict[str, Any] = Depends(_build_admin_write_dependency(store, session_manager, csrf_manager, settings)),
    ) -> dict[str, bool]:
        _ = admin_user
        response.delete_cookie(settings.admin_cookie_name, path="/")
        response.delete_cookie(settings.admin_csrf_cookie_name, path="/")
        return {"ok": True}

    @app.get("/api/admin/auth/me")
    def admin_me(
        response: Response,
        admin_user: dict[str, Any] = Depends(_build_admin_dependency(store, session_manager, settings)),
        csrf_token: str | None = Cookie(default=None, alias=settings.admin_csrf_cookie_name),
    ) -> dict[str, Any]:
        normalized_csrf_token = str(csrf_token or "").strip() or csrf_manager.issue_token()
        _set_admin_csrf_cookie(response, settings=settings, csrf_token=normalized_csrf_token)
        return AdminAuthDto(
            adminUser=_to_admin_user_dto(admin_user),
            csrfToken=normalized_csrf_token,
        ).model_dump()

    @app.get("/api/admin/knowledge/status")
    def knowledge_status(admin_user: dict[str, Any] = Depends(_build_admin_dependency(store, session_manager, settings))) -> dict[str, Any]:
        _ = admin_user
        return knowledge_manager.get_status().model_dump()

    @app.post("/api/admin/knowledge/sync")
    def knowledge_sync(
        admin_user: dict[str, Any] = Depends(_build_admin_write_dependency(store, session_manager, csrf_manager, settings))
    ) -> dict[str, Any]:
        _ = admin_user
        return knowledge_manager.sync_documents().model_dump()

    @app.get("/api/admin/knowledge/documents")
    def knowledge_documents(admin_user: dict[str, Any] = Depends(_build_admin_dependency(store, session_manager, settings))) -> dict[str, Any]:
        _ = admin_user
        return {
            "documents": [document.model_dump() for document in knowledge_manager.list_documents()]
        }

    @app.get("/api/admin/knowledge/documents/{document_id}")
    def knowledge_document(document_id: str, admin_user: dict[str, Any] = Depends(_build_admin_dependency(store, session_manager, settings))) -> dict[str, Any]:
        _ = admin_user
        document = knowledge_manager.get_document(document_id)
        if document is None:
            raise HTTPException(status_code=404, detail="Knowledge document not found")
        return {"document": document.model_dump()}

    @app.get("/api/admin/conversations")
    def admin_conversations(
        limit: int = Query(default=50, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        q: str = Query(default=""),
        status: str = Query(default=""),
        assigned: str = Query(default=""),
        admin_user: dict[str, Any] = Depends(_build_admin_dependency(store, session_manager, settings)),
    ) -> dict[str, Any]:
        query = q.strip() or None
        status_filter = status.strip() or None
        assigned_admin_user_id = str(admin_user["id"]) if assigned.strip() == "me" else None
        conversations = [
            chat_service._to_snapshot(conversation)
            for conversation in store.list_conversations(
                limit=limit,
                offset=offset,
                query=query,
                status=status_filter,
                assigned_admin_user_id=assigned_admin_user_id,
                include_messages=False,
            )
        ]
        return ConversationListDto(
            conversations=conversations,
            pagination=PaginationDto(
                limit=limit,
                offset=offset,
                total=store.count_conversations(
                    query=query,
                    status=status_filter,
                    assigned_admin_user_id=assigned_admin_user_id,
                ),
            ),
        ).model_dump()

    @app.get("/api/admin/conversations/{conversation_id}")
    def admin_conversation(conversation_id: str, admin_user: dict[str, Any] = Depends(_build_admin_dependency(store, session_manager, settings))) -> dict[str, Any]:
        _ = admin_user
        conversation = store.get_conversation_by_id(conversation_id)
        if conversation is None:
            raise HTTPException(status_code=404, detail="Conversation not found")
        return {"conversation": chat_service._to_snapshot(conversation).model_dump()}

    @app.post("/api/admin/conversations/{conversation_id}/claim")
    async def admin_claim_conversation(
        conversation_id: str,
        admin_user: dict[str, Any] = Depends(_build_admin_write_dependency(store, session_manager, csrf_manager, settings)),
    ) -> dict[str, Any]:
        conversation = store.claim_conversation(conversation_id, str(admin_user["id"]))
        if conversation is None:
            raise HTTPException(status_code=409, detail="Conversation is not claimable")
        snapshot = chat_service._to_snapshot(conversation)
        await broadcast_conversation_update(
            snapshot,
            widget_connections=widget_connections,
            admin_connections=admin_connections,
        )
        return {"conversation": snapshot.model_dump()}

    @app.post("/api/admin/conversations/{conversation_id}/release")
    async def admin_release_conversation(
        conversation_id: str,
        admin_user: dict[str, Any] = Depends(_build_admin_write_dependency(store, session_manager, csrf_manager, settings)),
    ) -> dict[str, Any]:
        conversation = store.release_conversation(conversation_id, str(admin_user["id"]))
        if conversation is None:
            raise HTTPException(status_code=409, detail="Conversation is not assigned to this admin")
        snapshot = chat_service._to_snapshot(conversation)
        await broadcast_conversation_update(
            snapshot,
            widget_connections=widget_connections,
            admin_connections=admin_connections,
        )
        return {"conversation": snapshot.model_dump()}

    @app.post("/api/admin/conversations/{conversation_id}/close")
    async def admin_close_conversation(
        conversation_id: str,
        admin_user: dict[str, Any] = Depends(_build_admin_write_dependency(store, session_manager, csrf_manager, settings)),
    ) -> dict[str, Any]:
        conversation = store.close_conversation(conversation_id, str(admin_user["id"]))
        if conversation is None:
            raise HTTPException(status_code=409, detail="Conversation is not assigned to this admin")
        snapshot = chat_service._to_snapshot(conversation)
        await broadcast_conversation_update(
            snapshot,
            widget_connections=widget_connections,
            admin_connections=admin_connections,
        )
        return {"conversation": snapshot.model_dump()}

    @app.post("/api/admin/conversations/{conversation_id}/reply")
    async def admin_reply_conversation(
        conversation_id: str,
        payload: AdminReplyInput,
        admin_user: dict[str, Any] = Depends(_build_admin_write_dependency(store, session_manager, csrf_manager, settings)),
    ) -> dict[str, Any]:
        conversation = store.get_conversation_by_id(conversation_id)
        if conversation is None:
            raise HTTPException(status_code=404, detail="Conversation not found")
        if conversation.get("status") != "handoff_live" or conversation.get("assigned_admin_user_id") != admin_user["id"]:
            raise HTTPException(status_code=409, detail="Conversation is not assigned to this admin")

        message = store.create_message(
            conversation_id,
            sender_type="admin",
            sender_name=str(admin_user["name"]),
            admin_user_id=str(admin_user["id"]),
            body=payload.text,
            source_refs=[],
        )
        updated = store.get_conversation_by_id(conversation_id)
        if updated is None:
            raise HTTPException(status_code=404, detail="Conversation not found")
        snapshot = chat_service._to_snapshot(updated)
        message_dto = chat_service._to_message(message)
        await widget_connections.broadcast(
            snapshot.sessionId,
            WidgetMessageCreatedEventDto(payload=message_dto).model_dump(),
        )
        await widget_connections.broadcast(
            snapshot.sessionId,
            WidgetConversationUpdatedEventDto(payload=snapshot).model_dump(),
        )
        await broadcast_admin_events(
            admin_connections,
            snapshot=snapshot,
            created_messages=[message_dto],
        )
        return {
            "message": message_dto.model_dump(),
            "conversation": snapshot.model_dump(),
        }

    @app.websocket("/ws/admin")
    async def admin_socket(websocket: WebSocket) -> None:
        admin_origin = websocket.headers.get("origin")
        admin_host = websocket.headers.get("x-forwarded-host") or websocket.headers.get("host")
        if settings.admin_allowed_origins:
            admin_origin_allowed = is_origin_allowed(admin_origin, settings.admin_allowed_origins)
        else:
            admin_origin_allowed = is_same_host_origin(admin_origin, admin_host)
        if not admin_origin_allowed:
            await websocket.close(code=1008)
            return

        admin_user = _resolve_admin_user_from_token(
            websocket.cookies.get(settings.admin_cookie_name),
            store=store,
            session_manager=session_manager,
            settings=settings,
        )
        if admin_user is None:
            await websocket.close(code=1008)
            return

        await websocket.accept()
        admin_connections.register(websocket)
        try:
            await websocket.send_json(
                AdminReadyEventDto(
                    payload=AdminReadyPayloadDto(
                        adminUser=_to_admin_user_dto(admin_user),
                    )
                ).model_dump()
            )
            while True:
                # 브라우저가 ping을 보내는 경우만 소비한다. 실제 업데이트는 서버 push로 내려간다.
                await websocket.receive_text()
        except WebSocketDisconnect:
            admin_connections.unregister(websocket)
            return
        except Exception:
            admin_connections.unregister(websocket)
            await websocket.close()


def _build_admin_dependency(store: WebChatStore, session_manager: AdminSessionManager, settings: WebSettings):
    def _get_admin_user(session_token: str | None = Cookie(default=None, alias=settings.admin_cookie_name)) -> dict[str, Any]:
        admin_user = _resolve_admin_user_from_token(
            session_token,
            store=store,
            session_manager=session_manager,
            settings=settings,
        )
        if admin_user is None:
            raise HTTPException(status_code=401, detail="Admin login required")
        return admin_user

    return _get_admin_user


def _build_admin_write_dependency(
    store: WebChatStore,
    session_manager: AdminSessionManager,
    csrf_manager: AdminCsrfManager,
    settings: WebSettings,
):
    def _get_admin_user_for_write(
        session_token: str | None = Cookie(default=None, alias=settings.admin_cookie_name),
        csrf_cookie: str | None = Cookie(default=None, alias=settings.admin_csrf_cookie_name),
        csrf_header: str | None = Header(default=None, alias=settings.admin_csrf_header_name),
    ) -> dict[str, Any]:
        admin_user = _resolve_admin_user_from_token(
            session_token,
            store=store,
            session_manager=session_manager,
            settings=settings,
        )
        if admin_user is None:
            raise HTTPException(status_code=401, detail="Admin login required")
        if not csrf_manager.is_valid(csrf_cookie, csrf_header):
            raise HTTPException(status_code=403, detail="Invalid admin CSRF token")
        return admin_user

    return _get_admin_user_for_write


def _resolve_admin_user_from_token(
    session_token: str | None,
    *,
    store: WebChatStore,
    session_manager: AdminSessionManager,
    settings: WebSettings,
) -> dict[str, Any] | None:
    if not session_token:
        return None
    admin_user_id = session_manager.load(
        session_token,
        max_age=settings.admin_session_max_age_sec,
    )
    if not admin_user_id:
        return None
    return store.get_admin_user_by_id(admin_user_id)


def _set_admin_csrf_cookie(response: Response, *, settings: WebSettings, csrf_token: str) -> None:
    response.set_cookie(
        key=settings.admin_csrf_cookie_name,
        value=csrf_token,
        httponly=False,
        samesite="lax",
        secure=settings.admin_cookie_secure,
        max_age=settings.admin_session_max_age_sec,
        path="/",
    )


def _to_admin_user_dto(admin_user: dict[str, Any]) -> AdminUserDto:
    return AdminUserDto(
        id=str(admin_user["id"]),
        email=str(admin_user["email"]),
        name=str(admin_user["name"]),
    )
