from __future__ import annotations

from contextlib import asynccontextmanager
import logging
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Response
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from boxer_adapter_web.admin.auth import AdminCsrfManager, AdminSessionManager
from boxer_adapter_web.admin.routes import register_admin_routes
from boxer_adapter_web.conversations.service import ChatService
from boxer_adapter_web.data.knowledge import KnowledgeManager
from boxer_adapter_web.data.store import WebChatStore
from boxer_adapter_web.settings import get_web_settings
from boxer_adapter_web.transport.realtime import AdminConnectionRegistry, WidgetConnectionRegistry
from boxer_adapter_web.transport.widget_routes import register_widget_routes


logger = logging.getLogger(__name__)


def create_web_app() -> FastAPI:
    settings = get_web_settings()
    store = WebChatStore(settings.data_path)
    store.initialize()
    session_manager = AdminSessionManager(settings.secret_key)
    csrf_manager = AdminCsrfManager()
    knowledge_manager = KnowledgeManager(store, settings)
    chat_service = ChatService(store, settings.workflow_catalog, settings.handoff_policy)
    widget_connections = WidgetConnectionRegistry()
    admin_connections = AdminConnectionRegistry()

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        # 첫 실행에서도 widget이 바로 질문할 수 있게 문서가 비어 있으면 자동 동기화를 시도한다.
        try:
            knowledge_manager.ensure_initial_sync()
        except Exception:
            logger.exception("Initial web knowledge sync failed")
        yield

    app = FastAPI(title="Boxer Web Adapter", version="0.1.0", lifespan=_lifespan)
    app.state.web_settings = settings
    app.state.web_store = store
    app.state.session_manager = session_manager
    app.state.csrf_manager = csrf_manager
    app.state.knowledge_manager = knowledge_manager
    app.state.chat_service = chat_service
    app.state.widget_connections = widget_connections
    app.state.admin_connections = admin_connections

    admin_assets_dir = settings.admin_dist_path / "assets"
    if admin_assets_dir.exists():
        app.mount("/admin/assets", StaticFiles(directory=admin_assets_dir), name="admin-assets")

    @app.get("/")
    def root() -> RedirectResponse:
        return RedirectResponse(url="/admin")

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        return {
            "ok": True,
            "service": "boxer-web-adapter",
            "knowledgeSource": settings.knowledge_source,
        }

    register_widget_routes(app)
    register_admin_routes(app)

    @app.get("/admin")
    def admin_redirect() -> RedirectResponse:
        return RedirectResponse(url="/admin/")

    @app.get("/admin/")
    @app.get("/admin/{path:path}")
    def admin_index(path: str = "") -> Response:
        _ = path
        return _serve_admin_index(settings.admin_dist_path)

    return app


def _serve_admin_index(admin_dist_path: Path) -> Response:
    index_path = admin_dist_path / "index.html"
    if not index_path.exists():
        return AdminBuildNotFoundResponse()
    return FileResponse(index_path)


class AdminBuildNotFoundResponse(JSONResponse):
    def __init__(self) -> None:
        super().__init__(
            status_code=503,
            content={
                "ok": False,
                "message": "admin build output is missing. run `pnpm --prefix widget build:admin` first.",
            },
        )
