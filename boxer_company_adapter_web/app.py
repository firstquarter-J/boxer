from __future__ import annotations

import asyncio
import hmac
import secrets
import sqlite3
import ssl
import time
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, TypeVar
from urllib.parse import urlsplit

import httpx
from fastapi import FastAPI, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
from starlette.concurrency import run_in_threadpool
from starlette.middleware.trustedhost import TrustedHostMiddleware
from starlette.requests import ClientDisconnect
from starlette.staticfiles import StaticFiles

from boxer_company.access.membership import (
    BaseAccessStore,
    LocalFileBaseAccessStore,
    StoreUnavailable,
)

from .auth import IdentityRejected, exchange_identity, login_url
from .company_api import (
    CompanyApi,
    DeviceDetail,
    FleetCountry,
    HospitalDetail,
    MapIntent,
    Status,
    Turn,
    WebProblem,
)
from .config import WebSettings
from .fleet_map import apply_hours, fleet_countries, fleet_hospital
from .state import (
    CONVERSATION_TTL_SECONDS,
    LOGIN_TTL_SECONDS,
    SESSION_TTL_SECONDS,
    Conversation,
    Sessions,
    WebSession,
)
from .visits import VisitBook, VisitInput


class MapQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)
    question: str = Field(min_length=1, max_length=250)


class ConversationInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    deviceSeq: int | None = Field(default=None, gt=0, le=2**63 - 1)
    snapshotId: str | None = Field(default=None, min_length=1, max_length=128)

    @model_validator(mode="after")
    def validate_scope(self) -> ConversationInput:
        if (self.deviceSeq is None) != (self.snapshotId is None):
            raise ValueError("장비 ID와 스냅샷 ID를 함께 보내 주세요.")
        return self


class TurnInput(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    question: str = Field(min_length=1, max_length=2000)

    @field_validator("question")
    @classmethod
    def strip_question(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("질문을 입력해 주세요.")
        return value


def problem_response(problem: WebProblem) -> JSONResponse:
    content = {"code": problem.code, "message": problem.message}
    if problem.request_id:
        content["requestId"] = problem.request_id
    return JSONResponse(content, status_code=problem.status)


_Input = TypeVar("_Input", bound=BaseModel)


async def read_input(request: Request, model: type[_Input]) -> _Input:
    if request.headers.get("content-type", "").split(";")[0].strip().lower() != "application/json":
        raise WebProblem(415, "invalid_input", "JSON 요청이 필요합니다.")
    # 브라우저 요청 바이트를 제한한 다음 Pydantic으로 형식과 필드를 확인한다.
    body = bytearray()
    try:
        async with asyncio.timeout(10):
            async for chunk in request.stream():
                if len(chunk) + len(body) > 32_768:
                    raise WebProblem(413, "invalid_input", "입력 가능한 질문 길이를 초과했습니다.")
                body.extend(chunk)
        return model.model_validate_json(body)
    except (ValidationError, ClientDisconnect, TimeoutError):
        raise WebProblem(422, "invalid_input", "요청 내용을 확인해 주세요.") from None


def create_app(
    settings: WebSettings | None = None,
    *,
    membership: BaseAccessStore | None = None,
    company_transport: httpx.AsyncBaseTransport | None = None,
    slack_transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    settings = settings or WebSettings.from_env()
    if settings.demo:
        from .demo import DemoCompanyApi

        # 데모의 HTTP 요청은 메모리 구현으로만 연결한다.
        company_transport = httpx.MockTransport(DemoCompanyApi())
    if not settings.demo and membership is None:
        if settings.state_path is None:
            raise ValueError("한국 박서 권한 경로가 필요합니다.")
        membership = LocalFileBaseAccessStore(state_path=settings.state_path)

    # 각 국가의 사설 인증서와 연결 풀을 분리하고 슬랙에는 기본 인증서만 사용한다.
    def api_client(ca_file: Path | None, client_pem: Path | None = None) -> httpx.AsyncClient:
        verify = ssl.create_default_context(cafile=ca_file) if ca_file or client_pem else True
        if client_pem:
            # 해외 지도 전용 클라이언트 인증서와 키는 해당 국가의 연결 풀에서만 사용한다.
            verify.load_cert_chain(client_pem)
        return httpx.AsyncClient(transport=company_transport, trust_env=False, verify=verify)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with AsyncExitStack() as stack:
            app.state.slack = await stack.enter_async_context(
                httpx.AsyncClient(transport=slack_transport, trust_env=False, timeout=8)
            )
            company = await stack.enter_async_context(api_client(settings.api_ca_file))
            map_clients = {}
            if not settings.demo:
                for country, api in settings.map_apis.items():
                    map_clients[country] = await stack.enter_async_context(api_client(api.ca_file, api.client_pem_file))
            app.state.company = CompanyApi(settings, company, map_clients)
            app.state.visits = None
            if settings.demo or settings.visits_path:
                app.state.visits = VisitBook(settings.visits_path, settings.workspace_id)
                stack.callback(app.state.visits.close)
            yield

    app = FastAPI(
        docs_url=None, redoc_url=None, openapi_url=None,
        lifespan=lifespan,
    )
    app.add_middleware(
        TrustedHostMiddleware,
        allowed_hosts=[urlsplit(settings.origin).hostname],
        www_redirect=False,
    )
    cookie_name = "boxer-demo" if settings.demo else "__Host-boxer-session"
    login_cookie = "__Host-boxer-login"
    sessions = Sessions()

    @app.middleware("http")
    async def add_security_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Content-Type-Options"] = "nosniff"
        # 지도 화면과 같은 출처의 워커만 공개 타일을 읽는다. 이미지 디코딩 폴백에만 blob을 허용한다.
        map_ui = request.url.path == "/" or request.url.path.startswith("/assets/")
        images = "'self' data: blob:" if map_ui else "'self' data:"
        connections = "'self' https://tiles.openfreemap.org" if map_ui else "'self'"
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; script-src 'self'; worker-src 'self'; style-src 'self' 'unsafe-inline'; "
            f"img-src {images}; connect-src {connections}; object-src 'none'; "
            "base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
        )
        return response

    @app.exception_handler(WebProblem)
    async def handle_problem(_request: Request, error: WebProblem):
        return problem_response(error)

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(_request: Request, _error: RequestValidationError):
        return problem_response(WebProblem(422, "invalid_input", "요청 내용을 확인해 주세요."))

    def set_cookie(response, name: str, value: str, *, max_age: int) -> None:
        response.set_cookie(
            name, value, path="/", max_age=max_age,
            httponly=True, secure=not settings.demo, samesite="lax",
        )

    async def allowed_display_name(user: str) -> str:
        if settings.demo:
            return "테스트 운영자"
        try:
            # Slack과 같은 JSON 정본을 매 요청 읽는다. 쓰기나 별도 사용자 목록은 사용하지 않는다.
            member = await run_in_threadpool(membership.get_member, settings.workspace_id, user)
        except StoreUnavailable:
            raise WebProblem(503, "membership_unavailable", "박서 사용 권한을 확인할 수 없습니다.") from None
        if member is None or not member.allowed:
            raise WebProblem(403, "access_denied", "박서 사용 권한이 필요합니다.")
        return member.display_name or user

    async def authorize(request: Request, *, csrf: bool = False) -> WebSession:
        key = request.cookies.get(cookie_name, "")
        session = sessions.current(key)
        if session is None:
            raise WebProblem(401, "login_required", "슬랙 로그인이 필요합니다.")
        if csrf and (
            request.headers.get("origin") != settings.origin
            or not hmac.compare_digest(
                request.headers.get("x-csrf-token", "").encode(), session.csrf.encode()
            )
        ):
            raise WebProblem(403, "csrf_rejected", "요청 출처를 확인할 수 없습니다.")
        try:
            session.display_name = await allowed_display_name(session.user_id)
        except WebProblem:
            sessions.sessions.pop(key, None)
            raise
        if sessions.current(key) is not session:
            raise WebProblem(401, "login_required", "슬랙 로그인이 필요합니다.")
        return session

    @app.get("/auth/login")
    async def login(request: Request):
        if settings.demo:
            return RedirectResponse("/", status_code=303)
        try:
            key, attempt = sessions.new_login(request.cookies.get(login_cookie, ""))
        except OverflowError:
            raise WebProblem(503, "login_busy", "잠시 후 로그인해 주세요.") from None
        response = RedirectResponse(
            login_url(settings, state=attempt.state, nonce=attempt.nonce), status_code=303,
        )
        set_cookie(response, login_cookie, key, max_age=LOGIN_TTL_SECONDS)
        return response

    @app.get("/auth/callback")
    async def callback(
        request: Request,
        code: Annotated[str, Query(max_length=2048)] = "",
        state: Annotated[str, Query(max_length=128)] = "",
    ):
        if settings.demo:
            raise WebProblem(404, "not_found", "요청한 경로가 없습니다.")
        attempt = sessions.consume_login(request.cookies.get(login_cookie, ""))
        if attempt is None or not code or not hmac.compare_digest(state.encode(), attempt.state.encode()):
            raise WebProblem(403, "login_rejected", "슬랙 로그인 요청을 확인할 수 없습니다.")
        try:
            user = await exchange_identity(settings, app.state.slack, code=code, nonce=attempt.nonce)
        except IdentityRejected:
            raise WebProblem(403, "login_rejected", "한국 워크스페이스 슬랙 로그인을 확인해 주세요.") from None
        name = await allowed_display_name(user)
        sessions.sessions.pop(request.cookies.get(cookie_name, ""), None)
        try:
            key, _ = sessions.new_session(user, name)
        except OverflowError:
            raise WebProblem(503, "login_busy", "잠시 후 로그인해 주세요.") from None
        response = RedirectResponse("/", status_code=303)
        set_cookie(response, cookie_name, key, max_age=SESSION_TTL_SECONDS)
        response.delete_cookie(login_cookie, path="/", secure=True, httponly=True)
        return response

    @app.get("/api/session")
    async def session_status(request: Request, response: Response):
        key = request.cookies.get(cookie_name, "")
        if sessions.current(key) is not None:
            session = await authorize(request)
        elif settings.demo:
            # 새 세션을 자동 발급하는 경로는 로컬 데모에만 둔다.
            user = "UDEMO"
            key, session = sessions.new_session(user, await allowed_display_name(user))
            set_cookie(response, cookie_name, key, max_age=SESSION_TTL_SECONDS)
        else:
            return {"authenticated": False, "demo": False}
        return {
            "authenticated": True, "demo": settings.demo,
            "displayName": session.display_name, "csrfToken": session.csrf,
        }

    @app.post("/api/logout")
    async def logout(request: Request):
        await authorize(request, csrf=True)
        sessions.sessions.pop(request.cookies.get(cookie_name, ""), None)
        response = JSONResponse({"authenticated": False, "demo": settings.demo})
        response.delete_cookie(cookie_name, path="/", secure=not settings.demo, httponly=True)
        return response

    @app.get("/api/devices")
    async def devices(
        request: Request,
        search: Annotated[str, Query(max_length=120)] = "",
        status: Status | None = None,
        page: Annotated[int, Query(ge=1, le=10000)] = 1,
        snapshotId: Annotated[str | None, Query(min_length=1, max_length=128)] = None,
    ):
        session = await authorize(request)
        query = {"search": search.strip(), "page": page, "snapshotId": snapshotId, "status": status}
        value = await app.state.company.devices(
            session.user_id, **{key: item for key, item in query.items() if item is not None}
        )
        await authorize(request)
        return value

    @app.get("/api/devices/{device_seq}")
    async def device(
        request: Request,
        device_seq: int,
        snapshotId: Annotated[str | None, Query(min_length=1, max_length=128)] = None,
        includeRecordings: bool = False,
    ):
        session = await authorize(request)
        if not 0 < device_seq < 2**63:
            raise WebProblem(404, "device_not_found", "장비 정보를 확인할 수 없습니다.")
        value = await app.state.company.device(
            session.user_id, device_seq, snapshotId, include_recordings=includeRecordings,
        )
        await authorize(request)
        return _public_detail(value, includeRecordings)

    @app.get("/api/fleet-map")
    async def fleet_map(request: Request, at: AwareDatetime | None = None):
        session = await authorize(request)
        if at is not None and at > datetime.now(UTC) and not settings.demo:
            raise WebProblem(422, "invalid_time", "관측 시각을 확인해 주세요.")
        countries = await fleet_countries(app.state.company, session.user_id, at)
        hours_ok = await run_in_threadpool(apply_hours, settings, countries)
        visits_ok = app.state.visits is not None
        if visits_ok:
            try:
                await run_in_threadpool(app.state.visits.attach, countries, at)
            except sqlite3.Error:
                visits_ok = False
        await authorize(request)
        return {"countries": countries, "visitsEnabled": visits_ok, "hoursAvailable": hours_ok}

    @app.post("/api/fleet-map/interpret")
    async def map_question(request: Request) -> MapIntent:
        session = await authorize(request, csrf=True)
        body = await read_input(request, MapQuestion)
        result = await app.state.company.map_intent(session.user_id, body.question)
        await authorize(request, csrf=True)
        return result

    @app.post("/api/fleet-map/{country}/hospitals/{hospital_seq}/visits")
    async def record_visit(request: Request, country: FleetCountry, hospital_seq: int):
        session = await authorize(request, csrf=True)
        body = await read_input(request, VisitInput)
        if app.state.visits is None:
            raise WebProblem(503, "visits_disabled", "현장 기록 저장소 설정이 필요합니다.")
        # 현재 권한으로 다시 읽은 명부의 국가, 번호, 이름이 모두 일치해야 저장한다.
        latest = await fleet_hospital(app.state.company, session.user_id, country, hospital_seq)
        # 조회 장애로 대체한 이전 목록은 읽기만 허용한다. 명부 전용 국가의 정상 조회는 유지한다.
        if {"api", "inventory", "directory"}.intersection(latest.sourceErrors):
            raise WebProblem(503, "site_unavailable", "병원 목록 갱신 후 다시 시도해 주세요.")
        if latest.hospital.hospitalName != body.hospitalName:
            raise WebProblem(409, "site_changed", "병원 정보를 새로고침해 주세요.")
        await authorize(request, csrf=True)
        try:
            return await run_in_threadpool(app.state.visits.append, country, hospital_seq, body, session.user_id)
        except sqlite3.Error:
            raise WebProblem(503, "visit_failed", "현장 기록 저장에 실패했습니다.") from None

    @app.get("/api/fleet-map/{country}/hospitals/{hospital_seq}")
    async def map_hospital(
        request: Request, country: FleetCountry, hospital_seq: int, includeRecordings: bool = False,
    ):
        session = await authorize(request)
        value = await fleet_hospital(
            app.state.company, session.user_id, country, hospital_seq, include_recordings=includeRecordings,
        )
        await authorize(request)
        return _public_detail(value, includeRecordings)

    @app.post("/api/conversations")
    async def create_conversation(request: Request):
        session = await authorize(request, csrf=True)
        body = await read_input(request, ConversationInput)
        if body.deviceSeq is not None:
            await app.state.company.device(session.user_id, body.deviceSeq, body.snapshotId)
        await authorize(request, csrf=True)
        session.prune_conversations()
        if len(session.conversations) >= 48:
            raise WebProblem(429, "conversation_limit", "잠시 후 새 대화를 시작해 주세요.")
        # 내부 질문 API는 식별자의 첫 글자를 영숫자로 제한한다.
        conversation_id = "web-" + secrets.token_urlsafe()
        session.conversations[conversation_id] = Conversation(
            device_seq=body.deviceSeq,
            snapshot_id=body.snapshotId,
            expires_at=time.monotonic() + CONVERSATION_TTL_SECONDS,
        )
        return {
            "conversationId": conversation_id,
            "deviceSeq": body.deviceSeq,
            "expiresIn": CONVERSATION_TTL_SECONDS,
        }

    @app.post("/api/conversations/{conversation_id}/turns")
    async def turn(request: Request, conversation_id: str):
        session = await authorize(request, csrf=True)
        body = await read_input(request, TurnInput)
        conversation = session.conversation(conversation_id)
        if conversation is None:
            raise WebProblem(404, "conversation_expired", "새 대화가 필요합니다.")
        if conversation.active:
            raise WebProblem(409, "turn_in_progress", "진행 중인 질문이 있습니다.")
        # 같은 대화에서 한 요청씩 보내고 실패가 불명확하면 공유 문맥을 폐기한다.
        conversation.active = True
        sequence = conversation.next_sequence
        conversation.next_sequence += 1
        try:
            value = await app.state.company.turn(
                session.user_id, conversation_id, conversation, body.question, sequence,
            )
            await authorize(request, csrf=True)
            if session.conversation(conversation_id) is not conversation:
                raise WebProblem(404, "conversation_expired", "새 대화가 필요합니다.")
            conversation.expires_at = time.monotonic() + CONVERSATION_TTL_SECONDS
            return _public_turn(value)
        except BaseException as error:
            if (
                not isinstance(error, WebProblem) or error.status >= 500
                or error.code == "snapshot_expired"
            ):
                session.conversations.pop(conversation_id, None)
            raise
        finally:
            conversation.active = False

    @app.get("/", include_in_schema=False)
    def interface():
        index = settings.ui_path / "index.html"
        if not index.is_file():
            raise WebProblem(503, "ui_unavailable", "운영 웹 빌드가 필요합니다.")
        return FileResponse(index)

    if (settings.ui_path / "assets").is_dir():
        app.mount("/assets", StaticFiles(directory=settings.ui_path / "assets"))
    return app


def _public_detail(detail: DeviceDetail | HospitalDetail, include_recordings: bool) -> dict:
    # 일반 상세에는 집계 필드를 생략한다. 요청했지만 조회할 수 없으면 null로 실제 0건과 구분한다.
    return detail.model_dump(mode="json", exclude=None if include_recordings else {"todayRecordings"})


def _public_turn(result: Turn) -> dict:
    value = result.model_dump(include={"requestId", "outcome", "route", "evidence"})
    # 회사 API의 Slack DM 전용 답변이나 첨부 데이터는 브라우저에 전달하지 않는다.
    value["messages"] = [
        {"body": item.body}
        for item in result.messages if item.deliveryScope == "conversation"
    ]
    value["evidence"] = value["evidence"] or []
    if not value["messages"]:
        value["outcome"] = "denied"
        value["evidence"] = []
        value["messages"] = [{"body": "웹에서 표시할 수 없는 답변입니다."}]
    return value
