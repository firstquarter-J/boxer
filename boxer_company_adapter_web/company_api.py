from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Literal, TypeVar, get_args
from uuid import uuid4

import httpx
from pydantic import BaseModel, Field

from .config import WebSettings
from .state import Conversation

TURN_SECONDS = 45
READ_SECONDS = 30
_Payload = TypeVar("_Payload", bound=BaseModel)
Outcome = Literal["answered", "no_evidence", "needs_input", "denied", "failed"]
Status = Literal["unknown", "attention", "healthy"]
FleetCountry = Literal["kr", "us", "id", "vn"]
FLEET_COUNTRIES: tuple[FleetCountry, ...] = get_args(FleetCountry)


class WebProblem(Exception):
    def __init__(
        self, status: int, code: str, message: str, request_id: str | None = None
    ) -> None:
        super().__init__(code)
        self.status = status
        self.code = code
        self.message = message
        self.request_id = request_id


class DeviceEvent(BaseModel):
    kind: str
    occurredAt: str


class Device(BaseModel):
    deviceSeq: int
    deviceName: str
    hospitalName: str
    roomName: str
    version: str | None = None
    status: Status
    reason: str
    lastReportedAt: str | None = None
    recordingCount: int | None = None
    lastRecordedAt: str | None = None
    events: list[DeviceEvent]


class Snapshot(BaseModel):
    snapshotId: str
    asOf: str
    sourceErrors: list[str]
    sourceAsOf: dict[str, str] = Field(default_factory=dict)
    recordingDate: str | None = None


class Devices(Snapshot):
    devices: list[Device]
    total: int
    counts: dict[Status, int]
    nextPage: int | None = None


class DeviceDetail(Snapshot):
    device: Device


class HospitalCounts(BaseModel):
    attention: int
    unknown: int
    healthy: int


class Hospital(BaseModel):
    hospitalSeq: int
    hospitalName: str
    lat: float | None = Field(ge=-90, le=90)
    lng: float | None = Field(ge=-180, le=180)
    locationVerified: bool = False
    locationKind: Literal["facility", "address", "interpolated", "pending"] | None = None
    siteCountry: Literal["us", "mx", "id", "vn"] | None = None
    deviceCount: int
    counts: HospitalCounts


class HospitalSnapshot(BaseModel):
    country: FleetCountry
    snapshotId: str
    asOf: str
    sourceErrors: list[str]


class Hospitals(HospitalSnapshot):
    hospitals: list[Hospital]


class HospitalDetail(HospitalSnapshot):
    directoryAddress: str | None = None
    locationSource: str | None = None
    locationUrl: str | None = Field(default=None, pattern=r"^https://")
    verifiedAddress: str | None = None
    hospital: Hospital
    devices: list[Device]


class CountryHospitals(BaseModel):
    country: FleetCountry
    asOf: str | None = None
    status: Literal["ready", "unavailable"]
    sourceErrors: list[str] = Field(default_factory=list)
    hospitals: list[Hospital] = Field(default_factory=list)


class Evidence(BaseModel):
    source: str
    deviceSeq: int | None = None
    deviceName: str | None = None
    startDate: str | None = None
    endDate: str | None = None
    queriedAt: str | None = None
    count: int | None = None
    lastRecordedAt: str | None = None


class Message(BaseModel):
    body: str
    deliveryScope: Literal["conversation", "requester"]


class Turn(BaseModel):
    requestId: str
    outcome: Outcome
    route: str
    messages: list[Message]
    evidence: list[Evidence] | None = None


class CompanyApi:
    def __init__(self, settings: WebSettings, client: httpx.AsyncClient):
        self.settings = settings
        self.client = client

    async def _post(
        self, path: str, actor: str, payload: dict, model: type[_Payload], *,
        country: FleetCountry = "kr",
    ) -> _Payload:
        # 운영 BFF의 권한과 원천은 한국에 고정한다. 다른 나라는 메모리 데모로만 조회한다.
        if country != "kr" and not self.settings.demo:
            raise WebProblem(404, "country_unavailable", "이 국가의 운영 장비 정보를 조회할 수 없습니다.")
        request_id = uuid4().hex
        # 응답 모델에 맞춰 대화 요청의 시간 제한과 오류 처리를 함께 선택한다.
        turns = model is Turn
        timeout = TURN_SECONDS if turns else READ_SECONDS
        try:
            async with asyncio.timeout(timeout):
                result = await self.client.post(
                    self.settings.api_url + path,
                    headers={
                        "Authorization": f"Bearer {self.settings.api_token}",
                        "X-Boxer-Country": country,
                        "X-Request-ID": request_id,
                    },
                    json={
                        **payload, "tenantId": self.settings.workspace_id,
                        "actorId": actor, "channel": "web",
                    },
                    timeout=httpx.Timeout(timeout, connect=3),
                )
            if result.status_code != 200:
                self._raise_upstream(result, turns=turns, request_id=request_id)
            value = model.model_validate_json(result.content)
            if isinstance(value, Turn) and value.requestId != request_id:
                raise ValueError
            if isinstance(value, HospitalSnapshot) and value.country != country:
                raise ValueError
            return value
        except (TimeoutError, httpx.TimeoutException):
            raise WebProblem(504, "timeout", "조회 시간이 초과되었습니다.", request_id) from None
        except (httpx.HTTPError, ValueError):
            raise WebProblem(502, "upstream_unavailable", "회사 API 응답을 확인할 수 없습니다.", request_id) from None

    @staticmethod
    def _raise_upstream(result: httpx.Response, *, turns: bool, request_id: str) -> None:
        try:
            payload = result.json()
        except ValueError:
            payload = {}
        code = payload.get("code") if isinstance(payload, dict) else None
        if result.status_code == 409 and code == "snapshot_expired":
            raise WebProblem(409, "snapshot_expired", "장비 현황 갱신이 필요합니다.", request_id)
        if result.status_code == 404 and not turns:
            path = result.request.url.path
            if path.startswith("/internal/v1/dashboard/hospitals/") and code == "not_found":
                raise WebProblem(404, "hospital_not_found", "병원 정보를 확인할 수 없습니다.", request_id)
            if path.startswith("/internal/v1/dashboard/devices/"):
                raise WebProblem(404, "device_not_found", "장비 정보를 확인할 수 없습니다.", request_id)
        if result.status_code == 403 and turns:
            raise WebProblem(403, "route_denied", "이 질문은 웹 조회 범위에서 처리할 수 없습니다.", request_id)
        if result.status_code in {429, 503}:
            raise WebProblem(503, "upstream_unavailable", "회사 API 이용 지연이 발생했습니다.", request_id)
        raise WebProblem(502, "upstream_unavailable", "회사 API 응답을 확인할 수 없습니다.", request_id)

    async def devices(self, actor: str, **query) -> Devices:
        return await self._post("/internal/v1/dashboard/devices/query", actor, query, Devices)

    async def device(self, actor: str, device_seq: int, snapshot_id: str | None) -> DeviceDetail:
        return await self._post(
            f"/internal/v1/dashboard/devices/{device_seq}",
            actor, {"snapshotId": snapshot_id}, DeviceDetail,
        )

    async def hospitals(self, actor: str, country: FleetCountry) -> Hospitals:
        return await self._post(
            "/internal/v1/dashboard/hospitals/query", actor, {}, Hospitals, country=country,
        )

    async def hospital(self, actor: str, country: FleetCountry, hospital_seq: int) -> HospitalDetail:
        return await self._post(
            f"/internal/v1/dashboard/hospitals/{hospital_seq}", actor, {}, HospitalDetail, country=country,
        )

    async def turn(
        self, actor: str, conversation_id: str, conversation: Conversation, question: str,
        sequence: int,
    ) -> Turn:
        context = {
            "sequence": sequence,
            # 웹과 API에 같은 요청 기한을 적용해 시간 초과 뒤의 문맥 갱신을 제한한다.
            "deadlineAt": (datetime.now(UTC) + timedelta(seconds=TURN_SECONDS - 2)).isoformat(),
        }
        if conversation.device_seq is not None:
            context["deviceSeq"] = conversation.device_seq
            context["snapshotId"] = conversation.snapshot_id
        return await self._post(
            "/internal/v1/assistant/turns",
            actor,
            {
                "conversationId": conversation_id,
                "question": question,
                "locale": "ko",
                "routeGroup": "natural_language_read",
                "webContext": context,
            },
            Turn,
        )
