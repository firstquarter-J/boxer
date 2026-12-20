from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Literal, TypeVar, get_args
from uuid import uuid4

import httpx
from pydantic import AwareDatetime, BaseModel, Field

from .config import OverseasCountry, WebSettings
from .state import Conversation

TURN_SECONDS = 45
READ_SECONDS = 30
OVERSEAS_MAP_SECONDS = 8
_Payload = TypeVar("_Payload", bound=BaseModel)
Outcome = Literal["answered", "no_evidence", "needs_input", "denied", "failed"]
Status = Literal["unknown", "attention", "healthy"]
FleetCountry = Literal["kr", OverseasCountry]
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
    events: list[DeviceEvent]


class Snapshot(BaseModel):
    snapshotId: str
    asOf: str
    sourceErrors: list[str]
    sourceAsOf: dict[str, str] = Field(default_factory=dict)


class Devices(Snapshot):
    devices: list[Device]
    total: int
    counts: dict[Status, int]
    nextPage: int | None = None


class TodayRecordings(BaseModel):
    count: int = Field(ge=0, strict=True)
    queriedAt: AwareDatetime


class DeviceRecordings(TodayRecordings):
    lastRecordedAt: AwareDatetime | None = None


class DeviceDetail(Snapshot):
    device: Device
    todayRecordings: DeviceRecordings | None = None


class HospitalCounts(BaseModel):
    attention: int
    unknown: int
    healthy: int


class VersionCount(BaseModel):
    count: int
    attention: int
    unknown: int = 0
    changed: int = 0
    afterAlert: int = 0


class FleetMetrics(BaseModel):
    region: str | None = None
    contract: Literal["paid", "free"] | None = None
    alerts: dict[Literal["captureboard", "recording"], int] | None = None
    updates: dict[Literal["requested", "success", "failed"], int] | None = None
    versions: dict[str, VersionCount] = Field(default_factory=dict)
    disconnected: int = 0
    attentionSince: str | None = None
    offlineSince: str | None = None
    added: int | None = None
    removed: int | None = None
    openNow: bool | None = None


class MapIntent(BaseModel):
    filter: str
    follow: bool = False
    country: FleetCountry | None = None
    region: str | None = None
    minimum: int | None = None
    version: str | None = None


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
    metrics: FleetMetrics | None = None
    work: dict | None = None


class HospitalSnapshot(BaseModel):
    country: FleetCountry
    snapshotId: str
    asOf: str
    sourceErrors: list[str]


class Hospitals(HospitalSnapshot):
    historyStart: str | None = None
    historyEnd: str | None = None
    hospitals: list[Hospital]


class HospitalDetail(HospitalSnapshot):
    source: Literal["live", "directory"] = "live"
    directoryAddress: str | None = None
    locationSource: str | None = None
    locationUrl: str | None = Field(default=None, pattern=r"^https://")
    verifiedAddress: str | None = None
    hospital: Hospital
    devices: list[Device]
    todayRecordings: TodayRecordings | None = None


class CountryHospitals(BaseModel):
    country: FleetCountry
    asOf: str | None = None
    status: Literal["ready", "unavailable"]
    source: Literal["live", "directory", "history"] | None = None
    historyStart: str | None = None
    historyEnd: str | None = None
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
    def __init__(
        self, settings: WebSettings, client: httpx.AsyncClient,
        map_clients: dict[OverseasCountry, httpx.AsyncClient] | None = None,
    ):
        self.settings = settings
        # 세션 시작 시 서버 설정으로만 대상과 토큰을 묶는다. 데모는 모든 국가가 모의 전송을 쓴다.
        primary = (client, settings.api_url, settings.api_token)
        self._clients = dict.fromkeys(FLEET_COUNTRIES if settings.demo else ("kr",), primary)
        if not settings.demo:
            for country, api in settings.map_apis.items():
                # 설정한 국가의 전용 연결이 없으면 한국이나 다른 나라의 인증서로 우회하지 않는다.
                if not map_clients or country not in map_clients:
                    raise ValueError(f"{country} 지도 API 연결이 필요합니다.")
                self._clients[country] = (map_clients[country], api.url, api.token)

    @property
    def map_countries(self) -> tuple[FleetCountry, ...]:
        return tuple(self._clients)

    async def _post(
        self, path: str, actor: str, payload: dict, model: type[_Payload], *,
        country: FleetCountry = "kr",
    ) -> _Payload:
        # 한국 외에는 지도 목록과 병원별 장비 조회만 허용한다.
        if country not in self._clients or (country != "kr" and model not in (Hospitals, HospitalDetail)):
            raise WebProblem(404, "country_unavailable", "이 국가의 운영 장비 정보를 조회할 수 없습니다.")
        client, url, token = self._clients[country]
        turns = model is Turn
        timeout = TURN_SECONDS if turns else READ_SECONDS
        if country != "kr":
            timeout = OVERSEAS_MAP_SECONDS
        request_id = uuid4().hex
        try:
            async with asyncio.timeout(timeout):
                result = await client.post(
                    url + path,
                    headers={
                        "Authorization": f"Bearer {token}",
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
            if isinstance(value, HospitalSnapshot) and (
                value.country != country or result.headers.get("X-Boxer-Country", country) != country
            ):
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

    async def device(
        self, actor: str, device_seq: int, snapshot_id: str | None, *, include_recordings: bool = False,
    ) -> DeviceDetail:
        # 대화 생성 시 장비와 스냅샷만 검증한다. 녹화 조회는 상세에서 요청한 경우로 한정한다.
        payload: dict = {"snapshotId": snapshot_id}
        if include_recordings:
            payload["includeRecordings"] = True
        value = await self._post(
            f"/internal/v1/dashboard/devices/{device_seq}", actor, payload, DeviceDetail,
        )
        if value.device.deviceSeq != device_seq or (snapshot_id and value.snapshotId != snapshot_id):
            raise WebProblem(502, "upstream_unavailable", "장비 정보를 확인할 수 없습니다.")
        return value

    async def map_intent(self, actor: str, question: str) -> MapIntent:
        return await self._post(
            "/internal/v1/dashboard/hospitals/query", actor, {"mapQuestion": question}, MapIntent,
        )

    async def hospitals(self, actor: str, country: FleetCountry, at: datetime | None = None) -> Hospitals:
        value = await self._post(
            "/internal/v1/dashboard/hospitals/query", actor, {"at": at.isoformat()} if at else {},
            Hospitals, country=country,
        )
        if at is not None:
            observed = datetime.fromisoformat(value.asOf)
            if not observed.tzinfo or not 0 <= (at - observed).total_seconds() < 120:
                raise WebProblem(404, "missing_history", "해당 시점의 관측 기록이 없습니다.")
        return value

    async def hospital(
        self, actor: str, country: FleetCountry, hospital_seq: int, *, include_recordings: bool = False,
    ) -> HospitalDetail:
        value = await self._post(
            f"/internal/v1/dashboard/hospitals/{hospital_seq}", actor,
            {"includeRecordings": True} if include_recordings else {}, HospitalDetail, country=country,
        )
        if value.hospital.hospitalSeq != hospital_seq:
            raise WebProblem(502, "upstream_unavailable", "병원 정보를 확인할 수 없습니다.")
        return value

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
