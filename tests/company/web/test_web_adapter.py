import asyncio
import json
import os
import time
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi.testclient import TestClient
from joserfc import jwt
from joserfc.jwk import RSAKey

from boxer_company.access.membership import (
    BaseAccessSeedMember,
    LocalFileBaseAccessStore,
)
from boxer_company.devices.overseas_locations import build_directory
from boxer_company_adapter_web.app import create_app
from boxer_company_adapter_web.company_api import WebProblem
from boxer_company_adapter_web.config import WebSettings
from boxer_company_adapter_web.demo import DemoCompanyApi
from boxer_company_adapter_web.fleet_map import fleet_countries, fleet_hospital

_ORIGIN = "https://boxer.example.test"
_USER = "UTEST"
_WORKSPACE = "TTEST"


def _build_directory(path: Path):
    reviews = path.with_suffix(".jsonl")
    with reviews.open("w") as out:
        for country, name, lat, lng in (
            ("us", "로스앤젤레스 데모 클리닉", 34, -118),
            ("id", "자카르타 데모 클리닉", -6, 106),
            ("vn", "하노이 데모 클리닉", 21, 105),
        ):
            print(json.dumps({
                "country": country, "site_country": country, "hospital_seq": 1,
                "hospital_name": name,
                "fingerprint": "a" * 64, "device_count": 4, "kind": "address", "address": "test " + country,
                "listed_address": "internal", "lat": lat, "lng": lng, "method": "test",
                "provider_name": country, "dataset": "test", "address_url": None, "point_url": "https://example.org/",
                "as_of": "2026-12-17T12:00:00Z", "checked_at": "2026-12-18T00:00:00Z",
            }), file=out)
    build_directory(reviews, path)


def test_slack_login_rejects_other_workspace_and_rechecks_revocation(tmp_path: Path):
    store = LocalFileBaseAccessStore(state_path=tmp_path / "access.json")
    store.seed_members(_WORKSPACE, [BaseAccessSeedMember(_USER, "운영자")], "owner")
    settings = WebSettings(
        origin=_ORIGIN, workspace_id=_WORKSPACE, ui_path=tmp_path, client_id="123.456",
        overseas_locations_path=tmp_path / "locations.sqlite3", visits_path=tmp_path / "visits.db",
        client_secret="synthetic", api_url="https://api.example.test", api_token="synthetic",
    )
    key = RSAKey.generate_key(2048, parameters={"kid": "test"}, private=True)
    claims = {}

    def slack(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/openid.connect.token":
            return httpx.Response(200, json={
                "ok": True, "id_token": jwt.encode({"alg": "RS256", "kid": "test"}, claims, key),
            })
        assert request.url.path == "/openid/connect/keys"
        return httpx.Response(200, json={"keys": [key.as_dict(private=False)]})

    demo_company = DemoCompanyApi()
    revoke_during_query = False

    async def company(request: httpx.Request) -> httpx.Response:
        assert request.headers["X-Boxer-Country"] == "kr"
        response = await demo_company(request)
        if request.url.path.endswith("/hospitals/1"):
            assert "includeRecordings" not in json.loads(request.content)  # 현장 기록의 병원 확인
            return httpx.Response(200, json={**response.json(), "sourceErrors": ["inventory"]})
        if revoke_during_query:
            # 조회하는 동안 권한이 회수되면 이미 받은 지도 데이터도 반환하지 않는다.
            store.set_allowed(_WORKSPACE, _USER, False, "운영자", "owner", "00000000000000000001.000000")
        return response

    app = create_app(
        settings, membership=store, slack_transport=httpx.MockTransport(slack),
        company_transport=httpx.MockTransport(company),
    )
    with TestClient(app, base_url=_ORIGIN, follow_redirects=False) as client:
        assert client.get("/api/session").json()["authenticated"] is False

        def login(team: str):
            redirect = client.get("/auth/login")
            assert "HttpOnly" in redirect.headers["set-cookie"] and "Secure" in redirect.headers["set-cookie"]
            params = parse_qs(urlsplit(redirect.headers["location"]).query)
            nonce, state = params["nonce"][0], params["state"][0]
            now = int(time.time())
            claims.update({
                "iss": "https://slack.com", "aud": settings.client_id, "sub": _USER,
                "exp": now + 60, "iat": now, "nonce": nonce,
                "https://slack.com/team_id": team, "https://slack.com/user_id": _USER,
            })
            return client.get("/auth/callback", params={"code": "test", "state": state})

        assert login("TOTHER").status_code == 403
        assert client.get("/api/fleet-map").status_code == 401
        assert login(_WORKSPACE).status_code == 303
        assert client.get("/api/session").json()["displayName"] == "운영자"
        # 미국 API가 없는 환경에서 동일한 번호의 한국 장비가 노출되지 않는다.
        assert client.get("/api/fleet-map/us/hospitals/1").status_code == 404
        _build_directory(settings.overseas_locations_path)
        detail = client.get("/api/fleet-map/us/hospitals/1?includeRecordings=true").json()
        assert detail["directoryAddress"] == "test us" and detail["devices"] == []
        assert detail["todayRecordings"] is None
        # 명부 전용 국가는 정상 저장하고, 장비 목록 장애로 이전 병원을 반환한 경우만 거부한다.
        headers = {"Origin": _ORIGIN, "X-CSRF-Token": client.get("/api/session").json()["csrfToken"]}
        visit = {"hospitalName": "자카르타 데모 클리닉", "action": "visited", "revision": 0}
        assert client.post("/api/fleet-map/id/hospitals/1/visits", json=visit, headers=headers).status_code == 200
        visit["hospitalName"] = "미래해봄병원"
        assert client.post("/api/fleet-map/kr/hospitals/1/visits", json=visit, headers=headers).status_code == 503
        revoke_during_query = True
        assert client.get("/api/fleet-map").status_code == 403
        assert client.get("/api/session").json()["authenticated"] is False


def test_demo_dialog_is_bound_to_session_and_origin(tmp_path: Path):
    settings = WebSettings.demo_at(8080, ui_path=tmp_path)
    app = create_app(settings)
    with TestClient(app, base_url=settings.origin) as client:
        session = client.get("/api/session").json()
        detail = client.get("/api/fleet-map/kr/hospitals/1").json()
        assert "todayRecordings" not in detail
        assert {"recordings", "baseline"}.isdisjoint(detail["hospital"]["metrics"])
        assert {"recordingCount", "lastRecordedAt"}.isdisjoint(detail["devices"][0])
        hospital = client.get("/api/fleet-map/kr/hospitals/1?includeRecordings=true").json()
        assert hospital["todayRecordings"] == {"count": 4, "queriedAt": detail["asOf"]}
        device = client.get("/api/devices/4?includeRecordings=true").json()
        assert device["todayRecordings"] == {"count": 0, "queriedAt": detail["asOf"], "lastRecordedAt": None}
        assert "recordingDate" not in device
        payload = {"deviceSeq": detail["devices"][0]["deviceSeq"], "snapshotId": detail["snapshotId"]}
        headers = {"Origin": settings.origin, "X-CSRF-Token": session["csrfToken"]}
        assert client.post("/api/conversations", json=payload).status_code == 403
        created = client.post("/api/conversations", json=payload, headers=headers)
        assert created.status_code == 200
        path = f"/api/conversations/{created.json()['conversationId']}/turns"
        answer = client.post(path, json={"question": "오늘 몇 건이야?"}, headers=headers)
        assert answer.json()["evidence"][0]["deviceSeq"] == payload["deviceSeq"]
        assert client.post(path, json={"question": "장비 업데이트해 줘"}, headers=headers).status_code == 403
        assert client.post("/api/logout", headers=headers).status_code == 200
        new_session = client.get("/api/session").json()
        headers["X-CSRF-Token"] = new_session["csrfToken"]
        assert client.post(path, json={"question": "그럼 어제는?"}, headers=headers).status_code == 404


def _map_env(tmp_path: Path):
    env = {
        "BOXER_BASE_ACCESS_STATE_PATH": str(tmp_path / "access.json"),
        "BOXER_COMPANY_WEB_ORIGIN": _ORIGIN, "BOXER_COMPANY_WEB_WORKSPACE_ID": _WORKSPACE,
        "BOXER_COMPANY_WEB_CLIENT_ID": "123.456", "BOXER_COMPANY_WEB_CLIENT_SECRET": "synthetic",
        "BOXER_COMPANY_WEB_API_URL": "https://kr.test", "BOXER_COMPANY_WEB_API_TOKEN": "k" * 48,
        "BOXER_COMPANY_WEB_OVERSEAS_LOCATIONS_PATH": str(tmp_path / "locations.sqlite3"),
    }
    for country in ("us", "id", "vn"):
        prefix = f"BOXER_COMPANY_WEB_{country.upper()}_API_"
        env[prefix + "URL"] = f"https://{country}.test"
        env[prefix + "TOKEN"] = country[0] * 48
        for suffix in ("CA_FILE", "CLIENT_PEM_FILE"):
            path = tmp_path / f"{country}-{suffix}.pem"
            path.touch()
            env[prefix + suffix] = str(path)
    return env


def test_map_rejects_incomplete_mtls_and_shared_credentials(tmp_path: Path):
    env = _map_env(tmp_path)
    incomplete = {**env, "BOXER_COMPANY_WEB_ID_API_CLIENT_PEM_FILE": ""}
    with patch.dict(os.environ, incomplete, clear=True), pytest.raises(ValueError, match="ID_API"):
        WebSettings.from_env()
    shared = {**env, "BOXER_COMPANY_WEB_VN_API_TOKEN": env["BOXER_COMPANY_WEB_ID_API_TOKEN"]}
    with patch.dict(os.environ, shared, clear=True), pytest.raises(ValueError, match="국가별"):
        WebSettings.from_env()


def test_live_map_separates_api_credentials_and_preserves_reviewed_locations(tmp_path: Path):
    with patch.dict(os.environ, _map_env(tmp_path), clear=True):
        settings = WebSettings.from_env()
    _build_directory(settings.overseas_locations_path)
    demo = DemoCompanyApi()
    failed = None
    at = None

    async def respond(request: httpx.Request):
        country = request.headers["X-Boxer-Country"]
        assert request.url.host == f"{country}.test"
        assert request.headers["Authorization"] == "Bearer " + country[0] * 48
        body = {"tenantId": _WORKSPACE, "actorId": _USER, "channel": "web"}
        if at:
            body["at"] = at.isoformat()
        if country == "us" and request.url.path.endswith("/hospitals/1"):
            body["includeRecordings"] = True
        assert json.loads(request.content) == body
        if country == failed:
            return httpx.Response(503)
        return await demo(request)

    async def check():
        nonlocal failed, at
        app = create_app(settings, company_transport=httpx.MockTransport(respond))
        async with app.router.lifespan_context(app):
            company = app.state.company
            failed = "kr"
            korea, america, indonesia, vietnam = await fleet_countries(company, _USER)
            assert korea.status == "unavailable" and america.source == "live"
            # 국가별 동일 번호 병원은 해당 명부의 좌표와 해당 API의 장비만 결합한다.
            for snapshot, lng in ((indonesia, 106), (vietnam, 105)):
                (site,) = snapshot.hospitals
                assert snapshot.source == "live" and site.lng == lng
                detail = await fleet_hospital(company, _USER, snapshot.country, 1)
                assert detail.hospital == site and detail.devices[0].hospitalName == site.hospitalName
                with pytest.raises(WebProblem, match="hospital_not_found"):
                    await fleet_hospital(company, _USER, snapshot.country, 2)
            (clinic,) = america.hospitals
            assert clinic.deviceCount == 2 and clinic.counts.attention == 1 and clinic.lng == -118
            detail = await fleet_hospital(company, _USER, "us", 1, include_recordings=True)
            assert detail.hospital == clinic and len(detail.devices) == 2 and detail.directoryAddress == "test us"
            assert detail.todayRecordings.count == 5
            failed = "us"
            korea, america, *_ = await fleet_countries(company, _USER)
            assert korea.source == "live" and america.source == "directory" and america.sourceErrors == ["api"]
            detail = await fleet_hospital(company, _USER, "us", 1, include_recordings=True)
            assert detail.source == "directory" and detail.hospital.counts.unknown == 4 and not detail.devices
            assert detail.todayRecordings is None
            # 장애 국가의 과거 관측을 현재 명부나 실시간 자료로 채우지 않는다.
            at = datetime.fromisoformat(vietnam.historyStart)
            _, america, indonesia, vietnam = await fleet_countries(company, _USER, at)
            assert america.status == "unavailable" and america.sourceErrors == ["api"] and not america.hospitals
            assert indonesia.source == vietnam.source == "history"
            assert vietnam.asOf == at.isoformat() and vietnam.hospitals[0].lng == 105

    # 실제 네트워크 없이 국가별로 분리된 CA와 클라이언트 인증서의 조합을 확인한다.
    with patch("boxer_company_adapter_web.app.ssl") as tls:
        contexts = {tmp_path / f"{country}-CA_FILE.pem": Mock() for country in ("us", "id", "vn")}
        tls.create_default_context.side_effect = lambda *, cafile: contexts[cafile]
        asyncio.run(check())
        for country in ("us", "id", "vn"):
            contexts[tmp_path / f"{country}-CA_FILE.pem"].load_cert_chain.assert_called_once_with(
                tmp_path / f"{country}-CLIENT_PEM_FILE.pem"
            )


def test_map_refinement_replay_and_visit_conflict(tmp_path):
    from dataclasses import replace

    # 같은 숫자의 해외 병원에 작업이 붙지 않아야 하며 과거에는 나중에 등록한 조치가 없다.
    hours = tmp_path / "hours.json"
    hours.write_text(json.dumps({"kr-1": {
        "name": "미래해봄병원", "timezone": "Asia/Seoul", "week": {"5": [["09:00", "18:00"]]},
        "dates": {"2026-12-04": []},
    }}))
    settings = replace(WebSettings.demo_at(8076), visits_path=tmp_path / "visits.db", hours_path=hours)
    with TestClient(create_app(settings), base_url=settings.origin) as client:
        base = "/api/fleet-map"
        headers = {"Origin": settings.origin, "X-CSRF-Token": client.get("/api/session").json()["csrfToken"]}
        query = client.post(base + "/interpret", headers=headers, json={"question": "그중 두 번 이상 발생한 곳만"})
        assert query.json()["filter"] == "refine" and query.json()["minimum"] == 2
        site = client.get(base + "/kr/hospitals/1").json()["hospital"]
        visit = {"hospitalName": site["hospitalName"], "action": "servicing", "revision": 0}
        path = base + "/kr/hospitals/1/visits"
        assert client.post(path, json=visit).status_code == 403
        assert client.post(path, json={**visit, "hospitalName": "다른 병원"}, headers=headers).status_code == 409
        assert client.post(path, json=visit, headers=headers).status_code == 200
        assert client.post(path, json=visit, headers=headers).status_code == 409
        kr, us, *_ = client.get(base).json()["countries"]
        assert kr["hospitals"][0]["work"]["state"] == "servicing"
        assert kr["hospitals"][0]["metrics"]["openNow"] is False  # 정기 진료일보다 휴진일 우선
        assert us["hospitals"][0]["work"] is None
        frame = client.get(base, params={"at": kr["historyStart"]}).json()["countries"][0]
        assert frame["source"] == "history" and frame["hospitals"][0]["work"] is None
        assert client.get(base, params={"at": "2026-12-03T15:01:00"}).status_code == 422
