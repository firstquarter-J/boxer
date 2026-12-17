from dataclasses import replace
import json
from pathlib import Path
import time
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient
import httpx
from joserfc import jwt
from joserfc.jwk import RSAKey

from boxer_company.access.membership import BaseAccessSeedMember, LocalFileBaseAccessStore
from boxer_company.devices.overseas_locations import build_directory
from boxer_company_adapter_web.app import create_app
from boxer_company_adapter_web.config import WebSettings
from boxer_company_adapter_web.demo import DemoCompanyApi

_ORIGIN = "https://boxer.example.test"
_USER = "UTEST"
_WORKSPACE = "TTEST"


def test_slack_login_rejects_other_workspace_and_rechecks_revocation(tmp_path: Path):
    store = LocalFileBaseAccessStore(state_path=tmp_path / "access.json")
    store.seed_members(_WORKSPACE, [BaseAccessSeedMember(_USER, "운영자")], "owner")
    settings = WebSettings(
        origin=_ORIGIN, workspace_id=_WORKSPACE, ui_path=tmp_path, client_id="123.456",
        overseas_locations_path=tmp_path / "locations.sqlite3",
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
    map_requests = []
    revoke_during_query = False

    async def company(request: httpx.Request) -> httpx.Response:
        if "/hospitals/" in request.url.path:
            map_requests.append(request.headers["X-Boxer-Country"])
        response = await demo_company(request)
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
        assert client.get("/api/devices").status_code == 200
        countries = client.get("/api/fleet-map").json()["countries"]
        assert {item["country"]: item["status"] for item in countries} == {
            "kr": "ready", "us": "unavailable", "id": "unavailable", "vn": "unavailable",
        }
        assert client.get("/api/fleet-map/us/hospitals/1").status_code == 404
        # 해외 파일은 인증 이후에만 읽고 동일한 번호의 다른 국가 병원이나 한국 장비로 연결하지 않는다.
        reviews = tmp_path / "reviews.jsonl"
        with reviews.open("w") as out:
            for country, lat, lng in (("us", 34, -118), ("id", -6, 106), ("vn", 21, 105)):
                print(json.dumps(dict(
                    country=country, site_country=country, hospital_seq=1, hospital_name=country,
                    fingerprint="a" * 64, device_count=2, kind="address", address="test " + country, listed_address="internal",
                    lat=lat, lng=lng, method="test", provider_name=country, dataset="test",
                    address_url=None, point_url="https://example.org/",
                    as_of="2026-12-17T12:00:00Z", checked_at="2026-12-18T00:00:00Z",
                )), file=out)
        build_directory(reviews, settings.overseas_locations_path)
        detail = client.get("/api/fleet-map/id/hospitals/1").json()
        assert detail["directoryAddress"] == "test id" and detail["devices"] == []
        countries = client.get("/api/fleet-map").json()["countries"]
        assert {c["country"]: c["hospitals"][0]["lng"] for c in countries if c["country"] != "kr"} == {
            "us": -118, "id": 106, "vn": 105,
        }
        assert map_requests == ["kr", "kr"]
        revoke_during_query = True
        assert client.get("/api/fleet-map").status_code == 403
        assert client.get("/api/session").json()["authenticated"] is False


def test_demo_dialog_is_bound_to_session_and_origin(tmp_path: Path):
    settings = replace(WebSettings.demo_at(8080), ui_path=tmp_path)
    app = create_app(settings)
    with TestClient(app, base_url=settings.origin) as client:
        session = client.get("/api/session").json()
        countries = client.get("/api/fleet-map").json()["countries"]
        assert {country["country"] for country in countries if country["hospitals"]} == {"kr", "us", "id", "vn"}
        # 같은 병원 번호는 나라에 따라 다른 장비로 연결된다.
        detail = client.get("/api/fleet-map/kr/hospitals/1").json()
        us_detail = client.get("/api/fleet-map/us/hospitals/1").json()
        assert detail["hospital"]["hospitalName"] != us_detail["hospital"]["hospitalName"]
        assert us_detail["hospital"]["deviceCount"] == len(us_detail["devices"]) == 2
        payload = {"deviceSeq": detail["devices"][0]["deviceSeq"], "snapshotId": detail["snapshotId"]}
        headers = {"Origin": settings.origin, "X-CSRF-Token": session["csrfToken"]}
        assert client.post("/api/conversations", json=payload).status_code == 403
        created = client.post("/api/conversations", json=payload, headers=headers)
        assert created.status_code == 200
        path = f"/api/conversations/{created.json()['conversationId']}/turns"
        today = client.post(path, json={"question": "오늘 몇 건이고 마지막은 언제야?"}, headers=headers)
        yesterday = client.post(path, json={"question": "그럼 어제는?"}, headers=headers)
        assert today.json()["evidence"][0]["lastRecordedAt"] == "2026-12-04T10:20:31+09:00"
        assert yesterday.json()["evidence"][0]["lastRecordedAt"] == "2026-12-03T09:40:31+09:00"
        assert client.post(path, json={"question": "장비 업데이트해 줘"}, headers=headers).status_code == 403
        assert client.post("/api/logout", headers=headers).status_code == 200
        new_session = client.get("/api/session").json()
        headers["X-CSRF-Token"] = new_session["csrfToken"]
        assert client.post(path, json={"question": "그럼 어제는?"}, headers=headers).status_code == 404
