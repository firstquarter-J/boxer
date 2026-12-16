from dataclasses import replace
from pathlib import Path
import time
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient
import httpx
from joserfc import jwt
from joserfc.jwk import RSAKey

from boxer_company.access.membership import BaseAccessSeedMember, LocalFileBaseAccessStore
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

    app = create_app(
        settings, membership=store, slack_transport=httpx.MockTransport(slack),
        company_transport=httpx.MockTransport(DemoCompanyApi()),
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
        assert client.get("/api/devices").status_code == 401
        assert login(_WORKSPACE).status_code == 303
        assert client.get("/api/session").json()["displayName"] == "운영자"
        assert client.get("/api/devices").status_code == 200
        store.set_allowed(_WORKSPACE, _USER, False, "운영자", "owner", "00000000000000000001.000000")
        assert client.get("/api/devices").status_code == 403
        assert client.get("/api/session").json()["authenticated"] is False


def test_demo_dialog_is_bound_to_session_and_origin(tmp_path: Path):
    settings = replace(WebSettings.demo_at(8080), ui_path=tmp_path)
    app = create_app(settings)
    with TestClient(app, base_url=settings.origin) as client:
        session = client.get("/api/session").json()
        devices = client.get("/api/devices").json()
        payload = {"deviceSeq": 1, "snapshotId": devices["snapshotId"]}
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
