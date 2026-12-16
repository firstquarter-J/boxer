from __future__ import annotations

import hmac
import time
from urllib.parse import urlencode

import httpx
from joserfc import jwt
from joserfc.errors import JoseError
from joserfc.jwk import KeySet

from .config import USER_ID, WebSettings

_ISSUER = "https://slack.com"
_AUTHORIZE = _ISSUER + "/openid/connect/authorize"
_TOKEN = _ISSUER + "/api/openid.connect.token"
_JWKS = _ISSUER + "/openid/connect/keys"


class IdentityRejected(ValueError):
    """슬랙 응답에서 검증 가능한 사용자 식별자가 없을 때의 오류."""


def login_url(settings: WebSettings, *, state: str, nonce: str) -> str:
    return _AUTHORIZE + "?" + urlencode({
        "response_type": "code",
        "response_mode": "query",
        "scope": "openid profile",
        "client_id": settings.client_id,
        "state": state,
        "team": settings.workspace_id,
        "nonce": nonce,
        "redirect_uri": settings.redirect_uri,
    })


async def exchange_identity(
    settings: WebSettings,
    client: httpx.AsyncClient,
    *,
    code: str,
    nonce: str,
) -> str:
    try:
        # OIDC 콜백은 앱이 정한 redirect_uri와 Slack의 고정 주소만 사용한다.
        response = await client.post(
            _TOKEN,
            auth=(settings.client_id, settings.client_secret),
            data={
                "grant_type": "authorization_code",
                "redirect_uri": settings.redirect_uri,
                "code": code,
            },
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or payload.get("ok") is not True:
            raise ValueError
        value = payload.get("id_token")
        if not isinstance(value, str) or len(value) > 12_000:
            raise ValueError
        # 로그인이 있을 때만 키를 조회하므로 Slack의 키 교체를 즉시 반영한다.
        keys_response = await client.get(_JWKS)
        keys_response.raise_for_status()
        key_set = KeySet.import_key_set(keys_response.json())
        token = jwt.decode(value, key_set, algorithms=["RS256"])
        claims = token.claims
        registry = jwt.JWTClaimsRegistry(
            iss={"essential": True, "value": _ISSUER},
            aud={"essential": True},
            exp={"essential": True},
            iat={"essential": True},
            sub={"essential": True},
        )
        registry.validate(claims)
        audience = claims["aud"]
        now = int(time.time())
        if (
            audience not in (settings.client_id, [settings.client_id])
            or claims.get("azp", settings.client_id) != settings.client_id
            or type(claims["iat"]) is not int or claims["iat"] > now + 30
            or type(claims["exp"]) is not int or claims["exp"] <= now
            or claims.get("https://slack.com/team_id") != settings.workspace_id
        ):
            raise ValueError
        claim_nonce = claims.get("nonce")
        if not isinstance(claim_nonce, str) or not hmac.compare_digest(
            claim_nonce.encode(), nonce.encode()
        ):
            raise ValueError
        user_id = claims.get("https://slack.com/user_id")
        if not isinstance(user_id, str) or not USER_ID.fullmatch(user_id) or user_id != claims["sub"]:
            raise ValueError
        return user_id
    except (ValueError, TypeError, KeyError, JoseError, httpx.HTTPError):
        # 서명, 인증 코드와 외부 응답 내용은 사용자 응답과 앱 로그에 포함하지 않는다.
        raise IdentityRejected from None
