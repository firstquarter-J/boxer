from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

WORKSPACE_ID = re.compile(r"T[A-Z0-9]{2,254}")
USER_ID = re.compile(r"[UW][A-Z0-9]{2,254}")
_DEFAULT_UI_PATH = Path(__file__).resolve().parent / "ui" / "dist"
_LOCAL_HOSTS = {"127.0.0.1", "::1", "localhost"}
_API_TOKEN = re.compile(r"[A-Za-z0-9._~+/=-]{32,512}")
OverseasCountry = Literal["us", "id", "vn"]


@dataclass(frozen=True, slots=True)
class MapApiSettings:
    url: str
    token: str = field(repr=False)
    ca_file: Path | None = None
    client_pem_file: Path | None = None


@dataclass(frozen=True, slots=True)
class WebSettings:
    origin: str
    workspace_id: str
    ui_path: Path
    client_id: str = ""
    client_secret: str = field(default="", repr=False)
    api_url: str = ""
    api_token: str = field(default="", repr=False)
    api_ca_file: Path | None = None
    state_path: Path | None = None
    demo: bool = False
    overseas_locations_path: Path | None = None
    us_map_api: MapApiSettings | None = None
    visits_path: Path | None = None
    hours_path: Path | None = None
    id_map_api: MapApiSettings | None = None
    vn_map_api: MapApiSettings | None = None

    @property
    def map_apis(self) -> dict[OverseasCountry, MapApiSettings]:
        # 브라우저 입력과 무관하게 서버에서 연결을 설정한 국가만 조회한다.
        targets: dict[OverseasCountry, MapApiSettings | None] = {
            "us": self.us_map_api, "id": self.id_map_api, "vn": self.vn_map_api,
        }
        return {country: api for country, api in targets.items() if api is not None}

    @property
    def redirect_uri(self) -> str:
        return self.origin + "/auth/callback"

    @classmethod
    def from_env(cls) -> WebSettings:
        if os.environ.get("BOXER_COMPANY_COUNTRY", "kr").strip() != "kr":
            raise ValueError("한국 회사 설정에서만 운영 웹을 실행할 수 있습니다.")
        state_path = Path(os.environ.get("BOXER_BASE_ACCESS_STATE_PATH", ""))
        if not state_path.is_absolute():
            raise ValueError("BOXER_BASE_ACCESS_STATE_PATH에 한국 권한 파일의 절대 경로가 필요합니다.")
        kr = _api_settings("BOXER_COMPANY_WEB_API", overseas=False)
        urls, tokens = {kr.url}, {kr.token}

        def map_api(country: OverseasCountry) -> MapApiSettings | None:
            # 전체 미설정만 명부 전용으로 둔다. 일부 설정 누락이나 국가 간 토큰 재사용은 기동 시 차단한다.
            prefix = f"BOXER_COMPANY_WEB_{country.upper()}_API"
            keys = ("URL", "TOKEN", "CA_FILE", "CLIENT_PEM_FILE")
            if not any(os.environ.get(f"{prefix}_{key}", "").strip() for key in keys):
                return None
            api = _api_settings(prefix, overseas=True)
            # 기존 미국 설정의 인증서 선택 방식을 유지하고, 신규 사설 프록시는 mTLS를 필수로 한다.
            if country != "us" and not (api.ca_file and api.client_pem_file):
                raise ValueError(f"{prefix}의 서버 CA와 클라이언트 인증서 경로가 필요합니다.")
            if api.url in urls or api.token in tokens:
                raise ValueError("국가별 API 주소와 인증 정보를 분리해 주세요.")
            urls.add(api.url)
            tokens.add(api.token)
            return api

        us, indonesia, vietnam = map_api("us"), map_api("id"), map_api("vn")
        overseas = os.environ.get("BOXER_COMPANY_WEB_OVERSEAS_LOCATIONS_PATH", "").strip()
        if ((us or indonesia or vietnam) and not overseas) or (overseas and not Path(overseas).is_absolute()):
            raise ValueError("해외 병원 위치 DB의 절대 경로가 필요합니다.")
        visits = os.environ.get("BOXER_COMPANY_WEB_VISITS_PATH", "").strip()
        hours = os.environ.get("BOXER_COMPANY_WEB_HOURS_PATH", "").strip()
        if any(path and not Path(path).is_absolute() for path in (visits, hours)):
            raise ValueError("운영 지도 설정에 절대 경로가 필요합니다.")
        return cls(
            visits_path=Path(visits) if visits else None, hours_path=Path(hours) if hours else None,
            overseas_locations_path=Path(overseas) if overseas else None,
            origin=_checked_origin(os.environ.get("BOXER_COMPANY_WEB_ORIGIN", ""), local_http=False),
            workspace_id=_required("BOXER_COMPANY_WEB_WORKSPACE_ID", WORKSPACE_ID),
            ui_path=Path(os.environ.get("BOXER_COMPANY_WEB_UI_PATH", str(_DEFAULT_UI_PATH))).resolve(),
            client_id=_required("BOXER_COMPANY_WEB_CLIENT_ID", re.compile(r"[0-9]+\.[0-9]+")),
            client_secret=_required("BOXER_COMPANY_WEB_CLIENT_SECRET"),
            api_url=kr.url,
            api_token=kr.token,
            api_ca_file=kr.ca_file,
            us_map_api=us, id_map_api=indonesia, vn_map_api=vietnam,
            state_path=state_path,
        )

    @classmethod
    def demo_at(cls, port: int, ui_path: Path | None = None) -> WebSettings:
        return cls(
            origin=f"http://127.0.0.1:{port}",
            workspace_id="TDEMO",
            api_url="https://demo.invalid",
            api_token="demo",
            ui_path=(ui_path or _DEFAULT_UI_PATH).resolve(),
            demo=True,
        )


def _api_settings(prefix: str, *, overseas: bool) -> MapApiSettings:
    url = _checked_origin(_required(f"{prefix}_URL"), local_http=not overseas)

    def tls_file(key: str) -> Path | None:
        value = os.environ.get(f"{prefix}_{key}", "").strip()
        if not value:
            return None
        path = Path(value)
        if not url.startswith("https://") or not path.is_absolute() or not path.is_file():
            raise ValueError(f"{prefix}_{key}의 HTTPS 주소와 인증서 경로를 확인해 주세요.")
        return path

    return MapApiSettings(
        url, _required(f"{prefix}_TOKEN", _API_TOKEN), tls_file("CA_FILE"),
        tls_file("CLIENT_PEM_FILE") if overseas else None,
    )


def _required(name: str, pattern: re.Pattern[str] | None = None) -> str:
    value = os.environ.get(name, "").strip()
    if not value or (pattern is not None and not pattern.fullmatch(value)):
        raise ValueError(f"{name} 설정을 확인해 주세요.")
    return value


def _checked_origin(value: str, *, local_http: bool) -> str:
    try:
        parts = urlsplit(value.strip())
        # 원천은 HTTPS, 또는 개발 시 loopback HTTP만 허용한다.
        allowed_protocol = parts.scheme == "https" or (
            local_http and parts.scheme == "http" and parts.hostname in _LOCAL_HOSTS
        )
        if (
            not allowed_protocol or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.path not in {"", "/"}
            or parts.query or parts.fragment or re.search(r"[\s\\]", parts.netloc)
        ):
            raise ValueError
        port = parts.port
        if port == (443 if parts.scheme == "https" else 80):
            port = None
        host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
        return f"{parts.scheme}://{host}" + (f":{port}" if port is not None else "")
    except ValueError:
        raise ValueError("박서 웹과 회사 API의 주소 설정을 확인해 주세요.") from None
