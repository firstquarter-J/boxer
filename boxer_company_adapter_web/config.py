from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit

WORKSPACE_ID = re.compile(r"T[A-Z0-9]{2,254}")
USER_ID = re.compile(r"[UW][A-Z0-9]{2,254}")
_DEFAULT_UI_PATH = Path(__file__).resolve().parent / "ui" / "dist"
_LOCAL_HOSTS = {"127.0.0.1", "::1", "localhost"}
_API_TOKEN = re.compile(r"[A-Za-z0-9._~+/=-]{32,512}")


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
        kr = _api_settings("BOXER_COMPANY_WEB_API", local_http=True)
        us_prefix = "BOXER_COMPANY_WEB_US_API"
        us = None
        # 미국 연결은 명시적으로 구성한 경우에만 연다. 한국용 토큰이나 원천을 공유하지 않는다.
        us_keys = ("URL", "TOKEN", "CA_FILE", "CLIENT_PEM_FILE")
        if any(os.environ.get(f"{us_prefix}_{key}", "").strip() for key in us_keys):
            us = _api_settings(us_prefix, local_http=False)
            if us.url == kr.url or us.token == kr.token:
                raise ValueError("한국과 미국의 API 주소와 인증 정보를 분리해 주세요.")
        overseas = os.environ.get("BOXER_COMPANY_WEB_OVERSEAS_LOCATIONS_PATH", "").strip()
        if (us and not overseas) or (overseas and not Path(overseas).is_absolute()):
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
            us_map_api=us,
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


def _api_settings(prefix: str, *, local_http: bool) -> MapApiSettings:
    url = _checked_origin(_required(f"{prefix}_URL"), local_http=local_http)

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
        tls_file("CLIENT_PEM_FILE") if prefix == "BOXER_COMPANY_WEB_US_API" else None,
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
