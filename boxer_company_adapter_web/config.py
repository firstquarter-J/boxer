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
        api_url = _checked_origin(os.environ.get("BOXER_COMPANY_WEB_API_URL", ""), local_http=True)
        ca_value = os.environ.get("BOXER_COMPANY_WEB_API_CA_FILE", "").strip()
        ca_file = Path(ca_value) if ca_value else None
        if ca_file is not None and (
            not api_url.startswith("https://") or not ca_file.is_absolute() or not ca_file.is_file()
        ):
            raise ValueError("회사 API의 HTTPS 주소와 CA 인증서 경로를 확인해 주세요.")
        overseas = os.environ.get("BOXER_COMPANY_WEB_OVERSEAS_LOCATIONS_PATH", "").strip()
        if overseas and not Path(overseas).is_absolute():
            raise ValueError("해외 병원 위치 DB의 절대 경로가 필요합니다.")
        return cls(
            overseas_locations_path=Path(overseas) if overseas else None,
            origin=_checked_origin(os.environ.get("BOXER_COMPANY_WEB_ORIGIN", ""), local_http=False),
            workspace_id=_required("BOXER_COMPANY_WEB_WORKSPACE_ID", WORKSPACE_ID),
            ui_path=Path(os.environ.get("BOXER_COMPANY_WEB_UI_PATH", str(_DEFAULT_UI_PATH))).resolve(),
            client_id=_required("BOXER_COMPANY_WEB_CLIENT_ID", re.compile(r"[0-9]+\.[0-9]+")),
            client_secret=_required("BOXER_COMPANY_WEB_CLIENT_SECRET"),
            api_url=api_url,
            api_token=_required("BOXER_COMPANY_WEB_API_TOKEN", re.compile(r"[A-Za-z0-9._~+/=-]{32,512}")),
            api_ca_file=ca_file,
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
