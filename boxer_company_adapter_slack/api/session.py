"""회사 API 전송에서 한 스레드의 연결만 재사용한다."""

import threading
from typing import Any

import requests


class CompanyApiSessions:
    def __init__(self, session: Any = None, *, use_environment: bool) -> None:
        self._session = session
        self._local = threading.local()
        self._use_environment = use_environment

    def current(self) -> Any:
        if self._session is not None:
            return self._session
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            # 호출자가 기존에 환경 프록시를 차단한 전송만 직접 연결한다.
            if not self._use_environment:
                session.trust_env = False
            self._local.session = session
        return session
