from __future__ import annotations

from dataclasses import dataclass, field
import secrets
import time


LOGIN_TTL_SECONDS = 300
SESSION_TTL_SECONDS = 8 * 3600
CONVERSATION_TTL_SECONDS = 900


@dataclass(frozen=True, slots=True)
class LoginAttempt:
    state: str
    nonce: str
    expires_at: float


@dataclass(slots=True)
class Conversation:
    device_seq: int | None
    snapshot_id: str | None
    expires_at: float
    next_sequence: int = 1
    active: bool = False


@dataclass(slots=True)
class WebSession:
    user_id: str
    display_name: str
    expires_at: float
    csrf: str = field(default_factory=secrets.token_urlsafe)
    conversations: dict[str, Conversation] = field(default_factory=dict)

    def conversation(self, conversation_id: str) -> Conversation | None:
        self.prune_conversations()
        return self.conversations.get(conversation_id)

    def prune_conversations(self) -> None:
        now = time.monotonic()
        for key in tuple(self.conversations):
            if self.conversations[key].expires_at <= now:
                del self.conversations[key]


class Sessions:
    """단일 웹 프로세스가 로그인 요청, 세션과 대화 소유권을 보관한다."""

    def __init__(self) -> None:
        self.sessions: dict[str, WebSession] = {}
        self.logins: dict[str, LoginAttempt] = {}

    def new_login(self, previous: str) -> tuple[str, LoginAttempt]:
        self._prune()
        self.logins.pop(previous, None)
        if len(self.logins) >= 512:
            raise OverflowError
        key = secrets.token_urlsafe()
        entry = LoginAttempt(
            state=secrets.token_urlsafe(),
            nonce=secrets.token_urlsafe(),
            expires_at=time.monotonic() + LOGIN_TTL_SECONDS,
        )
        self.logins[key] = entry
        return key, entry

    def consume_login(self, key: str) -> LoginAttempt | None:
        entry = self.logins.pop(key, None)
        return entry if entry and entry.expires_at > time.monotonic() else None

    def new_session(self, user_id: str, display_name: str) -> tuple[str, WebSession]:
        self._prune()
        if len(self.sessions) >= 512:
            raise OverflowError
        key = secrets.token_urlsafe()
        session = WebSession(user_id, display_name, time.monotonic() + SESSION_TTL_SECONDS)
        self.sessions[key] = session
        return key, session

    def current(self, key: str) -> WebSession | None:
        entry = self.sessions.get(key)
        if entry is not None and entry.expires_at <= time.monotonic():
            self.sessions.pop(key)
            return None
        return entry

    def _prune(self) -> None:
        now = time.monotonic()
        for storage in (self.logins, self.sessions):
            for key in tuple(storage):
                if storage[key].expires_at <= now:
                    del storage[key]
