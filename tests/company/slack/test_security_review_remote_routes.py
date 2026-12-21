from __future__ import annotations

import logging
from typing import Any

from boxer_adapter_slack.events.text import _extract_question
from boxer_company_adapter_slack.dispatch.security_review import (
    SecurityReviewMessageContext,
    SecurityReviewRoutesContext,
    _handle_security_review_bot_message,
    _handle_security_review_request,
)


class _FailingApiClient:
    def answer(self, request: Any, *, route_group: str) -> Any:
        del request, route_group
        raise RuntimeError("raw secret must not escape")


class _FakeSlackClient:
    def __init__(self, *, fail_post: bool = False) -> None:
        self.posts: list[dict[str, Any]] = []
        self.fail_post = fail_post

    def auth_test(self) -> dict[str, str]:
        return {"user_id": "UBOXER"}

    def users_info(self, *, user: str) -> dict[str, Any]:
        return {
            "user": {
                "id": user,
                "is_bot": True,
                "name": "buddy",
                "profile": {
                    "bot_id": "BBUDDY",
                    "api_app_id": "ABUDDY",
                    "display_name": "buddy",
                },
            }
        }

    def chat_postMessage(self, **kwargs: Any) -> dict[str, str]:
        if self.fail_post:
            raise RuntimeError("slack unavailable")
        self.posts.append(kwargs)
        return {"ts": f"10.{len(self.posts)}"}


def _mention_payload(raw_text: str) -> dict[str, Any]:
    return {
        "raw_text": raw_text,
        "text": raw_text.lower(),
        "question": _extract_question(raw_text, bot_user_id="UBOXER"),
        "user_id": "UHYUN",
        "workspace_id": "T1",
        "channel_id": "C1",
        "current_ts": "1.1",
        "thread_ts": "1.0",
        "request_log": {"request_key": "slack:T1:C1:1.1"},
    }


def _bot_payload(text: str, index: int, *, other: bool = False) -> dict[str, Any]:
    return {
        "raw_text": text,
        "text": text.lower(),
        "user_id": None,
        "bot_user_id": "UOTHER" if other else "UBUDDY",
        "workspace_id": "T1",
        "channel_id": "C1",
        "current_ts": f"2.{index}",
        "thread_ts": "1.0",
        "subtype": "bot_message",
        "bot_id": "BOTHER" if other else "BBUDDY",
        "bot_name": "other" if other else "buddy",
        "app_id": "AOTHER" if other else "ABUDDY",
        "request_log": {"request_key": f"slack:T1:C1:2.{index}"},
    }


def _logger() -> logging.Logger:
    logger = logging.getLogger(f"{__name__}.silent")
    logger.disabled = True
    return logger


def test_review_question_cannot_start_or_close_a_session() -> None:
    # 시작은 봇 메시지를 보내고, 요약은 진행 중인 세션을 종료한다.
    for text in ("<@UBUDDY> 보안성 검토 어떻게 해?", "보안검토 요약하지마", "<@UBUDDY> <@UOTHER> 보안성 검토해"):
        payload = _mention_payload(f"<@UBOXER> {text}")
        assert not _handle_security_review_request(SecurityReviewRoutesContext(
            question=payload["question"], payload=payload, user_id="UHYUN", channel_id="C1",
            thread_ts="1.0", reply=lambda *_args, **_kwargs: None,
            client=_FakeSlackClient(), logger=_logger(),
        ))


def test_remote_api_failure_never_starts_local_fallback() -> None:
    slack_client = _FakeSlackClient()
    replies: list[str] = []
    payload = _mention_payload("<@UBOXER> <@UBUDDY> 보안성 검토해")

    handled = _handle_security_review_request(
        SecurityReviewRoutesContext(
            question=payload["question"],
            payload=payload,  # type: ignore[arg-type]
            user_id="UHYUN",
            channel_id="C1",
            thread_ts="1.0",
            reply=lambda text, **kwargs: replies.append(text),
            client=slack_client,
            logger=_logger(),
            api_client=_FailingApiClient(),  # type: ignore[arg-type]
        )
    )

    assert handled
    assert slack_client.posts == []
    assert "local로 실행하지 않고" in replies[0]

    leaked_payload = _bot_payload("token=must-not-persist", 7)
    handled_message = _handle_security_review_bot_message(
        SecurityReviewMessageContext(
            payload=leaked_payload,  # type: ignore[arg-type]
            reply=lambda *args, **kwargs: None,
            client=slack_client,
            logger=_logger(),
            api_client=_FailingApiClient(),  # type: ignore[arg-type]
        )
    )
    assert handled_message is False
    assert leaked_payload["request_log"]["skip_persist"] is True
