"""일반 슬랙 메시지와 봇 스레드 리플라이를 처리한다."""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from boxer.context.entries import ContextEntry
from boxer_adapter_slack.events.contracts import MentionHandler, MessageHandler
from boxer_adapter_slack.events.request_log import (
    _set_request_log_route,
    _set_request_log_status,
)
from boxer_company_adapter_slack.api.client import (
    CompanyApiContractError,
    CompanyAssistantApiClient,
)
from boxer_company_adapter_slack.dispatch.access import (
    BASE_ACCESS_DENIED_REPLY,
    SlackBaseAccessRuntime,
)
from boxer_company_adapter_slack.dispatch.assistant_bridge import (
    build_company_assistant_request,
)
from boxer_company_adapter_slack.dispatch.security_review import (
    SecurityReviewMessageContext,
    _handle_security_review_bot_message,
)
from boxer_company_adapter_slack.dispatch.team_chat import (
    is_human_fun_trigger,
)
from boxer_company_adapter_slack.memory.questions import is_stored_conversation_question


def build_message_handler(
    *,
    company_api_client: CompanyAssistantApiClient,
    base_access_runtime: SlackBaseAccessRuntime,
    handle_mention: MentionHandler,
    handle_fun_message: Callable[..., None],
) -> MessageHandler:
    """비멘션 이벤트의 보안 검토, 기억 질문과 팀 대화 응답을 연결한다."""

    def _remote_fun_reply(
        payload: Any,
        raw_text: str,
        thread_context: str,
        speaker_user_id: str,
    ) -> tuple[str, str, bool]:
        if speaker_user_id != str(
            payload.get("user_id") or ""
        ).strip():
            raise CompanyApiContractError(
                "company_api_fun_actor_invalid"
            )
        request_payload = dict(payload)
        request_payload["question"] = raw_text
        request = build_company_assistant_request(
            request_payload,
            metadata={"team_fun_context": thread_context},
        )
        result = company_api_client.answer(
            request,
            route_group="fun",
        )
        valid_message = bool(
            len(result.messages) == 1
            and not result.sources
            and result.messages[0].delivery_scope == "conversation"
            and not result.messages[0].private_links
            and str(result.messages[0].body or "").strip()
        )
        if result.route != "company_team_fun" or not valid_message:
            raise CompanyApiContractError(
                "company_api_fun_result_invalid"
            )
        body = str(result.messages[0].body or "").strip()
        if result.outcome == "answered" and isinstance(
            result.used_llm,
            bool,
        ):
            return body, "company_api", True
        if (
            result.outcome == "denied"
            and result.fallback_reason == "prompt_security"
            and result.used_llm is False
        ):
            return body, "company_api_prompt_security", False
        raise CompanyApiContractError(
            "company_api_fun_result_invalid"
        )

    def _remote_fortune_reply(
        payload: Any,
        raw_text: str,
        thread_root_text: str,
        speaker_user_id: str,
    ) -> str | None:
        expected_actor = str(
            payload.get("user_id")
            or payload.get("bot_user_id")
            or payload.get("bot_id")
            or payload.get("app_id")
            or ""
        ).strip()
        if not speaker_user_id or speaker_user_id != expected_actor:
            raise CompanyApiContractError(
                "company_api_fun_actor_invalid"
            )
        request_payload = dict(payload)
        request_payload["question"] = raw_text
        request_payload["user_id"] = speaker_user_id
        context_entries: tuple[ContextEntry, ...] = (
            (
                {
                    "kind": "message",
                    "source": "slack",
                    "text": thread_root_text,
                },
            )
            if thread_root_text
            else ()
        )
        result = company_api_client.answer(
            build_company_assistant_request(
                request_payload,
                context_entries=context_entries,
            ),
            route_group="fun",
        )
        if (
            result.route == "unhandled"
            and result.outcome == "no_evidence"
            and not result.used_llm
            and result.fallback_reason == "no_matching_route"
        ):
            return None
        if (
            result.route != "company_daily_fortune"
            or result.outcome != "answered"
            or result.used_llm
            or result.fallback_reason is not None
            or len(result.messages) != 1
            or result.sources
            or result.messages[0].delivery_scope != "conversation"
            or result.messages[0].mention_actor
            or result.messages[0].private_links
        ):
            raise CompanyApiContractError(
                "company_api_fortune_result_invalid"
            )
        body = str(result.messages[0].body or "").strip()
        if not body:
            raise CompanyApiContractError(
                "company_api_fortune_result_invalid"
            )
        return body

    def _handle_company_message(
        payload: Any,
        reply: Any,
        client: Any,
        logger: logging.Logger,
    ) -> None:
        if _handle_security_review_bot_message(
            SecurityReviewMessageContext(
                payload=payload,
                reply=reply,
                client=client,
                logger=logger,
                api_client=company_api_client,
            )
        ):
            return
        if is_human_fun_trigger(
            payload
        ) and not base_access_runtime.is_allowed(
            payload.get("workspace_id"),
            payload.get("user_id"),
        ):
            _set_request_log_route(payload, "base_access")
            _set_request_log_status(payload, "denied")
            reply(BASE_ACCESS_DENIED_REPLY, thread=True)
            return
        if is_human_fun_trigger(payload) and is_stored_conversation_question(
                str(payload.get("raw_text") or ""), str(payload.get("current_ts") or "")):
            # fun 호출어가 있어도 대화 기록 질문은 fun의 Slack 스레드 수집 전에 DB 경로로 보낸다.
            request_payload = dict(payload)
            request_payload["question"] = str(payload.get("raw_text") or "").strip()
            request_payload["text"] = request_payload["question"]

            def reply_stored(text: str, **_kwargs: Any) -> None:
                reply(text, thread=True)

            handle_mention(request_payload, reply_stored, client, logger)
            return
        handle_fun_message(
            payload,
            reply,
            client,
            logger,
            remote_reply_generator=(
                lambda raw_text, thread_context, speaker_user_id: (
                    _remote_fun_reply(
                        payload,
                        raw_text,
                        thread_context,
                        speaker_user_id,
                    )
                )
            ),
            remote_fortune_reply_generator=(
                lambda raw_text, thread_root_text, speaker_user_id: (
                    _remote_fortune_reply(
                        payload,
                        raw_text,
                        thread_root_text,
                        speaker_user_id,
                    )
                )
            ),
        )

    return _handle_company_message
