"""허용된 슬랙 채널의 멘션에 지정한 문서를 근거로 답하는 공개 앱."""

from __future__ import annotations

import logging
import os
import re
from collections.abc import Mapping
from html import escape
from pathlib import Path
from typing import Any

from slack_bolt import App

from boxer.answering import create_answer_engine_from_settings
from boxer.core import settings as core_settings
from boxer.retrieval import (
    KnowledgeDocument,
    KnowledgeSource,
    MarkdownKnowledgeSource,
    NotionKnowledgeSource,
)
from boxer.retrieval.document_qa import answer_knowledge_question
from boxer_adapter_slack.events.contracts import MentionPayload, SlackReplyFn
from boxer_adapter_slack.events.handlers import create_slack_app
from boxer_adapter_slack.events.request_log import set_request_log_skip_persist


def _load_source(env: Mapping[str, str]) -> KnowledgeSource:
    source = env.get("BOXER_SLACK_KNOWLEDGE_SOURCE", "").strip().lower()
    if source == "markdown":
        # 문서 디렉터리를 생략했을 때 현재 작업 폴더가 노출되는 것을 막는다.
        root = env.get("BOXER_SLACK_MARKDOWN_ROOT", "").strip()
        if not root or not Path(root).expanduser().is_dir():
            raise ValueError("BOXER_SLACK_MARKDOWN_ROOT에 문서 디렉터리를 지정해 주세요.")
        return MarkdownKnowledgeSource(root)
    if source == "notion":
        page_ids = [
            value.strip().replace("-", "").lower()
            for value in env.get("BOXER_SLACK_NOTION_PAGE_IDS", "").split(",")
        ]
        if not all(re.fullmatch(r"[0-9a-f]{32}", page_id) for page_id in page_ids):
            raise ValueError("BOXER_SLACK_NOTION_PAGE_IDS에 조회할 페이지 ID를 지정해 주세요.")
        if not core_settings.NOTION_TOKEN_PERSONAL:
            raise ValueError("NOTION_TOKEN_PERSONAL에 노션 접근 토큰을 설정해 주세요.")
        return NotionKnowledgeSource(list(dict.fromkeys(page_ids)))
    raise ValueError("BOXER_SLACK_KNOWLEDGE_SOURCE에 markdown 또는 notion을 지정해 주세요.")


def _send_answer(reply: SlackReplyFn, text: str, sources: tuple[KnowledgeDocument, ...]) -> None:
    # 문서와 모델의 텍스트는 plain_text로 보내고, 확인된 노션 페이지 ID만 링크로 조립한다.
    body = text.strip()[:3000]
    blocks: list[dict[str, Any]] = [
        {"type": "section", "text": {"type": "plain_text", "text": body}},
    ]
    references = []
    for document in sources:
        title = " ".join(document.title.split())[:150]
        page_id = document.metadata.get("pageId", "").replace("-", "")
        if document.source_type == "notion" and re.fullmatch(r"[0-9a-fA-F]{32}", page_id):
            url = f"https://www.notion.so/{page_id}"
            elements = [
                {"type": "plain_text", "text": f"출처  {title}"},
                {"type": "mrkdwn", "text": f"<{url}|노션에서 열기>", "verbatim": True},
            ]
            references.append(f"{title} ({url})")
        else:
            # 마크다운 파일의 위치는 허용 루트 안의 상대 경로다. 원격 URL은 그대로 표시하지 않는다.
            location = " ".join(document.source_uri.split())[:180] if document.source_type == "markdown" else ""
            reference = f"{title} ({location})" if location else title
            elements = [{"type": "plain_text", "text": f"출처  {reference}"}]
            references.append(reference)
        blocks.append({"type": "context", "elements": elements})
    # 알림, 접근성용 본문에도 같은 출처를 제공하고 슬랙 특수 멘션은 이스케이프한다.
    fallback = body + "\n\n출처\n" + "\n".join(references)
    reply(escape(fallback, quote=False), mention_user=False, blocks=blocks)


def create_app() -> App:
    # 허용 채널을 먼저 확정하고, 멘션을 받을 때마다 원래 이벤트의 채널을 검사한다.
    channels = frozenset(
        item.strip() for item in os.getenv("BOXER_SLACK_ALLOWED_CHANNEL_IDS", "").split(",")
    )
    if not all(re.fullmatch(r"[CGD][A-Z0-9]+", channel) for channel in channels):
        raise ValueError("BOXER_SLACK_ALLOWED_CHANNEL_IDS에 허용할 슬랙 채널 ID를 지정해 주세요.")
    source = _load_source(os.environ)
    engine = create_answer_engine_from_settings()

    def handle_mention(payload: MentionPayload, reply: SlackReplyFn, _client: Any, logger: logging.Logger) -> None:
        # 공통 요청 로그의 본문 저장을 건너뛰어 질문, 문서 본문을 추가 보관하지 않는다.
        set_request_log_skip_persist(payload)
        if payload.get("is_bot") or not payload.get("user_id"):
            return
        if payload["channel_id"] not in channels:
            reply("이 채널에서는 문서를 조회할 수 없습니다.", mention_user=False)
            return
        question = payload["question"].strip()
        if not question:
            reply("문서에서 확인할 내용을 입력해 주세요.")
            return
        try:
            answer = answer_knowledge_question(question, source=source, engine=engine)
        except Exception as exc:
            # 원격 오류에 포함될 수 있는 토큰, 페이지 경로와 응답 본문을 로그로 내보내지 않는다.
            logger.warning("Knowledge lookup failed error_type=%s", type(exc).__name__)
            reply("문서를 조회할 수 없습니다. 잠시 후 다시 시도해 주세요.")
            return
        if not answer.text or not answer.sources:
            reply("설정된 문서에서 질문에 대한 근거를 찾지 못했습니다.")
            return
        _send_answer(reply, answer.text, answer.sources)

    return create_slack_app(handle_mention)
