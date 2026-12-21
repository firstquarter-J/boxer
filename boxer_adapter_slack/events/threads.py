import logging
from typing import Any

from boxer.context.entries import ContextEntry
from boxer.context.windowing import _limit_context_entries, _render_context_text
from boxer.core import settings as s
from boxer_adapter_slack.events.text import _safe_float


def _normalize_slack_context_entries(
    messages: list[dict[str, Any]],
    *,
    current_ts: str | None,
) -> list[ContextEntry]:
    filtered: list[ContextEntry] = []
    current_ts_float = _safe_float(current_ts or "")
    for msg in messages:
        if not isinstance(msg, dict):
            continue
        msg_ts = _safe_float(msg.get("ts") or "")
        if current_ts and msg_ts >= current_ts_float:
            continue
        user = str(msg.get("user") or "unknown").strip() or "unknown"
        text = str(msg.get("text") or "").strip()
        if not text:
            continue
        filtered.append(
            {
                "kind": "message",
                "source": "slack",
                "author_id": user,
                "text": text,
                "created_at": str(msg.get("ts") or "").strip() or None,
            }
        )
    return filtered


def _load_slack_thread_context(
    client: Any,
    logger: logging.Logger,
    channel_id: str,
    thread_ts: str | None,
    current_ts: str | None,
) -> str:
    normalized_entries = load_slack_thread_context_entries(
        client,
        logger,
        channel_id,
        thread_ts,
        current_ts,
    )
    return _render_context_text(
        normalized_entries,
        max_chars=max(1, s.THREAD_CONTEXT_MAX_CHARS),
    )


def load_slack_thread_context_entries(
    client: Any,
    logger: logging.Logger,
    channel_id: str,
    thread_ts: str | None,
    current_ts: str | None,
    *,
    root_window: tuple[int, int] | None = None,
) -> list[ContextEntry]:
    """최근 발화를 반환한다. 원글이 필요하면 전송 한도(메시지 수, 본문 글자 수)를 받는다."""
    if not channel_id or not thread_ts:
        return []

    try:
        replies = client.conversations_replies(
            channel=channel_id,
            ts=thread_ts,
            limit=max(1, s.THREAD_CONTEXT_FETCH_LIMIT),
            inclusive=True,
        )
    except Exception:
        logger.exception("Failed to fetch Slack thread context")
        return []

    messages = replies.get("messages") or []
    if not isinstance(messages, list):
        return []

    entries = _normalize_slack_context_entries(messages, current_ts=current_ts)
    root = entries[0] if entries and entries[0].get("created_at") == thread_ts else None
    # 다음 페이지에 정정이나 취소가 있을 수 있다. 현재 발화까지 도달하지 못했다면
    # 첫 페이지의 마지막 답글을 직전 발화로 사용하지 않는다. 추가 호출은 하지 않는다.
    metadata = replies.get("response_metadata") or {}
    more = replies.get("has_more") or (isinstance(metadata, dict) and metadata.get("next_cursor"))
    if current_ts and more and not any(
        isinstance(message, dict) and message.get("ts") == current_ts for message in messages
    ):
        if root_window and root and len(root["text"]) <= root_window[1]:
            # 문맥에 공백이 있는 원글은 작성자의 직전 발화가 아닌 스레드 식별에만 쓴다.
            return [{**root, "author_id": None}]
        return []

    limit = max(1, s.THREAD_CONTEXT_MAX_MESSAGES)
    if root_window and root and len(entries) > 1:
        # 같은 응답에서 정확한 원글과 최신 답글을 온전히 담을 수 있을 때만
        # 원글 한 자리를 예약한다. 중간 답글을 건너뛰며 과거 대화를 복원하지 않는다.
        max_entries, max_chars = root_window
        limit = min(limit, max_entries)
        remaining = max_chars - len(root["text"])
        if limit >= 2 and len(entries[-1]["text"]) <= remaining:
            recent: list[ContextEntry] = []
            for entry in reversed(entries[1:]):
                if len(recent) == limit - 1 or len(entry["text"]) > remaining:
                    root = {**root, "author_id": None}
                    break
                recent.append(entry)
                remaining -= len(entry["text"])
            return [root, *reversed(recent)]
    return _limit_context_entries(entries, limit)


__all__ = ["load_slack_thread_context_entries"]
