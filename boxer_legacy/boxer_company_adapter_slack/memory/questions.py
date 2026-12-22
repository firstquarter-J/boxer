"""슬랙을 다시 읽지 않고 저장된 기억으로 답할 대화 질문을 판정한다."""

from __future__ import annotations

import re

from boxer_company.memory.conversation_count import parse_conversation_count_query
from boxer_company.memory.live_query import wants_stored_history_sources
from boxer_company.team.aliases import matches_team_member_alias


def is_stored_conversation_question(question: str, current_ts: str) -> bool:
    from boxer_company.team.context import TEAM_MEMBER_PROFILES

    # 표시명은 신뢰하지 않고 API와 같은 멘션 ID·등록 별칭 경계로 사람 대상을 고른다.
    mentioned = set(re.findall(r"<@([A-Z0-9]+)(?:\|[^<>]+)?>", question))
    alias_question = re.sub(r"<@[^<>]*>", " ", question)
    for profile in TEAM_MEMBER_PROFILES:
        aliases = (str(profile.get("name") or ""), *profile.get("aliases", ()))
        if matches_team_member_alias(alias_question, aliases):
            mentioned.add(str(profile.get("user_id") or ""))
    # 집계와 과거 대화 질문은 저장 DB만 사용하고 현재 스레드 원문도 새로 읽지 않는다.
    return (parse_conversation_count_query(question, current_ts) is not None
            or wants_stored_history_sources(question, tuple(mentioned - {""})))
