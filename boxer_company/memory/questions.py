"""슬랙을 다시 읽지 않고 저장된 기억으로 답할 대화 질문을 판정한다."""

from __future__ import annotations

import re

from boxer_company.memory.conversation_count import parse_conversation_count_query
from boxer_company.memory.live_query import wants_stored_history_sources
from boxer_company.team.aliases import matches_team_member_alias


def mentioned_user_ids(question: str) -> tuple[str, ...]:
    """표시명은 제외하고 슬랙 멘션 ID와 팀원 별칭으로만 대상을 확정한다."""
    from boxer_company.team.context import TEAM_MEMBER_PROFILES

    mentioned = set(re.findall(r"<@([A-Z0-9]+)(?:\|[^<>]+)?>", question))
    alias_question = re.sub(r"<@[^<>]*>", " ", question)
    for profile in TEAM_MEMBER_PROFILES:
        aliases = (str(profile.get("name") or ""), *profile.get("aliases", ()))
        if matches_team_member_alias(alias_question, aliases):
            mentioned.add(str(profile.get("user_id") or ""))
    return tuple(sorted(mentioned - {""}))


def is_stored_conversation_question(question: str, current_ts: str) -> bool:
    """슬랙과 API가 같은 질문에서 스레드 원문 조회와 계획 모델 호출을 모두 생략한다."""
    # 집계 의도는 대상의 유효성과 별개다. 실제 사용자와 권한은 API에서 확인한다.
    return parse_conversation_count_query(question, current_ts) is not None or wants_stored_history_sources(
        question, mentioned_user_ids(question),
    )
