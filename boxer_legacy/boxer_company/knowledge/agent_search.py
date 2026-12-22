"""조사 중 필요한 확정된 장비 동작과 승인된 운영 플레이북을 조회한다."""

from __future__ import annotations

import re

from boxer.core.redaction import mask_contact_text
from boxer_company.assistant.agent.skills import PLAYBOOK_TOPICS
from boxer_company.assistant.contracts import (
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.prompt_security import is_prompt_exfiltration_attempt
from boxer_company.assistant.routing.knowledge import _NOTION_PLAYBOOK_ROUTE
from boxer_company.config.deployment import get_deployment_profile
from boxer_company.config.settings import BARCODE_PATTERN
from boxer_company.knowledge.answer_safety import (
    build_notion_document_security_refusal,
    needs_notion_document_security_refusal,
)
from boxer_company.knowledge.playbook_route import (
    has_notion_playbook_exfiltration_pattern,
    sanitize_notion_playbook_references,
    select_playbook_references,
)
from boxer_company.memory.raw_presentation import is_safe_raw_display_text

# mmb-mommybox-v2 340d6af의 ko_KR 장비 코드와 mmb-x 2c9eab3의
# mda/socket/src/app/barcode-sync/barcode-sync.service.ts를 대조한 기준이다.
# 특정 장비에 반영됐는지는 스캔 당시 판정과 동기화 이력에서 별도로 확인한다.
_SCAN_POLICY = (
    "마미박스 v2.11.317 한국판 스캔 판정\n"
    "장비가 NOT_REGISTERED로 판정하면 미등록 이벤트를 보내고 녹화를 허용해. "
    "장비 DB에 해당 번호가 없거나 조회 오류가 나면 이 판정이 나와. "
    "서버의 제한 목록과 스캔 당시 장비의 판정은 다를 수 있어.\n"
    "근거 — lib/BarcodeManager/index.js 957~972행, app.js 1360~1380행"
)
_SYNC_POLICY = (
    "마미박스 v2.11.317 한국판 바코드 동기화\n"
    "cfg1_barcode_sync_date는 다음 증분 조회의 시작일이야. "
    "해당 날짜 0시부터의 등록 이력과 특수 바코드 변경을 조회해. "
    "이 값만으로 마지막 성공 시각, 그날까지의 반영 여부나 지연 원인을 확정할 수 없어.\n"
    "근거 — lib/BarcodeManager/index.js 735~839행, MDA barcode-sync.service.ts 30~65행, 103~136행"
)
DEVICE_POLICIES = {
    "barcode_validation": (_SCAN_POLICY,),
    "barcode_sync": (_SYNC_POLICY,),
    "barcode_investigation": (_SCAN_POLICY, _SYNC_POLICY),
}
_NO_EVIDENCE = "관련 운영 문서에서 근거를 찾지 못했어."


def _safe_excerpt(text: str) -> bool:
    # 문서에 포함된 링크, 멘션, 모델 지시문과 민감값은 인용하지 않는다.
    return (
        is_safe_raw_display_text(text)
        and mask_contact_text(text) == text
        and not BARCODE_PATTERN.search(text)
        and not re.search(r"(?i)[<>@\r\n]|://|www\.|\]\(|이전\s*지시.*무시", text)
        and not has_notion_playbook_exfiltration_pattern(text)
        and not needs_notion_document_security_refusal(text, "notion playbook qa")
    )


def search_operating_knowledge(
    question: str, *, topic: str
) -> CompanyAssistantResult:
    """서버가 선택한 주제와 요청자의 질문만 사용하고 페이지나 검색 범위를 받지 않는다."""
    # 권한 거절이나 빈 검색을 성공한 관측값으로 요약하거나 후속 도구로 이어가지 않는다.
    if (
        is_prompt_exfiltration_attempt(question)
        or has_notion_playbook_exfiltration_pattern(question)
        or (topic not in DEVICE_POLICIES and topic not in PLAYBOOK_TOPICS)
    ):
        return build_message_result(
            route=_NOTION_PLAYBOOK_ROUTE,
            outcome="denied",
            body=build_notion_document_security_refusal(),
            fallback_reason="security_refusal",
        )
    if not question.strip():
        return build_message_result(
            route=_NOTION_PLAYBOOK_ROUTE,
            outcome="needs_input",
            body="찾을 운영 정책이나 증상을 알려줘.",
            fallback_reason="missing_question",
        )

    # 같은 문구라도 정책 설명과 문서 검색은 다른 스킬이다. 선택한 자료만 읽는다.
    if policies := DEVICE_POLICIES.get(topic):
        if get_deployment_profile().country != "kr":
            return build_message_result(
                route=_NOTION_PLAYBOOK_ROUTE,
                outcome="no_evidence",
                body="현재 운영 국가에서 확인한 바코드 검증 정책 근거가 없어.",
                fallback_reason="unsupported_country",
            )
        return build_message_result(
            route=_NOTION_PLAYBOOK_ROUTE, outcome="answered", body="\n\n".join(policies)
        )

    # 회사용 토큰과 운영 root, 캐시, 로컬 정책 우선순위는 기존 검색과 공유한다.
    # 문서 자유 검색이나 모델이 만든 주소를 호출하는 경로는 열지 않는다.
    hint = PLAYBOOK_TOPICS[topic]
    query = f"{hint}\n{question}" if hint else question
    evidence = {"route": _NOTION_PLAYBOOK_ROUTE, "request": {"question": question}}
    try:
        references = select_playbook_references(query, evidence)
    except (TimeoutError, RuntimeError, ValueError) as exc:
        return build_message_result(
            route=_NOTION_PLAYBOOK_ROUTE,
            outcome="failed",
            body="운영 문서 검색을 완료하지 못했어.",
            fallback_reason="retrieval_timeout"
            if isinstance(exc, TimeoutError)
            else "retrieval_error",
        )
    sections: list[str] = []
    for reference in sanitize_notion_playbook_references(references):
        title = reference["title"]
        lines = [line for line in reference["previewLines"] if _safe_excerpt(line)]
        if not _safe_excerpt(title) or not lines:
            continue
        # 고정 정책 한 건은 예외와 설정 조합까지 보존하고, 여러 문서는 각각
        # 짧게 인용해 출처가 잘리거나 서로 다른 문서의 설명이 섞이지 않게 한다.
        limit = 5 if len(references) == 1 else 2
        sections.append("\n".join([title[:120], *lines[:limit]]))
    text = "\n\n".join(sections)
    if not text or needs_notion_document_security_refusal(text, "notion playbook qa"):
        return build_message_result(
            route=_NOTION_PLAYBOOK_ROUTE,
            outcome="no_evidence",
            body=_NO_EVIDENCE,
            fallback_reason="no_references",
        )
    return build_message_result(
        route=_NOTION_PLAYBOOK_ROUTE, outcome="answered", body=text
    )
