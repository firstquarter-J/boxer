"""조사 중 필요한 확정된 장비 동작과 승인된 운영 플레이북을 조회한다."""

from __future__ import annotations

from functools import partial

from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import PLAYBOOK_TOPICS
from boxer_company.assistant.prompt_security import is_prompt_exfiltration_attempt
from boxer_company.assistant.routing.knowledge import _NOTION_PLAYBOOK_ROUTE
from boxer_company.config.deployment import get_deployment_profile
from boxer_company.knowledge.answer_safety import (
    build_notion_document_security_refusal,
    is_safe_agent_text,
    needs_notion_document_security_refusal,
)
from boxer_company.knowledge.playbook_route import (
    has_notion_playbook_exfiltration_pattern,
    sanitize_notion_playbook_references,
    select_playbook_references,
)
from boxer_company.knowledge.playbooks import (
    _is_company_notion_configured,
    _select_notion_references,
)

# mmb-mommybox-v2 340d6af의 ko_KR 장비 코드와 mmb-x 2c9eab3의
# mda/socket/src/app/barcode-sync/barcode-sync.service.ts를 대조한 기준이다.
# 특정 장비에 반영됐는지는 스캔 당시 판정과 동기화 이력에서 별도로 확인한다.
_SCAN_POLICY = (
    "마미박스 v2.11.317 한국판 스캔 판정\n"
    "장비가 NOT_REGISTERED로 판정하면 미등록 이벤트를 보내고 녹화를 허용해. "
    "장비 DB에 해당 번호가 없거나 조회 오류가 나면 이 판정이 나와. "
    "서버의 제한 목록과 스캔 당시 장비의 판정은 다를 수 있어."
)
_SCAN_REFERENCE = "근거 — lib/BarcodeManager/index.js 957~972행, app.js 1360~1380행"
_SYNC_POLICY = (
    "마미박스 v2.11.317 한국판 바코드 동기화\n"
    "cfg1_barcode_sync_date는 다음 증분 조회의 시작일이야. "
    "해당 날짜 0시부터의 등록 이력과 특수 바코드 변경을 조회해. "
    "이 값만으로 마지막 성공 시각, 그날까지의 반영 여부나 지연 원인을 확정할 수 없어."
)
_SYNC_REFERENCE = "근거 — lib/BarcodeManager/index.js 735~839행, MDA barcode-sync.service.ts 30~65행, 103~136행"
# 제품의 역할과 전달 흐름은 장비 앱과 서비스 구현으로 확인한 사실이다.
# 문서 목차나 버전별 옵션이 제품 정의를 대신하지 않도록 근거를 분리한다.
# mmb-mommybox-v2 d171589 readme.md, mmb-x 22096ed uploader/README.md,
# box-api/README.md, hpa/client/src/shared/locales/ko/translation/ultrasound.ts
_MOMMYBOX_OVERVIEW = (
    "마미박스(MommyBox) — 병원 초음파 장비의 영상 출력을 입력받는 녹화 장비",
    "병원에서 산모의 바코드를 스캔해 초음파 영상과 연결하고, 녹화 영상과 캡처 이미지를 서버로 업로드",
    "산모는 연동된 초음파 영상을 마미톡 앱에서 시청",
)
VERIFIED_KNOWLEDGE = {
    "mommybox_overview": (_MOMMYBOX_OVERVIEW, ()),
    "barcode_validation": ((_SCAN_POLICY,), (_SCAN_REFERENCE,)),
    "barcode_sync": ((_SYNC_POLICY,), (_SYNC_REFERENCE,)),
    "barcode_investigation": ((_SCAN_POLICY, _SYNC_POLICY), (_SCAN_REFERENCE, _SYNC_REFERENCE)),
}
_NO_EVIDENCE = "관련 운영 문서에서 근거를 찾지 못했어."


def _safe_excerpt(text: str) -> bool:
    # 문서에 포함된 링크, 멘션, 모델 지시문과 민감값은 인용하지 않는다.
    return (
        is_safe_agent_text(text)
        and "\n" not in text and "\r" not in text
        and not has_notion_playbook_exfiltration_pattern(text)
    )


def search_operating_knowledge(
    question: str, *, topic: str
) -> SkillResult:
    """서버가 선택한 주제와 요청자의 질문만 사용하고 페이지나 검색 범위를 받지 않는다."""
    # 권한 거절이나 빈 검색을 성공한 관측값으로 요약하거나 후속 도구로 이어가지 않는다.
    if (
        is_prompt_exfiltration_attempt(question)
        or has_notion_playbook_exfiltration_pattern(question)
        or (topic not in VERIFIED_KNOWLEDGE and topic not in PLAYBOOK_TOPICS)
    ):
        return SkillResult(
            source="Notion",
            outcome="denied",
            notice=build_notion_document_security_refusal(),
            reason="security_refusal",
        )
    if not question.strip():
        return SkillResult(
            source="Notion",
            outcome="needs_input",
            notice="찾을 운영 정책이나 증상을 알려줘.",
            reason="missing_question",
        )

    # 제품과 정책의 적용 국가를 먼저 확인하고 선택한 자료만 읽는다.
    if facts := VERIFIED_KNOWLEDGE.get(topic):
        if get_deployment_profile().country != "kr":
            return SkillResult(
                source="implementation",
                outcome="no_evidence",
                notice="현재 운영 국가에서 확인한 제품이나 정책 근거가 없어.",
                reason="unsupported_country",
            )
        statements, references = facts
        # 소스 코드의 행 번호는 설명의 수치 근거가 아니다. 버전이 일치할 때 서버만 출처를 붙인다.
        return SkillResult(
            source="implementation", facts={"statements": list(statements)}, references=references,
        )

    # 회사용 토큰과 운영 root, 캐시, 로컬 정책 우선순위는 기존 검색과 공유한다.
    # 문서 자유 검색이나 모델이 만든 주소를 호출하는 경로는 열지 않는다.
    hint = PLAYBOOK_TOPICS[topic]
    query = f"{hint}\n{question}" if hint else question
    evidence = {"route": _NOTION_PLAYBOOK_ROUTE, "request": {"question": question}}
    try:
        references = select_playbook_references(
            query, evidence, lookup=partial(_select_notion_references, raise_on_error=True)
        )
        # 로컬 정책도 없고 원격 조회가 비활성인 경우 빈 검색을 근거로 삼지 않는다.
        if not references and not _is_company_notion_configured():
            return SkillResult(
                source="Notion",
                outcome="failed",
                notice="운영 문서 검색을 사용할 수 없어.",
                reason="notion_not_configured",
            )
    except (TimeoutError, RuntimeError, ValueError) as exc:
        return SkillResult(
            source="Notion",
            outcome="failed",
            notice="운영 문서 검색을 완료하지 못했어.",
            reason="retrieval_timeout"
            if isinstance(exc, TimeoutError)
            else "retrieval_error",
        )
    documents = []
    for reference in sanitize_notion_playbook_references(references):
        title = reference["title"]
        lines = [line for line in reference["previewLines"] if line != title and _safe_excerpt(line)]
        if not _safe_excerpt(title) or not lines:
            continue
        # 문서별로 검증된 발췌만 최종 답변의 근거로 보낸다. 목차와 제목은 중복하지 않는다.
        limit = 5 if len(references) == 1 else 2
        documents.append({"title": title[:120], "excerpts": lines[:limit]})
    text = "\n\n".join("\n".join([doc["title"], *doc["excerpts"]]) for doc in documents)
    if not text or needs_notion_document_security_refusal(text, "notion playbook qa"):
        return SkillResult(
            source="Notion",
            outcome="no_evidence",
            notice=_NO_EVIDENCE,
            reason="no_references",
        )
    return SkillResult(source="Notion", facts={"documents": documents})
