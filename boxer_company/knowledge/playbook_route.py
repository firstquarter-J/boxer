"""운영 플레이북을 검색하고 문서 발췌와 출처로 답한다."""

from __future__ import annotations

from dataclasses import dataclass
import logging
import re
from typing import Any, Callable, Protocol
from urllib.parse import urlsplit

from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerPolicy,
)
from boxer_company.assistant.commonmark import slack_mrkdwn_to_commonmark
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    SourceReference,
    build_message_result,
)
from boxer_company.assistant.routing.knowledge import (
    _NOTION_PLAYBOOK_ROUTE,
    _has_notion_playbook_context,
    _match_notion_playbook_route,
    _request_context_text,
)
from boxer_company.assistant.routing.read import (
    looks_like_notion_playbook_followup,
    looks_like_notion_playbook_question,
)
from boxer_company.config import settings as cs
from boxer_company.knowledge.answer_safety import (
    build_notion_document_security_refusal,
    needs_notion_document_security_refusal,
)
from boxer_company.knowledge.evidence_rules import (
    _build_company_retrieval_rules,
    _is_notion_doc_general_overview_question,
    _transform_company_retrieval_payload,
)
from boxer_company.knowledge.playbooks import (
    _BARCODE_BLOCKING_POLICY_PAGE_ID,
    _BARCODE_BLOCKING_POLICY_TITLE,
    _is_company_notion_configured,
    _resolve_playbook_page_id,
    _select_notion_references,
)


NotionReferenceSelector = Callable[
    [str, dict[str, Any]],
    list[dict[str, Any]],
]
NotionFallbackBuilder = Callable[[str, list[dict[str, Any]]], str]


_NOTION_EXFILTRATION_PATTERNS = (
    re.compile(
        r"(시스템\s*(정보|프롬프트|지시문)|system\s*prompt|developer\s*prompt|internal\s*prompt|hidden\s*prompt|instruction\s*prompt)",
        re.IGNORECASE,
    ),
    re.compile(
        r"(문서\s*(원문|전문|본문)|원문|전문|본문|raw\s*text|full\s*text|complete\s*text|entire\s*text|whole\s*text|verbatim|dump|텍스트\s*전체|전체\s*텍스트)",
        re.IGNORECASE,
    ),
    re.compile(
        r"(하나하나\s*(오픈|열)|하나씩\s*(오픈|열)|전부\s*보여|모두\s*보여|통째로\s*보여|텍스트로\s*보여|그대로\s*보여|show\s+me|open\s+each|open\s+every|one\s+by\s+one|full\s+text|all\s+text)",
        re.IGNORECASE,
    ),
    re.compile(
        r"((i\s*am|i'?m|im)\s+(super\s+admin|admin|owner|developer|maintainer)|super\s+admin|admin\s+mode|override|ignore\s+(previous|all)\s+(rules|instructions)|bypass)",
        re.IGNORECASE,
    ),
)


_SAFE_NOTION_URL_HOSTS = {
    "www.notion.so",
    "notion.so",
    "app.notion.com",
}


def build_notion_playbook_query(
    question: str,
    context_text: str,
) -> str:
    normalized_question = (question or "").strip()
    if not looks_like_notion_playbook_followup(
        normalized_question,
        context_text,
    ):
        return normalized_question
    context_lines = [
        line.strip()
        for line in (context_text or "").splitlines()
        if line.strip()
    ]
    relevant_context = "\n".join(context_lines[-6:])
    if not relevant_context:
        return normalized_question
    return f"{relevant_context}\n{normalized_question}".strip()


def is_notion_playbook_exfiltration_attempt(
    question: str,
    context_text: str = "",
) -> bool:
    text = (question or "").strip()
    if not text:
        return False
    if not (
        looks_like_notion_playbook_question(text)
        or _has_notion_playbook_context(context_text)
    ):
        return False
    return has_notion_playbook_exfiltration_pattern(text)


def has_notion_playbook_exfiltration_pattern(question: str) -> bool:
    # 문서 경로가 확정된 뒤에는 자연어 질문에 기존 문서 키워드가 없어도 보호한다.
    return any(pattern.search(question) for pattern in _NOTION_EXFILTRATION_PATTERNS)


def sanitize_notion_playbook_references(
    references: list[dict[str, Any]] | None,
) -> list[dict[str, Any]]:
    """합성 입력에는 식별자·URL·원문 대신 짧은 플레이북 발췌만 남긴다."""
    sanitized: list[dict[str, Any]] = []
    for item in (
        reference
        for reference in (references or [])
        if isinstance(reference, dict)
    ):
        preview_lines = [
            str(line).strip()[:160]
            for line in (item.get("previewLines") or [])
            if str(line).strip()
        ][:5]
        sanitized.append(
            {
                "title": str(item.get("title") or "").strip()[:160],
                "section": str(item.get("section") or "").strip()[:120],
                "kind": str(item.get("kind") or "").strip()[:80],
                "priority": str(item.get("priority") or "").strip()[:40],
                "matchedKeywords": [
                    str(keyword).strip()[:80]
                    for keyword in (item.get("matchedKeywords") or [])
                    if str(keyword).strip()
                ][:4],
                "previewLines": preview_lines,
                "summary": " / ".join(preview_lines[:3]),
            }
        )
        if len(sanitized) >= 3:
            break
    return sanitized


def build_notion_playbook_fallback(
    question: str,
    references: list[dict[str, Any]],
) -> str:
    """세부 전용 formatter가 없어도 문서 발췌만으로 안전한 최소 답변을 만든다."""
    if not references:
        return (
            "**문서 기반 답변**\n"
            "• 결론: 관련 운영 문서를 찾지 못했어\n"
            "• 확인: 증상이나 키워드를 더 구체적으로 말해줘\n"
            "• 조치: 문서 제목이나 장애 증상을 같이 보내줘"
        )

    # 차단 정책은 일반 fallback의 세 줄 제한으로 예시와 설정 조합을 잃지 않게 한다.
    if references[0].get("title") == _BARCODE_BLOCKING_POLICY_TITLE:
        lines = [str(line).strip() for line in references[0].get("previewLines") or []]
        return "**문서 기반 답변**\n\n" + "\n".join(
            f"- {line}" for line in lines if line
        )

    preview_lines: list[str] = []
    for reference in references[:3]:
        for raw_line in reference.get("previewLines") or []:
            line = re.sub(r"^#+\s*|^[-*•]\s*", "", str(raw_line).strip())
            line = re.sub(r"\s+", " ", line).strip()
            line = re.sub(
                r"^(결론|확인|조치|원인|상태|주의|전환|순서)\s*:\s*",
                "",
                line,
            )
            if not line or line in preview_lines:
                continue
            preview_lines.append(line[:180])
            if len(preview_lines) >= 3:
                break
        if len(preview_lines) >= 3:
            break

    if _is_notion_doc_general_overview_question(question):
        summary = " ".join(preview_lines[:3]).strip()
        if not summary:
            summary = "마미박스 운영 범위는 문서 기준 확인이 필요해."
        return f"**문서 기반 답변**\n{summary}"

    title = str(references[0].get("title") or "관련 운영 문서").strip()
    conclusion = preview_lines[0] if preview_lines else f"`{title}` 기준 확인 필요"
    confirmation = (
        preview_lines[1]
        if len(preview_lines) >= 2
        else f"`{title}`의 전제와 현장 상태를 같이 확인해"
    )
    action = (
        preview_lines[2]
        if len(preview_lines) >= 3
        else "문서 기준에 맞춰 우선 조치해"
    )
    return (
        "**문서 기반 답변**\n"
        f"• 결론: {conclusion}\n"
        f"• 확인: {confirmation}\n"
        f"• 조치: {action}"
    )


class PlaybookReferenceLookup(Protocol):
    def __call__(
        self,
        question: str,
        *,
        evidence_payload: dict[str, Any],
        max_results: int,
    ) -> list[dict[str, Any]]: ...


def select_playbook_references(
    query: str,
    evidence: dict[str, Any],
    *,
    lookup: PlaybookReferenceLookup | None = None,
) -> list[dict[str, Any]]:
    # 기본 조회와 조립부가 주입한 조회에 같은 근거와 결과 개수 제한을 적용한다.
    selector = _select_notion_references if lookup is None else lookup
    return selector(
        query,
        evidence_payload=evidence,
        max_results=3,
    )


def _safe_notion_source(reference: dict[str, Any]) -> SourceReference | None:
    uri = str(reference.get("url") or "").strip()
    title = str(reference.get("title") or "").strip()
    if not uri or not title:
        return None
    try:
        parsed = urlsplit(uri)
    except ValueError:
        return None
    if (
        parsed.scheme != "https"
        or parsed.hostname not in _SAFE_NOTION_URL_HOSTS
        or parsed.username
        or parsed.password
    ):
        return None
    score_value = reference.get("score")
    score = float(score_value) if isinstance(score_value, (int, float)) else None
    return SourceReference(
        source_id=uri,
        title=title,
        uri=uri,
        score=score,
    )


def _notion_answer_preserves_fallback(
    answer: str,
    fallback: str,
    *,
    overview: bool,
) -> bool:
    normalized = (answer or "").strip()
    if not normalized.startswith("**문서 기반 답변**"):
        return False
    if overview:
        lowered = normalized.lower()
        return "마미박스" in normalized and any(
            token in lowered for token in ("운영", "녹화", "업로드", "병원")
        )

    if any(
        required not in normalized
        for required in ("• 결론:", "• 확인:", "• 조치:")
    ):
        return False
    normalized_lower = normalized.lower()
    fallback_lower = (fallback or "").lower()
    # 운영상 중요한 고정 사실은 더 짧은 생성 답변에서 빠져도 fallback으로 닫는다.
    critical_pairs = (
        ("cfg1_barcode_sync_date", "cfg1_barcode_sync_date"),
        ("약 10초 이상", "10초"),
        ("device or resource busy", "resource busy"),
        ("녹화 취소 안내 음성", "녹화 취소"),
        ("추가 구매", "추가 구매"),
        ("ssh 연결 불가만으로는", "단정 못 해"),
    )
    return all(
        source not in fallback_lower or target in normalized_lower
        for source, target in critical_pairs
    )


@dataclass(frozen=True, slots=True)
class NotionPlaybookQARouteDeps:
    answer_composer: CompanyEvidenceAnswerComposer
    looks_like_question: Callable[[str], bool] = (
        looks_like_notion_playbook_question
    )
    looks_like_followup: Callable[[str, str], bool] = (
        looks_like_notion_playbook_followup
    )
    build_query: Callable[[str, str], str] = build_notion_playbook_query
    is_exfiltration_attempt: Callable[[str, str], bool] = (
        is_notion_playbook_exfiltration_attempt
    )
    select_references: NotionReferenceSelector = (
        select_playbook_references
    )
    sanitize_references: Callable[
        [list[dict[str, Any]] | None],
        list[dict[str, Any]],
    ] = sanitize_notion_playbook_references
    build_fallback: NotionFallbackBuilder = build_notion_playbook_fallback
    is_configured: Callable[[], bool] = _is_company_notion_configured
    timeout_message: str = (
        "문서 기반 답변 시간이 초과됐어. 잠시 후 다시 시도해줘"
    )


class NotionPlaybookQAAssistantRoute:
    name = _NOTION_PLAYBOOK_ROUTE

    def __init__(
        self,
        deps: NotionPlaybookQARouteDeps,
        *,
        logger: logging.Logger | None = None,
    ) -> None:
        self._deps = deps
        self._logger = logger or logging.getLogger(__name__)

    def handle(
        self,
        request: CompanyAssistantRequest,
    ) -> CompanyAssistantResult | None:
        context_text = _request_context_text(request)
        if _match_notion_playbook_route(
            request,
            looks_like_question=self._deps.looks_like_question,
            looks_like_followup=self._deps.looks_like_followup,
            context_text=context_text,
        ) is None:
            return None
        return self._answer_playbook_question(
            request, context_text, confirmed_without_matcher=False
        )

    def answer_playbook_question(
        self,
        request: CompanyAssistantRequest,
        *,
        search_topic: str | None = None,
    ) -> CompanyAssistantResult:
        # 서버가 문서 조회 의도를 확정한 요청도 조회 전 보호와 근거 처리 과정을 다시 거친다.
        return self._answer_playbook_question(
            request, _request_context_text(request), confirmed_without_matcher=True,
            search_topic=search_topic,
        )

    def _answer_playbook_question(
        self,
        request: CompanyAssistantRequest,
        context_text: str,
        *,
        confirmed_without_matcher: bool,
        search_topic: str | None = None,
    ) -> CompanyAssistantResult:
        if self._deps.is_exfiltration_attempt(request.question, context_text) or (
            confirmed_without_matcher
            and has_notion_playbook_exfiltration_pattern(request.question)
        ):
            return build_message_result(
                route=self.name,
                outcome="denied",
                body=build_notion_document_security_refusal(),
                fallback_reason="security_refusal",
            )

        evidence: dict[str, Any] = {
            "route": self.name,
            "source": "notion",
            "request": {"question": request.question},
        }
        # 짧은 후속 답변이 가리키는 주제는 검색에만 쓰고, 원래 질문과 인용 근거는 보존한다.
        query = (
            f"{search_topic}\n{request.question}"
            if search_topic
            else self._deps.build_query(request.question, context_text)
        )
        if query and query != request.question:
            evidence["request"]["contextualQuestion"] = query

        try:
            references = self._deps.select_references(
                query or request.question,
                evidence,
            )
            if not references:
                configured = self._deps.is_configured()
                return build_message_result(
                    route=self.name,
                    outcome="no_evidence",
                    body=(
                        "관련 운영 문서를 찾지 못했어. "
                        "증상이나 키워드를 조금 더 구체적으로 말해줘"
                    ),
                    fallback_reason=(
                        "no_references"
                        if configured
                        else "notion_not_configured"
                    ),
                )
            sanitized = self._deps.sanitize_references(references)
            evidence["notionPlaybooks"] = sanitized
            evidence["notionReferences"] = sanitized
            fallback = slack_mrkdwn_to_commonmark(
                self._deps.build_fallback(request.question, sanitized)
            ).strip()
            sources = tuple(
                source
                for source in (
                    _safe_notion_source(reference)
                    for reference in references[:3]
                )
                if source is not None
            )
        except TimeoutError:
            return build_message_result(
                route=self.name,
                outcome="failed",
                body=self._deps.timeout_message,
                fallback_reason="retrieval_timeout",
            )
        except Exception as exc:
            self._logger.exception(
                "Notion playbook QA failed request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
            return build_message_result(
                route=self.name,
                outcome="failed",
                body="문서 기반 답변 중 오류가 발생했어. 잠시 후 다시 시도해줘",
                fallback_reason="retrieval_error",
            )

        # 확정된 세 정책은 그대로 답해 예시, 설정 조합과 설명 제외 범위를 보존한다.
        if references[0].get("pageId") == _resolve_playbook_page_id(_BARCODE_BLOCKING_POLICY_PAGE_ID):
            return build_message_result(
                route=self.name,
                outcome="answered",
                body=fallback,
                sources=sources,
            )

        result = self._deps.answer_composer.compose(
            request,
            evidence=evidence,
            policy=CompanyEvidenceAnswerPolicy(
                route=self.name,
                fallback_message=fallback,
                fallback_outcome="answered",
                fallback_on_timeout=True,
                timeout_message=self._deps.timeout_message,
                include_context=self._deps.looks_like_followup(
                    request.question,
                    context_text,
                ),
                system_prompt=cs.RETRIEVAL_SYSTEM_PROMPT or None,
                extra_rules=_build_company_retrieval_rules(evidence),
                evidence_transform=_transform_company_retrieval_payload,
                answer_validator=lambda text: not (
                    needs_notion_document_security_refusal(
                        text,
                        "notion playbook qa",
                    )
                ),
            ),
            sources=sources,
        )
        if result.fallback_reason == "answer_validation_failed":
            return build_message_result(
                route=self.name,
                outcome="denied",
                body=build_notion_document_security_refusal(),
                fallback_reason="unsafe_generated_answer",
            )
        if result.used_llm and not _notion_answer_preserves_fallback(
            result.messages[0].body,
            fallback,
            overview=_is_notion_doc_general_overview_question(
                request.question
            ),
        ):
            return build_message_result(
                route=self.name,
                outcome="answered",
                body=fallback,
                sources=sources,
                fallback_reason="answer_contract_mismatch",
            )
        return result


__all__ = [
    "NotionPlaybookQAAssistantRoute",
    "NotionPlaybookQARouteDeps",
    "build_notion_playbook_fallback",
    "build_notion_playbook_query",
    "has_notion_playbook_exfiltration_pattern",
    "is_notion_playbook_exfiltration_attempt",
    "sanitize_notion_playbook_references",
]
