"""회사 API 내부에서만 사용하는 조회 계약. 채널 응답으로 직접 직렬화하지 않는다."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from boxer.core.redaction import mask_contact_text, redact_text_fields
from boxer_company.assistant.agent.context import model_text
from boxer_company.assistant.answer_composer import EvidenceAnswer
from boxer_company.assistant.contracts import AssistantOutcome, CompanyAssistantResult


@dataclass(frozen=True, slots=True, kw_only=True)
class SkillResult:
    """스킬은 조회 상태와 근거를 반환하고, 표시와 모델 전달 범위는 서버가 결정한다.

    facts에는 허용된 요약값만 넣는다. 장비명과 바코드 등 서버가 표시할 대상(label),
    실패 안내(notice), 파일이나 출처가 있는 전용 응답(response)은 모델에 전달하지 않는다.
    """

    outcome: AssistantOutcome = "answered"
    source: str = ""
    facts: dict[str, object] = field(default_factory=dict)
    references: tuple[str, ...] = ()
    label: str = ""
    notice: str = ""
    reason: str | None = None
    response: CompanyAssistantResult | None = None
    # 전용 자료를 일반 조사에 합치지 않는다. 서버가 등록한 답변 함수만 단독 선택 후 호출한다.
    answer: EvidenceAnswer | Callable[[], CompanyAssistantResult] | None = None

    def evidence(self) -> dict[str, object]:
        """계획과 답변에서 같은 필드만 사용한다. 서버 표시값과 전달 계약을 직렬화하지 않는다."""
        return {
            "source": self.source,
            "facts": redact_text_fields(self.facts, lambda _, text: mask_contact_text(model_text(text))),
        }

    @classmethod
    def direct(cls, response: CompanyAssistantResult) -> SkillResult:
        """서버가 검증할 전용 표시 계약을 보존한다. 본문에서 조회 근거를 추출하지 않는다."""
        return cls(outcome=response.outcome, reason=response.fallback_reason, response=response)
