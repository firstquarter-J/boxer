from typing import Any

from boxer.core.module_aliases import resolve_lazy_export as _resolve_lazy_export


# Adapter가 package metadata만 읽을 때 LLM/provider 구현을 당기지 않도록
# 공개 facade는 실제 심볼 접근 시점에만 해당 모듈을 연다.
_LAZY_EXPORTS = {
    "AnswerEngine": "boxer.answering",
    "AnswerRequest": "boxer.answering",
    "AnswerResult": "boxer.answering",
    "ContextEntry": "boxer.context.entries",
    "create_answer_engine_from_settings": "boxer.answering",
    "synthesize_retrieval_answer": "boxer.answering",
}


def __getattr__(name: str) -> Any:
    return _resolve_lazy_export(name, _LAZY_EXPORTS, globals())


__all__ = list(_LAZY_EXPORTS)
