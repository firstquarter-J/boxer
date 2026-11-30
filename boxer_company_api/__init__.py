from typing import Any

from boxer.core.module_aliases import (
    install_module_aliases as _install_module_aliases,
    resolve_lazy_export as _resolve_lazy_export,
)

from ._legacy_paths import MODULE_ALIASES

# 외부 코드와 운영 스크립트가 옛 경로로 접근할 때만 해당 기능을 불러온다.
_install_module_aliases(__name__, MODULE_ALIASES)

# 패키지 metadata 조회가 FastAPI와 회사 runtime 조립까지 즉시 당기지 않도록
# app factory는 실제 사용 시점에만 가져온다.
_LAZY_EXPORTS = {
    "create_company_api_app": "boxer_company_api.app",
}


def __getattr__(name: str) -> Any:
    return _resolve_lazy_export(name, _LAZY_EXPORTS, globals())


__all__ = list(_LAZY_EXPORTS)
