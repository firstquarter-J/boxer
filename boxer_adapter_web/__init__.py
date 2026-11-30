"""Public web adapter package for Boxer.

`boxer` 코어는 지식 source와 LLM synthesis를 제공하고,
웹 런타임과 브라우저 위젯 통합은 이 패키지에서 담당한다.
"""

from boxer.core.module_aliases import install_module_aliases

# 기존 설치에서 지정한 모듈 경로도 같은 구현을 불러온다.
install_module_aliases(__name__, {
    "auth": "admin.auth",
    "bootstrap_admin": "admin.bootstrap",
    "chat": "conversations.service",
    "knowledge": "data.knowledge",
    "policies": "conversations.handoff",
    "realtime": "transport.realtime",
    "schemas": "transport.schemas",
    "security": "transport.security",
    "storage": "data.store",
    "workflows": "conversations.workflows",
})

from boxer_adapter_web.app import create_web_app

__all__ = ["create_web_app"]
