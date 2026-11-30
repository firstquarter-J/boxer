"""정기 작업의 실행 순서와 주기."""

import sys as _sys
from functools import cache as _cache
from importlib import import_module as _import_module
from importlib.util import find_spec as _find_spec
from types import ModuleType as _ModuleType


_PACKAGE = _sys.modules[__name__]
_SUBMODULES = {"contracts", "device_round", "schedule", "service", "update_route"}


def _is_service_name(name: str) -> bool:
    return name not in _SUBMODULES and name != "_publish_service" and (
        not name.startswith("__") or name == "__all__"
    )


def _service():
    return _import_module(".service", __name__)


@_cache
def _load_inspection_namespace() -> None:
    # 단독 boxer-company[runtime] 설치도 지원한다. 장비 순회의 필수 provider가
    # 없는 기본 설치에서는 실행 모듈을 열지 않고 실제 계약만 이름 목록에 담는다.
    if _find_spec("paramiko") is None:
        _import_module(".contracts", __name__)
        return
    try:
        _service()
    except ModuleNotFoundError as error:
        # 기본 설치는 실행 provider 없이 계약을 제공한다. 정본을 명시적으로
        # 요청하면 원래 import 오류를 받으며 Boxer 자체의 누락은 여기서도 숨기지 않는다.
        if not error.name or error.name.split(".", 1)[0].startswith("boxer"):
            raise
        _import_module(".contracts", __name__)


class _AutomationNamespace(_ModuleType):
    """두 모듈의 실제 전역에 같은 값을 둬 patch가 교체 전 값과 존재 여부를 보존한다."""

    def __getattribute__(self, name):
        if name == "__dict__" and self is _PACKAGE:
            # patch(create=True)는 getattr 전에 기존 모듈 딕셔너리를 검사한다.
            # 명시적인 전체 이름 조회도 첫 접근일 수 있다. 하위 모듈 import는 독립적이다.
            _load_inspection_namespace()
        return super().__getattribute__(name)

    def __getattr__(self, name):
        if self is _PACKAGE and _is_service_name(name):
            return getattr(_service(), name)
        raise AttributeError(name)

    def __setattr__(self, name, value):
        if _is_service_name(name):
            other = _service() if self is _PACKAGE else _PACKAGE
            _ModuleType.__setattr__(other, name, value)
        super().__setattr__(name, value)

    def __delattr__(self, name):
        if _is_service_name(name):
            other = _service() if self is _PACKAGE else _PACKAGE
            _ModuleType.__delattr__(other, name)
        super().__delattr__(name)


def _publish_service() -> None:
    # service의 실행 또는 reload가 끝나면 정의를 공개한다. 서로 다른 import 메타데이터는 유지한다.
    service = _sys.modules[f"{__name__}.service"]
    namespace = _ModuleType.__getattribute__(_PACKAGE, "__dict__")
    namespace.update((name, value) for name, value in vars(service).items() if _is_service_name(name))
    service.__class__ = _AutomationNamespace


_PACKAGE.__class__ = _AutomationNamespace
