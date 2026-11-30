"""회사 도메인의 이전 모듈 이름을 현재 기능 패키지에 연결한다."""

from boxer.core.module_aliases import install_module_aliases

from .paths import LEGACY_MODULES


def install_legacy_imports() -> None:
    # 외부 검사에서도 사용하는 전체 경로 표를 코어의 패키지 상대 경로로 변환한다.
    package = __name__.rpartition(".")[0]
    prefix = package + "."
    install_module_aliases(package, {
        old.removeprefix(prefix): new.removeprefix(prefix)
        for old, new in LEGACY_MODULES.items()
    })
