from .compat import install_legacy_imports as _install_legacy_imports

# 외부 호출자가 옛 경로를 사용하면 해당 기능만 새 패키지에서 불러온다.
_install_legacy_imports()
