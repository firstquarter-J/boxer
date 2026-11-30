"""공개와 회사 설치 단위가 공유하는 패키징 검사."""

import os
import tomllib
import unittest
from importlib.metadata import EntryPoint
from pathlib import Path

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def load_pyproject(package: str) -> dict:
    directory = PROJECT_ROOT if package == "boxer" else PROJECT_ROOT / package
    with (directory / "pyproject.toml").open("rb") as stream:
        return tomllib.load(stream)


def dependency_contracts(case: unittest.TestCase, requirements: list[str]) -> list[str]:
    """내부 패키지의 호환 버전 범위를 검사하고 이름과 extra를 돌려준다."""
    result = []
    for value in requirements:
        requirement = Requirement(value)
        name = canonicalize_name(requirement.name)
        if name != "boxer" and not name.startswith("boxer-"):
            result.append(value)
            continue
        # 필수 내부 의존성은 모든 환경에서 현재 공급 버전을 허용하고 개편 전 배포를 제외해야 한다.
        package = name.replace("-", "_")
        current = load_pyproject(package)["project"]["version"]
        case.assertIsNone(requirement.marker, value)
        case.assertIn(Version(current), requirement.specifier, value)
        case.assertNotIn(Version("0.1.0"), requirement.specifier, value)
        extra = ",".join(sorted(requirement.extras))
        result.append(f"{name}[{extra}]" if extra else name)
    return result


def source_packages(package: str) -> list[str]:
    # 패키지 디렉터리만 따라가 빌드 캐시를 제외하고 실제 배포할 하위 패키지를 찾는다.
    found = []
    for root, dirs, _ in os.walk(PROJECT_ROOT / package):
        directory = Path(root)
        dirs[:] = [name for name in dirs if (directory / name / "__init__.py").is_file()]
        found.append(".".join(directory.relative_to(PROJECT_ROOT).parts))
    return found


def assert_console_scripts(
    case: unittest.TestCase,
    package: str,
    scripts: dict[str, str],
    public_modules: dict[str, str],
) -> None:
    # 구현 파일이 이동해도 설치 명령은 같은 패키지의 기존 공개 main을 실행해야 한다.
    case.assertEqual(scripts.keys(), public_modules.keys())
    for name, target in scripts.items():
        with case.subTest(command=name):
            entry = EntryPoint(name=name, group="console_scripts", value=target)
            public_entry = EntryPoint(
                name=name, group="console_scripts", value=f"{package}.{public_modules[name]}:main",
            )
            case.assertEqual(entry.module.split(".")[0], package)
            handler = entry.load()
            case.assertTrue(callable(handler), target)
            case.assertIs(handler, public_entry.load())
