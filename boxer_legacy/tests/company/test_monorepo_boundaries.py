import ast
import os
import subprocess
import sys
import unittest
from importlib.util import resolve_name
from pathlib import Path

from boxer_company.compat.paths import LEGACY_MODULES
from tests.packaging_contracts import (
    PROJECT_ROOT,
    assert_console_scripts,
    dependency_contracts,
    load_pyproject,
    source_packages,
)

_CHANNEL_IMPORTS = (
    "boxer_adapter_slack", "boxer_company_adapter_slack", "boxer_adapter_web",
    "slack", "slack_bolt", "slack_sdk",
)
# 도메인을 실행하는 API와 달리 슬랙의 모든 진입점은 전송 계약만 로드한다.
_SLACK_FORBIDDEN_IMPORTS = (
    "anthropic", "boto3", "botocore", "cryptography", "google.auth", "gspread",
    "openpyxl", "paramiko", "pymysql", "redis",
    "boxer_company.assistant.factory",
    "boxer_company.assistant.operations",
    "boxer_company.assistant.runtime",
    "boxer_company.automation.service",
    "boxer_company.automation.device_round",
    "boxer_company.devices.health.monitor_cycle",
    "boxer_company.devices.notifications",
    "boxer_company.hpa.coordinator",
    "boxer_company.hpa.workflow",
    "boxer_company.knowledge.playbooks",
    "boxer_company.knowledge.workspace_search",
    "boxer_company.knowledge.playbook_route",
    "boxer_company.knowledge.workspace_route",
    "boxer_company.knowledge.write_route",
    "boxer_company.knowledge.thread_learning",
    "boxer_company.recordings.reports.trend_excel",
    "boxer_company.recordings.reports.weekly",
    "boxer_company.sms.delivery",
    "boxer_company.sms.delivery_cycle",
)


def _load_import_names(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    package = ".".join(path.relative_to(PROJECT_ROOT).parts[:-1])
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            # 함수 안의 지연 import와 상대 import도 같은 설치 경계를 따라야 한다.
            module = resolve_name("." * node.level + (node.module or ""), package)
            names.add(module)
            # from package import module 문법도 하위 모듈 직접 import와 같은 경계로 검사한다.
            names.update(f"{module}.{alias.name}" for alias in node.names)
    return names | {LEGACY_MODULES[name] for name in names if name in LEGACY_MODULES}


def _assert_forbidden_imports_absent(
    testcase: unittest.TestCase,
    root: Path,
    forbidden_imports: tuple[str, ...],
) -> None:
    for path in root.rglob("*.py"):
        relative_parts = path.relative_to(root).parts
        # editable/build 결과물은 source import 경계가 아니며 과거 복사본을
        # 포함할 수 있으므로 실제 package source만 검사한다.
        if any(
            part in {"build", "dist", "__pycache__"}
            or part.endswith(".egg-info")
            for part in relative_parts
        ):
            continue
        imported_names = _load_import_names(path)
        for forbidden_import in forbidden_imports:
            testcase.assertFalse(
                any(
                    imported_name == forbidden_import
                    or imported_name.startswith(f"{forbidden_import}.")
                    for imported_name in imported_names
                ),
                f"{path}: {forbidden_import}",
            )


class CompanyPackagingBoundaryTests(unittest.TestCase):
    def test_company_domain_pyproject_is_separate_install_unit(self) -> None:
        data = load_pyproject("boxer_company")
        project = data.get("project") or {}
        dependencies = dependency_contracts(self, project["dependencies"])
        optional_dependencies = project.get("optional-dependencies", {})
        packages = ((data.get("tool") or {}).get("setuptools") or {}).get("packages", [])
        scripts = project.get("scripts", {})

        self.assertEqual(project.get("name"), "boxer-company")
        self.assertEqual(dependencies, ["boxer"])
        # Slack transport는 base 계약만 설치하고, DB/S3/SSH 등 provider는
        # 실제 도메인을 실행하는 API install unit만 runtime extra로 고른다.
        self.assertCountEqual(
            dependency_contracts(self, optional_dependencies["runtime"]),
            [
                "boxer[db,s3]",
                "cryptography>=43,<49",
                "google-auth>=2.38,<3",
                "openpyxl>=3.1.5,<4",
                "paramiko==3.5.1",
                "redis==5.0.8",
                "requests==2.32.3",
            ],
        )
        # 실제 Python 패키지만 내려가며 검사해 새 기능이 wheel 등록에서 빠지면 실패시킨다.
        self.assertCountEqual(packages, source_packages("boxer_company"))
        assert_console_scripts(self, "boxer_company", scripts, {
            "boxer-company-base-access-seed": "base_access_seed",
            "boxer-company-sms-recovery-state-init": "sms_recovery_state_initializer",
        })

    def test_company_slack_pyproject_depends_on_public_and_company_layers(self) -> None:
        data = load_pyproject("boxer_company_adapter_slack")
        project = data.get("project") or {}
        dependencies = dependency_contracts(self, project["dependencies"])
        packages = ((data.get("tool") or {}).get("setuptools") or {}).get("packages", [])
        scripts = project.get("scripts", {})

        self.assertEqual(project.get("name"), "boxer-company-adapter-slack")
        self.assertCountEqual(packages, source_packages("boxer_company_adapter_slack"))
        self.assertCountEqual(
            dependencies,
            [
                "boxer-adapter-slack",
                "boxer-company",
                "requests==2.32.3",
            ],
        )
        assert_console_scripts(
            self, "boxer_company_adapter_slack", scripts, {"boxer-company-slack-memory-history": "memory_history_cli"},
        )

    def assert_slack_imports(self, script: str, forbidden: tuple[str, ...]) -> None:
        # 독립 프로세스에서 실제 import를 실행해 테스트 순서와 모듈 캐시에 영향받지 않게 한다.
        script += """
import sys
for prefix in sys.argv[1:]:
    assert not any(name == prefix or name.startswith(prefix + ".") for name in sys.modules), prefix
"""
        result = subprocess.run(
            [sys.executable, "-c", script, *forbidden],
            cwd=PROJECT_ROOT,
            env={**os.environ, "BOXER_SKIP_DOTENV": "true"},
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_company_slack_transport_imports_need_no_runtime_providers(self) -> None:
        # 패키지와 전송 모듈을 가져와도 슬랙 앱 조립과 실행용 의존성이 필요하지 않다.
        self.assert_slack_imports("""
import boxer_company_adapter_slack.automation.api_client
import boxer_company_adapter_slack.automation.delivery
import boxer_company_adapter_slack.automation.device_round
import boxer_company_adapter_slack.automation.device_health
import boxer_company_adapter_slack.automation.device_notifications
import boxer_company_adapter_slack.automation.weekly_recordings
import boxer_company_adapter_slack.hpa.api_client
import boxer_company_adapter_slack.hpa.reporter
""", ("boxer_company_adapter_slack.runtime.app", *_SLACK_FORBIDDEN_IMPORTS))

    def test_company_slack_source_has_no_domain_runtime_imports(self) -> None:
        # 시작할 때 실행되지 않는 함수 안의 import도 전송 경계를 벗어나면 검출한다.
        _assert_forbidden_imports_absent(
            self, PROJECT_ROOT / "boxer_company_adapter_slack", _SLACK_FORBIDDEN_IMPORTS,
        )

    def test_company_slack_entry_imports_no_execution_provider(self) -> None:
        # 사용자가 가져오는 앱 팩토리가 실행용 provider 없이 제공되는지 확인한다.
        self.assert_slack_imports("""
from boxer_company_adapter_slack import create_app
assert callable(create_app)
""", _SLACK_FORBIDDEN_IMPORTS)

    def test_company_api_pyproject_is_private_install_unit(self) -> None:
        data = load_pyproject("boxer_company_api")
        project = data.get("project") or {}
        dependencies = dependency_contracts(self, project["dependencies"])
        packages = ((data.get("tool") or {}).get("setuptools") or {}).get("packages", [])
        scripts = project.get("scripts", {})

        self.assertEqual(project.get("name"), "boxer-company-api")
        self.assertEqual(project.get("requires-python"), ">=3.11")
        self.assertCountEqual(
            dependencies,
            [
                "boxer-company[runtime]",
                "fastapi==0.116.1",
                "pydantic>=2.11,<3",
                "uvicorn==0.35.0",
            ],
        )
        self.assertCountEqual(packages, source_packages("boxer_company_api"))
        assert_console_scripts(self, "boxer_company_api", scripts, {
            "boxer-company-api": "runtime",
            "boxer-company-api-automation": "automation_scheduler",
            "boxer-company-api-automation-resolve": "automation_recovery",
            "boxer-company-api-hpa-coordinator": "hpa_change_coordinator_runner",
            "boxer-company-api-memory": "memory_companion",
            "boxer-company-api-memory-admin": "memory_cli",
        })

    def test_company_domain_package_has_no_adapter_runtime_imports(self) -> None:
        # 라우트가 각 기능 폴더에 있어도 회사 도메인은 어떤 채널 전송 계층도 참조할 수 없다.
        _assert_forbidden_imports_absent(
            self,
            PROJECT_ROOT / "boxer_company",
            _CHANNEL_IMPORTS,
        )

    def test_company_api_package_has_no_slack_or_web_adapter_imports(self) -> None:
        api_root = PROJECT_ROOT / "boxer_company_api"

        # 내부 HTTP 서버는 회사 service와 공개 core만 조립하고 adapter를 우회하지 않는다.
        _assert_forbidden_imports_absent(
            self,
            api_root,
            _CHANNEL_IMPORTS,
        )


if __name__ == "__main__":
    unittest.main()
