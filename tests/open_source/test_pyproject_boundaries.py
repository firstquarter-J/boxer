import json
import unittest

from packaging.requirements import Requirement

from tests.packaging_contracts import (
    PROJECT_ROOT,
    assert_console_scripts,
    dependency_contracts,
    load_pyproject,
    source_packages,
)


class PyprojectBoundaryTests(unittest.TestCase):
    def test_root_pyproject_includes_only_open_core_package(self) -> None:
        data = load_pyproject("boxer")
        include = (((data.get("tool") or {}).get("setuptools") or {}).get("packages") or {}).get("find", {}).get(
            "include",
            [],
        )
        project = data.get("project") or {}
        dependencies = project.get("dependencies", [])
        optional_dependencies = project.get("optional-dependencies", {})

        self.assertEqual(include, ["boxer", "boxer.*"])
        self.assertEqual(
            dependencies,
            [
                "python-dotenv==1.1.1",
                "anthropic==0.74.1",
            ],
        )
        self.assertEqual(
            optional_dependencies,
            {
                "db": ["pymysql==1.2.4"],
                "s3": ["boto3==1.34.162"],
                "all": [
                    "pymysql==1.2.4",
                    "boto3==1.34.162",
                ],
            },
        )
        self.assertNotIn("scripts", project)

    def test_public_slack_pyproject_is_separate_install_unit(self) -> None:
        data = load_pyproject("boxer_adapter_slack")
        project = data.get("project") or {}
        dependencies = dependency_contracts(self, project["dependencies"])
        packages = ((data.get("tool") or {}).get("setuptools") or {}).get("packages", [])

        self.assertEqual(project.get("name"), "boxer-adapter-slack")
        self.assertIn("boxer", dependencies)
        self.assertIn("slack-bolt==1.26.0", dependencies)
        self.assertCountEqual(packages, source_packages("boxer_adapter_slack"))
        assert_console_scripts(self, "boxer_adapter_slack", project["scripts"], {"boxer-slack": "runtime"})

    def test_public_web_pyproject_is_separate_install_unit(self) -> None:
        data = load_pyproject("boxer_adapter_web")
        project = data.get("project") or {}
        dependencies = dependency_contracts(self, project["dependencies"])
        optional_dependencies = project.get("optional-dependencies", {})
        packages = ((data.get("tool") or {}).get("setuptools") or {}).get("packages", [])
        scripts = project.get("scripts", {})

        self.assertEqual(project.get("name"), "boxer-adapter-web")
        self.assertIn("boxer", dependencies)
        self.assertIn("fastapi==0.116.1", dependencies)
        # schema가 Pydantic v2 API를 직접 쓰므로 FastAPI의 transitive
        # dependency 해석에 기대지 않는다.
        self.assertIn("pydantic>=2.11,<3", dependencies)
        self.assertIn("websockets==15.0.1", dependencies)
        runtime_names = {Requirement(value).name for value in project["dependencies"]}
        self.assertTrue({"httpx", "packaging"}.isdisjoint(runtime_names))
        self.assertCountEqual(optional_dependencies["test"], ["httpx==0.28.1", "packaging"])
        self.assertCountEqual(packages, source_packages("boxer_adapter_web"))
        assert_console_scripts(
            self, "boxer_adapter_web", scripts, {"boxer-web": "runtime", "boxer-web-bootstrap-admin": "bootstrap_admin"},
        )

    def test_widget_package_excludes_admin_runtime(self) -> None:
        package_data = json.loads((PROJECT_ROOT / "widget" / "package.json").read_text(encoding="utf-8"))

        # 설치 대상 서비스에는 SDK/widget만 들어가고 React/admin은 runtime dependency가 아니다.
        self.assertEqual(package_data["files"], ["dist/sdk", "dist/widget"])
        self.assertNotIn("dependencies", package_data)
        self.assertIn("build:admin", package_data["scripts"])


if __name__ == "__main__":
    unittest.main()
