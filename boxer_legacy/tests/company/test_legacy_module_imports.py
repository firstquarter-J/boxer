import json
import os
import subprocess
import sys
import textwrap
import unittest


class LegacyModuleImportTests(unittest.TestCase):
    def run_python(self, *args: str, stdin: str = "") -> str:
        result = subprocess.run(
            [sys.executable, *args],
            env={**os.environ, "BOXER_SKIP_DOTENV": "true"},
            capture_output=True,
            check=True,
            input=stdin,
            text=True,
            timeout=30,
        )
        return result.stdout

    def test_both_import_orders_share_module_and_reload_identity(self):
        # 별도 프로세스에서 루트 및 하위 옛 경로의 import 순서를 바꿔 캐시, patch를 확인한다.
        script = textwrap.dedent("""
            from importlib import import_module, reload
            import sys
            from unittest.mock import patch
            from boxer_company.compat.paths import LEGACY_MODULES

            assert not (set(LEGACY_MODULES.values()) & sys.modules.keys())
            # 실제 호출자가 쓰던 경로와 같은 조회 모듈을 가리키는지도 함께 확인한다.
            for old_name, target in (
                ("boxer_company.notion_playbooks", "boxer_company.knowledge.playbooks"),
                ("boxer_company.notion_workspace_search", "boxer_company.knowledge.workspace_search"),
                ("boxer_company.routers.usage_help", "boxer_company.assistant.help_text"),
            ):
                names = (old_name, target) if sys.argv[1] == "old" else (target, old_name)
                first = import_module(names[0])
                second = import_module(names[1])
                assert first is second
                parent_name, _, member = old_name.rpartition(".")
                assert getattr(import_module(parent_name), member) is first
                assert first.__name__ == first.__spec__.name == target
                with patch(old_name + "._compat_test_marker", True, create=True):
                    assert getattr(import_module(target), "_compat_test_marker")
                assert not hasattr(first, "_compat_test_marker")
                assert reload(first) is import_module(old_name) is import_module(target)
        """)
        for order in ("old", "new"):
            with self.subTest(order=order):
                self.run_python("-c", script, order)

    def test_recording_worker_returns_same_status_at_both_module_paths(self):
        # 대상이 없는 입력은 S3 조회 전에 거절된다. 실제 자식 프로세스의 출력만 비교한다.
        for module in (
            "boxer_company.recording_media_diagnosis",
            "boxer_company.recordings.media.diagnosis",
        ):
            with self.subTest(module=module):
                self.assertEqual(json.loads(self.run_python("-m", module, stdin="{}")), {
                    "status": "unavailable",
                    "reason": "media_read_failed",
                })
