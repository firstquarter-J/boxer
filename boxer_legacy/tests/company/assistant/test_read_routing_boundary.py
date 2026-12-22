from __future__ import annotations

import os
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path


class RoutingBoundaryTests(unittest.TestCase):
    def test_slack_routes_stay_provider_free(self) -> None:
        project_root = Path(__file__).resolve().parents[3]
        script = textwrap.dedent(
            """
            from boxer_company.assistant.contracts import CompanyAssistantRequest
            from boxer_company.assistant.routing import read as routing
            from boxer_company.assistant.routing.operations import match_company_operation_route
            from tests.company.transport_import_guard import loaded_execution_modules

            def request(question, *, route_group=None, context_entries=()):
                metadata = {}
                if route_group:
                    metadata["route_group"] = route_group
                return CompanyAssistantRequest(
                    request_id="read-boundary",
                    tenant_id="company",
                    actor_id="U123",
                    channel="slack",
                    conversation_id="C123",
                    question=question,
                    locale="ko-KR",
                    context_entries=context_entries,
                    metadata=metadata,
                )

            # 슬랙이 실행 패키지 없이 조회와 변경 요청을 모두 분류할 수 있어야 한다.
            routing.match_barcode_log_route(request("12345678901 2026-08-28 로그 분석"))
            routing.match_common_api_barcode_query_route(request("12345678901 영상 목록"))
            routing.match_device_detail_route(request("MB2-A00068 현재 상태"))
            routing.match_company_freeform_route(request("안녕", route_group="freeform"))
            routing.match_notion_playbook_route(request("마미박스 녹화 취소 음성 원인 알려줘"))
            routing.match_weekly_recordings_summary_route(request("이번 주 초음파 영상 현황"))
            routing.match_recording_failure_route(request("12345678901 녹화 실패 원인 분석"))
            routing.match_structured_read_route(request("2026년 생성된 병원 목록"))
            for question, expected in (
                ("MB2-C00419 PM2 상태 확인", "device_pm2_probe"),
                ("12345678910 유저 조회", "app_user_lookup"),
                ("48194663047 2026-03-06 영상 복구", "device_file_recovery"),
                ("이 스레드 학습해줘", "thread_playbook_learning"),
            ):
                assert match_company_operation_route(request(question)) == expected

            loaded = loaded_execution_modules("requests")
            if loaded:
                raise SystemExit(f"loaded execution modules: {loaded!r}")
            """
        )
        env = dict(os.environ)
        env["BOXER_SKIP_DOTENV"] = "true"
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=project_root,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(
            completed.returncode,
            0,
            msg=completed.stderr or completed.stdout,
        )


if __name__ == "__main__":
    unittest.main()
