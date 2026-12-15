import unittest
from dataclasses import replace
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient

from boxer.answering import AnswerResult
from boxer_company.assistant.factory import create_company_assistant_runtime
from boxer_company_api.app import create_company_api_app
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)


class NaturalLanguageReadApiTests(unittest.TestCase):
    TOKEN = "q" * 48
    BARCODE = "12345678910"
    RAW_ROUTE = "natural_language_read"

    def setUp(self):
        self.recordings = {"summary": {}, "rows": [], "limit": 30, "has_more": False}
        self.loader = Mock(return_value=self.recordings)
        # 실제 API→회사 런타임→공통 조회를 연결하고 외부 provider와 DB만 주입한다.
        with (
            patch(
                "boxer_company.assistant.factory.core_settings.LLM_PROVIDER", "ollama"
            ),
            patch(
                "boxer_company.assistant.factory.core_settings.LLM_SYNTHESIS_ENABLED",
                False,
            ),
            patch(
                "boxer_company.assistant.factory._load_recordings_context_by_barcode",
                self.loader,
            ),
        ):
            self.runtime = create_company_assistant_runtime(
                natural_language_read_enabled=True
            )

    def make_client(self, *, enabled=True):
        app = create_company_api_app(
            settings=CompanyApiSettings(
                host="127.0.0.1",
                port=8010,
                callers=(
                    CompanyApiCallerSettings(
                        caller_id="read-integration",
                        token=self.TOKEN,
                        tenant_ids=frozenset({"TENANT-1"}),
                        channels=frozenset({"slack"}),
                        actor_ids=frozenset({"ACTOR-1"}),
                        capabilities=frozenset({"assistant.turn.read"}),
                    ),
                ),
                natural_language_read_enabled=enabled,
            ),
            assistant_runtime=self.runtime,
            readiness_probe=lambda: True,
        )
        return TestClient(app)

    def post(self, client, question, **options):
        return client.post(
            "/internal/v1/assistant/turns",
            headers={
                "Authorization": f"Bearer {self.TOKEN}",
                "X-Request-ID": "req-natural-language-read",
            },
            json={
                "tenantId": "TENANT-1",
                "actorId": "ACTOR-1",
                "channel": "slack",
                "conversationId": "THREAD-1",
                "question": question,
                "locale": "ko",
                "routeGroup": self.RAW_ROUTE,
                **options,
            },
        )

    @staticmethod
    def model_response(intent):
        return AnswerResult(
            text=f'{{"intent":"{intent}"}}',
            provider="ollama",
            used_llm=True,
        )

    @staticmethod
    def context(text, author="ACTOR-1"):
        return {"kind": "message", "source": "slack", "authorId": author, "text": text}

    def test_count_keeps_same_barcode_and_date_across_all_read_paths(self):
        # 슬랙은 명시적인 날짜가 있으면 바코드보다 구조화 조회를 먼저 시도한다.
        self.recordings["summary"] = {"recordingCount": 7}
        with (
            patch("boxer.answering.AnswerEngine.answer",
                  return_value=self.model_response("video_count")) as model,
            patch("boxer_company.integrations.box_db._load_recordings_timeline_summary_by_barcode",
                  return_value={"recordingCount": 2}) as aggregate,
            patch("boxer_company.assistant.structured_route._query_recordings_by_filters",
                  return_value="기존 조회") as old_filter,
            self.make_client() as client,
        ):
            question = f"{self.BARCODE} 어제 영상 몇 개야?"
            structured = self.post(client, question, routeGroup="structured").json()
            barcode = self.post(client, question, routeGroup="barcode").json()
            model.assert_not_called()
            natural = self.post(client, f"{self.BARCODE} 어제 몇 개 찍혔어?").json()
            self.assertEqual(structured["route"], "recordings_filter")
            self.assertEqual(barcode["route"], "barcode_video_count")
            self.assertEqual(structured["messages"], natural["messages"])
            self.assertEqual(barcode["messages"], natural["messages"])
            self.assertIn("2개", natural["messages"][0]["body"])
            self.assertEqual(aggregate.call_count, 3)
            self.assertEqual(aggregate.call_args_list, [aggregate.call_args_list[0]] * 3)
            old_filter.assert_not_called()
            self.loader.assert_not_called()
            model.assert_called_once()

            aggregate.return_value = {"recordingCount": 0}
            today = self.post(client, "오늘은?", contextEntries=[self.context(question)]).json()
            self.assertIn("0개", today["messages"][0]["body"])
            self.assertEqual(aggregate.call_count, 4)
            self.assertNotEqual(aggregate.call_args, aggregate.call_args_list[0])
            total = self.post(client, f"{self.BARCODE} 지금까지 총 영상 몇 개야?", routeGroup="barcode")
            self.assertIn("7개", total.json()["messages"][0]["body"])
            self.loader.assert_called_once_with(self.BARCODE)

    def test_followup_failure_uses_the_same_barcode_and_local_day_without_live_device(self):
        # 실제 Slack과 같은 발화 시각을 사용하고 DB, S3와 모델만 대체한다.
        self.recordings["rows"] = [{"deviceSeq": 7}]
        self.recordings["summary"] = {"recordingCount": 1}
        with (
            patch("boxer.answering.AnswerEngine.answer",
                  return_value=self.model_response("recording_failure_analysis")) as model,
            patch("boxer_company.recordings.failure_route._analyze_barcode_log_errors",
                  return_value=("분석 결과", {})) as analyze,
            patch("boxer_company.assistant.request_reference.get_local_zone", return_value=ZoneInfo("Asia/Seoul")),
            patch.object(self.runtime, "_deps", replace(
                self.runtime._deps, s3_query_enabled=lambda: True, db_configured=lambda: True,
                get_s3_client=lambda: "test-s3",
            )),
            self.make_client() as client,
        ):
            response = self.post(client, "왜 이렇게 적어?", contextEntries=[
                {**self.context(f"{self.BARCODE} 영상 몇 개야?"), "createdAt": "1795247999.000001"},
                {**self.context("어제는?"), "createdAt": "1795248000.000001"},
            ])
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["route"], "recording_failure_analysis")
            self.assertEqual(response.json()["outcome"], "answered")
            model.assert_called_once()
            analyze.assert_called_once()
            self.assertEqual(analyze.call_args.args, ("test-s3", self.BARCODE, "2026-11-20"))
            self.assertFalse(analyze.call_args.kwargs["include_live_enrichment"])
        self.loader.assert_called_once_with(self.BARCODE)

    def test_count_does_not_drop_a_scope_or_pick_another_actors_barcode(self):
        with (
            patch(
                "boxer.answering.AnswerEngine.answer",
                return_value=self.model_response("video_count"),
            ),
            self.make_client() as client,
        ):
            dated = self.post(client, f"{self.BARCODE} 어제 오후 찍힌 게 몇 건이야?")
            ambiguous = self.post(
                client,
                "몇 건 나왔어?",
                contextEntries=[
                    self.context(f"내 바코드는 {self.BARCODE}", author="ANOTHER-ACTOR"),
                ],
            )
            scoped = self.post(
                client,
                f"{self.BARCODE} 기준으로 몇 건 나왔어?",
                scope={"hospitalName": "합성병원", "roomName": "합성병실"},
            )
        for response in (dated, ambiguous, scoped):
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()["outcome"], "needs_input")
        self.loader.assert_not_called()

    def test_blocked_scopes_and_disabled_feature_do_not_call_the_model(self):
        with (
            patch("boxer.answering.AnswerEngine.answer") as model,
            self.make_client(enabled=False) as disabled_client,
            self.make_client() as client,
        ):
            disabled = self.post(disabled_client, "이걸로 찍힌 게 몇 건이야?")
            sensitive = self.post(client, "MB2-C00419 장비 정보")
            invalid_scope = self.post(
                client,
                f"{self.BARCODE} 기준 결과물이 몇 건이야?",
                scope={"barcode": "22345678910"},
            )
        self.assertEqual(disabled.json()["route"], "unhandled")
        self.assertEqual(sensitive.status_code, 403)
        self.assertEqual(invalid_scope.json()["route"], self.RAW_ROUTE)
        self.assertEqual(invalid_scope.json()["outcome"], "denied")
        model.assert_not_called()
        self.loader.assert_not_called()

    def test_recovery_guide_is_not_a_recovery_operation_even_with_a_barcode(self):
        with (
            patch("boxer.answering.AnswerEngine.answer") as model,
            patch("boxer_company.knowledge.playbook_route._select_notion_references",
                  return_value=[]) as guide,
            self.make_client() as client,
        ):
            context = [self.context(f"{self.BARCODE} 영상 몇 개야?")]
            for question in ("복구 방법은?", f"{self.BARCODE} 어제 영상 복구하는 법",
                             f"{self.BARCODE} 2026년 5월 영상 복원 절차는?"):
                response = self.post(client, question, routeGroup="knowledge", contextEntries=context)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json()["route"], "notion_playbook_qa")
            # 읽기 권한만 준 호출자는 스레드의 바코드로도 실행 권한을 우회할 수 없다.
            for group in ("knowledge", self.RAW_ROUTE):
                response = self.post(client, "복구해 줘", routeGroup=group, contextEntries=context)
                self.assertEqual(response.status_code, 403)
            self.assertEqual(guide.call_count, 3)
        model.assert_not_called()
        self.loader.assert_not_called()

    def test_true_unmatched_and_bad_provider_output_have_distinct_outcomes(self):
        with (
            patch(
                "boxer.answering.AnswerEngine.answer",
                side_effect=[
                    self.model_response("unhandled"),
                    self.model_response("unregistered_operation"),
                    AnswerResult("", "ollama", False, "timeout"),
                    AnswerResult("", "ollama", False, "empty_response"),
                ],
            ),
            self.make_client() as client,
        ):
            unmatched = self.post(client, "안녕")
            question = f"{self.BARCODE} 기준 결과물이 몇 건이야?"
            with self.assertLogs("boxer_company.assistant.factory", level="WARNING") as logs:
                malformed = self.post(client, question)
                timeout = self.post(client, question)
                unavailable = self.post(client, question)
        self.assertEqual(unmatched.json()["fallbackReason"], "no_matching_route")
        self.assertEqual(malformed.json()["route"], self.RAW_ROUTE)
        self.assertEqual(malformed.json()["outcome"], "failed")
        self.assertEqual(malformed.json()["fallbackReason"], "invalid_output")
        self.assertIn("정해진 형식", malformed.json()["messages"][0]["body"])
        self.assertIn("시간이 초과", timeout.json()["messages"][0]["body"])
        self.assertIn("모델 호출", unavailable.json()["messages"][0]["body"])
        self.assertIn("request_id=req-natural-language-read reason=invalid_output detail=invalid_intent", logs.output[0])
        self.assertIn("reason=provider_error detail=empty_response", logs.output[-1])
        self.assertNotIn(self.BARCODE, "\n".join(logs.output))
        self.assertNotIn("unregistered_operation", "\n".join(logs.output))
        self.assertNotIn("unregistered_operation", malformed.text)
        self.loader.assert_not_called()
