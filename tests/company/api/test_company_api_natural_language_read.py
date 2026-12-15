import unittest
from dataclasses import replace
from datetime import date, datetime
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

    def test_rules_and_natural_language_share_the_same_zero_count(self):
        with (
            patch(
                "boxer.answering.AnswerEngine.answer",
                return_value=self.model_response("video_count"),
            ) as model,
            patch(
                "boxer_company.recordings.barcode_query_route._query_recordings_count_by_barcode",
                return_value="영상 개수 0건",
            ) as query,
            self.make_client() as client,
        ):
            standard = self.post(
                client, f"{self.BARCODE} 영상 개수", routeGroup="barcode"
            )
            model.assert_not_called()
            interpreted = self.post(
                client,
                "이걸로 찍힌 게 몇 건이야?",
                contextEntries=[self.context(f"확인할 바코드는 {self.BARCODE}야")],
            )
        self.assertEqual((standard.status_code, interpreted.status_code), (200, 200))
        self.assertEqual(interpreted.json()["route"], "barcode_video_count")
        self.assertEqual(standard.json()["messages"], interpreted.json()["messages"])
        self.assertTrue(interpreted.json()["usedLlm"])
        self.assertEqual(query.call_count, 2)
        self.assertEqual(query.call_args.args, (self.BARCODE,))
        model.assert_called_once()

    def test_date_followup_changes_only_the_date(self):
        with (
            patch(
                "boxer.answering.AnswerEngine.answer",
                return_value=self.model_response("recorded_on_date"),
            ),
            patch(
                "boxer_company.assistant.natural_language_read._current_local_date",
                return_value=date(2026, 11, 21),
            ),
            patch(
                "boxer_company.recordings.barcode_query_route._query_recordings_on_date_by_barcode",
                return_value="오늘 녹화 내역이 있어",
            ) as query,
            self.make_client() as client,
        ):
            response = self.post(
                client,
                "오늘은?",
                contextEntries=[self.context(f"{self.BARCODE} 어제 녹화됐어?")],
            )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["route"], "barcode recordedAt-on-date")
        self.assertEqual(response.json()["outcome"], "answered")
        query.assert_called_once_with(
            self.BARCODE, "2026-11-21", recordings_context=self.recordings
        )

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

    def test_period_reaches_the_same_query_in_all_three_paths(self):
        with (
            patch("boxer.answering.AnswerEngine.answer",
                  return_value=self.model_response("video_count")) as model,
            patch("boxer_company.integrations.box_db._load_recordings_timeline_summary_by_barcode",
                  return_value={"recordingCount": 42}) as aggregate,
            self.make_client() as client,
        ):
            question = f"{self.BARCODE} 2026-11-19부터 2026-11-21까지 영상 몇 개야?"
            for group in ("structured", "barcode", self.RAW_ROUTE):
                response = self.post(client, question, routeGroup=group)
                self.assertEqual(response.status_code, 200)
                body = response.json()["messages"][0]["body"]
                self.assertIn("42개", body)
                self.assertIn("2026-11-19 ~ 2026-11-21", body)
        self.assertEqual(aggregate.call_args_list, [aggregate.call_args_list[0]] * 3)
        model.assert_called_once()
        self.loader.assert_not_called()

    def test_dated_latest_recording_uses_only_that_day_in_both_paths(self):
        with (
            patch("boxer.answering.AnswerEngine.answer",
                  return_value=self.model_response("last_recorded_at")) as model,
            patch("boxer_company.integrations.box_db._local_zone", return_value=ZoneInfo("Asia/Seoul")),
            patch("boxer_company.integrations.box_db._load_recordings_timeline_summary_by_barcode",
                  return_value={"recordingCount": 2, "lastRecordedAt": datetime(2026, 11, 20, 4, 15)}) as query,
            self.make_client() as client,
        ):
            by_rule = self.post(client, f"{self.BARCODE} 2026-11-20 마지막 영상 몇 시야?", routeGroup="barcode")
            model.assert_not_called()
            followup = self.post(client, "그럼 마지막은?", contextEntries=[
                self.context(f"{self.BARCODE} 2026-11-20 영상 몇 개야?"),
            ])
            self.assertEqual(by_rule.json()["messages"], followup.json()["messages"])
            self.assertIn("2026-11-20 13:15:00", followup.json()["messages"][0]["body"])
            self.assertEqual(query.call_args_list, [query.call_args_list[0]] * 2)
            query.assert_called_with(self.BARCODE, utc_start=datetime(2026, 11, 19, 15),
                                     utc_end=datetime(2026, 11, 20, 15))
        self.loader.assert_not_called()

    def test_date_existence_does_not_choose_an_arbitrary_day_or_barcode(self):
        with self.make_client() as client:
            for question in ("어제부터 오늘까지 녹화됐어?", "23456789012 어제 녹화됐어?", "어제 오후 녹화됐어?"):
                response = self.post(client, f"{self.BARCODE} {question}", routeGroup="barcode")
                self.assertEqual(response.json()["outcome"], "needs_input")
            # '영상 있어?'는 실제 장비 파일 조회 명령이다. 기존 실행 권한을 유지한다.
            file_request = self.post(client, f"{self.BARCODE} 어제부터 오늘까지 영상 있어?")
            self.assertEqual(file_request.status_code, 403)
        self.loader.assert_not_called()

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

    def test_ambiguous_symptom_then_guide_preserves_the_question_and_search_topic(self):
        cases = (
            ("촬영은 끝났는데 서버에 안 올라와요", "upload_guide", "업로드"),
            ("앱에서 재생이 안 돼요", "playback_guide", "재생"),
        )
        with (
            self.make_client() as client,
            patch("boxer.answering.AnswerEngine.answer") as model,
            patch("boxer_company.knowledge.playbook_route._select_notion_references",
                  return_value=[]) as lookup,
        ):
            symptom = "영상이 안 떠요"
            response = self.post(client, symptom)
            self.assertEqual(response.json()["outcome"], "needs_input")
            model.assert_not_called()
            lookup.assert_not_called()
            for question, intent, keyword in cases:
                model.return_value = self.model_response(intent)
                response = self.post(client, question, contextEntries=[self.context(symptom)])
                self.assertEqual(response.json()["route"], "notion_playbook_qa")
                self.assertEqual(response.json()["outcome"], "no_evidence")
                self.assertEqual(model.call_args.args[0].evidence["previous_same_actor_message"], symptom)
                self.assertIn(keyword, lookup.call_args.args[0])
                self.assertEqual(lookup.call_args.kwargs["evidence_payload"]["request"]["question"], question)
            self.assertEqual(lookup.call_count, 2)
        self.loader.assert_not_called()

    def test_new_inventory_question_does_not_inherit_a_previous_recording_scope(self):
        cases = (
            ("hospital_count", "2026년에 새로 생긴 병원은 몇 곳이야?", "hospitals", {"target_year": 2026}),
            ("room_list", "서울병원에 어떤 진료실들이 있지?", "hospital_rooms", {"hospital_name": "서울병원"}),
            ("device_count", "서울병원에 설치된 마미박스가 몇 대야?", "devices",
             {"hospital_name": "서울병원", "install_flag": 1, "include_live_enrichment": False}),
        )
        with self.make_client() as client:
            for intent, question, table, expected in cases:
                with (
                    self.subTest(intent=intent),
                    patch("boxer.answering.AnswerEngine.answer",
                          return_value=self.model_response(intent)) as model,
                    patch(f"boxer_company.assistant.structured_route._query_{table}_by_filters",
                          return_value="조회 결과") as query,
                ):
                    response = self.post(client, question, contextEntries=[
                        self.context(f"{self.BARCODE} 영상 몇 개야?"),
                    ])
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.json()["route"], table + "_filter")
                    self.assertEqual(response.json()["outcome"], "answered")
                    query.assert_called_once()
                    self.assertEqual(query.call_args.kwargs["count_only"], intent.endswith("_count"))
                    for key, value in expected.items():
                        self.assertEqual(query.call_args.kwargs[key], value)
                    model.assert_called_once()
        self.loader.assert_not_called()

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

    def test_playbook_preserves_sources_and_no_evidence(self):
        source = {
            "pageId": "abcd1234",
            "title": "영상 업로드 점검",
            "url": "https://www.notion.so/upload-guide",
            "previewLines": ["네트워크 연결을 확인해"],
            "plainText": "전체 내장 문서 원문",
        }
        with (
            patch(
                "boxer.answering.AnswerEngine.answer",
                return_value=self.model_response("playbook"),
            ),
            patch(
                "boxer_company.knowledge.playbook_route._select_notion_references",
                side_effect=[[source], []],
            ) as selector,
            self.make_client() as client,
        ):
            found = self.post(client, "서버로 파일이 안 올라가면 어디부터 봐?")
            missing = self.post(client, "서버로 파일이 안 올라가면 어디부터 봐?")
        self.assertEqual(found.json()["route"], "notion_playbook_qa")
        self.assertEqual(found.json()["outcome"], "answered")
        self.assertEqual(found.json()["sources"][0]["uri"], source["url"])
        self.assertNotIn(source["plainText"], found.text)
        self.assertEqual(missing.json()["route"], "notion_playbook_qa")
        self.assertEqual(missing.json()["outcome"], "no_evidence")
        self.assertEqual(selector.call_count, 2)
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
