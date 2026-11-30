import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from boxer.answering import AnswerEngine
from boxer.retrieval.document_qa import KnowledgeAnswer, answer_knowledge_question
from boxer.retrieval.knowledge import MarkdownKnowledgeSource


class PublicDocumentQuestionTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "docs"
        self.root.mkdir()
        self.path = self.root / "leave.md"
        self.quote = "휴가 신청은 사흘 전에 접수합니다."
        self.path.write_text("# 휴가 규정\n" + self.quote, encoding="utf-8")
        self.source = MarkdownKnowledgeSource(self.root)

    def ask(self, question, engine):
        return answer_knowledge_question(question, source=self.source, engine=engine)

    def test_same_topic_rephrased_without_model_and_live_source_updates(self):
        engine = AnswerEngine(provider="")
        for question in ("휴가 신청 시점", "휴가는 언제 접수하나요?"):
            with self.subTest(question=question):
                result = self.ask(question, engine)
                self.assertEqual(result.text, self.quote)
                self.assertEqual([doc.source_uri for doc in result.sources], ["leave.md"])
        self.path.unlink()
        self.assertEqual(self.ask("휴가 신청", engine), KnowledgeAnswer())

    def test_different_vocabulary_uses_only_questions_for_rewrite_and_verified_quote(self):
        # 두 표현에 겹치는 주제어가 없어도 재검색은 같은 원본을 이용한다.
        other_text = "다른 자료의 고유한 비공개 본문"
        (self.root / "other.md").write_text("# 출입\n" + other_text, encoding="utf-8")
        synthesize = Mock(side_effect=[
            json.dumps({"query": "휴가 신청"}),
            json.dumps({"source": 1, "quote": self.quote}),
        ])
        engine = AnswerEngine(provider="claude", synthesize=synthesize)
        self.source.search = Mock(wraps=self.source.search)
        result = self.ask("쉬려면 며칠 전까지 말해야 해?", engine)
        self.assertEqual(result.text, self.quote)
        self.assertEqual(result.sources[0].source_uri, "leave.md")
        self.assertEqual(self.source.search.call_count, 2)
        rewrite, answer = synthesize.call_args_list
        self.assertEqual(rewrite.kwargs["evidence_payload"], {})
        self.assertEqual(
            answer.kwargs["evidence_payload"],
            [{"source": 1, "title": "휴가 규정", "passage": self.quote}],
        )

    def test_incidental_match_is_retried_through_source_search(self):
        # 날짜 단어가 우연히 겹친 문서는 모델이 거절하고 검색 범위는 소스가 결정한다.
        (self.root / "shipping.md").write_text("# 배송\n며칠 전 배송된 운송장", encoding="utf-8")
        synthesize = Mock(side_effect=[
            "null", '{"query":"휴가 신청"}', json.dumps({"source": 1, "quote": self.quote}),
        ])
        engine = AnswerEngine(provider="claude", synthesize=synthesize)
        filtered_source = Mock(spec=["search"])
        filtered_source.search.side_effect = self.source.search
        answer = answer_knowledge_question("며칠 전까지 쉬겠다고 말해?", source=filtered_source, engine=engine)
        self.assertEqual(answer.text, self.quote)
        self.assertEqual(answer.sources[0].source_uri, "leave.md")
        self.assertEqual(filtered_source.search.call_count, 2)
        self.assertTrue(all(call.kwargs["limit"] == 3 for call in filtered_source.search.call_args_list))

    def test_unrelated_question_and_unverified_model_output_have_no_citation(self):
        self.assertEqual(self.ask("비품 구입", AnswerEngine(provider="")), KnowledgeAnswer())
        # 영어 문자열 일부만 일치해도 해당 어절 자체가 없는 근거를 반환하지 않는다.
        (self.root / "syntax.md").write_text("# Syntax\nUse a comma.", encoding="utf-8")
        self.assertEqual(self.ask("tax?", AnswerEngine(provider="")), KnowledgeAnswer())
        for response in ("null", "invalid", '{"source":true,"quote":"휴가"}',
                         '{"source":2,"quote":"휴가"}', '{"source":1,"quote":"일주일"}'):
            with self.subTest(response=response):
                engine = AnswerEngine(provider="claude", synthesize=Mock(return_value=response))
                self.assertEqual(self.ask("휴가 규정", engine), KnowledgeAnswer())

    def test_contact_quote_uses_original_text_from_the_selected_document_only(self):
        first = "first@example.test"
        second = "second@example.test"
        phone = "010-0000-1234"
        self.path.write_text(
            f"# 지원 {first}\n일반 문의는 {first}로, 긴급 문의는 {second} 또는 {phone}으로 연락하세요.",
            encoding="utf-8",
        )
        question = f"지원 문서에 있는 {first} 말고 긴급 연락처는?"
        masked = "긴급 문의는 ***@*** 또는 010****1234으로 연락하세요."
        model_reply = json.dumps({"source": 1, "quote": masked})
        with patch("boxer.retrieval.synthesis._ask_ollama_chat", return_value=model_reply) as model:
            answer = self.ask(question, AnswerEngine(provider="ollama"))
        self.assertEqual(answer.text, f"긴급 문의는 {second} 또는 {phone}으로 연락하세요.")
        self.assertEqual([doc.source_uri for doc in answer.sources], ["leave.md"])
        prompt = model.call_args.args[0]
        self.assertIn(masked, prompt)
        for contact in (first, second, phone):
            self.assertNotIn(contact, prompt)

        for quote in ("***@***", "***@", "010****", second):
            with self.subTest(quote=quote):
                fake = Mock(return_value=json.dumps({"source": 1, "quote": quote}))
                self.assertEqual(self.ask(question, AnswerEngine(provider="ollama", synthesize=fake)), KnowledgeAnswer())

    def test_rewritten_contact_question_keeps_model_input_redacted(self):
        contact = "support@example.test"
        self.path.write_text(f"# 지원 정책\n문의를 접수할 곳은 {contact}입니다.", encoding="utf-8")
        # 첫 검색이 빗나간 경우에도 검색어 재작성과 문서 선택 요청 모두 가린다.
        source = Mock(spec=["search"])
        source.search.side_effect = [[], self.source.search("지원 정책")]
        replies = ['{"query":"지원 정책"}', json.dumps({"source": 1, "quote": "***@***입니다."})]
        with patch("boxer.retrieval.synthesis._ask_ollama_chat", side_effect=replies) as model:
            answer = answer_knowledge_question(
                f"{contact} 맞나요?", source=source, engine=AnswerEngine(provider="ollama"),
            )
        self.assertEqual(answer.text, f"{contact}입니다.")
        self.assertEqual(model.call_count, 2)
        for call in model.call_args_list:
            self.assertNotIn(contact, call.args[0])

    def test_model_timeout_uses_original_lexical_match_only(self):
        failed = AnswerEngine(provider="ollama", synthesize=Mock(side_effect=TimeoutError()))
        self.assertEqual(self.ask("휴가", failed).text, self.quote)
        rewritten = Mock(side_effect=['{"query":"휴가"}', TimeoutError()])
        self.assertEqual(
            self.ask("쉬는 날", AnswerEngine(provider="ollama", synthesize=rewritten)),
            KnowledgeAnswer(),
        )

    def test_markdown_links_outside_configured_root_are_excluded(self):
        outside = self.root.parent / "outside.md"
        outside.write_text("# 계정\n기밀 문서", encoding="utf-8")
        (self.root / "other.md").symlink_to(outside)
        (self.root / "missing.md").symlink_to(self.root / "missing-target.md")
        self.assertEqual([doc.source_uri for doc in self.source.load_documents()], ["leave.md"])


if __name__ == "__main__":
    unittest.main()
