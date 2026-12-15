import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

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
