import json
import unittest
from unittest.mock import patch

from boxer.answering import synthesize_retrieval_answer
from boxer_company.knowledge.evidence_rules import _transform_company_retrieval_payload


class CompanyNotionRetrievalRulesTests(unittest.TestCase):
    def test_public_and_company_masks_apply_to_nested_evidence(self) -> None:
        evidence = {"rows": [{"fullName": ["Alex"], "babyNickname": ["Nova"], "note": "demo@example.org"}]}
        # 공개 마스킹 설정을 꺼도 회사 고유 이름 필드는 모델 요청에서 계속 보호한다.
        for enabled, full_name, note in ((True, "A**x", "***@***"), (False, "Alex", "demo@example.org")):
            with (
                self.subTest(enabled=enabled),
                patch("boxer.retrieval.synthesis.s.LLM_SYNTHESIS_MASKING_ENABLED", enabled),
                patch("boxer.retrieval.synthesis._ask_ollama_chat", return_value="ok") as model,
            ):
                synthesize_retrieval_answer(
                    "목록을 요약해 줘", "", evidence, provider="ollama",
                    evidence_transform=_transform_company_retrieval_payload,
                )
                expected = {"rows": [{"fullName": [full_name], "babyNickname": ["N**a"], "note": note}]}
                self.assertIn(json.dumps(expected, separators=(",", ":")), model.call_args.args[0])
        self.assertEqual(evidence["rows"][0]["babyNickname"], ["Nova"])


if __name__ == "__main__":
    unittest.main()
