import json
import unittest
from unittest.mock import patch

import httpx
from anthropic import Anthropic

from boxer.answering import (
    AnswerEngine,
    AnswerRequest,
    AnswerResult,
)


class AnswerEngineTests(unittest.TestCase):
    def test_answer_passes_normalized_context_and_evidence_to_provider(self) -> None:
        calls: list[dict] = []

        def synthesize(**kwargs):
            calls.append(kwargs)
            return "근거 기반 답변"

        engine = AnswerEngine(
            provider="claude",
            provider_client=object(),
            synthesize=synthesize,
        )
        result = engine.answer(
            AnswerRequest(
                question="질문",
                evidence={"route": "example"},
                context_entries=(
                    {
                        "kind": "message",
                        "source": "slack",
                        "author_id": "U1",
                        "text": "이전 질문",
                    },
                ),
                system_prompt="system",
                extra_rules="\n추가 규칙",
                max_tokens=123,
            )
        )

        self.assertEqual(
            result,
            AnswerResult(
                text="근거 기반 답변",
                provider="claude",
                used_llm=True,
            ),
        )
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["question"], "질문")
        self.assertEqual(calls[0]["thread_context"], "U1: 이전 질문")
        self.assertEqual(calls[0]["evidence_payload"], {"route": "example"})
        self.assertIsNotNone(calls[0]["provider_client"])
        self.assertEqual(calls[0]["max_tokens"], 123)

    def test_timeout_is_returned_as_safe_structured_failure(self) -> None:
        def timeout(**kwargs):
            raise TimeoutError("secret provider detail")

        result = AnswerEngine(
            provider="ollama",
            synthesize=timeout,
        ).answer(
            AnswerRequest(
                question="질문",
                evidence={"private": "raw evidence"},
            )
        )

        self.assertEqual(result.text, "")
        self.assertFalse(result.used_llm)
        self.assertEqual(result.failure_reason, "timeout")
        self.assertNotIn("secret", repr(result))
        self.assertNotIn("raw evidence", repr(result))

    def test_json_request_preserves_the_wire_contract_for_supported_and_older_models(self):
        schema = {
            "type": "object", "properties": {"category": {"type": "string"}},
            "required": ["category"], "additionalProperties": False,
        }
        payloads = []

        def reply(request):
            payloads.append(json.loads(request.content))
            return httpx.Response(200, json={
                "id": "synthetic", "type": "message", "role": "assistant",
                "model": payloads[-1]["model"], "stop_reason": "end_turn",
                "content": [{"type": "text", "text": '{"category":"sample"}'}],
                "usage": {"input_tokens": 1, "output_tokens": 1},
            })

        with (
            httpx.Client(transport=httpx.MockTransport(reply)) as transport,
            Anthropic(api_key="synthetic", http_client=transport) as client,
            patch("boxer.core.llm._refresh_claude_oauth_token"),
        ):
            engine = AnswerEngine(provider="claude", provider_client=client)
            for model in ("claude-sonnet-5-5", "claude-3-haiku-20240307"):
                with patch("boxer.core.llm.s.ANTHROPIC_MODEL", model):
                    answer = engine.answer(AnswerRequest("Classify", {}, output_schema=schema))
                self.assertEqual(answer.text, '{"category":"sample"}')
            engine.answer(AnswerRequest("Summarize", {}))

        self.assertEqual(len(payloads), 3)
        self.assertEqual(payloads[0]["output_config"]["format"], {"type": "json_schema", "schema": schema})
        self.assertNotIn("output_config", payloads[1])
        self.assertNotIn("output_config", payloads[2])
        for payload in payloads[:2]:
            self.assertIn('"category"', payload["messages"][0]["content"])
            self.assertNotIn("direct yes/no", payload["messages"][0]["content"])
        self.assertIn("direct yes/no", payloads[2]["messages"][0]["content"])

if __name__ == "__main__":
    unittest.main()
