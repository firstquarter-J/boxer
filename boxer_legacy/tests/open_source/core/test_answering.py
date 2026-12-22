import json
import unittest
from unittest.mock import Mock, patch

import httpx
from anthropic import Anthropic

from boxer.answering import (
    AnswerEngine,
    AnswerRequest,
    AnswerResult,
)


class AnswerEngineTests(unittest.TestCase):
    def test_provider_errors_are_classified_without_logging_payloads(self) -> None:
        request = AnswerRequest("질문", {"private": "raw evidence"})
        for error, reason in (
            (TimeoutError("secret"), "timeout"),
            (RuntimeError("secret timed out"), "timeout"),
            (ValueError("secret"), "provider_error"),
        ):
            engine = AnswerEngine(provider="ollama", synthesize=Mock(side_effect=error))
            with self.subTest(reason=reason), self.assertLogs("boxer.answering") as logs:
                result = engine.answer(request)
                self.assertEqual(result, AnswerResult("", "ollama", False, failure_reason=reason))
                self.assertNotIn("secret", str(logs.output))
                self.assertNotIn("raw evidence", str(logs.output))

    def test_claude_schema_and_system_cache_apply_only_to_the_selected_request(self):
        schema = {
            "type": "object", "properties": {"category": {"type": "string"}},
            "required": ["category"], "additionalProperties": False,
        }
        payloads = []
        usage = {
            "input_tokens": 18, "output_tokens": 6,
            "cache_creation_input_tokens": 40, "cache_read_input_tokens": 4096,
        }
        stop_reason = "end_turn"

        def reply(request):
            payloads.append(json.loads(request.content))
            return httpx.Response(200, json={
                "id": "synthetic", "type": "message", "role": "assistant",
                "model": payloads[-1]["model"], "stop_reason": stop_reason,
                "content": [{"type": "text", "text": '{"category":"sample"}'}],
                "usage": {**usage, "extra": "private"},
            })

        with (
            httpx.Client(transport=httpx.MockTransport(reply)) as transport,
            Anthropic(api_key="synthetic", http_client=transport) as client,
            patch("boxer.core.llm._refresh_claude_oauth_token"),
            patch("boxer.core.llm.s.ANTHROPIC_MODEL", "claude-3-haiku-20240307"),
        ):
            engine = AnswerEngine(provider="claude", provider_client=client)
            answer = engine.answer(AnswerRequest(
                "Classify", {"value": "dynamic"}, system_prompt="Fixed instructions",
                context_entries=({"kind": "message", "source": "slack", "author_id": "U1", "text": "이전 질문"},),
                model="claude-haiku-5-5", output_schema=schema, cache_system_prompt=True, max_tokens=123,
            ))
            self.assertEqual(answer.text, '{"category":"sample"}')
            self.assertEqual(answer.usage, usage)
            engine.answer(AnswerRequest("Classify", {}, output_schema=schema))
            engine.answer(AnswerRequest("Summarize", {}))
            # 스키마에 맞는 본문이 있어도 거부와 출력 중단은 사용량만 보존한다.
            for stop_reason in ("refusal", "max_tokens"):
                result = engine.answer(AnswerRequest("Classify", {}, output_schema=schema))
                self.assertEqual(result, AnswerResult("", "claude", False, "invalid_output", usage))

        self.assertEqual(payloads[0]["max_tokens"], 123)
        self.assertEqual(payloads[0]["model"], "claude-haiku-5-5")
        self.assertEqual(payloads[0]["system"], [
            {"type": "text", "text": "Fixed instructions", "cache_control": {"type": "ephemeral"}},
        ])
        self.assertNotIn("cache_control", payloads[0])
        self.assertNotIn("cache_control", json.dumps(payloads[0]["messages"]))
        prompt = payloads[0]["messages"][0]["content"]
        self.assertIn("dynamic", prompt)
        self.assertIn("U1: 이전 질문", prompt)
        self.assertEqual(payloads[1]["model"], "claude-3-haiku-20240307")
        self.assertIsInstance(payloads[1]["system"], str)
        self.assertEqual(payloads[0]["output_config"]["format"], {"type": "json_schema", "schema": schema})
        self.assertNotIn("output_config", payloads[1])
        self.assertNotIn("output_config", payloads[2])
        self.assertNotIn('"category"', prompt)
        self.assertIn('"category"', payloads[1]["messages"][0]["content"])

    def test_ollama_uses_native_schema_and_reports_only_available_usage(self):
        schema = {"type": "object", "properties": {"label": {"type": "string"}}, "additionalProperties": False}
        # 구조화된 문자열 안에서는 추론 태그도 값의 일부다. 일반 답변에서만 제거한다.
        raw = '{"label":"a<think>b</think>c"}'
        with (
            patch("boxer.core.llm.request.urlopen") as post,
            patch("boxer.core.llm.s.OLLAMA_MODEL", "default"),
        ):
            post.return_value.__enter__.return_value.read.side_effect = [
                json.dumps({"message": {"content": raw}, "prompt_eval_count": 12, "eval_count": 2}).encode(),
                b'{"message":{"content":"<think>reasoning</think>plain text"}}',
            ]
            engine = AnswerEngine(provider="ollama")
            answer = engine.answer(AnswerRequest("Classify", {}, output_schema=schema, model="local"))
            plain = engine.answer(AnswerRequest("Summarize", {}))
        structured, unstructured = (json.loads(call.args[0].data) for call in post.call_args_list)
        self.assertEqual(structured["model"], "local")
        self.assertEqual(structured["format"], schema)
        self.assertNotIn("additionalProperties", structured["messages"][-1]["content"])
        self.assertEqual(answer.text, raw)
        self.assertEqual(answer.usage, {
            "input_tokens": 12, "output_tokens": 2,
            "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0,
        })
        self.assertEqual(unstructured["model"], "default")
        self.assertNotIn("format", unstructured)
        self.assertIsNone(plain.usage)
        self.assertEqual(plain.text, "plain text")

    def test_ollama_does_not_accept_partial_json_as_a_complete_result(self):
        engine = AnswerEngine(provider="ollama")
        with patch("boxer.core.llm.request.urlopen") as post:
            for status in ({"done": False}, {"done_reason": "length"}, {"error": "private"}):
                post.return_value.__enter__.return_value.read.return_value = json.dumps({
                    **status, "message": {"content": "{}"},
                }).encode()
                result = engine.answer(AnswerRequest("Classify", {}, output_schema={"type": "object"}))
                self.assertEqual(result, AnswerResult("", "ollama", False, "invalid_output"))

if __name__ == "__main__":
    unittest.main()
