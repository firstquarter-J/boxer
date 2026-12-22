from __future__ import annotations

import json
import logging
import unittest
from dataclasses import dataclass, replace
from typing import Any

import requests

from boxer_company.assistant import CompanyAssistantRequest
from boxer_company_adapter_slack.api.client import (
    CompanyApiAmbiguousTimeoutError,
    CompanyApiAvailabilityError,
    CompanyApiClientSettings,
    CompanyApiContractError,
    CompanyAssistantApiClient,
)

_TOKEN = "service-token-" + ("x" * 40)
_TRACEPARENT = (
    "00-0123456789abcdef0123456789abcdef-"
    "0123456789abcdef-01"
)
_QUESTION = "회사 노션에서 커머스 운영 기준 찾아줘"
_SILENT_LOGGER = logging.getLogger(f"{__name__}.silent")
_SILENT_LOGGER.disabled = True
@dataclass
class _FakeResponse:
    status_code: int
    payload: Any
    content_type: str
    raw_content: bytes = b"{}"

    @property
    def headers(self) -> dict[str, str]:
        return {"content-type": self.content_type}

    @property
    def content(self) -> bytes:
        return self.raw_content

    def json(self) -> Any:
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


class _FakeSession:
    def __init__(self, *results: Any) -> None:
        self.results = list(results)
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, **kwargs: Any) -> _FakeResponse:
        self.calls.append({"url": url, **kwargs})
        if not self.results:
            raise AssertionError("unexpected HTTP request")
        result = self.results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


class _FakeStreamResponse:
    def __init__(
        self,
        *lines: bytes,
        content_type: str = "application/x-ndjson",
    ) -> None:
        self.status_code = 200
        self.headers = {"content-type": content_type}
        self.lines = list(lines)
        self.closed = False

    def iter_lines(self, **_kwargs: Any) -> Any:
        yield from self.lines

    def close(self) -> None:
        self.closed = True


class _CollectingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def _settings(
    *,
    max_retries: int = 0,
) -> CompanyApiClientSettings:
    return CompanyApiClientSettings(
        base_url="http://127.0.0.1:8010",
        token=_TOKEN,
        connect_timeout_sec=2.0,
        read_timeout_sec=90.0,
        max_retries=max_retries,
    )


def _request(
    *,
    request_id: str = "slack:T1:C1:1785312000.000001",
    context_entries: tuple[dict[str, Any], ...] = (),
    metadata: dict[str, Any] | None = None,
) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id=request_id,
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="1785312000.000001",
        question=_QUESTION,
        locale="ko",
        context_entries=context_entries,
        metadata=metadata or {"channel_id": "C1"},
    )


def _success_payload(
    request_id: str,
    *,
    outcome: str = "answered",
) -> dict[str, Any]:
    return {
        "requestId": request_id,
        "route": "company_notion_qa",
        "outcome": outcome,
        "messages": [
            {
                "body": "**회사 Notion 문서 답변**",
                "deliveryScope": "conversation",
                "mentionActor": True,
                "format": "commonmark",
            }
        ],
        "sources": [
            {
                "sourceId": "notion-source",
                "title": "운영 기준",
                "uri": "https://app.notion.com/p/operations",
                "score": 0.9,
            }
        ],
        "usedLlm": True,
        "fallbackReason": None,
    }


def _success_response(
    request_id: str,
    *,
    outcome: str = "answered",
) -> _FakeResponse:
    return _FakeResponse(
        status_code=200,
        payload=_success_payload(request_id, outcome=outcome),
        content_type="application/json",
    )


def _stream_line(payload: dict[str, Any]) -> bytes:
    return json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")


def _problem_response(
    request_id: str,
    *,
    status: int,
    code: str,
    retryable: bool,
) -> _FakeResponse:
    return _FakeResponse(
        status_code=status,
        payload={
            "type": f"urn:boxer-company-api:problem:{code}",
            "title": "Safe problem",
            "status": status,
            "code": code,
            "requestId": request_id,
            "retryable": retryable,
        },
        content_type="application/problem+json",
    )


def _client(
    session: _FakeSession,
    *,
    settings: CompanyApiClientSettings | None = None,
    sleep: Any = lambda _seconds: None,
    logger: logging.Logger | None = None,
    traceparent: str = _TRACEPARENT,
) -> CompanyAssistantApiClient:
    return CompanyAssistantApiClient(
        settings or _settings(),
        session=session,
        sleep=sleep,
        traceparent_factory=lambda: traceparent,
        logger=logger or _SILENT_LOGGER,
    )


class CompanyApiClientContractTests(unittest.TestCase):
    def test_question_rejects_injected_device_and_memory_scope_before_sending(self) -> None:
        stamp = "1785312000.000001"
        request = _request(metadata={"channel_id": "C1", "message_id": stamp})
        identity = {
            "workspaceId": "T1", "channelId": "C1", "actorId": "U1",
            "threadTs": stamp, "currentMessageTs": stamp,
            "channelKind": "channel", "triggerKind": "app_mention",
        }
        session = _FakeSession()
        api = _client(session)
        for invalid in (
            replace(request, metadata={**request.metadata, "device_name": "MB2-X00001"}),
            replace(request, memory_context={**identity, "retrievalId": "previous"}),
        ):
            with self.assertRaises(CompanyApiContractError):
                api.answer(invalid, route_group="question")
        self.assertFalse(session.calls)

    def test_progress_malformed_error_and_eof_are_ambiguous_no_retry(
        self,
    ) -> None:
        request = _request(request_id="req-progress-ambiguous")
        valid_result = _success_payload(request.request_id)
        safe_problem = {
            "type": "urn:boxer-company-api:problem:internal_error",
            "title": "Internal server error",
            "status": 500,
            "code": "internal_error",
            "requestId": request.request_id,
            "retryable": False,
        }
        cases = (
            (
                "partial_eof",
                _FakeStreamResponse(
                    _stream_line(
                        {"type": "partial", "result": valid_result}
                    )
                ),
            ),
            (
                "mismatched_request",
                _FakeStreamResponse(
                    _stream_line(
                        {
                            "type": "final",
                            "result": _success_payload("another-request"),
                        }
                    )
                ),
            ),
            (
                "error",
                _FakeStreamResponse(
                    _stream_line(
                        {"type": "error", "problem": safe_problem}
                    )
                ),
            ),
        )
        for label, response in cases:
            with self.subTest(label=label):
                session = _FakeSession(
                    response,
                    _success_response(request.request_id),
                )
                with self.assertRaises(CompanyApiAmbiguousTimeoutError):
                    _client(
                        session,
                        settings=_settings(max_retries=2),
                    ).answer_with_progress(
                        request,
                        route_group="operations",
                        on_partial_result=lambda _result: None,
                    )
                self.assertEqual(len(session.calls), 1)
                self.assertTrue(response.closed)

    def test_rejects_unknown_or_sensitive_operation_receipt_shape(self) -> None:
        request = _request()
        payload = _success_payload(request.request_id)
        payload["operationResult"] = {
            "kind": "sms_delivery",
            "provider": "solapi",
            "deliveryStatus": "accepted",
            "groupId": "GROUP-1",
            "messageId": "MESSAGE-1",
            "acceptedAt": "2026-08-14T12:34:56+09:00",
            "target": {
                "hospital": "테스트병원",
                "room": "2진료실",
                "device": "MB2-C00419",
                "components": [],
                "issue": "확인 필요",
            },
            "phoneNumber": "01012345678",
        }
        session = _FakeSession(
            _FakeResponse(200, payload, "application/json")
        )

        with self.assertRaises(CompanyApiContractError):
            _client(session).answer(request, route_group="operations")

    def test_operations_and_questions_never_retry_transport_or_503(
        self,
    ) -> None:
        # 장비 작업과 자연어 해석은 전송 결과가 불명확하거나 503이어도
        # 같은 요청을 두 번째 POST로 다시 보내지 않는다.
        request = replace(
            _request(),
            question="MB2-C00419 장비 정보",
        )
        cases = (
            (
                requests.exceptions.ReadTimeout(),
                CompanyApiAmbiguousTimeoutError,
            ),
            (
                _problem_response(
                    request.request_id,
                    status=503,
                    code="service_not_ready",
                    retryable=True,
                ),
                CompanyApiAvailabilityError,
            ),
        )
        for route_group in ("question", "device_detail", "operations", "natural_language_read"):
            for first_result, error_type in cases:
                with self.subTest(
                    route_group=route_group,
                    result_type=type(first_result).__name__,
                ):
                    session = _FakeSession(
                        first_result,
                        _success_response(request.request_id),
                    )

                    with self.assertRaises(error_type):
                        _client(
                            session,
                            settings=_settings(max_retries=2),
                        ).answer(
                            request,
                            route_group=route_group,
                        )

                    self.assertEqual(len(session.calls), 1)

    def test_redirect_and_invalid_media_type_are_never_followed(self) -> None:
        request = _request()
        for response in (
            _FakeResponse(
                status_code=307,
                payload={},
                content_type="text/html",
            ),
            _FakeResponse(
                status_code=200,
                payload=_success_payload(request.request_id),
                content_type="text/plain",
            ),
        ):
            with self.subTest(status=response.status_code):
                session = _FakeSession(response)
                with self.assertRaises(CompanyApiContractError):
                    _client(session).answer(request)
                self.assertFalse(
                    session.calls[0]["allow_redirects"]
                )

    def test_error_and_logs_never_include_sensitive_transport_content(
        self,
    ) -> None:
        logger = logging.getLogger(
            f"{__name__}.safe-log"
        )
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        handler = _CollectingHandler()
        logger.addHandler(handler)
        request = _request()
        secret_answer = "secret-answer-body"
        response = _problem_response(
            request.request_id,
            status=500,
            code="internal_error",
            retryable=True,
        )
        response.raw_content = (
            f"{_TOKEN}|{_QUESTION}|{secret_answer}".encode()
        )

        try:
            with self.assertRaises(
                CompanyApiAvailabilityError
            ) as raised:
                _client(
                    _FakeSession(response),
                    logger=logger,
                ).answer(request)
        finally:
            logger.removeHandler(handler)

        diagnostics = "\n".join(
            [str(raised.exception), *handler.messages]
        )
        self.assertNotIn(_TOKEN, diagnostics)
        self.assertNotIn(_QUESTION, diagnostics)
        self.assertNotIn(secret_answer, diagnostics)


if __name__ == "__main__":
    unittest.main()
