from __future__ import annotations

from typing import Any

import pytest
import requests

from boxer_company.hpa.workflow import HpaChangePollState
from boxer_company_adapter_slack.api.client import (
    CompanyApiAmbiguousTimeoutError,
    CompanyApiClientSettings,
)
from boxer_company_adapter_slack.hpa.api_client import (
    HpaChangeApiClient,
    HpaChangeRemoteDelivery,
)
from boxer_company_adapter_slack.hpa.reporter import run_hpa_change_remote_reporter_once
from boxer_company_adapter_slack.hpa.routes import (
    HpaChangeAttachment,
    HpaChangeRequest,
)


class _Response:
    def __init__(self, payload: dict[str, Any], status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code

    def json(self) -> dict[str, Any]:
        return self._payload


class _Session:
    def __init__(self, responses: list[Any]) -> None:
        self.responses = list(responses)
        self.calls: list[dict[str, Any]] = []

    def post(self, url: str, **kwargs: Any) -> _Response:
        self.calls.append({"url": url, **kwargs})
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


class _CorrelatedSession(_Session):
    def post(self, url: str, **kwargs: Any) -> _Response:
        # 실제 API처럼 응답 request ID를 각 pull/ACK 요청에 맞춰 돌려준다.
        response = super().post(url, **kwargs)
        response._payload["requestId"] = kwargs["headers"]["X-Request-ID"]
        return response


class _Slack:
    def __init__(self, *, fail_at: int = 0) -> None:
        self.fail_at = fail_at
        self.calls: list[dict[str, Any]] = []

    def chat_postMessage(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        if self.fail_at and len(self.calls) == self.fail_at:
            raise RuntimeError("slack failed")
        return {"ok": True, "ts": "1720580999.000001"}


def _settings() -> CompanyApiClientSettings:
    return CompanyApiClientSettings(
        base_url="http://10.40.99.44:8010",
        token="t" * 48,
        connect_timeout_sec=1,
        operations_read_timeout_sec=30,
        max_retries=0,
    )


def _request() -> HpaChangeRequest:
    return HpaChangeRequest(
        request_key="slack:TWORK:C02C08K7YEN:1720580400.000100",
        workspace_id="TWORK",
        channel_id="C02C08K7YEN",
        thread_ts="1720580000.000001",
        thread_url=(
            "https://lifexio.slack.com/archives/C068FVD5V7Y/"
            "p1720580000000001"
        ),
        event_ts="1720580400.000100",
        requester_user_id="U07A5FM5XPD",
        thread_text="Bonus 프롬프트 변경을 검토해줘",
        attachments=(
            HpaChangeAttachment(
                name="handoff.txt",
                size_bytes=11,
                content="prompt body",
            ),
        ),
        initiator_user_id="U07A5FM5XPD",
        source_channel_id="C068FVD5V7Y",
        source_message_ts="1720580000.000001",
        selection_mode="linked_message",
        response_thread_url=(
            "https://lifexio.slack.com/archives/C02C08K7YEN/"
            "p1720580000000001"
        ),
    )


def _delivery() -> HpaChangeRemoteDelivery:
    return HpaChangeRemoteDelivery(
        delivery_id="hpa-delivery:" + "a" * 64,
        task_id="hpa-20260827140000-12345678-12345678",
        workspace_id="TWORK",
        channel_id="C02C08K7YEN",
        thread_ts="1720580000.000001",
        state=HpaChangePollState.NEEDS_CLARIFICATION,
        workflow_phase="review",
        result={"status": "needs_clarification"},
        request_text="Bonus 프롬프트 변경",
    )


def _pending_session(request_text: str) -> _CorrelatedSession:
    delivery = _delivery()
    return _CorrelatedSession(
        [
            _Response(
                {
                    "requestId": "",
                    "deliveries": [
                        {
                            "deliveryId": delivery.delivery_id,
                            "hpaRequestId": delivery.task_id,
                            "workspaceId": delivery.workspace_id,
                            "channelId": delivery.channel_id,
                            "threadTs": delivery.thread_ts,
                            "state": "running",
                            "workflowPhase": "review",
                            "result": {},
                            "prUrls": [],
                            "requestSource": {
                                "text": request_text,
                                "attachmentNames": ["handoff.txt"],
                            },
                        }
                    ],
                    "autoRetryAllowed": False,
                }
            ),
            _Response(
                {
                    "requestId": "",
                    "deliveryId": delivery.delivery_id,
                    "acknowledged": True,
                    "hpaRequestId": delivery.task_id,
                    "jobStatus": "running",
                    "implementationDispatchStarted": False,
                    "autoRetryAllowed": False,
                }
            ),
        ]
    )


def test_multiline_request_source_reaches_renderer_and_exact_delivery_ack() -> None:
    request_text = "Bonus 프롬프트를 변경해줘\n\n변경 사항\n1. 제목 수정\n2. 안내문 수정"
    session = _pending_session(request_text)
    client = HpaChangeApiClient(_settings(), workspace_id="TWORK", session=session)
    slack = _Slack()
    rendered_requests: list[str] = []

    def render(delivery: HpaChangeRemoteDelivery) -> tuple[str, ...]:
        rendered_requests.append(delivery.to_poll_result().job.request_text)
        return ("검토 작업을 진행 중이야",)

    # LF가 있는 정상 원문 때문에 running 알림과 뒤따르는 ACK가 함께
    # 막혔던 경로를 HTTP response부터 mock Slack 전송까지 이어 검증한다.
    assert run_hpa_change_remote_reporter_once(
        client, slack, renderer=render
    ) == 1

    assert rendered_requests == [request_text]
    assert len(slack.calls) == 1
    assert len(session.calls) == 2
    assert session.calls[1]["json"] == {
        "workspaceId": "TWORK",
        "taskId": _delivery().task_id,
        "deliveryId": _delivery().delivery_id,
        "state": "running",
    }


def test_submit_read_timeout_is_ambiguous_and_not_retried() -> None:
    session = _Session([requests.exceptions.ReadTimeout("timeout")])
    client = HpaChangeApiClient(_settings(), workspace_id="TWORK", session=session)

    with pytest.raises(CompanyApiAmbiguousTimeoutError):
        client.submit_request(_request())

    assert len(session.calls) == 1


def test_remote_reporter_does_not_ack_partial_slack_delivery() -> None:
    delivery = _delivery()

    class _Api:
        def __init__(self) -> None:
            self.acks: list[Any] = []

        def pull_pending(self):
            return (delivery,)

        def acknowledge_delivery(self, item):
            self.acks.append(item)

    api = _Api()
    slack = _Slack(fail_at=2)

    sent = run_hpa_change_remote_reporter_once(
        api,  # type: ignore[arg-type]
        slack,
        renderer=lambda _item: ("검토 결과", "추가 질문"),
    )

    assert sent == 0
    assert api.acks == []
    assert len(slack.calls) == 2
