from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import stat
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any
from unittest.mock import patch

from fastapi import Request
from fastapi.testclient import TestClient

from boxer_company.assistant.contracts import (
    AssistantLink,
    AssistantMessage,
    CompanyAssistantResult,
    SourceReference,
)
from boxer_company_adapter_slack.api.client import (
    _deserialize_result,
)
from boxer_company_api.app import (
    _initialize_request_log_readiness,
    _secure_request_log_leaf,
    create_company_api_app,
)
from boxer_company_api.assistant.schemas import AssistantTurnInput
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)

_TOKEN = "s" * 48
_REQUEST_ID = "req-company-api-001"


class _FakeRuntime:
    def __init__(
        self,
        result: CompanyAssistantResult | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self.result = result
        self.error = error
        self.requests: list[Any] = []
        self.stages: list[str] = []

    def answer(self, request: Any) -> CompanyAssistantResult | None:
        self.requests.append(request)
        if self.error is not None:
            raise self.error
        return self.result

    def answer_stage(
        self,
        request: Any,
        stage: str,
        *,
        on_partial_result: Any = None,
    ) -> CompanyAssistantResult | None:
        del on_partial_result
        self.requests.append(request)
        self.stages.append(stage)
        if self.error is not None:
            raise self.error
        return self.result


class _SshOpenFailureRuntime(_FakeRuntime):
    def answer_stage(self, request: Any, stage: str) -> CompanyAssistantResult | None:
        from boxer_company.integrations.mda import _open_mda_device_ssh

        result = super().answer_stage(request, stage)
        # 인증과 open 전송 중 어느 단계에서 실패할지는 각 테스트의 MDA 대역이 정한다.
        try:
            _open_mda_device_ssh("MB2-C00419", host="private-ssh-host")
        except TimeoutError:
            pass
        return result


def _settings(
    *,
    tenant_ids: tuple[str, ...] = ("TENANT-1",),
    channels: tuple[str, ...] = ("slack",),
    actor_ids: tuple[str, ...] = ("ACTOR-1",),
    capabilities: tuple[str, ...] = ("assistant.turn.read",),
    configuration_error: str | None = None,
    live_device_enabled: bool = True,
    operations_enabled: bool = True,
    request_log_enabled: bool = False,
    request_log_path: str = "/var/lib/boxer-company-api/request_log.db",
) -> CompanyApiSettings:
    callers = ()
    if configuration_error is None:
        callers = (
            CompanyApiCallerSettings(
                caller_id="slack-prod",
                token=_TOKEN,
                tenant_ids=frozenset(tenant_ids),
                channels=frozenset(channels),
                actor_ids=frozenset(actor_ids),
                capabilities=frozenset(capabilities),
            ),
        )
    return CompanyApiSettings(
        host="127.0.0.1",
        port=8010,
        callers=callers,
        configuration_error=configuration_error,
        live_device_enabled=live_device_enabled,
        operations_enabled=operations_enabled,
        request_log_enabled=request_log_enabled,
        request_log_path=request_log_path,
    )


def _headers(
    *,
    token: str = _TOKEN,
    request_id: str = _REQUEST_ID,
) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "X-Request-ID": request_id,
    }


def _payload(**overrides: Any) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "tenantId": "TENANT-1",
        "actorId": "ACTOR-1",
        "channel": "slack",
        "conversationId": "THREAD-1",
        "question": "12345678910 최근 촬영 영상 몇 개야?",
        "locale": "ko",
        "contextEntries": [
            {
                "kind": "message",
                "source": "slack",
                "authorId": "ACTOR-1",
                "text": "이전 질문",
                "createdAt": "2026-07-28T01:02:03Z",
            }
        ],
        "scope": {
            "barcode": "12345678910",
            "channelContextId": "C01",
        },
    }
    payload.update(overrides)
    return payload


def _audit_context(
    *,
    message_id: str = "1784800000.000002",
    user_name: str = "테스트 사용자",
) -> dict[str, Any]:
    """실제 Slack reply가 가진 thread/permalink identity를 고정한다."""

    thread_id = "1784800000.000001"
    return {
        "eventType": "app_mention",
        "userName": user_name,
        "channelId": "C01",
        "messageId": message_id,
        "threadId": thread_id,
        "isThreadRoot": False,
        "permalink": (
            "https://workspace.slack.com/archives/C01/"
            f"p{message_id.replace('.', '')}"
            f"?thread_ts={thread_id}&cid=C01"
        ),
        "threadPermalink": (
            "https://workspace.slack.com/archives/C01/"
            "p1784800000000001"
        ),
    }


def _operations_audit_payload(
    *,
    message_id: str = "1784800000.000002",
    operation_action: dict[str, Any] | None = None,
) -> dict[str, Any]:
    audit_context = _audit_context(message_id=message_id)
    overrides: dict[str, Any] = {
        "question": "MB2-C00419 박스 2.4.1 업데이트",
        "conversationId": audit_context["threadId"],
        "routeGroup": "operations",
        "scope": {"channelContextId": audit_context["channelId"]},
        "auditContext": audit_context,
        "contextEntries": [],
    }
    if operation_action is not None:
        overrides["operationAction"] = operation_action
    return _payload(**overrides)


def _read_request_log_rows(db_path: str) -> list[dict[str, Any]]:
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        return [
            dict(row)
            for row in connection.execute(
                "SELECT * FROM request_log ORDER BY seq"
            ).fetchall()
        ]
    finally:
        connection.close()


def _direct_turn_request(
    *,
    request_id: str,
    accept_ndjson: bool,
) -> Request:
    """TestClient body buffering 없이 endpoint 연결 수명만 분리해 검증한다."""

    headers = [
        (b"authorization", f"Bearer {_TOKEN}".encode("ascii")),
        (b"x-request-id", request_id.encode("ascii")),
    ]
    if accept_ndjson:
        headers.append((b"accept", b"application/x-ndjson"))
    return Request(
        {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/internal/v1/assistant/turns",
            "raw_path": b"/internal/v1/assistant/turns",
            "query_string": b"",
            "headers": headers,
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }
    )


class CompanyApiContractTests(unittest.TestCase):
    def test_operations_feature_off_blocks_before_runtime(self) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="app_user_lookup",
                outcome="answered",
                messages=(AssistantMessage(body="조회 결과"),),
            )
        )
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                ),
                operations_enabled=False,
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )

        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-operations-off"),
                json=_payload(
                    question="12345678910 유저 조회",
                    routeGroup="operations",
                ),
            )

        self.assertEqual(response.status_code, 503)
        self.assertFalse(response.json()["retryable"])
        self.assertEqual(runtime.requests, [])

    def test_download_delivery_ack_reuses_request_id_after_initial_turn(
        self,
    ) -> None:
        download_uri = "https://download.example/a.motion.mp4?token=opaque"
        delivery = {
            "barcode": "48194663047",
            "logDate": "2026-03-06",
            "usedExpandedScope": False,
            "records": [
                {
                    "deviceName": "MB2-C00419",
                    "deviceSeq": 41,
                    "hospitalSeq": 5,
                    "hospitalRoomSeq": 8,
                    "hospitalName": "테스트병원",
                    "roomName": "1진료실",
                    "fileNames": ["a.motion.mp4"],
                    "downloadFileNames": ["a.motion.mp4"],
                }
            ],
        }
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_file_download",
                outcome="answered",
                messages=(
                    AssistantMessage(
                        body="**장비 영상 다운로드 결과**",
                        delivery_scope="requester",
                        mention_actor=False,
                        private_links=(
                            AssistantLink(
                                label="a.motion.mp4",
                                uri=download_uri,
                            ),
                        ),
                    ),
                ),
                operation_result={
                    "kind": "device_file_download_delivery",
                    "status": "pending",
                    "failureNotice": "DM 전송 실패",
                    "linkCount": 1,
                    "links": [
                        {
                            "deviceName": "MB2-C00419",
                            "fileName": "a.motion.mp4",
                        }
                    ],
                    "delivery": delivery,
                },
            )
        )
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                ),
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        request_id = "req-download-delivery-same-id"
        initial_payload = _payload(
            question="48194663047 2026-03-06 영상 다운로드",
            routeGroup="operations",
            scope={"channelContextId": "C01"},
        )

        with patch(
            "boxer_company_api.app._persist_turn_request_log",
            return_value=True,
        ) as persist_request_log, TestClient(app) as client:
            initial = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id=request_id),
                json=initial_payload,
            )
            runtime.result = CompanyAssistantResult(
                route="device_file_download",
                outcome="answered",
                messages=(AssistantMessage(body="DM으로 보냈어"),),
            )
            delivery = initial.json()["operationResult"]["delivery"]
            action = {
                "name": "device_file_download_delivery",
                "phase": "delivered",
                "delivery": delivery,
            }
            # 처음 전달한 목록과 다르면 첫 번째 확인이라도 실행부에 도달하지 않는다.
            changed = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id=request_id),
                json={**initial_payload, "operationAction": {
                    **action, "delivery": {**delivery, "logDate": "2026-03-07"},
                }},
            )
            receipt = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id=request_id),
                json={**initial_payload, "operationAction": action},
            )

        self.assertEqual(changed.status_code, 409)
        self.assertEqual(initial.status_code, 200)
        self.assertEqual(receipt.status_code, 200)
        self.assertEqual(len(runtime.requests), 2)
        self.assertEqual(runtime.stages, ["operations", "operations"])
        self.assertEqual(
            runtime.requests[1].metadata["operation_action"],
            {
                "name": "device_file_download_delivery",
                "phase": "delivered",
                "delivery": {
                    "barcode": "48194663047",
                    "log_date": "2026-03-06",
                    "used_expanded_scope": False,
                    "records": [
                        {
                            "device_name": "MB2-C00419",
                            "device_seq": 41,
                            "hospital_seq": 5,
                            "hospital_room_seq": 8,
                            "hospital_name": "테스트병원",
                            "room_name": "1진료실",
                            "file_names": ["a.motion.mp4"],
                            "download_file_names": ["a.motion.mp4"],
                        }
                    ],
                },
            },
        )
        persist_request_log.assert_called_once()

    def test_disconnected_ndjson_consumer_does_not_cancel_worker_finalization(
        self,
    ) -> None:
        started = threading.Event()
        release = threading.Event()
        finalized = threading.Event()
        final = CompanyAssistantResult(
            route="device_box_update",
            outcome="answered",
            messages=(AssistantMessage(body="업데이트 완료"),),
        )

        class _BlockingMutationRuntime(_FakeRuntime):
            def answer_stage(
                self,
                request: Any,
                stage: str,
                *,
                on_partial_result: Any = None,
            ) -> CompanyAssistantResult:
                self.requests.append(request)
                self.stages.append(stage)
                assert callable(on_partial_result)
                on_partial_result(
                    CompanyAssistantResult(
                        route="device_box_update",
                        outcome="answered",
                        messages=(AssistantMessage(body="업데이트 진행 중"),),
                    )
                )
                started.set()
                if not release.wait(2):
                    raise RuntimeError("test release timeout")
                return final

        runtime = _BlockingMutationRuntime()
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                ),
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        endpoint = next(
            route.endpoint
            for route in app.routes
            if getattr(route, "path", None)
            == "/internal/v1/assistant/turns"
        )
        request_id = "req-ndjson-disconnect"
        turn = AssistantTurnInput.model_validate(
            _payload(
                question="MB2-C00419 박스 2.11.300 버전으로 업데이트해줘",
                routeGroup="operations",
                scope={
                    "deviceName": "MB2-C00419",
                    "channelContextId": "C01",
                },
            )
        )

        def observe_event(event: str, **_fields: Any) -> None:
            if event == "company_api_turn_completed":
                finalized.set()

        with patch(
            "boxer_company_api.app.emit_api_event",
            side_effect=observe_event,
        ):
            response = endpoint(
                _direct_turn_request(
                    request_id=request_id,
                    accept_ndjson=True,
                ),
                turn,
            )
            try:
                self.assertTrue(started.wait(1))
                # body iterator를 읽지 않고 닫아 client disconnect를 모사해도
                # 별도 daemon worker는 요청 소유권과 마감을 유지한다.
                asyncio.run(response.body_iterator.aclose())
            finally:
                release.set()
            self.assertTrue(finalized.wait(1))
            replay = endpoint(
                _direct_turn_request(
                    request_id=request_id,
                    accept_ndjson=False,
                ),
                turn,
            )

        self.assertEqual(replay.status_code, 200)
        replay_payload = json.loads(bytes(replay.body).decode("utf-8"))
        self.assertEqual(replay_payload["route"], "device_box_update")
        self.assertEqual(len(runtime.requests), 1)

    def test_ndjson_marks_uncertain_mutation_before_final_frame(self) -> None:
        uncertain = CompanyAssistantResult(
            route="device_power_off",
            outcome="failed",
            messages=(AssistantMessage(body="종료 결과를 확인하지 못했어"),),
            fallback_reason="operation_error",
        )

        class _UncertainMutationRuntime(_FakeRuntime):
            def answer_stage(
                self,
                request: Any,
                stage: str,
                *,
                on_partial_result: Any = None,
            ) -> CompanyAssistantResult:
                from boxer_company.devices.ssh_security import (
                    _mark_company_api_mutation_attempted,
                )

                del on_partial_result
                self.requests.append(request)
                self.stages.append(stage)
                _mark_company_api_mutation_attempted()
                return uncertain

        runtime = _UncertainMutationRuntime()
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                ),
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        request_id = "req-ndjson-uncertain-final"
        payload = _payload(
            question="MB2-C00419 장비 종료해줘",
            routeGroup="operations",
        )

        with TestClient(app) as client:
            streamed = client.post(
                "/internal/v1/assistant/turns",
                headers={
                    **_headers(request_id=request_id),
                    "Accept": "application/x-ndjson",
                },
                json=payload,
            )
            replay = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id=request_id),
                json=payload,
            )

        frames = [
            json.loads(line)
            for line in streamed.content.decode("utf-8").splitlines()
        ]
        self.assertEqual(frames[-1]["type"], "final")
        self.assertEqual(frames[-1]["result"]["outcome"], "failed")
        # final 관찰 시점에는 이미 uncertain marker가 고정돼 같은 ID를
        # 다시 실행할 수 없어야 한다.
        self.assertEqual(replay.status_code, 409)
        self.assertEqual(replay.json()["code"], "operation_in_progress")
        self.assertEqual(len(runtime.requests), 1)

    def test_operation_request_id_conflict_fails_before_second_runtime(self) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_power_off",
                outcome="answered",
                messages=(AssistantMessage(body="종료 요청 완료"),),
            )
        )
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                )
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )

        with TestClient(app) as client:
            first = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(),
                json=_payload(
                    question="MB2-C00419 장비 종료해줘",
                    routeGroup="operations",
                ),
            )
            conflict = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(),
                json=_payload(
                    question="MB2-C00570 장비 종료해줘",
                    routeGroup="operations",
                ),
            )

        self.assertEqual(first.status_code, 200)
        self.assertEqual(conflict.status_code, 409)
        self.assertEqual(conflict.json()["code"], "request_id_conflict")
        self.assertEqual(len(runtime.requests), 1)

    def test_mark_done_ack_receipt_survives_http_response(self) -> None:
        request_id = "slack-device-alert-ack-v1-http"
        receipt = {
            "kind": "device_health_alert_ack",
            "created": True,
            "actorUserId": "ACTOR-1",
            "acknowledgedAt": "2026-08-31T00:07:12+00:00",
            "target": {
                "hospital": "한국의료재단(영등포)",
                "room": "4층 초음파실9",
                "device": "MB2-A00140",
                "components": [],
                "issue": "녹화 파일 증가 정지",
            },
        }
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_health_alert_mark_done",
                outcome="answered",
                messages=(AssistantMessage(body="확인 완료"),),
                operation_result=receipt,
            )
        )
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                    "assistant.device.alert.execute",
                ),
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        payload = _payload(
            question="device health alert action",
            conversationId="1788134832.709819",
            routeGroup="operations",
            contextEntries=[],
            scope={"channelContextId": "C01"},
            operationAction={
                "name": "device_health_alert_mark_done",
                "phase": "execute",
                "target": {
                    "hospitalSeq": 84,
                    "hospitalName": "한국의료재단(영등포)",
                    "roomName": "4층 초음파실9",
                    "deviceName": "MB2-A00140",
                    "issue": "녹화 파일 증가 정지",
                    "alertCategory": "recording",
                    "problemComponents": [],
                },
            },
        )

        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id=request_id),
                json=payload,
            )

        self.assertEqual(response.status_code, 200)
        # 완료 영수증은 HTTP 전송과 슬랙의 역직렬화를 거쳐도 담당자와 시간을 보존해야 한다.
        self.assertEqual(response.json()["operationResult"], receipt)
        self.assertEqual(
            _deserialize_result(response, request_id).operation_result,
            receipt,
        )

    def test_failed_mutation_result_blocks_only_the_same_request_id(self) -> None:
        # route 내부 catch가 HTTP 예외 대신 failed 결과를 반환해도 실제
        # mutation 처리 여부가 불명인 동일 request ID만 재실행하지 않는다.
        result = CompanyAssistantResult(
            route="device_power_off",
            outcome="failed",
            messages=(AssistantMessage(body="처리 여부 불명"),),
            fallback_reason="operation_error",
        )

        class _AttemptedMutationRuntime(_FakeRuntime):
            def answer_stage(
                self,
                request: Any,
                stage: str,
            ) -> CompanyAssistantResult:
                from boxer_company.integrations.mda import (
                    _send_mda_device_command,
                )

                self.requests.append(request)
                self.stages.append(stage)
                try:
                    _send_mda_device_command(
                        "MB2-C00419",
                        command="power_off",
                    )
                except TimeoutError:
                    pass
                return result

        runtime = _AttemptedMutationRuntime()
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                )
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        payload = _payload(
            question="MB2-C00419 장비 종료해줘",
            routeGroup="operations",
        )

        with patch(
            "boxer_company.integrations.mda._get_mda_access_token",
            return_value="access-token",
        ), patch(
            "boxer_company.integrations.mda._execute_mda_graphql_request",
            side_effect=TimeoutError("result unknown"),
        ), TestClient(app) as client:
            first = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-uncertain-result-1"),
                json=payload,
            )
            second = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-uncertain-result-2"),
                json=payload,
            )

        self.assertEqual(first.status_code, 200)
        self.assertEqual(first.json()["outcome"], "failed")
        self.assertEqual(second.status_code, 200)
        self.assertEqual(second.json()["outcome"], "failed")
        self.assertEqual(len(runtime.requests), 2)

    def test_device_detail_unknown_failure_blocks_only_same_request_id(
        self,
    ) -> None:
        result = CompanyAssistantResult(
            route="device_detail",
            outcome="failed",
            messages=(AssistantMessage(body="SSH open 결과 불명"),),
            fallback_reason="dependency_error",
        )

        runtime = _SshOpenFailureRuntime(result)
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.device.probe",
                    "assistant.device.ssh.open",
                )
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        payload = _payload(
            question="MB2-C00419 장비 정보",
            routeGroup="device_detail",
        )

        with patch(
            "boxer_company.integrations.mda._get_mda_access_token",
            return_value="access-token",
        ), patch(
            "boxer_company.integrations.mda._execute_mda_graphql_request",
            side_effect=TimeoutError("result unknown"),
        ), TestClient(app) as client:
            first = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-detail-open-1"),
                json=payload,
            )
            second = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-detail-open-2"),
                json=payload,
            )

        self.assertEqual(first.status_code, 200)
        self.assertEqual(second.status_code, 200)
        self.assertEqual(len(runtime.requests), 2)

    def test_device_detail_requires_probe_and_open_capabilities_before_runtime(
        self,
    ) -> None:
        # 단일 turn이 probe와 필요 시 tunnel open까지 수행하므로 어느 한
        # 권한이라도 빠지면 runtime 호출 전에 거절해야 한다.
        for capabilities in (
            ("assistant.turn.read",),
            ("assistant.turn.read", "assistant.device.probe"),
            ("assistant.turn.read", "assistant.device.ssh.open"),
        ):
            with self.subTest(capabilities=capabilities):
                runtime = _FakeRuntime()
                app = create_company_api_app(
                    settings=_settings(capabilities=capabilities),
                    assistant_runtime=runtime,
                    readiness_probe=lambda: True,
                )

                with TestClient(app) as client:
                    response = client.post(
                        "/internal/v1/assistant/turns",
                        headers=_headers(),
                        json=_payload(routeGroup="device_detail"),
                    )

                self.assertEqual(response.status_code, 403)
                self.assertEqual(
                    response.json()["code"],
                    "caller_not_allowed",
                )
                self.assertEqual(runtime.requests, [])
                self.assertEqual(runtime.stages, [])

    def test_server_prematch_blocks_operation_capability_bypass_without_hint(
        self,
    ) -> None:
        runtime = _FakeRuntime()
        app = create_company_api_app(
            settings=_settings(),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )

        responses = []
        with TestClient(app) as client:
            for suffix, route_group in (
                ("missing", None),
                ("freeform", "freeform"),
            ):
                payload = _payload(
                    question="MB2-C00419 장비 종료해줘",
                    scope={"deviceName": "MB2-C00419"},
                )
                if route_group is not None:
                    payload["routeGroup"] = route_group
                responses.append(
                    client.post(
                        "/internal/v1/assistant/turns",
                        headers=_headers(
                            request_id=f"req-prematch-operation-{suffix}"
                        ),
                        json=payload,
                    )
                )

        # 누락과 낮춘 hint 모두 server matcher 기준 execute 권한을 요구한다.
        self.assertEqual(
            [response.status_code for response in responses],
            [403, 403],
        )
        self.assertTrue(
            all(
                response.json()["code"] == "caller_not_allowed"
                for response in responses
            )
        )
        self.assertEqual(runtime.requests, [])

    def test_server_prematch_runs_and_replays_unhinted_mutation_once(
        self,
    ) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_power_off",
                outcome="answered",
                messages=(AssistantMessage(body="종료 요청 완료"),),
            )
        )
        app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.operation.execute",
                )
            ),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        payload = _payload(
            question="MB2-C00419 장비 종료해줘",
            scope={"deviceName": "MB2-C00419"},
        )

        with TestClient(app) as client:
            first = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-prematch-operation-replay"),
                json=payload,
            )
            replay = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-prematch-operation-replay"),
                json=payload,
            )

        # effective group은 runtime stage와 mutation fingerprint 양쪽에 같다.
        self.assertEqual(first.status_code, 200)
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(replay.json(), first.json())
        self.assertEqual(runtime.stages, ["operations"])
        self.assertEqual(
            runtime.requests[0].metadata["route_group"],
            "operations",
        )

    def test_server_prematch_protects_unhinted_live_device_detail(
        self,
    ) -> None:
        denied_runtime = _FakeRuntime()
        denied_app = create_company_api_app(
            settings=_settings(),
            assistant_runtime=denied_runtime,
            readiness_probe=lambda: True,
        )
        accepted_runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_detail",
                outcome="answered",
                messages=(AssistantMessage(body="장비 상세 결과"),),
            )
        )
        accepted_app = create_company_api_app(
            settings=_settings(
                capabilities=(
                    "assistant.turn.read",
                    "assistant.device.probe",
                    "assistant.device.ssh.open",
                )
            ),
            assistant_runtime=accepted_runtime,
            readiness_probe=lambda: True,
        )
        payload = _payload(
            question="MB2-C00419 장비 정보",
            scope={"deviceName": "MB2-C00419"},
        )

        with TestClient(denied_app) as client:
            denied = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-prematch-detail-denied"),
                json=payload,
            )
        with TestClient(accepted_app) as client:
            accepted = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-prematch-detail-accepted"),
                json=payload,
            )
            mismatched = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(request_id="req-prematch-detail-drift"),
                json={**payload, "routeGroup": "structured"},
            )

        self.assertEqual(denied.status_code, 403)
        self.assertEqual(denied_runtime.requests, [])
        self.assertEqual(accepted.status_code, 200)
        self.assertEqual(mismatched.status_code, 422)
        self.assertEqual(mismatched.json()["code"], "validation_failed")
        self.assertEqual(accepted_runtime.stages, ["structured"])
        self.assertEqual(
            accepted_runtime.requests[0].metadata["route_group"],
            "device_detail",
        )

    def test_request_log_failure_latches_readiness_after_success_response(
        self,
    ) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="barcode_query",
                outcome="answered",
                messages=(AssistantMessage(body="조회 결과"),),
            )
        )
        with patch(
            "boxer_company_api.app._initialize_request_log_readiness",
            return_value=True,
        ), patch(
            "boxer_company_api.app._secure_request_log_leaf",
            return_value=True,
        ), patch(
            "boxer_company_api.app._ensure_request_log_schema"
        ), patch(
            "boxer_company_api.app._save_request_log_record",
            side_effect=RuntimeError("secret-must-not-leak"),
        ), patch("boxer_company_api.app.emit_api_event") as emit_api_event:
            app = create_company_api_app(
                settings=_settings(request_log_enabled=True),
                assistant_runtime=runtime,
                readiness_probe=lambda: True,
            )
            with TestClient(app) as client:
                response = client.post(
                    "/internal/v1/assistant/turns",
                    headers=_headers(),
                    json=_payload(routeGroup="barcode"),
                )
                readiness = client.get("/health/ready")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(readiness.status_code, 503)
        failed_events = [
            call
            for call in emit_api_event.call_args_list
            if call.args == ("company_api_request_log_persist_failed",)
        ]
        self.assertEqual(len(failed_events), 1)
        self.assertEqual(failed_events[0].kwargs["error_type"], "RuntimeError")

    def test_operations_request_log_does_not_copy_sensitive_question(self) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="app_user_lookup",
                outcome="answered",
                messages=(
                    AssistantMessage(
                        body="민감 조회 결과",
                        delivery_scope="requester",
                    ),
                ),
            )
        )
        question = "12345678910 유저 전화번호 조회"

        with patch(
            "boxer_company_api.app._initialize_request_log_readiness",
            return_value=True,
        ), patch(
            "boxer_company_api.app._secure_request_log_leaf",
            return_value=True,
        ), patch(
            "boxer_company_api.app._ensure_request_log_schema"
        ), patch(
            "boxer_company_api.app._save_request_log_record"
        ) as save_request_log:
            app = create_company_api_app(
                settings=_settings(
                    capabilities=(
                        "assistant.turn.read",
                        "assistant.operation.execute",
                    ),
                    request_log_enabled=True,
                ),
                assistant_runtime=runtime,
                readiness_probe=lambda: True,
            )
            with TestClient(app) as client:
                response = client.post(
                    "/internal/v1/assistant/turns",
                    headers=_headers(),
                    json=_payload(
                        question=question,
                        routeGroup="operations",
                    ),
                )

        self.assertEqual(response.status_code, 200)
        record = save_request_log.call_args.args[0]
        self.assertEqual(record["requestText"], "[민감 operations 요청]")
        self.assertEqual(
            record["normalizedQuestion"],
            "[민감 operations 요청]",
        )
        self.assertNotIn(question, str(record))

    def test_request_log_receipt_rejects_missing_or_changed_identity(self) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_box_update",
                outcome="answered",
                messages=(AssistantMessage(body="조회 완료"),),
            )
        )
        action = {
            "name": "request_log_delivery",
            "phase": "receipt",
            "delivered": False,
            "replyCount": 0,
            "firstRepliedAtUtc": None,
            "errorType": "RuntimeError",
        }
        capabilities = (
            "assistant.turn.read",
            "assistant.operation.execute",
        )

        with tempfile.TemporaryDirectory() as temp_dir, patch(
            "boxer_company_api.app._initialize_request_log_storage",
            return_value=None,
        ):
            db_path = str(Path(temp_dir).resolve() / "request-log.db")
            app = create_company_api_app(
                settings=_settings(
                    capabilities=capabilities,
                    request_log_enabled=True,
                    request_log_path=db_path,
                ),
                assistant_runtime=runtime,
                readiness_probe=lambda: True,
            )
            with TestClient(app) as client:
                missing = client.post(
                    "/internal/v1/assistant/turns",
                    headers=_headers(),
                    json=_operations_audit_payload(
                        message_id="1784800000.000003",
                        operation_action=action,
                    ),
                )
                original = {**_operations_audit_payload(), "question": "MB2-C00419 박스 업데이트"}
                headers = _headers(request_id="slack:TENANT-1:C01:1784800000.000002")
                initial = client.post(
                    "/internal/v1/assistant/turns",
                    headers=headers,
                    json=original,
                )
                # 같은 멘션에 다른 메시지의 ID를 붙여도 새 작업으로 예약되면 안 된다.
                duplicate = client.post(
                    "/internal/v1/assistant/turns",
                    headers=_headers(request_id="slack:TENANT-1:C01:1784800000.000003"),
                    json=original,
                )
                self.assertEqual(duplicate.status_code, 409)
                # 같은 메시지의 원래 작업을 다른 읽기로 덮거나 다른 질문으로 마감할 수 없다.
                receipt = {**original, "operationAction": action}
                for conflicting in (
                    {**original, "question": "81000000000 유저 조회"},
                    {**receipt, "question": "MB2-C00420 전원 꺼"},
                    {**receipt, "auditContext": {**original["auditContext"], "userName": "다른 사용자"}},
                ):
                    response = client.post(
                        "/internal/v1/assistant/turns", headers=headers, json=conflicting,
                    )
                    self.assertEqual(response.status_code, 409)
                rows = _read_request_log_rows(db_path)
                confirmed = client.post(
                    "/internal/v1/assistant/turns",
                    headers=headers,
                    json=receipt,
                )

        self.assertEqual(missing.status_code, 409)
        self.assertEqual(initial.status_code, 200)
        self.assertEqual(confirmed.status_code, 200)
        self.assertEqual(len(runtime.requests), 1)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["status"], "pending_delivery")
        self.assertEqual(rows[0]["userName"], "테스트 사용자")

    def test_mutation_replay_waits_until_pending_delivery_is_persisted(
        self,
    ) -> None:
        from boxer_company_api import app as app_module

        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="device_box_update",
                outcome="answered",
                messages=(AssistantMessage(body="업데이트 완료"),),
            )
        )
        final_row_persisted = threading.Event()
        release_final_persist = threading.Event()
        original_persist = app_module._persist_turn_request_log

        def persist_with_barrier(**kwargs: Any) -> bool:
            persisted = original_persist(**kwargs)
            if (
                kwargs.get("status_override") is None
                and kwargs.get("outcome") == "answered"
            ):
                final_row_persisted.set()
                if not release_final_persist.wait(2):
                    raise RuntimeError("test release timeout")
            return persisted

        with tempfile.TemporaryDirectory() as temp_dir, patch(
            "boxer_company_api.app._initialize_request_log_storage",
            return_value=None,
        ):
            db_path = str(Path(temp_dir).resolve() / "request-log.db")
            app = create_company_api_app(
                settings=_settings(
                    capabilities=(
                        "assistant.turn.read",
                        "assistant.operation.execute",
                    ),
                    request_log_enabled=True,
                    request_log_path=db_path,
                ),
                assistant_runtime=runtime,
                readiness_probe=lambda: True,
            )
            first_result: dict[str, Any] = {}
            with patch(
                "boxer_company_api.app._persist_turn_request_log",
                side_effect=persist_with_barrier,
            ), TestClient(app) as first_client, TestClient(app) as replay_client:
                worker = threading.Thread(
                    target=lambda: first_result.setdefault(
                        "response",
                        first_client.post(
                            "/internal/v1/assistant/turns",
                            headers=_headers(),
                            json=_operations_audit_payload(),
                        ),
                    )
                )
                worker.start()
                try:
                    self.assertTrue(final_row_persisted.wait(1))
                    busy = replay_client.post(
                        "/internal/v1/assistant/turns",
                        headers=_headers(),
                        json=_operations_audit_payload(),
                    )
                finally:
                    release_final_persist.set()
                    worker.join(2)
                replay = replay_client.post(
                    "/internal/v1/assistant/turns",
                    headers=_headers(),
                    json=_operations_audit_payload(),
                )
                receipt = replay_client.post(
                    "/internal/v1/assistant/turns",
                    headers=_headers(),
                    json=_operations_audit_payload(
                        operation_action={
                            "name": "request_log_delivery",
                            "phase": "receipt",
                            "delivered": True,
                            "replyCount": 1,
                            "firstRepliedAtUtc": (
                                "2026-08-21T01:02:03Z"
                            ),
                            "errorType": None,
                        }
                    ),
                )
                rows = _read_request_log_rows(db_path)

        self.assertFalse(worker.is_alive())
        self.assertEqual(first_result["response"].status_code, 200)
        self.assertEqual(busy.status_code, 409)
        self.assertEqual(busy.json()["code"], "operation_in_progress")
        self.assertEqual(replay.status_code, 200)
        self.assertEqual(receipt.status_code, 200)
        self.assertEqual(rows[0]["status"], "answered")
        self.assertEqual(len(runtime.requests), 1)

    def test_request_log_startup_rejects_unsafe_local_paths_without_repair(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir).resolve()
            unsafe_mode = root / "unsafe-mode.db"
            unsafe_mode.touch(mode=0o600)
            unsafe_mode.chmod(0o644)
            with patch(
                "boxer_company_api.app._initialize_request_log_storage"
            ) as initialize:
                mode_ready = _initialize_request_log_readiness(
                    enabled=True,
                    db_path=str(unsafe_mode),
                )
            self.assertFalse(mode_ready)
            initialize.assert_not_called()
            self.assertEqual(
                stat.S_IMODE(unsafe_mode.stat().st_mode),
                0o644,
            )

            target = root / "target.db"
            target.touch(mode=0o600)
            symlink = root / "request-log-link.db"
            symlink.symlink_to(target)
            with patch(
                "boxer_company_api.app._initialize_request_log_storage"
            ) as initialize:
                symlink_ready = _initialize_request_log_readiness(
                    enabled=True,
                    db_path=str(symlink),
                )
            self.assertFalse(symlink_ready)
            initialize.assert_not_called()
            self.assertTrue(symlink.is_symlink())

            owned = root / "owner.db"
            owned.touch(mode=0o600)
            with patch(
                "boxer_company_api.app.os.geteuid",
                return_value=os.geteuid() + 1,
            ), patch(
                "boxer_company_api.app._initialize_request_log_storage"
            ) as initialize:
                self.assertFalse(_secure_request_log_leaf(owned))
                owner_ready = _initialize_request_log_readiness(
                    enabled=True,
                    db_path=str(owned),
                )
            self.assertFalse(owner_ready)
            initialize.assert_not_called()

    def test_missing_and_invalid_tokens_share_the_same_safe_problem(self) -> None:
        runtime = _FakeRuntime()
        app = create_company_api_app(
            settings=_settings(),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )

        with TestClient(app) as client:
            missing = client.post(
                "/internal/v1/assistant/turns",
                headers={"X-Request-ID": _REQUEST_ID},
                json=_payload(),
            )
            invalid = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(token="x" * 48),
                json=_payload(),
            )

        self.assertEqual(missing.status_code, 401)
        self.assertEqual(invalid.status_code, 401)
        self.assertEqual(missing.json()["code"], "authentication_failed")
        self.assertEqual(invalid.json()["code"], "authentication_failed")
        self.assertEqual(
            missing.headers["www-authenticate"],
            "Bearer",
        )
        self.assertEqual(runtime.requests, [])

    def test_caller_scope_is_checked_before_runtime_execution(self) -> None:
        cases = (
            ("tenant", _payload(tenantId="TENANT-2")),
            ("channel", _payload(channel="web")),
            ("actor", _payload(actorId="ACTOR-2")),
            (
                "context source",
                _payload(
                    contextEntries=[
                        {
                            "kind": "message",
                            "source": "widget",
                            "authorId": "ACTOR-1",
                            "text": "위조된 다른 채널 문맥",
                        }
                    ]
                ),
            ),
            (
                "anonymous actor",
                _payload(actorId=None),
            ),
        )
        for label, payload in cases:
            with self.subTest(label=label):
                runtime = _FakeRuntime()
                app = create_company_api_app(
                    settings=_settings(),
                    assistant_runtime=runtime,
                    readiness_probe=lambda: True,
                )
                with TestClient(app) as client:
                    response = client.post(
                        "/internal/v1/assistant/turns",
                        headers=_headers(),
                        json=payload,
                    )

                self.assertEqual(response.status_code, 403)
                self.assertEqual(response.json()["code"], "caller_not_allowed")
                self.assertEqual(runtime.requests, [])

    def test_body_cannot_supply_role_or_capabilities(self) -> None:
        runtime = _FakeRuntime()
        app = create_company_api_app(
            settings=_settings(),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )
        payload = _payload()
        payload["role"] = "admin"
        payload["capabilities"] = ["*"]

        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(),
                json=payload,
            )

        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.json()["code"], "validation_failed")
        self.assertNotIn("admin", response.text)
        self.assertNotIn("capabilities", response.text)
        self.assertEqual(runtime.requests, [])

    def test_internal_actions_jobs_and_unsafe_sources_are_not_exposed(self) -> None:
        runtime = _FakeRuntime(
            CompanyAssistantResult(
                route="safe_read",
                outcome="answered",
                messages=(AssistantMessage(body="안전한 결과"),),
                sources=(
                    SourceReference(
                        source_id="bad",
                        title="bad",
                        uri="file:///tmp/secret",
                    ),
                    SourceReference(
                        source_id="signed",
                        title="signed",
                        uri=(
                            "https://storage.example/file?"
                            "X-Amz-Signature=must-not-leak"
                        ),
                    ),
                    SourceReference(
                        source_id="azure-signed",
                        title="azure-signed",
                        uri=(
                            "https://storage.example/file?"
                            "sig=must-not-leak"
                        ),
                    ),
                    SourceReference(
                        source_id="fragment-token",
                        title="fragment-token",
                        uri=(
                            "https://identity.example/callback"
                            "#access_token=must-not-leak"
                        ),
                    ),
                    SourceReference(
                        source_id="safe-anchor",
                        title="safe-anchor",
                        uri="https://www.notion.so/source#safe-heading",
                    ),
                ),
            )
        )
        app = create_company_api_app(
            settings=_settings(),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )

        with TestClient(app) as client:
            response = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(),
                json=_payload(),
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json()["sources"],
            [
                {
                    "sourceId": "safe-anchor",
                    "title": "safe-anchor",
                    "uri": "https://www.notion.so/source#safe-heading",
                    "score": None,
                }
            ],
        )
        self.assertNotIn("must-not-leak", response.text)

    def test_runtime_exception_is_sanitized(self) -> None:
        runtime = _FakeRuntime(
            error=RuntimeError("secret-database-host must not leak"),
        )
        app = create_company_api_app(
            settings=_settings(),
            assistant_runtime=runtime,
            readiness_probe=lambda: True,
        )

        with TestClient(app, raise_server_exceptions=False) as client:
            response = client.post(
                "/internal/v1/assistant/turns",
                headers=_headers(),
                json=_payload(),
            )

        self.assertEqual(response.status_code, 500)
        self.assertEqual(response.json()["code"], "internal_error")
        self.assertNotIn("secret-database-host", response.text)
        self.assertEqual(
            set(response.json()),
            {
                "type",
                "title",
                "status",
                "code",
                "requestId",
                "retryable",
            },
        )

if __name__ == "__main__":
    unittest.main()
