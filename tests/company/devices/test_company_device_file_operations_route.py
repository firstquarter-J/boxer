from __future__ import annotations

from dataclasses import replace
from datetime import date
from threading import Event
from unittest.mock import Mock, patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.routing.files import resolve_device_file_operation_scope
from boxer_company.assistant.routing.operations import match_company_operation_route
from boxer_company.devices import file_transfer, files
from boxer_company.devices.files import _build_device_file_scope_request_message
from boxer_company.devices.routes.files import (
    DeviceFileOperationsAssistantRoute,
    DeviceFileOperationsRouteDeps,
    build_trusted_mda_recovery_scope_metadata,
)
from boxer_company.devices.ssh_security import company_api_device_ssh_context

_BARCODE = "48194663047"
_DEVICE = "MB2-C00419"


def _request(
    question: str,
    *,
    metadata: dict[str, object] | None = None,
) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="REQ-FILE-OP-1",
        tenant_id="TENANT-1",
        actor_id="ACTOR-1",
        channel="test",
        conversation_id="CONVERSATION-1",
        question=question,
        locale="ko",
        metadata={**(metadata or {}), "route_group": "operations"},
    )


def _deps(**changes: object) -> DeviceFileOperationsRouteDeps:
    base = DeviceFileOperationsRouteDeps(
        s3_client_factory=Mock(return_value=object()),
        recordings_loader=Mock(
            return_value={
                "summary": {"recordingCount": 1},
                "rows": [{"deviceSeq": None}],
            }
        ),
        device_contexts_loader=Mock(
            return_value=[{"deviceName": _DEVICE}]
        ),
        hospital_room_device_loader=Mock(
            return_value=[{"deviceName": _DEVICE}]
        ),
        locate_files=Mock(return_value=("*파일 조회 결과*", {"records": []})),
        check_log_upload=Mock(
            return_value=("*장비 로그 업로드 확인*", {})
        ),
        send_device_command=Mock(return_value={"ok": True}),
        create_activity_log=Mock(return_value={"status": True}),
        s3_query_enabled=lambda: True,
        db_configured=lambda: True,
        mda_configured=lambda: True,
        device_runtime_configured=lambda: True,
        download_configured=lambda: True,
        recovery_enabled=lambda: True,
        recovery_configured=lambda: True,
    )
    return replace(base, **changes)


def test_download_refuses_device_outside_requested_room() -> None:
    question = (
        "12345678901 병원명: 테스트산부인과(수원) 병실명: 영상의학과 "
        "날짜: 2026-03-06 장비명: MB2-C00999 영상 다운로드"
    )
    room_loader = Mock(return_value=[{"deviceName": _DEVICE}])
    mapping_loader = Mock(return_value=[{"deviceName": "MB2-C00999"}])
    locate = Mock(return_value=("*파일 조회 결과*", {"records": []}))
    route = DeviceFileOperationsAssistantRoute(
        _deps(
            hospital_room_device_loader=room_loader,
            device_contexts_loader=mapping_loader,
            locate_files=locate,
        )
    )

    result = route.handle(_request(question))

    assert result is not None
    assert result.outcome == "needs_input"
    assert result.fallback_reason == "device_scope_required"
    room_loader.assert_called_once_with("테스트산부인과(수원)", "영상의학과")
    mapping_loader.assert_not_called()
    locate.assert_not_called()


def test_file_scope_prompt_round_trips_without_expanding_the_target() -> None:
    # 박서가 실제로 제시한 2차 입력을 그대로 보내도 MDA의 병원명과 병실명을 보존한다.
    example = _build_device_file_scope_request_message(_BARCODE, "장비 매핑 없음").split("`")[-2]
    deps = _deps()
    route = DeviceFileOperationsAssistantRoute(deps)
    result = route.handle(_request(example))
    assert result is not None and result.outcome == "answered"
    deps.hospital_room_device_loader.assert_called_once_with("개발실", "개발진료실")
    assert deps.locate_files.call_args.kwargs["allow_hospital_expansion"] is False


def test_file_command_requires_one_action_and_one_target_before_remote_access() -> None:
    deps = _deps(hospital_room_device_loader=Mock(return_value=[
        {"deviceName": _DEVICE}, {"deviceName": "MB2-X00002"},
    ]))
    route = DeviceFileOperationsAssistantRoute(deps)
    assert route.handle(_request(f"{_BARCODE} 2026-03-06 복구 말고 영상다운")) is None
    assert route.handle(_request(f"{_DEVICE} 로그 업로드 확인하지마")) is None
    # 전달 확인이 불완전해도 원문으로 다운로드를 다시 실행하지 않는다.
    assert route.handle(_request(
        f"{_BARCODE} 2026-03-06 영상다운",
        metadata={"operation_action": {"name": "device_file_download_delivery"}},
    )) is None
    assert route.handle(_request(f"{_BARCODE}\n개발실\n81000000000\n2026-03-06\n영상다운")) is None
    result = route.handle(_request(f"{_BARCODE}\n서울 예시병원\nA-2\n2026-03-06\n영상다운"))
    assert result is not None and result.fallback_reason == "device_scope_ambiguous"
    deps.hospital_room_device_loader.assert_called_once_with("서울 예시병원", "A-2")
    deps.check_log_upload.assert_not_called()
    deps.locate_files.assert_not_called()


def test_file_commands_use_only_the_validated_date_and_target() -> None:
    deps = _deps()
    route = DeviceFileOperationsAssistantRoute(deps)
    # 장비명의 1218이나 기간을 날짜로 해석하면 다른 날의 영상이 전달되거나 복구된다.
    assert route.handle(_request(f"{_BARCODE} 12/1-3 영상복구")) is None
    # 일자가 잘못된 연월일에서 앞부분만 취해 12월 1일을 복구하면 안 된다.
    invalid = route.handle(_request(f"{_BARCODE} 12/1/32 영상복구"))
    assert invalid is not None and invalid.fallback_reason == "invalid_request"
    missing = route.handle(_request(f"{_BARCODE} MB2-1218 영상다운"))
    assert missing is not None and missing.fallback_reason == "date_required"
    request = _request(f"{_BARCODE} MB2-1218 어제 영상다운")
    mismatch = route.handle(replace(request, metadata={**request.metadata, "device_name": _DEVICE}))
    assert mismatch is not None and mismatch.fallback_reason == "device_scope_required"
    deps.recordings_loader.assert_not_called()

    # 병실명과 날짜의 월이 같은 경우에도 요청 날짜를 그대로 유지한다.
    numeric_room = _request(f"{_BARCODE} 2026-12-18 테스트병원 병실명 12 영상다운")
    assert resolve_device_file_operation_scope(numeric_room) == (_BARCODE, "2026-12-18")

    # 슬랙 알림의 대상 검증과 API에서 실제로 조회하는 날짜가 같아야 한다.
    with patch("boxer_company.assistant.routing.common._current_local_date", return_value=date(2026, 12, 21)):
        assert resolve_device_file_operation_scope(request) == (_BARCODE, "2026-12-20")
        result = route.handle(request)
    assert result is not None and result.outcome == "answered"
    deps.locate_files.assert_called_once()
    assert deps.locate_files.call_args.args[1:3] == (_BARCODE, "2026-12-20")


def test_log_upload_never_skips_a_new_target_to_reuse_an_old_room() -> None:
    deps = _deps()
    route = DeviceFileOperationsAssistantRoute(deps)
    location = {"source": "slack", "author_id": "ACTOR-1", "text": "테스트병원 2진료실"}
    request = replace(_request("로그 업로드"), channel="slack", context_entries=(location,))
    changed = {**location, "text": "장비명: MB2-X00001"}
    assert route.handle(replace(request, context_entries=(location, changed))) is None
    # 장비명을 빠뜨린 경우 뒤의 날짜로 장비를 만들거나 과거 병실로 돌아가지 않는다.
    incomplete = replace(request, question="장비명 2026-12-18 로그 업로드")
    assert match_company_operation_route(incomplete) is None
    assert route.handle(incomplete) is None
    deps.hospital_room_device_loader.assert_not_called()
    deps.check_log_upload.assert_not_called()

    assert route.handle(request).outcome == "answered"
    deps.hospital_room_device_loader.assert_called_once_with("테스트병원", "2진료실")
    deps.check_log_upload.assert_called_once()


def test_thread_download_uses_only_the_requesters_last_unambiguous_target() -> None:
    deps = _deps()
    route = DeviceFileOperationsAssistantRoute(deps)
    request = replace(_request("2026-03-06 영상다운"), channel="slack")
    previous = {"source": "slack", "author_id": "ACTOR-1", "text": _BARCODE}
    for entries in (
        ({**previous, "author_id": "ACTOR-2"},),
        (previous, {**previous, "text": "바코드 1234"}),
        ({**previous, "text": f"{_BARCODE} 말고"},),
    ):
        result = route.handle(replace(request, context_entries=entries))
        assert result is not None and result.fallback_reason == "barcode_scope_required"
    deps.recordings_loader.assert_not_called()

    # 날짜만 바꾼 후속에서 앞서 지정한 장비를 버리고 병원 전체로 넓히지 않는다.
    scoped = {**previous, "text": f"<@UBOT> {_BARCODE} {_DEVICE} 2026-03-05 영상다운"}
    result = route.handle(replace(request, context_entries=(scoped,)))
    assert result.outcome == "answered"
    call = deps.locate_files.call_args
    assert call.args[1:3] == (_BARCODE, "2026-03-06")
    assert call.kwargs["allow_hospital_expansion"] is False
    assert [row["deviceName"] for row in call.kwargs["device_contexts"]] == [_DEVICE]


def test_download_uses_single_api_probe_with_private_links() -> None:
    long_url = (
        "https://download.example/a.motion.mp4?X-Amz-Security-Token="
        + "a" * 3_500
    )
    payload = {
        "request": {"usedExpandedScope": False},
        "records": [
            {
                "sessions": [
                    {
                        "download": {
                            "downloads": [
                                {
                                    "ok": True,
                                    "fileName": "a.motion.mp4",
                                    "url": long_url,
                                }
                            ]
                        }
                    }
                ]
            }
        ],
    }
    locate = Mock(
        return_value=(
            f"*장비 영상 다운로드 결과*\n• 파일: <{long_url}|a.motion.mp4>",
            payload,
        )
    )
    recordings_context = {
        "summary": {"recordingCount": 1},
        "rows": [{"deviceSeq": None}],
    }
    recordings_loader = Mock(return_value=recordings_context)
    contexts_loader = Mock(return_value=[{"deviceName": _DEVICE}])
    route = DeviceFileOperationsAssistantRoute(
        _deps(
            locate_files=locate,
            recordings_loader=recordings_loader,
            device_contexts_loader=contexts_loader,
        )
    )

    result = route.handle(
        _request(f"{_BARCODE} 2026-03-06 영상다운")
    )

    assert result is not None
    assert result.route == "device_file_download"
    assert result.outcome == "answered"
    assert len(result.messages) == 1
    requester_message = result.messages[0]
    assert requester_message.delivery_scope == "requester"
    assert long_url not in requester_message.body
    assert requester_message.private_links[0].uri == long_url
    assert result.operation_result is not None
    assert result.operation_result["kind"] == (
        "device_file_download_delivery"
    )
    assert result.operation_result["status"] == "pending"
    assert result.operation_result["failureNotice"] == (
            "**장비 영상 다운로드 결과**\n"
            f"• 바코드: `{_BARCODE}`\n"
            "• 날짜: `2026-03-06`\n\n"
            "• 장비: `미확인`\n"
            "• 병원: `미확인`\n"
            "• 병실: `미확인`\n"
            "• 장비에 존재하는 영상 목록: `0개`\n"
            "• 다운로드 링크: DM 전송 실패. 봇 DM 권한을 확인해줘"
    )
    assert result.operation_result["linkCount"] == 1
    assert result.operation_result["links"] == [
        {"deviceName": "미확인", "fileName": "a.motion.mp4"}
    ]
    assert result.operation_result["delivery"] == {
        "barcode": _BARCODE,
        "logDate": "2026-03-06",
        "usedExpandedScope": False,
        "records": [
            {
                "deviceName": "미확인",
                "deviceSeq": None,
                "hospitalSeq": None,
                "hospitalRoomSeq": None,
                "hospitalName": "미확인",
                "roomName": "미확인",
                "fileNames": [],
                "downloadFileNames": ["a.motion.mp4"],
            }
        ],
    }
    recordings_loader.assert_called_once_with(_BARCODE)
    contexts_loader.assert_called_once()
    locate.assert_called_once()
    assert locate.call_args.kwargs["recordings_context"] is recordings_context
    assert locate.call_args.kwargs["device_contexts"] == [
        {"deviceName": _DEVICE}
    ]
    assert locate.call_args.kwargs.get("allow_hospital_expansion", True) is True


def test_download_receipt_only_confirms_the_original_request_once() -> None:
    # 최초 응답 캐시가 없는 재시작 직후라도 원래 명령과 대상이 맞아야 한다.
    deps = _deps()
    route = DeviceFileOperationsAssistantRoute(deps)
    action = {
        "name": "device_file_download_delivery", "phase": "delivered",
        "delivery": {
            "barcode": _BARCODE, "log_date": "2026-03-06", "used_expanded_scope": False,
            "records": [{
                "device_name": _DEVICE, "hospital_name": "테스트병원", "room_name": "1진료실",
                "device_seq": 1, "hospital_seq": 2, "hospital_room_seq": 3,
                "file_names": ["a.mp4"], "download_file_names": ["a.mp4"],
            }],
        },
    }
    receipt = _request(f"{_BARCODE} 2026-03-06 영상다운", metadata={"operation_action": action})
    mixed = replace(receipt, question="이 스레드 학습해줘")
    assert match_company_operation_route(mixed) == "device_file_download"
    assert route.handle(mixed).outcome == "denied"
    assert route.handle(replace(receipt, question=f"{_BARCODE} 2026-03-07 영상다운")).outcome == "denied"
    deps.create_activity_log.assert_not_called()

    ack = route.handle(receipt)
    assert ack.outcome == "answered" and route.handle(receipt) == ack
    assert route.handle(replace(receipt, actor_id="ACTOR-2")).outcome == "denied"
    deps.create_activity_log.assert_called_once()
    deps.locate_files.assert_not_called()


def test_trusted_mda_recovery_scope_restores_zero_recording_target() -> None:
    trusted_metadata = build_trusted_mda_recovery_scope_metadata(
        barcode=_BARCODE,
        log_date="2026-03-06",
        device_context={
            "deviceName": _DEVICE,
            "hospitalName": "테스트병원",
            "roomName": "1진료실",
        },
    )
    locate = Mock(return_value=("*파일 복구 결과*", {"records": []}))
    route = DeviceFileOperationsAssistantRoute(
        _deps(
            recordings_loader=Mock(
                return_value={
                    "summary": {"recordingCount": 0},
                    "rows": [],
                }
            ),
            locate_files=locate,
        )
    )

    result = route.handle(
        _request(
            f"{_BARCODE} 2026-03-06 영상 복구",
            metadata=trusted_metadata,
        )
    )

    assert result is not None
    assert result.outcome == "answered"
    assert locate.call_args.kwargs["device_contexts"] == [
        {
            "deviceName": _DEVICE,
            "hospitalName": "테스트병원",
            "roomName": "1진료실",
        }
    ]


def test_trusted_mda_recovery_scope_must_match_turn_barcode_and_date() -> None:
    trusted_metadata = build_trusted_mda_recovery_scope_metadata(
        barcode="12345678910",
        log_date="2026-03-06",
        device_context={
            "deviceName": _DEVICE,
            "hospitalName": "테스트병원",
            "roomName": "1진료실",
        },
    )
    locate = Mock(return_value=("unexpected", {}))
    route = DeviceFileOperationsAssistantRoute(
        _deps(
            recordings_loader=Mock(
                return_value={
                    "summary": {"recordingCount": 0},
                    "rows": [],
                }
            ),
            locate_files=locate,
        )
    )

    result = route.handle(
        _request(
            f"{_BARCODE} 2026-03-06 영상 복구",
            metadata=trusted_metadata,
        )
    )

    assert result is not None
    assert result.outcome == "needs_input"
    assert result.fallback_reason == "device_scope_required"
    locate.assert_not_called()


def _transfer_route(monkeypatch, tmp_path):
    """합성 장비 로그에서 실제 다운로드, 복구 경로를 실행하고 외부 입출력만 대체한다."""
    monkeypatch.setattr(files.cs, "DEVICE_FILE_TEMP_DIR", str(tmp_path))
    monkeypatch.setattr(files.cs, "DEVICE_FILE_DOWNLOAD_BUCKET", "test")
    monkeypatch.setattr(files.cs, "BOX_UPLOADER_BASE_URL", "https://example.test")
    monkeypatch.setattr(files.cs, "UPLOADER_JWT_SECRET", "test")
    lines = [
        f"[12:20:29] Scanned : {_BARCODE}",
        "[12:20:32] addRecording(recording1234567)",
        "[12:24:22] Scanned : C_STOPSESS",
    ]
    monkeypatch.setattr(files, "_fetch_s3_device_log_lines", Mock(return_value={"found": True, "lines": lines}))
    monkeypatch.setattr(files, "_wait_for_mda_device_agent_ssh", Mock(return_value={
        "ready": True, "device": {"agentSsh": {"host": "test", "port": 22}},
    }))
    client = Mock()
    sftp = client.open_sftp.return_value
    sftp.stat.return_value.st_size = 1
    sftp.open.return_value.readv.return_value = [b"a"]
    sftp.open.return_value.read.return_value = b""
    stdout = Mock()
    stdout.read.return_value = b"/video/a.mp4\n/video/a.motion.mp4\n/video/a.1.mp4\n"
    stdout.channel.recv_exit_status.return_value = 0
    client.exec_command.return_value = None, stdout, Mock(read=Mock(return_value=b""))
    monkeypatch.setattr(files, "_connect_device_ssh_client", Mock(return_value={"ok": True, "client": client}))
    s3 = Mock()
    s3.generate_presigned_url.return_value = "https://example.test/private"
    route = DeviceFileOperationsAssistantRoute(
        _deps(locate_files=files._locate_barcode_file_candidates, s3_client_factory=lambda: s3)
    )
    return route, client, s3


def test_stalled_download_interrupts_ssh_and_keeps_only_completed_private_link(monkeypatch, tmp_path):
    route, client, s3 = _transfer_route(monkeypatch, tmp_path)
    monkeypatch.setattr(files.cs, "DEVICE_FILE_IDLE_TIMEOUT_SEC", 0.15)
    closed = Event()
    client.get_transport.return_value.close.side_effect = closed.set
    sftp = client.open_sftp.return_value

    def stalled_read():
        # SSH가 끊길 때 오류 없이 반환해도 두 번째 파일을 S3에 보내면 안 된다.
        assert closed.wait(2)
        yield b"b"

    sftp.open.return_value.readv.side_effect = [[b"a"], stalled_read()]
    result = route.handle(_request(f"{_DEVICE} {_BARCODE} 2026-03-06 영상다운"))
    assert closed.is_set() and sftp.open.call_count == 2
    assert result.messages[0].delivery_scope == "requester"
    assert "전송을 중단" in result.messages[0].body
    assert [link.label for link in result.messages[0].private_links] == ["a.mp4"]
    files._wait_for_mda_device_agent_ssh.assert_called_once()
    assert files._wait_for_mda_device_agent_ssh.call_args.kwargs["resend_enabled"] is False
    s3.upload_file.assert_called_once()
    sftp.close.assert_called_once()
    assert not list(tmp_path.iterdir())


def test_recovery_cannot_extend_the_request_deadline_with_progress(monkeypatch, tmp_path):
    route, client, _ = _transfer_route(monkeypatch, tmp_path)
    post = Mock()
    monkeypatch.setattr(files.requests, "post", post)
    sftp = client.open_sftp.return_value
    start = file_transfer.monotonic()

    def receive(chunks):
        # 전송량은 계속 늘었지만 같은 요청의 전체 기한이 지난 상황이다.
        yield b"a" * chunks[0][1]
        monkeypatch.setattr(file_transfer, "monotonic", lambda: start + files.cs.DEVICE_FILE_OPERATION_TIMEOUT_SEC + 5)
        yield b"b" * chunks[1][1]

    sftp.stat.return_value.st_size = 32769
    sftp.open.return_value.readv.side_effect = receive
    with company_api_device_ssh_context() as state:
        result = route.handle(_request(f"{_DEVICE} {_BARCODE} 2026-03-06 영상 복구"))
    assert result.outcome == "failed" and result.fallback_reason == "file_operation_timeout"
    assert not state.mutation_attempted
    post.assert_not_called()
    sftp.open.assert_called_once()
    assert not list(tmp_path.iterdir())


def test_unconfirmed_recovery_stops_without_losing_previous_success(monkeypatch, tmp_path):
    route, _, _ = _transfer_route(monkeypatch, tmp_path)
    post = Mock(side_effect=[
        Mock(status_code=200, json=lambda: {"status": "success"}),
        files.requests.Timeout(),
    ])
    monkeypatch.setattr(files.requests, "post", post)
    with company_api_device_ssh_context() as state:
        result = route.handle(_request(f"{_DEVICE} {_BARCODE} 2026-03-06 영상 복구"))
    assert state.mutation_attempted and post.call_count == 2
    assert result.outcome == "failed" and result.fallback_reason == "operation_error"
    assert "a.mp4" in result.messages[0].body and "결과를 확인하지 못했어" in result.messages[0].body
    assert not list(tmp_path.iterdir())
