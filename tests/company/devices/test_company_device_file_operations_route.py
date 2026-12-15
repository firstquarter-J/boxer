from __future__ import annotations

from dataclasses import replace
from unittest.mock import Mock

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.devices.routes.files import (
    DeviceFileOperationsAssistantRoute,
    DeviceFileOperationsRouteDeps,
    build_trusted_mda_recovery_scope_metadata,
)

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
        "12345678901 병원명: 테스트산부인과(춘천) 병실명: 방사선과 "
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
    room_loader.assert_called_once_with("테스트산부인과(춘천)", "방사선과")
    mapping_loader.assert_not_called()
    locate.assert_not_called()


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
        _request(f"{_BARCODE} 2026-03-06 영상 다운로드")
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
    assert locate.call_args.kwargs["retry_remote_probe"] is False
    assert locate.call_args.kwargs["resend_ssh_open"] is False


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
