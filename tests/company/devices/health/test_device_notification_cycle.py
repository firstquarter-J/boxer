from __future__ import annotations

import json
import logging
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime, timedelta
from unittest.mock import MagicMock, Mock
from zoneinfo import ZoneInfo

import pytest

from boxer_company.automation.service import (
    AutomationCycleRequest,
    AutomationDeliveryReceipt,
)
from boxer_company.devices import notifications as cycle
from boxer_company.devices.notifications import (
    DeviceNotificationAlertCycleHandler,
    DeviceNotificationCycleDeps,
)

_KST = ZoneInfo("Asia/Seoul")
_NOW = datetime(2026, 8, 14, 10, 0, tzinfo=_KST)


def _request(
    *,
    cursor: dict | None = None,
    scheduled_at: datetime = _NOW,
    options: dict | None = None,
) -> AutomationCycleRequest:
    return AutomationCycleRequest(
        request_id="notification:cycle:1",
        tenant_id="lifex",
        cycle="device_notification_alert",
        scheduled_at=scheduled_at,
        cursor=cursor or {},
        options=options or {},
    )


def _captureboard_event(notification_id: int = 12) -> dict:
    return {
        "notificationId": notification_id,
        "deviceSeq": 992,
        "deviceName": "MB2-C00992",
        "deviceVersion": "2.11.308",
        "code": "captureboard_connection_error",
        "details": {"voiceType": "n"},
        "occurredAt": "2026-08-14T00:59:00+00:00",
        "hospitalSeq": 69,
        "hospitalName": "뉴서울여성의원(인천)",
        "hospitalTelephone": "032-123-4567",
        "hospitalDeviceAlertPhone": "010-1234-5678",
        "hospitalRoomSeq": 1,
        "roomName": "1진료실",
    }


def _recording_stall_event(
    notification_id: int,
    *,
    duration_seconds: int,
    occurred_at: str,
) -> dict:
    return {
        **_captureboard_event(notification_id),
        "code": "recording_critically_stalled",
        "fileId": "recording-file",
        "barcode": "81000000000",
        "occurredAt": occurred_at,
        "details": {
            "voiceType": "s",
            "currentSize": 1000,
            "growthRate": 0,
            "durationSeconds": duration_seconds,
            "currentStatus": "recording",
        },
    }


def _video_duration_mismatch_event(
    notification_id: int = 80,
    *,
    occurred_at: str = "2026-08-14T00:59:00+00:00",
) -> dict:
    """단말 원문 식별자가 deferred cursor에서 제거되는 입력을 만든다."""

    return {
        **_captureboard_event(notification_id),
        "code": "video_duration_mismatch",
        "message": "비디오 길이 불일치: 예상 600초, 실제 120초 (20%)",
        "fileId": "private-file-id",
        "barcode": "81000000000",
        "occurredAt": occurred_at,
        "details": {
            "voiceType": "s",
            "fileId": "private-file-id",
            "barcode": "81000000000",
            "expectedDuration": 600,
            "actualDuration": 120,
            "ratio": 0.2,
        },
    }


def _deps(
    *,
    latest_id: int = 0,
    next_result: tuple[int, dict | None] = (0, None),
    sheet_rows: int | None = None,
    sms_result: dict | None = None,
    clock: Callable[[], datetime] | None = None,
) -> tuple[DeviceNotificationCycleDeps, dict[str, Mock]]:
    mocks = {
        "latest": Mock(return_value=latest_id),
        "next": Mock(return_value=next_result),
        "append_sheet": Mock(return_value=sheet_rows),
        "send_sms": Mock(
            return_value=sms_result
            or {
                "status": "sent",
                "ok": True,
                "provider": "provider-private-marker",
                "groupId": "group-private-marker",
                "messageId": "message-private-marker",
                "providerStatusCode": "2000",
                "smsDeliveryStatus": "accepted",
            }
        ),
        "claim_sms": Mock(return_value=True),
        "remember_sms": Mock(return_value=True),
        "verify_video": Mock(),
        "media_session": Mock(return_value={
            "barcode": "81000000000",
            "sessionAtLabel": "세션 시작",
            "sessionAt": "2026-08-14 09:49:00 KST",
        }),
        "stall_barcode": Mock(return_value="81000000000"),
        "notification_barcode": Mock(return_value="00000000123"),
    }
    return (
        DeviceNotificationCycleDeps(
            load_latest_id=mocks["latest"],
            load_next_event=mocks["next"],
            verify_video_duration_mismatch=mocks["verify_video"],
            load_recording_media_session=mocks["media_session"],
            load_recording_stall_barcode=mocks["stall_barcode"],
            append_sheet_alerts=mocks["append_sheet"],
            send_sms=mocks["send_sms"],
            claim_sms_delivery=mocks["claim_sms"],
            hold_sms_delivery_claim=Mock(return_value=True),
            clock=clock or (lambda: _NOW),
            remember_sms_delivery=mocks["remember_sms"],
            load_notification_barcode=mocks["notification_barcode"],
        ),
        mocks,
    )


def _initialized_cursor(last_seen_id: int = 11) -> dict:
    return {
        "initialized": True,
        "lastSeenId": last_seen_id,
        "pendingDeliveryContexts": {},
    }


def test_first_cycle_initializes_at_latest_id_without_replaying_history() -> None:
    deps, mocks = _deps(latest_id=1200)
    handler = DeviceNotificationAlertCycleHandler(deps)

    result = handler.run(_request())

    assert result.outcome == "no_change"
    assert result.cursor["initialized"] is True
    assert result.cursor["lastSeenId"] == 1200
    assert result.cursor["cycleCompleted"] is False
    assert result.deliveries == ()
    mocks["latest"].assert_called_once_with()
    mocks["next"].assert_not_called()
    mocks["send_sms"].assert_not_called()


def _watched_barcode_scan_event() -> dict:
    return {
        **_captureboard_event(12),
        "code": "watched_barcode_scanned",
        "occurredAt": "2026-08-14T00:59:00Z",
        "message": "00000000123",
        "barcode": "00000000123",
        "details": {"barcode": "00000000123"},
    }


@pytest.mark.parametrize(("country", "barcode"), [("kr", "*******0123"), ("us", "00000000123")])
def test_watched_barcode_consumes_out_of_scope_or_invalid_event(
    monkeypatch: pytest.MonkeyPatch,
    country: str,
    barcode: str,
) -> None:
    monkeypatch.setattr(cycle.cs, "DEVICE_NOTIFICATION_WATCHED_BARCODE_ENABLED", True)
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", country)
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("BOXER_COMPANY_TIMEZONE", raising=False)
    monkeypatch.delenv("TZ", raising=False)
    event = _watched_barcode_scan_event()
    deps, mocks = _deps(next_result=(12, event))
    mocks["notification_barcode"].return_value = barcode

    result = DeviceNotificationAlertCycleHandler(deps).run(
        _request(cursor=_initialized_cursor())
    )

    assert result.deliveries == ()
    assert result.cursor["lastSeenId"] == 12
    assert result.cursor["pendingEvents"] == []
    if country == "us":
        mocks["notification_barcode"].assert_not_called()
    mocks["send_sms"].assert_not_called()
    mocks["append_sheet"].assert_not_called()


def test_disabled_watched_barcode_skips_queued_scan_and_preserves_next_alert(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cycle.cs, "DEVICE_NOTIFICATION_WATCHED_BARCODE_ENABLED", False)
    monkeypatch.setenv("BOXER_COMPANY_COUNTRY", "kr")
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.setenv("BOXER_COMPANY_TIMEZONE", "Asia/Seoul")
    deps, mocks = _deps()
    handler = DeviceNotificationAlertCycleHandler(deps)
    # 이전 주기에 함께 읽어 둔 관찰 스캔과 캡처보드 알림으로 재시작한다.
    cursor = {
        **_initialized_cursor(13),
        "pendingEvents": [_watched_barcode_scan_event(), _captureboard_event(13)],
    }
    skipped = handler.run(_request(cursor=cursor))

    assert skipped.deliveries == ()
    assert skipped.cursor["lastSeenId"] == 13
    assert [item["notificationId"] for item in skipped.cursor["pendingEvents"]] == [13]
    assert skipped.cursor["pendingDeliveryContexts"] == {}
    for key in ("notification_barcode", "append_sheet", "send_sms", "claim_sms", "remember_sms"):
        mocks[key].assert_not_called()

    following = handler.run(_request(cursor=dict(skipped.cursor)))
    delivery, = following.deliveries
    assert delivery.kind == "device_notification_alert"
    assert delivery.delivery_id == "device_notification:13"
    mocks["next"].assert_not_called()


def test_watched_barcode_is_disabled_when_setting_is_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEVICE_NOTIFICATION_WATCHED_BARCODE_ENABLED", raising=False)
    monkeypatch.setenv("BOXER_SKIP_DOTENV", "true")
    subprocess.run(
        [
            sys.executable, "-c",
            (
                "from boxer_company.config import settings\n"
                "assert settings.DEVICE_NOTIFICATION_WATCHED_BARCODE_ENABLED is False"
            ),
        ],
        cwd=str(cycle.core_settings.PROJECT_ROOT),
        check=True,
    )


def _media_quality_event(
    notification_id: int = 90,
    *,
    media_type: str = "video",
    issues: object = None,
) -> dict:
    # 실제 MommyBox 알림처럼 같은 파일에서도 매체별 notification이 발생한다.
    return {
        **_captureboard_event(notification_id),
        "code": "recording_media_quality_issue",
        "fileId": "private-media-file",
        "barcode": "81000000000",
        "details": {
            "mediaType": media_type,
            "issues": ["video_uniform_color"] if issues is None else issues,
            "recordedAt": int((_NOW - timedelta(minutes=11)).timestamp() * 1000),
            "durationSec": 600,
            "expectedDurationSec": 600,
            "voiceType": "n",
            "video": {
                "path": "/private/video.mp4", "diagnostic": "raw-log",
                "visualAnalysis": {"freeze": {
                    "detected": True, "maxDurationSec": 330.933,
                    "thresholdSec": 60, "firstDetectedAtSec": 8.067,
                }, "uniformColor": {
                    "thresholdSec": 10, "firstDetectedAtSec": 8, "maxDurationSec": 330.933,
                }},
            },
        },
    }


def test_mixed_visual_issues_use_each_longest_segment() -> None:
    # 같은 이벤트여도 각각 판정하며 한 종류가 기준을 넘었다고 다른 종류를 붙이지 않는다.
    event = _media_quality_event(issues=["video_frozen", "video_uniform_color"])
    visual = event["details"]["video"]["visualAnalysis"]
    visual["freeze"]["maxDurationSec"] = 299.999
    visual["uniformColor"]["maxDurationSec"] = 300
    deps, _ = _deps(next_result=(90, event))
    result = DeviceNotificationAlertCycleHandler(deps).run(_request(cursor=_initialized_cursor(89)))
    issue = result.deliveries[0].payload["alertSummary"]["deviceResults"][0]["priorityReason"]
    assert "단색" in issue
    assert "정지" not in issue


def test_same_recording_video_and_audio_survive_cursor_reload_and_ack() -> None:
    deps, mocks = _deps()
    video = _media_quality_event(90, issues=["video_frozen", "video_uniform_color"])
    audio = _media_quality_event(91, media_type="audio", issues=["audio_duration_mismatch"])
    cursor = {**_initialized_cursor(91), "pendingEvents": [video, audio]}
    for event_id, category in [(90, "recording_video"), (91, "recording_audio")]:
        # 프로세스 재시작처럼 JSON으로 복원한 뒤에도 두 매체를 각기 전달한다.
        handler = DeviceNotificationAlertCycleHandler(deps)
        result = handler.run(_request(cursor=json.loads(json.dumps(cursor))))
        delivery, = result.deliveries
        assert delivery.delivery_id == f"device_notification:{event_id}"
        item = delivery.payload["alertSummary"]["deviceResults"][0]
        assert item["alertCategory"] == category
        if event_id == 90:
            assert (
                "화면 정지 구간 감지 (최장 연속 정지 5분 30.933초), 단색 화면 구간 감지"
            ) in item["priorityReason"]
        failed = handler.acknowledge(
            _request(cursor=dict(result.cursor)),
            (AutomationDeliveryReceipt(delivery_id=delivery.delivery_id, status="failed"),),
        )
        assert delivery.delivery_id in failed["pendingDeliveryContexts"]
        cursor = dict(handler.acknowledge(
            _request(cursor=failed),
            (AutomationDeliveryReceipt(
                delivery_id=delivery.delivery_id, status="sent",
                external_message_id=f"1710000000.{event_id}", delivered_at=_NOW,
            ),),
        ))
    assert cursor["pendingEvents"] == []
    assert cursor["pendingDeliveryContexts"] == {}
    assert cursor["lastSentNotificationId"] == 91
    assert mocks["append_sheet"].call_count == 2
    mocks["send_sms"].assert_not_called()
    mocks["next"].assert_not_called()


def test_deferred_mismatch_survives_restart_and_normalized_upload_suppresses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        cycle.cs,
        "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_ENABLED",
        True,
    )
    monkeypatch.setattr(
        cycle.cs,
        "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC",
        1800,
    )
    event = _video_duration_mismatch_event(81)
    deps, mocks = _deps(next_result=(81, event))
    handler = DeviceNotificationAlertCycleHandler(deps)
    deferred = handler.run(
        _request(cursor=_initialized_cursor(last_seen_id=80))
    )
    mocks["next"].return_value = (81, None)
    mocks["verify_video"].return_value = (
        cycle.VideoDurationMismatchVerification(
            status=cycle._VIDEO_UPLOAD_NORMALIZED,
            reason="central_object_available",
            event=event,
        )
    )

    result = handler.run(
        _request(
            cursor=json.loads(json.dumps(deferred.cursor)),
            scheduled_at=_NOW + timedelta(minutes=31),
        )
    )

    assert result.outcome == "no_change"
    assert result.deliveries == ()
    assert result.cursor["pendingVideoVerifications"] == {}
    assert result.metrics["processedCount"] == 1
    mocks["verify_video"].assert_called_once_with(81)
    mocks["send_sms"].assert_not_called()
    mocks["append_sheet"].assert_not_called()


def test_missing_central_video_builds_slack_only_upload_alert_and_ack_closes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        cycle.cs,
        "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_ENABLED",
        True,
    )
    monkeypatch.setattr(
        cycle.cs,
        "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC",
        1800,
    )
    event = _video_duration_mismatch_event(
        82,
        occurred_at="2026-08-14T00:00:00+00:00",
    )
    # recordings row가 없는 실제 알림은 감지 시각과 예상 길이로 시작을 추정한다.
    event["sessionBarcode"] = "81000000000"
    event["expectedDuration"] = 600
    deps, mocks = _deps(next_result=(82, event), sheet_rows=1)
    mocks["verify_video"].return_value = (
        cycle.VideoDurationMismatchVerification(
            status=cycle._VIDEO_UPLOAD_UNAVAILABLE,
            reason=cycle._VIDEO_UPLOAD_MISSING_RECORDING,
            event=event,
        )
    )
    handler = DeviceNotificationAlertCycleHandler(deps)

    result = handler.run(
        _request(cursor=_initialized_cursor(last_seen_id=81))
    )

    assert len(result.deliveries) == 1
    delivery = result.deliveries[0]
    assert delivery.kind == "device_notification_alert"
    assert delivery.payload["code"] == "video_duration_mismatch"
    assert delivery.payload["render"] == {
        "type": "device_health_abnormal_alert",
        "includeActions": False,
        "includeDeviceVoiceAction": False,
    }
    device_result = delivery.payload["alertSummary"]["deviceResults"][0]
    assert device_result["alertCategory"] == "upload"
    assert device_result["barcode"] == "81000000000"
    assert device_result["sessionAtLabel"] == "세션 시작(추정)"
    assert device_result["sessionAt"] == "2026-08-14 08:50:00 KST"
    assert "영상 업로드가 확인되지 않았어" in device_result[
        "priorityReason"
    ]
    assert delivery.payload["smsReceipt"]["status"] == "not_applicable"
    assert result.cursor["pendingVideoVerifications"] == {}
    assert delivery.delivery_id in result.cursor["pendingDeliveryContexts"]
    mocks["send_sms"].assert_not_called()
    mocks["claim_sms"].assert_not_called()
    mocks["remember_sms"].assert_not_called()

    failed = handler.acknowledge(
        _request(cursor=dict(result.cursor)),
        (
            AutomationDeliveryReceipt(
                delivery_id=delivery.delivery_id,
                status="failed",
            ),
        ),
    )
    assert delivery.delivery_id in failed["pendingDeliveryContexts"]
    assert failed["pendingVideoVerifications"] == {}

    acknowledged = handler.acknowledge(
        _request(cursor=dict(failed)),
        (
            AutomationDeliveryReceipt(
                delivery_id=delivery.delivery_id,
                status="sent",
                external_message_id="1710000000.082",
                permalink="https://lifexio.slack.com/archives/C1/p82",
                delivered_at=_NOW,
            ),
        ),
    )
    assert acknowledged["pendingDeliveryContexts"] == {}
    assert acknowledged["pendingVideoVerifications"] == {}
    mocks["append_sheet"].assert_called_once()


def test_video_verifier_does_not_turn_s3_access_denied_into_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = [
        {
            **_video_duration_mismatch_event(87),
            "hasFileId": 1,
            "recordingSeq": 9001,
            "recordingDeviceSeq": 992,
            "streamingStatus": "AVAILABLE",
            "s3Bucket": "ultrasound-prod-kr",
            "s3FileKey": "81000000000/private-file-id.mp4",
        }
    ]
    error = RuntimeError("private access detail")
    error.response = {"Error": {"Code": "AccessDenied"}}
    s3_client = Mock()
    s3_client.head_object.side_effect = error
    monkeypatch.setattr(
        cycle,
        "_create_db_connection",
        Mock(return_value=connection),
    )
    monkeypatch.setattr(cycle, "_build_s3_client", Mock(return_value=s3_client))
    monkeypatch.setattr(
        cycle.cs,
        "S3_ULTRASOUND_BUCKET",
        "ultrasound-prod-kr",
    )
    monkeypatch.setattr(
        cycle.cs,
        "S3_ULTRASOUND_BUCKET_OWNER_ID",
        "123456789012",
    )
    with pytest.raises(RuntimeError, match="private access detail"):
        cycle._verify_video_duration_mismatch(87)


def test_stall_barcode_survives_pending_reload_and_reaches_slack() -> None:
    from boxer_company_adapter_slack.automation.device_notifications import (
        _post_remote_device_notification_delivery,
    )

    # 대기 cursor에는 식별자를 저장하지 않고 발송 때 원본을 다시 읽어 화면에만 싣는다.
    event = _recording_stall_event(90, duration_seconds=120, occurred_at=_NOW.isoformat())
    state = _initialized_cursor(last_seen_id=90)
    state["pendingEvents"] = [cycle._normalize_event(event)]
    deps, mocks = _deps()
    result = DeviceNotificationAlertCycleHandler(deps).run(
        _request(cursor=json.loads(json.dumps(state)))
    )
    delivery, = result.deliveries
    mocks["stall_barcode"].assert_called_once_with(90)
    item = delivery.payload["alertSummary"]["deviceResults"][0]
    assert item["barcode"] == "81000000000"
    assert "sessionAt" not in item
    assert "81000000000" not in json.dumps(result.cursor)

    client = Mock()
    client.chat_postMessage.return_value = {"ts": "1710000000.090"}
    client.chat_getPermalink.return_value = {"permalink": "https://slack.example/p90"}
    _post_remote_device_notification_delivery(
        client, logging.getLogger("test.stall-barcode"), delivery=delivery,
        channel_id="C123456", cycle_key="transport:notification",
    )
    message = client.chat_postMessage.call_args.kwargs
    assert "81000000000" in message["text"]
    assert "81000000000" in json.dumps(message["blocks"])


def test_captureboard_flapping_sequence_stays_in_one_sliding_incident(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        cycle.cs,
        "DEVICE_NOTIFICATION_CAPTUREBOARD_INCIDENT_QUIET_SEC",
        600,
    )
    event_times = (
        datetime(2026, 8, 25, 15, 55, 18, tzinfo=_KST),
        datetime(2026, 8, 25, 15, 55, 48, tzinfo=_KST),
        datetime(2026, 8, 25, 16, 0, 46, tzinfo=_KST),
        datetime(2026, 8, 25, 16, 2, 16, tzinfo=_KST),
    )
    deps, mocks = _deps(sheet_rows=None)
    mocks["next"].side_effect = [
        (notification_id, _captureboard_event(notification_id))
        for notification_id in range(40, 44)
    ]
    handler = DeviceNotificationAlertCycleHandler(deps)

    first = handler.run(
        _request(
            cursor=_initialized_cursor(last_seen_id=39),
            scheduled_at=event_times[0],
        )
    )
    cursor = handler.acknowledge(
        _request(cursor=dict(first.cursor), scheduled_at=event_times[0]),
        (
            AutomationDeliveryReceipt(
                delivery_id=first.deliveries[0].delivery_id,
                status="sent",
                external_message_id="1710000000.040",
                delivered_at=event_times[0],
            ),
        ),
    )

    # 30초, 4분 58초, 1분 30초 간격의 물리 재끊김은 마지막 발생 기준
    # 10분 window를 계속 전진시키며 같은 incident 하나로 묶는다.
    for event_time in event_times[1:]:
        repeated = handler.run(
            _request(cursor=dict(cursor), scheduled_at=event_time)
        )
        assert repeated.deliveries == ()
        cursor = dict(repeated.cursor)

    incident = cursor["captureboardIncidents"]["MB2-C00992"]
    assert incident["openedNotificationId"] == 40
    assert incident["lastSuppressedNotificationId"] == 43
    assert incident["lastSuppressedAt"] == event_times[-1].isoformat()
    assert incident["suppressedCount"] == 3
    assert mocks["send_sms"].call_count == 1
    assert mocks["append_sheet"].call_count == 1


def test_provider_exception_is_not_retried_and_is_marked_uncertain() -> None:
    deps, mocks = _deps(
        next_result=(50, _captureboard_event(50)),
    )
    mocks["send_sms"].side_effect = TimeoutError("private provider detail")
    handler = DeviceNotificationAlertCycleHandler(deps)

    result = handler.run(
        _request(cursor=_initialized_cursor(last_seen_id=49))
    )

    assert mocks["send_sms"].call_count == 1
    receipt = result.deliveries[0].payload["smsReceipt"]
    assert receipt["deliveryStatus"] == "confirm_required"
    assert receipt["contactActionEnabled"] is False
    assert "private provider detail" not in repr(result)
