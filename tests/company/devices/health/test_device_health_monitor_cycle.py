from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from boxer_company.devices.health import monitor_cycle as cycle
from boxer_company.devices.health.monitor_cycle import (
    DeviceHealthMonitorCycleDeps,
    acknowledge_device_health_monitor_deliveries,
    build_clean_device_health_monitor_cursor,
    run_device_health_monitor_cycle,
)

_KST = ZoneInfo("Asia/Seoul")
_NOW = datetime(2026, 8, 14, 9, 0, tzinfo=_KST)


def _seed_cursor(
    *,
    enabled: bool = True,
    alerts: Mapping[str, Any] | None = None,
    pending: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    cursor = build_clean_device_health_monitor_cursor(
        alert_delivery_enabled=enabled,
        seeded_at=_NOW - timedelta(minutes=5),
    )
    # 런타임 회귀 fixture만 이전 cycle에서 이어진 유효 fingerprint를 주입한다.
    cursor["alertFingerprints"] = dict(alerts or {})
    cursor["pendingAlertFingerprints"] = dict(pending or {})
    return cursor


def _device() -> dict[str, Any]:
    return {
        "deviceSeq": 10,
        "deviceName": "MB2-CYCLE",
        "hospitalSeq": 20,
        "hospitalRoomSeq": 30,
        "hospitalName": "테스트병원",
        "hospitalTelephone": "0212345678",
        "hospitalDeviceAlertPhone": "01012345678",
        "roomName": "2진료실",
    }


def _redis_snapshot() -> dict[str, dict[str, Any]]:
    return {
        "MB2-CYCLE": {
            "deviceState": {
                "isConnected": True,
                "updatedAt": _NOW.isoformat(),
                "status": "RUNNING",
                # 캡처보드 상태와 디스크 사용량은 더 이상 주기 SSH 후보가
                # 아니며, LED가 없는 usbList만 후보를 만든다.
                "captureBoardStatus": "missing",
                "captureBoardType": "YUH01",
                "diskUsage": "95%",
                "acme": {
                    "usbList": [
                        {
                            "ID": "1164:f57a",
                            "Name": "YUH01 captureboard",
                        },
                    ]
                },
            },
            "agentState": {"isConnected": True},
        }
    }


def _verified_abnormal(
    device: Mapping[str, Any],
    now: datetime,
) -> Mapping[str, Any]:
    del now
    return {
        **dict(device),
        "overallLabel": "이상",
        "componentLabels": {
            "audio": "정상",
            "pm2": "정상",
            "storage": "정상",
            "captureboard": "정상",
            "led": "이상",
        },
        "deviceVersion": "2.11.308",
        "voiceType": "",
        "issue": "LED USB 장치를 찾지 못했어",
        "sshReady": True,
        "sshReason": "ready",
    }


def _deps(
    *,
    calls: dict[str, Any],
    append_sheet: Any | None = None,
    claim_sms: Any | None = None,
    remember_sms: Any | None = None,
    sms_result: Mapping[str, Any] | None = None,
) -> DeviceHealthMonitorCycleDeps:
    def _send_sms(
        payload: Mapping[str, Any],
        logger: Any,
    ) -> Mapping[str, Any]:
        del logger
        calls.setdefault("sms", []).append(dict(payload))
        return dict(
            sms_result
            if sms_result is not None
            else {
                "status": "sent",
                "ok": True,
                "provider": "solapi",
                "groupId": "group-1",
                "messageId": "message-1",
                "smsDeliveryStatus": "accepted",
            }
        )

    def _append_sheet(
        items: Sequence[Mapping[str, Any]],
        detected_at: datetime,
        permalink: str,
    ) -> int:
        calls.setdefault("sheet", []).append(
            (list(items), detected_at, permalink)
        )
        return 1

    def _archive(
        request_id: str,
        now: datetime,
        payload: Mapping[str, Any],
    ) -> bool:
        calls.setdefault("archive", []).append((request_id, now, dict(payload)))
        return True

    return DeviceHealthMonitorCycleDeps(
        load_devices=lambda: [_device()],
        # 현재 대상 재검증도 로컬 fixture로 고정해 운영 DB를 호출하지 않는다.
        load_current_devices=lambda names: (
            calls.setdefault("current_devices", []).append(list(names)) or [_device()]
        ),
        load_redis_snapshot=lambda names: (
            calls.setdefault("redis", []).append(list(names)) or _redis_snapshot()
        ),
        verify_device=lambda device, now: (
            calls.setdefault("verify", []).append((dict(device), now))
            or _verified_abnormal(device, now)
        ),
        ssh_verification_configured=lambda: True,
        send_sms=_send_sms,
        # 일반 cycle 테스트는 공통 claim/outbox의 파일 I/O와 분리하고,
        # 전용 안전성 테스트에서 실제 원자 파일 동작을 검증한다.
        claim_sms_delivery=claim_sms or (lambda *args, **kwargs: True),
        hold_sms_delivery_claim=lambda *args, **kwargs: True,
        clock=lambda: _NOW,
        remember_sms_delivery=remember_sms
        or (lambda *args, **kwargs: True),
        append_sheet_alerts=append_sheet or _append_sheet,
        write_event=_archive,
        start_event_archive=lambda now, logger: False,
    )


def test_cycle_confirms_hardware_twice_then_preserves_legacy_contact_card() -> None:
    calls: dict[str, Any] = {}
    deps = _deps(calls=calls)

    first = run_device_health_monitor_cycle(
        request_id="health:cycle:1",
        now=_NOW,
        cursor=_seed_cursor(),
        deps=deps,
    )

    # USB 계열은 순간 플래핑을 피하려고 첫 poll에는 pending만 남긴다.
    assert first.deliveries == ()
    assert first.cursor["pendingAlertFingerprints"]
    assert calls.get("sms", []) == []
    assert calls.get("sheet", []) == []

    second = run_device_health_monitor_cycle(
        request_id="health:cycle:2",
        now=_NOW + timedelta(minutes=1),
        cursor=first.cursor,
        deps=deps,
    )

    assert len(second.deliveries) == 1
    assert len(calls["sms"]) == 1
    assert calls.get("sheet", []) == []
    assert second.cursor["cycleCompleted"] is False
    assert second.cursor["pendingSheetAlerts"]
    provider_payload = calls["sms"][0]
    assert provider_payload["sms"]["to"] == "01012345678"
    assert provider_payload["sms"]["message"]

    # 기존 Slack 카드와 자동발송 확인 버튼의 연락처·본문은 유지하고,
    # provider 추적 식별자는 conversation delivery에 남기지 않는다.
    serialized_delivery = json.dumps(
        second.deliveries[0].payload,
        ensure_ascii=False,
    )
    serialized_cursor = json.dumps(second.cursor, ensure_ascii=False)
    assert "01012345678" in serialized_delivery
    assert "01012345678" in serialized_cursor
    assert "0212345678" in serialized_delivery
    alert_payload = second.deliveries[0].payload["alert"]
    assert alert_payload["problemComponents"] == ["LED"]
    assert alert_payload["alertCategory"] == "led"
    assert alert_payload["smsTemplateId"] == "led_disconnected"
    assert alert_payload["smsPhoneNumber"] == "01012345678"
    assert alert_payload["smsMessage"]
    assert alert_payload["smsTemplateId"]
    assert "smsGroupId" not in second.deliveries[0].payload["alert"]
    assert "smsMessageId" not in second.deliveries[0].payload["alert"]
    pending_sheet = next(iter(second.cursor["pendingSheetAlerts"].values()))
    assert pending_sheet["item"]["smsGroupId"] == "group-1"
    event_types = [event_type for event_type, _, _ in calls["archive"]]
    assert "run_summary" in event_types
    assert "ssh_verified_abnormal" in event_types
    assert "alert_sms_auto_accepted" in event_types

    third = run_device_health_monitor_cycle(
        request_id="health:cycle:3",
        now=_NOW + timedelta(minutes=2),
        cursor=second.cursor,
        deps=deps,
    )
    assert third.deliveries == ()
    assert len(calls["sms"]) == 1


@dataclass(frozen=True)
class _Receipt:
    delivery_id: str
    status: str
    permalink: str
    delivered_at: datetime


def test_sheet_pending_reconciles_committed_timeout_without_duplicate_append() -> None:
    calls: dict[str, Any] = {"append": [], "committed": set()}

    def append_after_commit_then_timeout(
        items: Sequence[Mapping[str, Any]],
        detected_at: datetime,
        permalink: str,
    ) -> int:
        item = dict(items[0])
        delivery_id = str(item.get("sheetDeliveryId") or "")
        calls["append"].append((delivery_id, detected_at, permalink))
        if delivery_id in calls["committed"]:
            # 실제 Sheet helper의 read-before-append reconciliation을 재현한다.
            return 0
        calls["committed"].add(delivery_id)
        raise TimeoutError("Sheet append committed before response timeout")

    deps = _deps(
        calls=calls,
        append_sheet=append_after_commit_then_timeout,
        sms_result={
            "status": "error",
            "ok": False,
            "provider": "solapi",
            "smsDeliveryStatus": "request_failed",
        },
    )
    first = run_device_health_monitor_cycle(
        request_id="health:committed-timeout:1",
        now=_NOW,
        cursor=_seed_cursor(),
        deps=deps,
    )
    second = run_device_health_monitor_cycle(
        request_id="health:committed-timeout:2",
        now=_NOW + timedelta(minutes=1),
        cursor=first.cursor,
        deps=deps,
    )
    delivery = second.deliveries[0]
    acknowledged = acknowledge_device_health_monitor_deliveries(
        cursor=second.cursor,
        receipts=(
            _Receipt(
                delivery_id=delivery.delivery_id,
                status="sent",
                permalink="https://example.slack.com/archives/C1/p-committed",
                delivered_at=_NOW + timedelta(minutes=2),
            ),
        ),
        deps=deps,
    )

    repair = acknowledged["pendingSheetRepairs"][delivery.delivery_id]
    assert repair["status"] == "sheet_pending"
    assert repair["item"]["sheetDeliveryId"] == delivery.delivery_id

    reconciled = run_device_health_monitor_cycle(
        request_id="health:committed-timeout:3",
        now=_NOW + timedelta(minutes=3),
        cursor=acknowledged,
        deps=deps,
    )

    assert reconciled.cursor["pendingSheetRepairs"] == {}
    assert reconciled.cursor["lastSheetWriteStatus"] == "repair_completed"
    assert reconciled.deliveries == ()
    assert calls["committed"] == {delivery.delivery_id}
    assert len(calls["append"]) == 2
    # Sheet reconciliation만 재시도하고 provider/Slack delivery는 다시 만들지 않는다.
    assert len(calls["sms"]) == 1


def test_runtime_lsusb_failure_never_becomes_led_delivery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        cycle,
        "_collect_runtime_checks",
        lambda *args, **kwargs: (
            {"ssh": {"ready": True, "reason": "ready"}},
            {"deviceName": "MB2-CYCLE", "version": "2.11.308"},
            {
                "lsusb": {"ok": False, "reason": "timeout", "output": ""},
                "serial_devices": {
                    "ok": True,
                    "reason": "",
                    "output": "no_serial_device",
                },
            },
        ),
    )

    result = cycle._verify_device_health_runtime(_device(), now=_NOW)

    assert result["overallLabel"] == "확인 필요"
    assert result["componentLabels"]["led"] == "확인 필요"
    assert cycle._collect_alert_items((result,)) == []
