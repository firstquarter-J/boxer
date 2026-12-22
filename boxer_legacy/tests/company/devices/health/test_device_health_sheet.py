import json
import unittest
from unittest.mock import Mock, patch

from boxer_company.devices.health import sheet as device_health_sheet


class DeviceHealthSheetTests(unittest.TestCase):
    def test_skips_sms_status_update_when_target_identity_changes_before_write(
        self,
    ) -> None:
        device_name = "MB2-C00043"
        issue = "캡처보드 이상"
        permalink = "https://slack.example/one"
        metadata = json.dumps({
            "v": 1,
            "g": "G123",
            "k": device_health_sheet._device_health_sheet_sms_tracking_key(device_name, issue, permalink),
            "t": "2026-07-13T00:30:00Z",
        })
        # B:T 응답의 장비, 이슈, 상태, 링크와 추적 정보를 실제 열에 맞춘다.
        row = [""] * 19
        row[0], row[4], row[6], row[17], row[18] = device_name, issue, "접수됨", permalink, metadata
        changed = row.copy()
        changed[4] = "사용자가 수정한 다른 이슈"
        session = Mock()
        session.get.side_effect = [
            Mock(json=Mock(return_value={"values": [row]})),
            Mock(json=Mock(return_value={"values": [changed]})),
        ]

        with (
            patch.object(device_health_sheet.cs, "DEVICE_HEALTH_SHEET_ENABLED", True),
            patch.object(
                device_health_sheet.cs,
                "DEVICE_HEALTH_SHEET_SPREADSHEET_ID",
                "spreadsheet-id",
            ),
            patch.object(device_health_sheet.cs, "DEVICE_HEALTH_SHEET_TAB_NAME", "현황"),
        ):
            updated = (
                device_health_sheet._update_device_health_sheet_sms_status_by_group_id(
                    row_number=2,
                    group_id="G123",
                    sms_status="수신 완료",
                    authorized_session=session,
                )
            )

        self.assertFalse(updated)
        self.assertEqual(session.get.call_count, 2)
        session.post.assert_not_called()
        session.put.assert_not_called()
