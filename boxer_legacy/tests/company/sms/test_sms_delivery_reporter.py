import logging
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from boxer_company.sms import delivery_cycle as sms_delivery_reporter


class SmsDeliveryReporterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.outbox_path = Path(self.temp_dir.name) / "sms-delivery-outbox.json"
        self.outbox_path_patcher = patch.object(
            sms_delivery_reporter.cs,
            "SMS_DELIVERY_OUTBOX_PATH",
            str(self.outbox_path),
        )
        self.repair_grace_patcher = patch.object(
            sms_delivery_reporter.cs,
            "SMS_DELIVERY_OUTBOX_REPAIR_GRACE_SEC",
            0,
        )
        self.outbox_path_patcher.start()
        self.repair_grace_patcher.start()

    def tearDown(self) -> None:
        self.repair_grace_patcher.stop()
        self.outbox_path_patcher.stop()
        self.temp_dir.cleanup()

    def _remember_accepted(
        self,
        group_id: str = "G-ACCEPTED",
        *,
        detected_at: datetime | None = None,
        permalink: str = "",
    ) -> None:
        actual_detected_at = detected_at or datetime(
            2026,
            7,
            23,
            9,
            0,
            tzinfo=UTC,
        )
        remembered = sms_delivery_reporter.remember_sms_delivery_sheet_record(
            {
                "device": "MB2-C00043",
                "hospitalName": "테스트 병원",
                "room": "1진료실",
                "problemComponents": ["캡처보드", "LED"],
                "issue": "캡처보드와 LED를 찾지 못했어",
                "smsDeliveryStatus": "accepted",
                "smsGroupId": group_id,
                "smsPhoneNumber": "01012345678",
                "smsMessage": "외부로 저장되면 안 되는 문자 본문",
            },
            detected_at=actual_detected_at,
            sms_accepted_at=actual_detected_at,
            permalink=permalink,
        )
        self.assertTrue(remembered)

    def test_automatic_sms_claim_is_atomic_and_only_settled_claim_expires(
        self,
    ) -> None:
        now = datetime(2026, 8, 14, 1, 0, tzinfo=UTC)

        def claim(_: int) -> bool:
            return sms_delivery_reporter.claim_automatic_sms_delivery(
                "MB2-C00419",
                "video_signal",
                claimed_at=now,
                outbox_path=self.outbox_path,
            )

        # health/notification thread가 동시에 진입해도 파일 lock 안에서 한 건만
        # provider 호출권을 얻어야 한다.
        with ThreadPoolExecutor(max_workers=12) as executor:
            results = list(executor.map(claim, range(24)))
        self.assertEqual(results.count(True), 1)
        self.assertEqual(results.count(False), 23)

        # provider 결과를 쓰기 전 pending은 timeout/crash 뒤에도 자동 만료되지 않는다.
        self.assertFalse(
            sms_delivery_reporter.claim_automatic_sms_delivery(
                "MB2-C00419",
                "video_signal",
                claimed_at=now + timedelta(days=1),
                outbox_path=self.outbox_path,
            )
        )
        self.assertTrue(
            sms_delivery_reporter.hold_automatic_sms_delivery_claim(
                "MB2-C00419",
                "video_signal",
                held_at=now,
                state="settled",
                outbox_path=self.outbox_path,
            )
        )
        self.assertFalse(
            sms_delivery_reporter.claim_automatic_sms_delivery(
                "MB2-C00419",
                "video_signal",
                claimed_at=now + timedelta(seconds=59),
                outbox_path=self.outbox_path,
            )
        )
        self.assertTrue(
            sms_delivery_reporter.claim_automatic_sms_delivery(
                "MB2-C00419",
                "video_signal",
                claimed_at=now + timedelta(seconds=60),
                outbox_path=self.outbox_path,
            )
        )

        claim_path = self.outbox_path.with_name(
            f"{self.outbox_path.name}.automatic-claims.json"
        )
        serialized = claim_path.read_text(encoding="utf-8")
        self.assertNotIn("MB2-C00419", serialized)
        self.assertNotIn("video_signal", serialized)
        self.assertEqual(claim_path.stat().st_mode & 0o777, 0o600)

    def test_reconciles_after_temporary_append_failure_without_duplicate(self) -> None:
        logger = logging.getLogger("test.sms_delivery_reporter")
        # provider 접수 시각을 실제 테스트 실행 시각에 맞춰 48시간 만료
        # 정책과 append 재시도 시나리오가 서로 간섭하지 않게 한다.
        detected_at = datetime.now(UTC)
        self._remember_accepted(detected_at=detected_at)
        # outbox 저장 시각은 실제 현재시각이므로 그 값 이후를 reconcile 시계로 사용한다.
        stored_at = datetime.fromisoformat(
            sms_delivery_reporter._load_sms_delivery_outbox_items()[0][
                "storedAt"
            ]
        )
        now = stored_at + timedelta(seconds=1)

        with (
            patch.object(
                sms_delivery_reporter,
                "_load_device_health_sheet_sms_delivery_rows",
                return_value={},
            ),
            patch.object(
                sms_delivery_reporter,
                "_load_solapi_group_info",
                return_value={
                    "status": "SENDING",
                    "count": {"sentPending": 1},
                },
            ),
            patch.object(
                sms_delivery_reporter,
                "_has_device_health_sheet_sms_tracking_group_id",
                return_value=False,
            ),
            patch.object(
                sms_delivery_reporter,
                "_append_sms_delivery_outbox_item_to_sheet",
                side_effect=RuntimeError("temporary sheet failure"),
            ) as append_mock,
        ):
            changed = sms_delivery_reporter._reconcile_sms_delivery_outbox_once(
                logger,
                now=now,
            )

        self.assertEqual(changed, 0)
        append_mock.assert_called_once()
        self.assertEqual(
            sms_delivery_reporter._load_sms_delivery_outbox_items()[0][
                "smsDeliveryStatus"
            ],
            "accepted",
        )

        accepted_row = {
            "G-ACCEPTED": {
                "rowNumber": 8,
                "groupId": "G-ACCEPTED",
                "smsStatus": "접수됨",
            }
        }
        with (
            patch.object(
                sms_delivery_reporter,
                "_load_device_health_sheet_sms_delivery_rows",
                side_effect=[{}, accepted_row],
            ),
            patch.object(
                sms_delivery_reporter,
                "_load_solapi_group_info",
                return_value={
                    "status": "SENDING",
                    "count": {"sentPending": 1},
                },
            ),
            patch.object(
                sms_delivery_reporter,
                "_has_device_health_sheet_sms_tracking_group_id",
                return_value=False,
            ),
            patch.object(
                sms_delivery_reporter,
                "_append_sms_delivery_outbox_item_to_sheet",
                return_value=True,
            ) as append_mock,
        ):
            changed = sms_delivery_reporter._reconcile_sms_delivery_outbox_once(
                logger,
                now=now,
            )

        self.assertEqual(changed, 1)
        append_mock.assert_called_once()
        self.assertEqual(
            len(sms_delivery_reporter._load_sms_delivery_outbox_items()),
            1,
        )

        with (
            patch.object(
                sms_delivery_reporter,
                "_load_device_health_sheet_sms_delivery_rows",
                return_value=accepted_row,
            ),
            patch.object(
                sms_delivery_reporter,
                "_load_solapi_group_info",
                return_value={
                    "status": "COMPLETE",
                    "count": {
                        "sentSuccess": 1,
                        "sentFailed": 0,
                        "sentPending": 0,
                    },
                },
            ),
            patch.object(
                sms_delivery_reporter,
                "_append_sms_delivery_outbox_item_to_sheet",
            ) as append_mock,
            patch.object(
                sms_delivery_reporter,
                "_update_device_health_sheet_sms_status_by_group_id",
                return_value=True,
            ) as update_mock,
        ):
            changed = sms_delivery_reporter._reconcile_sms_delivery_outbox_once(
                logger,
                now=now,
            )

        self.assertEqual(changed, 1)
        append_mock.assert_not_called()
        update_mock.assert_called_once_with(
            row_number=8,
            group_id="G-ACCEPTED",
            sms_status="수신 완료",
        )
        self.assertEqual(
            sms_delivery_reporter._load_sms_delivery_outbox_items(),
            [],
        )

    def test_persists_final_provider_result_before_sheet_update_retry(self) -> None:
        logger = logging.getLogger("test.sms_delivery_reporter")
        now = datetime(2026, 7, 23, 10, 0, tzinfo=UTC)
        self._remember_accepted(detected_at=now - timedelta(hours=1))
        accepted_row = {
            "G-ACCEPTED": {
                "rowNumber": 11,
                "groupId": "G-ACCEPTED",
                "smsStatus": "접수됨",
            }
        }

        with (
            patch.object(
                sms_delivery_reporter,
                "_load_device_health_sheet_sms_delivery_rows",
                return_value=accepted_row,
            ),
            patch.object(
                sms_delivery_reporter,
                "_load_solapi_group_info",
                return_value={
                    "status": "COMPLETE",
                    "count": {
                        "sentSuccess": 1,
                        "sentFailed": 0,
                        "sentPending": 0,
                    },
                },
            ) as load_group_mock,
            patch.object(
                sms_delivery_reporter,
                "_update_device_health_sheet_sms_status_by_group_id",
                side_effect=RuntimeError("temporary sheet failure"),
            ),
        ):
            changed = sms_delivery_reporter._reconcile_sms_delivery_outbox_once(
                logger,
                now=now,
            )

        self.assertEqual(changed, 0)
        load_group_mock.assert_called_once_with("G-ACCEPTED")
        self.assertEqual(
            sms_delivery_reporter._load_sms_delivery_outbox_items()[0][
                "smsDeliveryStatus"
            ],
            "delivered",
        )

        with (
            patch.object(
                sms_delivery_reporter,
                "_load_device_health_sheet_sms_delivery_rows",
                return_value=accepted_row,
            ),
            patch.object(
                sms_delivery_reporter,
                "_load_solapi_group_info",
            ) as load_group_mock,
            patch.object(
                sms_delivery_reporter,
                "_update_device_health_sheet_sms_status_by_group_id",
                return_value=True,
            ),
        ):
            changed = sms_delivery_reporter._reconcile_sms_delivery_outbox_once(
                logger,
                now=now,
            )

        self.assertEqual(changed, 1)
        load_group_mock.assert_not_called()
        self.assertEqual(
            sms_delivery_reporter._load_sms_delivery_outbox_items(),
            [],
        )

    def test_updates_only_final_delivery_results_and_reuses_group_lookup(self) -> None:
        logger = logging.getLogger("test.sms_delivery_reporter")
        pending = [
            {"rowNumber": 2, "groupId": "G-SUCCESS"},
            {"rowNumber": 3, "groupId": "G-SUCCESS"},
            {"rowNumber": 4, "groupId": "G-PENDING"},
            {"rowNumber": 5, "groupId": "G-FAILED"},
        ]

        def load_group(group_id: str):
            if group_id == "G-SUCCESS":
                return {
                    "status": "COMPLETE",
                    "count": {"sentSuccess": 1, "sentPending": 0},
                }
            if group_id == "G-FAILED":
                return {
                    "status": "COMPLETE",
                    "count": {"sentFailed": 1},
                }
            return {
                "status": "SENDING",
                "count": {"sentPending": 1},
            }

        with (
            patch.object(
                sms_delivery_reporter,
                "_load_device_health_sheet_pending_sms_deliveries",
                return_value=pending,
            ),
            patch.object(
                sms_delivery_reporter,
                "_load_solapi_group_info",
                side_effect=load_group,
            ) as load_group_mock,
            patch.object(
                sms_delivery_reporter,
                "_update_device_health_sheet_sms_status_by_group_id",
                return_value=True,
            ) as update_mock,
        ):
            updated_count = sms_delivery_reporter._run_sms_delivery_reporter_once(
                logger
            )

        self.assertEqual(updated_count, 3)
        self.assertEqual(load_group_mock.call_count, 3)
        self.assertEqual(
            [call.kwargs for call in update_mock.call_args_list],
            [
                {
                    "row_number": 2,
                    "group_id": "G-SUCCESS",
                    "sms_status": "수신 완료",
                },
                {
                    "row_number": 3,
                    "group_id": "G-SUCCESS",
                    "sms_status": "수신 완료",
                },
                {
                    "row_number": 5,
                    "group_id": "G-FAILED",
                    "sms_status": "수신 실패",
                },
            ],
        )
