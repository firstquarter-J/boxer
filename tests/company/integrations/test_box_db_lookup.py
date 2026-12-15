import unittest
from datetime import datetime
from unittest.mock import patch

from boxer_company.integrations import box_db


class BoxDbLookupTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.multiple(
            box_db.s, DB_HOST="db-host", DB_USERNAME="db-user", DB_PASSWORD="db-pass", DB_DATABASE="db-name",
        ))
        connect = self.enterContext(patch.object(box_db, "_create_db_connection"))
        self.cursor = connect.return_value.cursor.return_value.__enter__.return_value

    def test_returns_none_when_multiple_active_hospitals_exist(self) -> None:
        self.cursor.fetchall.return_value = [
            {"seq": 297, "activeFlag": 1},
            {"seq": 185, "activeFlag": 1},
        ]
        result = box_db._lookup_hospital_seq_by_name("다온미래산부인과의원(아산)")
        self.cursor.fetchall.assert_called_once()
        self.assertIsNone(result)

    def test_db_only_device_detail_skips_mda_and_ssh_enrichment(self) -> None:
        # 공통 API용 조회는 장비 기본 row만 읽고 MDA mutation이나 SSH를 열지 않는다.
        cursor = self.cursor
        cursor.fetchone.return_value = {"deviceCount": 1}
        cursor.fetchall.return_value = [
            {
                "seq": 1079,
                "deviceName": "MB2-C00419",
                "hospitalName": "다온미래산부인과의원(아산)",
                "roomName": "초음파실1",
                "status": "NOSESS",
                "activeFlag": 1,
                "installFlag": 1,
            }
        ]

        with (
            patch(
                "boxer_company.integrations.box_db._lookup_mda_device_details"
            ) as mda_lookup,
            patch(
                "boxer_company.integrations.box_db._lookup_device_ssh_status"
            ) as ssh_lookup,
        ):
            rendered = box_db._query_devices_by_filters(
                device_name="MB2-C00419",
                include_live_enrichment=False,
            )

        self.assertIn("MB2-C00419", rendered)
        mda_lookup.assert_not_called()
        ssh_lookup.assert_not_called()

    def test_recorded_on_date_zero_result_does_not_trust_matching_context_row(self) -> None:
        # context에 같은 날짜 row가 있어도 정확한 aggregate가 0이면 없음으로 응답한다.
        cursor = self.cursor
        cursor.fetchone.return_value = {
            "recordingCount": 0,
            "firstRecordedAt": None,
            "lastRecordedAt": None,
        }
        stale_context = {
            "limit": 30,
            "has_more": False,
            "rows": [{"recordedAt": datetime(2024, 1, 1, 15, 5, 0)}],
        }

        with patch.dict("os.environ", {"TZ": "Asia/Seoul"}):
            rendered = box_db._query_recordings_on_date_by_barcode(
                "13194526492",
                "2024-01-02",
                recordings_context=stale_context,
            )

        self.assertIn("날짜 기준 recordings DB row가 없어", rendered)
        self.assertNotIn("최근 `30개` 컨텍스트", rendered)

if __name__ == "__main__":
    unittest.main()
