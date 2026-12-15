import importlib
import unittest


class OpenCoreSettingsBoundaryTests(unittest.TestCase):
    def test_open_core_s3_settings_are_domain_neutral(self) -> None:
        settings = importlib.import_module("boxer.core.settings")

        # 결과 길이·bucket·scan/tail 정책은 공개 connector가 아니라 설치자의 domain layer가 소유한다.
        for company_setting in (
            "DB_QUERY_MAX_RESULT_CHARS",
            "S3_ULTRASOUND_BUCKET",
            "S3_ULTRASOUND_BUCKET_OWNER_ID",
            "S3_LOG_BUCKET",
            "S3_QUERY_MAX_KEYS",
            "S3_QUERY_MAX_ITEMS",
            "S3_QUERY_MAX_RESULT_CHARS",
            "S3_LOG_TAIL_BYTES",
            "S3_LOG_TAIL_LINES",
            "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_ENABLED",
            "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC",
            "DEVICE_NOTIFICATION_VIDEO_MIN_OBJECT_BYTES",
        ):
            self.assertFalse(hasattr(settings, company_setting), company_setting)


if __name__ == "__main__":
    unittest.main()
