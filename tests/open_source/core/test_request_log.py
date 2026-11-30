import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from boxer.observability.request_log import (
    _backup_request_log_to_s3,
    _initialize_request_log_storage,
    _list_request_log_recent,
    _save_request_log_record,
    _summarize_request_log_by_route,
    _summarize_request_log_by_user,
    _summarize_request_log_overview,
)


class RequestLogHandlerTypePersistenceTests(unittest.TestCase):
    def test_persists_handler_type_column(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "request_log.db"

            _save_request_log_record(
                {
                    "sourcePlatform": "slack",
                    "workspaceId": "T123",
                    "eventType": "app_mention",
                    "routeName": "llm_freeform",
                    "routeMode": "claude",
                    "handlerType": "llm_freeform",
                    "status": "handled",
                    "userId": "U123",
                    "channelId": "C123",
                    "threadId": "1730000000.000100",
                    "messageId": "1730000000.000100",
                    "requestText": "@Boxer 자유대화 테스트",
                    "normalizedQuestion": "자유대화 테스트",
                },
                db_path=db_path,
            )

            result = _list_request_log_recent(db_path=db_path, limit=1)
            row = result["rows"][0]

            self.assertEqual(row["routeName"], "llm_freeform")
            self.assertEqual(row["routeMode"], "claude")
            self.assertEqual(row["handlerType"], "llm_freeform")


class RequestLogSummaryTests(unittest.TestCase):
    def test_group_totals_are_independent_of_top_limit_and_display_names(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "requests.db"
            # 같은 사용자가 이름을 바꿔도 사용자 수는 하나이고, 같은 라우트의 다른 모드는 별도 그룹이다.
            rows = (("U1", "old", "plain"), ("U1", "new", "plain"), ("U2", "other", "rich"))
            for index, (user_id, name, mode) in enumerate(rows):
                _save_request_log_record(
                    {
                        "userId": user_id,
                        "userName": name,
                        "routeName": "answer",
                        "routeMode": mode,
                        "messageId": str(index),
                        "requestText": "질문",
                    },
                    db_path=db_path,
                )

            users = _summarize_request_log_by_user(limit=1, db_path=db_path)
            routes = _summarize_request_log_by_route(limit=1, db_path=db_path)
            overview = _summarize_request_log_overview(top_limit=1, db_path=db_path)
            self.assertEqual((users["totalCount"], users["uniqueUserCount"]), (3, 2))
            self.assertEqual((routes["totalCount"], routes["uniqueRouteCount"]), (3, 2))
            self.assertEqual(routes["rows"][0]["requestCount"], 2)
            self.assertEqual(overview["topUsers"], users["rows"])
            self.assertEqual(overview["topRoutes"], routes["rows"])
            empty = _summarize_request_log_by_route(target_date="2000-01-01", db_path=db_path)
            self.assertEqual((empty["totalCount"], empty["uniqueRouteCount"]), (0, 0))


class RequestLogBackupSafetyTests(unittest.TestCase):
    def test_backup_does_not_create_a_missing_database(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "request_log.db"

            with self.assertRaises(FileNotFoundError):
                _backup_request_log_to_s3(
                    db_path=db_path,
                    bucket="request-log-backup",
                    s3_client=object(),
                )

            self.assertFalse(db_path.exists())

    def test_required_restore_fails_closed_when_remote_is_unavailable(
        self,
    ) -> None:
        class UnavailableS3Client:
            def head_object(self, **_kwargs: object) -> object:
                raise TimeoutError("unavailable")

        for precreate_empty in (False, True):
            with self.subTest(precreate_empty=precreate_empty):
                with tempfile.TemporaryDirectory() as tmpdir:
                    db_path = Path(tmpdir) / "request_log.db"
                    if precreate_empty:
                        db_path.touch()
                    settings_path = "boxer.observability.request_log.s"
                    with (
                        patch(
                            f"{settings_path}.REQUEST_LOG_SQLITE_ENABLED",
                            True,
                        ),
                        patch(
                            f"{settings_path}.REQUEST_LOG_SQLITE_S3_RESTORE_ON_STARTUP",
                            True,
                        ),
                        patch(
                            f"{settings_path}.REQUEST_LOG_SQLITE_S3_BACKUP_BUCKET",
                            "request-log-backup",
                        ),
                        patch(
                            f"{settings_path}.REQUEST_LOG_SQLITE_S3_OBJECT_KEY",
                            "request-log.db",
                        ),
                    ):
                        with self.assertRaises(RuntimeError):
                            _initialize_request_log_storage(
                                db_path=db_path,
                                s3_client=UnavailableS3Client(),
                            )

                    self.assertEqual(
                        db_path.stat().st_size if db_path.exists() else 0,
                        0,
                    )


if __name__ == "__main__":
    unittest.main()
