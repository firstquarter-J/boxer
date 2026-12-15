import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from boxer.observability import request_log


class RequestLogBackupSafetyTests(unittest.TestCase):
    def test_required_restore_fails_closed_when_remote_is_unavailable(self) -> None:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.multiple(
            request_log.s,
            REQUEST_LOG_SQLITE_ENABLED=True,
            REQUEST_LOG_SQLITE_S3_RESTORE_ON_STARTUP=True,
            REQUEST_LOG_SQLITE_S3_BACKUP_BUCKET="request-log-backup",
            REQUEST_LOG_SQLITE_S3_OBJECT_KEY="request-log.db",
        ))
        remote = Mock(spec=["head_object"])
        remote.head_object.side_effect = TimeoutError("unavailable")

        # 파일이 없거나 비어 있으면 복원 실패 후 새 감사 로그 DB로 시작할 수 없다.
        empty = root / "empty.db"
        empty.touch()
        for db_path in (root / "missing.db", empty):
            with self.subTest(db_path=db_path.name):
                with self.assertRaisesRegex(RuntimeError, "SQLite restore"):
                    request_log._initialize_request_log_storage(db_path=db_path, s3_client=remote)
                self.assertEqual(db_path.stat().st_size if db_path.exists() else 0, 0)
