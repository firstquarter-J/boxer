import gzip
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from boxer_company.config import settings as company_settings
from boxer_company.devices.health import event_log as device_health_event_log

_KST = ZoneInfo("Asia/Seoul")


def test_archive_does_not_remove_source_replaced_during_upload(tmp_path: Path) -> None:
    now = datetime(2026, 7, 23, 9, 0, tzinfo=_KST)
    source = tmp_path / "device_health_monitor_events-2026-07-03.jsonl"
    original = b'{"original":true}\n'
    replacement = b'{"replacement":"must survive"}\n'
    source.write_bytes(original)
    s3_client = Mock()
    uploaded = {}

    def upload(**kwargs):
        uploaded["body"] = kwargs["Body"].read()
        uploaded["metadata"] = kwargs["Metadata"]

    def verify(**kwargs):
        # S3 검증 중 같은 이름으로 새 로그가 기록되면 새 파일을 지우면 안 된다.
        source.write_bytes(replacement)
        return {"ContentLength": len(uploaded["body"]), "Metadata": uploaded["metadata"]}

    s3_client.put_object.side_effect = upload
    s3_client.head_object.side_effect = verify
    with patch.multiple(
        company_settings,
        DEVICE_HEALTH_MONITOR_EVENT_LOG_RETENTION_DAYS=14,
        DEVICE_HEALTH_MONITOR_EVENT_LOG_ARCHIVE_S3_BUCKET="boxer-kr",
        DEVICE_HEALTH_MONITOR_EVENT_LOG_ARCHIVE_S3_PREFIX="device-health-monitor/events",
    ):
        result = device_health_event_log.archive_device_health_monitor_event_logs(
            now=now, log_dir=tmp_path, s3_client=s3_client,
        )

    assert result["archivedCount"] == 0
    assert result["failedCount"] == 1
    assert source.read_bytes() == replacement
    assert gzip.decompress(uploaded["body"]) == original
