"""실제 환자 파일 없이 중앙 영상 진단의 대상, 자원 한계와 판정을 검증한다."""

from __future__ import annotations

import io
import json
import shutil
import stat
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest

from boxer_company.recordings.media import diagnosis as media

_BARCODE = "81000000000"
_FILE_ID = "SYNTHETIC260001"
_DEVICE = "MB2-X00001"
_BUCKET = "ultrasound-prod-kr"
_OWNER = "123456789012"


def _recording(**overrides: object) -> dict:
    return {
        "seq": 901,
        "deviceSeq": 90,
        "fileId": _FILE_ID,
        "s3Bucket": _BUCKET,
        "s3FileKey": f"{_BARCODE}/{_FILE_ID}.mp4",
        "streamingStatus": "AVAILABLE",
        "deviceName": _DEVICE,
        **overrides,
    }


def _notification(**overrides: object) -> dict:
    return {
        "id": 71,
        "deviceSeq": 90,
        "deviceName": _DEVICE,
        "barcode": _BARCODE,
        "fileId": _FILE_ID,
        "details": {"issues": ["video_decode_failed"], "durationSec": 2},
        **overrides,
    }


def _load_target(**overrides: object) -> dict:
    return media._load_media_target(
        **{
            "notification_id": None,
            "barcode": None,
            "device_name": None,
            "log_date": None,
            "file_id": None,
            **overrides,
        }
    )


@pytest.fixture
def database(monkeypatch: pytest.MonkeyPatch) -> tuple[MagicMock, MagicMock]:
    connection = MagicMock()
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = _notification()
    cursor.fetchall.return_value = [_recording()]
    monkeypatch.setattr(media.core_settings, "DB_QUERY_ENABLED", True)
    monkeypatch.setattr(media.settings, "S3_ULTRASOUND_BUCKET", _BUCKET)
    monkeypatch.setattr(media.settings, "S3_ULTRASOUND_BUCKET_OWNER_ID", _OWNER)
    monkeypatch.setattr(media, "_create_db_connection", Mock(return_value=connection))
    return connection, cursor


def test_date_and_card_session_are_intersected_without_falling_back_to_another_video(
    database,
) -> None:
    _, cursor = database
    cursor.fetchall.return_value = []
    result = _load_target(
        barcode=_BARCODE,
        log_date="2026-11-01",
        recorded_at="2026-11-02 17:19:43",
    )
    assert result["reason"] == "recording_not_found"
    sql, params = cursor.execute.call_args.args
    assert sql.count("r.recordedAt >= %s") == 2 and sql.count("r.recordedAt < %s") == 2
    assert params[-4:] == (
        datetime(2026, 10, 31, 15),
        datetime(2026, 11, 1, 15),
        datetime(2026, 11, 2, 8, 19, 43),
        datetime(2026, 11, 2, 8, 19, 44),
    )
    assert cursor.execute.call_count == 1


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        (_recording(deviceSeq=91), "recording_device_mismatch"),
        (_recording(streamingStatus="UPLOADING"), "upload_not_ready"),
        (_recording(s3Bucket="other-bucket"), "invalid_s3_location"),
        (_recording(s3FileKey=f"81000000001/{_FILE_ID}.mp4"), "invalid_s3_location"),
    ],
)
def test_target_cannot_expand_to_other_device_bucket_or_object(
    database, row, reason
) -> None:
    _, cursor = database
    cursor.fetchall.return_value = [row]
    result = _load_target(notification_id=71)
    assert result["status"] == "unavailable"
    assert result["reason"] == reason
    assert not any(key.startswith("_") for key in result)


def test_notification_evidence_removes_paths_raw_errors_and_unknown_fields(
    database,
) -> None:
    _, cursor = database
    cursor.fetchone.return_value = _notification(
        details=json.dumps(
            {
                "issues": ["video_decode_failed", "private-secret", {"injected": True}],
                "durationSec": 2,
                "stderr": "private-secret",
                "filePath": "/private/video.mp4",
                "video": {
                    "reason": "private-secret",
                    "diagnosticCode": "invalid_media_data",
                    "stderr": "private-secret",
                    "visualAnalysis": {"raw": "private-secret"},
                },
                "audio": {"stderr": "private-secret"},
            }
        )
    )
    result = _load_target(notification_id=71)
    assert result["notificationIssues"] == ["video_decode_failed"]
    assert (
        result["notificationDetails"]["video"]["diagnosticCode"] == "invalid_media_data"
    )
    encoded = json.dumps(result["notificationDetails"])
    assert "private-secret" not in encoded and "/private/" not in encoded


def _s3(monkeypatch: pytest.MonkeyPatch, data: bytes):
    stream = io.BytesIO(data)
    body = Mock()
    body.read.side_effect = stream.read
    client = Mock()
    client.get_object.return_value = {
        "Body": body,
        "ContentLength": len(data),
    }
    boto3 = Mock()
    boto3.client.return_value = client
    config = Mock()
    monkeypatch.setattr(
        media, "_load_boto3_components", Mock(return_value=(boto3, config))
    )
    monkeypatch.setattr(media.core_settings, "S3_QUERY_ENABLED", True)
    return client, body, config


def _download_target() -> dict:
    return {"_bucket": _BUCKET, "_key": f"{_BARCODE}/{_FILE_ID}.mp4", "_owner": _OWNER}


def test_download_reads_only_exact_object_with_owner_and_restricts_file_mode(
    monkeypatch, tmp_path
) -> None:
    client, body, config = _s3(monkeypatch, b"synthetic-video")
    path = tmp_path / "recording.mp4"
    media._download_media_in_process(_download_target(), path)
    assert path.read_bytes() == b"synthetic-video"
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    client.get_object.assert_called_once_with(
        Bucket=_BUCKET,
        Key=f"{_BARCODE}/{_FILE_ID}.mp4",
        ExpectedBucketOwner=_OWNER,
    )
    assert config.call_args.kwargs["retries"]["total_max_attempts"] == 1
    client.close.assert_called_once_with()
    body.close.assert_called_once_with()


def test_s3_provider_error_does_not_become_video_corruption_or_leak_raw_message(
    monkeypatch, tmp_path
) -> None:
    client, _, _ = _s3(monkeypatch, b"123")
    client.get_object.side_effect = RuntimeError("AccessDenied /private/credential")
    with pytest.raises(media._InspectionUnavailable, match="^media_read_failed$"):
        media._download_media_in_process(_download_target(), tmp_path / "recording.mp4")
    client.close.assert_called_once_with()


def test_real_download_supervisor_kills_slow_child_and_parent_removes_partial_file(
    monkeypatch,
) -> None:
    # SDK 대신 파일 작성 후 잠드는 합성 child를 실행해 전체시간 제한을 실제로 검증한다.
    original_popen = subprocess.Popen
    original_temporary = media.tempfile.TemporaryDirectory
    processes = []
    directories: list[Path] = []

    def launch(_args, **kwargs):
        process = original_popen(
            [
                sys.executable,
                "-c",
                (
                    "import json,sys,time; from pathlib import Path; "
                    "payload=json.loads(sys.stdin.buffer.read()); "
                    "Path(payload['path']).write_bytes(b'synthetic'); time.sleep(5)"
                ),
            ],
            **kwargs,
        )
        processes.append(process)
        return process

    def temporary(**kwargs):
        directory = original_temporary(**kwargs)
        directories.append(Path(directory.name))
        return directory

    monkeypatch.setattr(media.subprocess, "Popen", launch)
    monkeypatch.setattr(media.tempfile, "TemporaryDirectory", temporary)
    monkeypatch.setattr(media, "_DOWNLOAD_SEC", 0.2)
    monkeypatch.setattr(media, "_load_media_target", Mock(return_value=_ready_target()))
    monkeypatch.setattr(media.shutil, "which", Mock(return_value="/mock/ffmpeg"))
    start = time.monotonic()
    result = media.diagnose_recording_media(notification_id=71)
    assert result["reason"] == "download_timeout"
    assert time.monotonic() - start < 2
    assert len(processes) == 1 and processes[0].poll() is not None
    assert directories and not directories[0].exists()
    assert media._CHECK_LOCK.acquire(blocking=False)
    media._CHECK_LOCK.release()


def _ready_target() -> dict:
    return {
        "status": "ready",
        "barcode": _BARCODE,
        "fileId": _FILE_ID,
        "notificationId": 71,
        **_download_target(),
    }


@pytest.fixture
def synthetic_mp4(tmp_path: Path) -> tuple[Path, str, str]:
    ffmpeg, ffprobe = shutil.which("ffmpeg"), shutil.which("ffprobe")
    if not ffmpeg or not ffprobe:
        pytest.skip("합성 영상 통합 검증에 필요한 FFmpeg 도구가 없어")
    path = tmp_path / "synthetic.mp4"
    generated = subprocess.run(
        [
            ffmpeg,
            "-hide_banner",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=160x96:rate=10",
            "-t",
            "2",
            "-an",
            "-c:v",
            "libx264",
            "-threads",
            "1",
            "-pix_fmt",
            "yuv420p",
            "-movflags",
            "+faststart",
            str(path),
        ],
        capture_output=True,
        timeout=10,
        check=False,
    )
    if generated.returncode:
        pytest.skip("설치된 FFmpeg가 합성 H264 생성기를 지원하지 않아")
    return path, ffmpeg, ffprobe


def test_notification_to_mock_s3_and_real_decoder_returns_safe_result_and_removes_copy(
    monkeypatch,
    database,
    synthetic_mp4,
) -> None:
    # DB와 S3만 대체하고 대상 판정, 임시파일 생성과 실제 디코더를 함께 실행한다.
    source, _, _ = synthetic_mp4
    client, body, _ = _s3(monkeypatch, source.read_bytes())
    monkeypatch.setattr(media, "_download_media", media._download_media_in_process)
    original_probe = media._probe_video
    probe = Mock(wraps=original_probe)
    monkeypatch.setattr(media, "_probe_video", probe)
    result = media.diagnose_recording_media(notification_id=71)
    assert result["status"] == "analyzed"
    assert result["findings"] == ["video_decode_clean"]
    assert result["strictDecode"]["decodedFrames"] == 20
    inspected_copy = probe.call_args.args[1]
    assert not inspected_copy.parent.exists()
    assert not any(key.startswith("_") for key in result)
    assert _BUCKET not in json.dumps(result)
    client.close.assert_called_once_with()
    body.close.assert_called_once_with()


def test_truncated_tail_reaching_end_timestamp_does_not_claim_all_frames_preserved(
    synthetic_mp4,
) -> None:
    from boxer_company.recordings.media.diagnosis_route import _format_evidence

    # 마지막 PTS가 파일 길이에 도달해도 실제 손실된 프레임을 복원했다고 말하면 안 된다.
    path, ffmpeg, ffprobe = synthetic_mp4
    original = path.read_bytes()
    path.write_bytes(original[: len(original) * 95 // 100])
    duration = media._probe_video(ffprobe, path)
    strict = media._decode_video(ffmpeg, path, duration, strict=True)
    normal = media._decode_video(ffmpeg, path, duration, strict=False)
    assert strict["status"] == "decode_error"
    assert normal["status"] == "completed"
    assert normal["diagnosticCode"] in {"invalid_media_data", "h264_corrupt_frame"}
    assert normal["decodedFrames"] < 20
    rendered = _format_evidence(
        {
            "strictDecode": strict,
            "normalDecode": normal,
            "durationSec": duration,
        }
    )
    assert "영상 끝 시각까지" in rendered
    assert "일반 디코딩은 끝까지 완료" not in rendered
