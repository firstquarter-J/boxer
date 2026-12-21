from boxer_company.assistant.routing.files import (
    _DEVICE_FILE_DOWNLOAD_HINTS,
    _DEVICE_FILE_ID_HINTS,
    _DEVICE_FILE_RECOVERY_HINTS,
    _DEVICE_FILE_REMOTE_HINTS,
)
import base64
import hashlib
import hmac
import json
import os
import re
import shlex
import threading
from collections.abc import Callable
from contextlib import suppress
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, BinaryIO

try:
    import paramiko
except ImportError:  # pragma: no cover - runtime guard
    paramiko = None

try:
    import requests
except ImportError:  # pragma: no cover - runtime guard
    requests = None

from boxer.core.utils import _truncate_text
from boxer_company.common.formatting import _display_value
from boxer_company.config import settings as cs
from boxer_company.config.deployment import localize_wall_datetime
from boxer_company.devices.file_transfer import (
    FileOperationTimeout,
    receive_device_file,
    remaining_seconds,
    watch_device_ssh,
)
from boxer_company.devices.ssh_security import (
    DeviceSshSecurityError,
    _mark_company_api_mutation_attempted,
    _prepare_device_ssh_client,
)
from boxer_company.integrations.box_db import _lookup_device_contexts_by_barcode
from boxer_company.integrations.mda import _wait_for_mda_device_agent_ssh
from boxer_company.integrations.s3 import _fetch_s3_device_log_lines
from boxer_company.recordings.barcode_log import (
    _build_phase2_scope_request_message,
    _device_analysis_limit,
    _error_lines_in_session,
    _extract_recording_sessions,
    _extract_scan_events_with_line_no,
    _find_error_lines,
    _find_first_ffmpeg_error_context,
    _find_recording_recovery_context,
    _merge_device_contexts_with_recordings_hospital_scope,
)

_DEVICE_FILE_LIST_HINTS = (
    "목록",
    "남은 영상",
    "남은 파일",
    "장비에 남은 영상",
    "장비에 남은 파일",
    "장비 영상",
    "로컬 영상",
    "장비 파일",
    "로컬 파일",
)

# 운영자가 "영상 꺼내"라고 말하는 경우도 장비 파일 다운로드 의도로 본다.


_TEMP_FILE_PREFIXES = ("device-file-", "device-upload-")
_DEVICE_SSH_CLIENT_ACTIVE_COUNTS: dict[str, int] = {}
_DEVICE_SSH_CLIENT_ACTIVE_COUNTS_LOCK = threading.Lock()


def _device_ssh_endpoint_key(host: str, port: int) -> str:
    return f"{str(host or '').strip()}:{int(port or 0)}"


def _increment_active_device_ssh_client_count(host: str, port: int) -> str:
    key = _device_ssh_endpoint_key(host, port)
    with _DEVICE_SSH_CLIENT_ACTIVE_COUNTS_LOCK:
        _DEVICE_SSH_CLIENT_ACTIVE_COUNTS[key] = max(0, int(_DEVICE_SSH_CLIENT_ACTIVE_COUNTS.get(key) or 0)) + 1
    return key


def _decrement_active_device_ssh_client_count(key: str) -> None:
    normalized_key = str(key or "").strip()
    if not normalized_key:
        return
    with _DEVICE_SSH_CLIENT_ACTIVE_COUNTS_LOCK:
        next_count = max(0, int(_DEVICE_SSH_CLIENT_ACTIVE_COUNTS.get(normalized_key) or 0) - 1)
        if next_count > 0:
            _DEVICE_SSH_CLIENT_ACTIVE_COUNTS[normalized_key] = next_count
        else:
            _DEVICE_SSH_CLIENT_ACTIVE_COUNTS.pop(normalized_key, None)


def _get_active_device_ssh_client_count(host: str, port: int) -> int:
    key = _device_ssh_endpoint_key(host, port)
    with _DEVICE_SSH_CLIENT_ACTIVE_COUNTS_LOCK:
        return max(0, int(_DEVICE_SSH_CLIENT_ACTIVE_COUNTS.get(key) or 0))


class _TrackedDeviceSshClient:
    def __init__(self, client: Any, active_key: str) -> None:
        self._client = client
        self._active_key = active_key
        self._closed = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)

    def close(self) -> Any:
        try:
            return self._client.close()
        finally:
            if not self._closed:
                self._closed = True
                _decrement_active_device_ssh_client_count(self._active_key)


def _ensure_device_temp_dir() -> str:
    temp_dir = (cs.DEVICE_FILE_TEMP_DIR or "").strip() or "/tmp/boxer-device-files"
    os.makedirs(temp_dir, exist_ok=True)
    return temp_dir


def _cleanup_device_temp_dir() -> None:
    temp_dir = (cs.DEVICE_FILE_TEMP_DIR or "").strip()
    if not temp_dir or not os.path.isdir(temp_dir):
        return
    # 정상 작업은 직접 삭제한다. 청소 주기를 짧게 설정해도 다른 진행 중인 수신은 건드리지 않는다.
    retention_sec = max(cs.DEVICE_FILE_OPERATION_TIMEOUT_SEC, cs.DEVICE_FILE_TEMP_RETENTION_SEC)
    now = datetime.now().timestamp()
    try:
        for entry in os.scandir(temp_dir):
            if not entry.is_file():
                continue
            if not entry.name.startswith(_TEMP_FILE_PREFIXES):
                continue
            if now - entry.stat().st_mtime >= retention_sec:
                try:
                    os.remove(entry.path)
                except OSError:
                    pass
    except OSError:
        return


def _should_probe_device_files(question: str) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    return any(hint in text or hint in lowered for hint in _DEVICE_FILE_REMOTE_HINTS)


def _should_render_compact_device_file_list(question: str) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    if any(hint in text or hint in lowered for hint in _DEVICE_FILE_ID_HINTS):
        return False
    if any(hint in text or hint in lowered for hint in _DEVICE_FILE_DOWNLOAD_HINTS):
        return False
    if any(hint in text or hint in lowered for hint in _DEVICE_FILE_RECOVERY_HINTS):
        return False
    return any(hint in text or hint in lowered for hint in _DEVICE_FILE_LIST_HINTS)


def _should_render_compact_file_id_result(question: str) -> bool:
    text = (question or "").strip()
    lowered = text.lower()
    if any(hint in text or hint in lowered for hint in _DEVICE_FILE_DOWNLOAD_HINTS):
        return False
    if any(hint in text or hint in lowered for hint in _DEVICE_FILE_RECOVERY_HINTS):
        return False
    return any(hint in text or hint in lowered for hint in _DEVICE_FILE_ID_HINTS)


def _build_device_file_probe_config_message() -> str:
    return (
        "장비 파일 존재 확인 설정이 부족해. "
        "MDA_GRAPHQL_URL, MDA_ADMIN_USER_PASSWORD, DEVICE_SSH_PASSWORD가 필요해"
    )


def _build_device_file_download_config_message() -> str:
    return (
        "장비 파일 다운로드 설정이 부족해. "
        "MDA_GRAPHQL_URL, MDA_ADMIN_USER_PASSWORD, DEVICE_SSH_PASSWORD, "
        "DEVICE_FILE_DOWNLOAD_BUCKET이 필요해"
    )


def _build_device_file_recovery_config_message() -> str:
    return (
        "장비 영상 복구 설정이 부족해. "
        "MDA_GRAPHQL_URL, MDA_ADMIN_USER_PASSWORD, DEVICE_SSH_PASSWORD, "
        "BOX_UPLOADER_BASE_URL이 필요해"
    )


def _file_interruption_message(reason: str) -> str:
    """시간 초과와 수신 실패는 파일이 없거나 업로드에 실패한 경우와 구분한다."""
    return {
        "file_operation_timeout": "장비 파일 작업의 전체 제한 시간을 넘겨서 중단했어.",
        "ssh_command_timeout": "장비에서 파일 검색이 끝나지 않아 중단했어.",
        "sftp_open_timeout": "장비가 파일 전송 연결에 응답하지 않아 중단했어.",
        "sftp_idle_timeout": f"{cs.DEVICE_FILE_IDLE_TIMEOUT_SEC}초 동안 장비에서 받은 데이터가 늘지 않아 전송을 중단했어.",
        "sftp_download_failed": "장비에서 영상 파일을 끝까지 받지 못해 전송을 중단했어.",
        "uploader_result_unknown": "복구 요청을 보냈지만 결과를 확인하지 못했어. 다시 요청하기 전에 MDA에서 확인해줘.",
    }[reason]


def _display_device_probe_reason(reason: str | None) -> str:
    normalized = str(reason or "").strip().lower()
    if normalized in {"agent_ssh_not_ready", "novalidconnectionserror", "timeout", "timeouterror", "oserror"}:
        return "장비 SSH 연결 준비 실패. SSH 연결 상태 먼저 확인하고, 필요하면 장비 재부팅 또는 네트워크 점검이 필요해"
    if normalized == "ssh_auth_failed":
        return "장비 SSH 인증 실패"
    if normalized == "file_id_missing":
        return "fileId가 없어 장비 파일 확인 불가"
    if normalized == "missing_device_name":
        return "장비명이 없어 장비 파일 확인 불가"
    if normalized == "missing_password":
        return "DEVICE_SSH_PASSWORD 설정이 없어 장비 파일 확인 불가"
    if normalized == "paramiko_missing":
        return "paramiko 설치가 없어 장비 파일 확인 불가"
    if normalized == "missing_download_bucket":
        return "다운로드 버킷 설정이 없어 장비 파일 다운로드 불가"
    if normalized == "requests_missing":
        return "requests 설치가 없어 업로더 전송 불가"
    if normalized == "recording_file_missing":
        return "본편 mp4 파일이 없어 업로더 전송 불가"
    if normalized == "missing_recorded_at":
        return "recordedAt 계산 실패로 업로더 전송 불가"
    if normalized == "uploader_request_failed":
        return "업로더 전송 실패"
    if normalized.startswith("uploader_http_"):
        return f"업로더 HTTP 오류 ({normalized.split('_')[-1]})"
    if normalized == "sftp_file_unavailable":
        return "검색한 장비 파일을 읽을 수 없음"
    if normalized == "s3_upload_failed":
        return "S3 업로드 실패"
    if normalized == "presigned_url_failed":
        return "presigned URL 생성 실패"
    if normalized.startswith("ssh_exit_"):
        return f"장비 파일 확인 명령 실패 ({normalized})"
    if not normalized:
        return "장비 파일 확인 실패"
    return normalized


def _connect_device_ssh_client(host: str, port: int, *, deadline: float | None = None) -> Any:
    if paramiko is None:
        return {
            "ok": False,
            "reason": "paramiko_missing",
            "retryable": False,
        }
    if not cs.DEVICE_SSH_PASSWORD:
        return {
            "ok": False,
            "reason": "missing_password",
            "retryable": False,
        }

    timeout = max(1, cs.DEVICE_SSH_CONNECT_TIMEOUT_SEC)
    if deadline is not None:
        timeout = min(timeout, remaining_seconds(deadline))
    client = paramiko.SSHClient()
    try:
        connect_host = _prepare_device_ssh_client(
            client,
            reported_host=host,
            port=int(port),
            paramiko_module=paramiko,
        )
        client.connect(
            hostname=connect_host,
            port=int(port),
            username=cs.DEVICE_SSH_USER,
            password=cs.DEVICE_SSH_PASSWORD,
            timeout=timeout,
            banner_timeout=timeout,
            auth_timeout=timeout,
            look_for_keys=False,
            allow_agent=False,
        )
    except DeviceSshSecurityError as exc:
        client.close()
        return {
            "ok": False,
            "reason": str(exc),
            "retryable": False,
        }
    except paramiko.AuthenticationException:
        client.close()
        return {
            "ok": False,
            "reason": "ssh_auth_failed",
            "retryable": False,
        }
    except (paramiko.SSHException, OSError, EOFError) as exc:
        client.close()
        return {
            "ok": False,
            "reason": type(exc).__name__.lower(),
            "retryable": True,
        }

    active_key = _increment_active_device_ssh_client_count(host, int(port))
    return {
        "ok": True,
        "client": _TrackedDeviceSshClient(client, active_key),
        "retryable": False,
    }


def _find_device_files_by_file_id(
    host: str,
    port: int,
    file_id: str,
    *,
    deadline: float,
) -> dict[str, Any]:
    if not host or not port or not file_id:
        return {
            "ok": False,
            "reason": "missing_input",
            "files": [],
        }

    pattern = f"*{file_id}*.mp4"
    search_paths = cs.DEVICE_FILE_SEARCH_PATHS or [
        "/home/mommytalk/AppData/Videos",
        "/home/mommytalk/AppData/TrashCan",
    ]
    path_args = " ".join(shlex.quote(path) for path in search_paths)
    remote_cmd = (
        f"find {path_args} -type f -name {shlex.quote(pattern)} 2>/dev/null | sort -u"
    )

    connection = _connect_device_ssh_client(host, int(port), deadline=deadline)
    if not connection.get("ok"):
        return {
            "ok": False,
            "reason": connection.get("reason"),
            "files": [],
        }

    client = connection["client"]
    try:
        timeout = max(1, cs.DEVICE_SSH_COMMAND_TIMEOUT_SEC)
        with watch_device_ssh(client, deadline, timeout_sec=timeout, timeout_reason="ssh_command_timeout"):
            _, stdout, stderr = client.exec_command(remote_cmd, timeout=timeout)
            stdout_text = (stdout.read() or b"").decode("utf-8", errors="replace").strip()
            stderr_text = (stderr.read() or b"").decode("utf-8", errors="replace").strip()
            exit_status = stdout.channel.recv_exit_status()
    except FileOperationTimeout:
        raise
    except (paramiko.SSHException, OSError, EOFError) as exc:
        return {
            "ok": False,
            "reason": type(exc).__name__.lower(),
            "files": [],
        }
    finally:
        client.close()

    files = [line.strip() for line in stdout_text.splitlines() if line.strip()]
    if exit_status not in (0, 1):
        return {
            "ok": False,
            "reason": f"ssh_exit_{exit_status}",
            "stderr": stderr_text[:300],
            "files": files,
        }

    return {
        "ok": True,
        "reason": "ok",
        "files": files,
    }


def _build_device_download_s3_key(file_name: str) -> str:
    prefix = (cs.DEVICE_FILE_DOWNLOAD_PREFIX or "").strip().strip("/")
    if prefix:
        return f"{prefix}/{file_name}"
    return file_name


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _build_uploader_bearer_token(device_name: str) -> str:
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {"deviceName": device_name}
    signing_input = (
        f"{_b64url_encode(json.dumps(header, separators=(',', ':')).encode('utf-8'))}."
        f"{_b64url_encode(json.dumps(payload, separators=(',', ':')).encode('utf-8'))}"
    )
    signature = hmac.new(
        (cs.UPLOADER_JWT_SECRET or "").encode("utf-8"),
        signing_input.encode("ascii"),
        hashlib.sha256,
    ).digest()
    return f"{signing_input}.{_b64url_encode(signature)}"


def _build_uploader_recorded_at_ms(log_date: str, *time_labels: str) -> str:
    for time_label in time_labels:
        normalized = _display_value(time_label, default="").strip()
        if not normalized:
            continue
        try:
            # 복구 업로드에 중복되거나 존재하지 않는 DST 시각을 임의로 넣지 않는다.
            dt = localize_wall_datetime(datetime.strptime(f"{log_date} {normalized}", "%Y-%m-%d %H:%M:%S"))
        except ValueError:
            continue
        return str(int(dt.timestamp() * 1000))
    return ""


def _normalize_recovery_file_base(file_base: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]", "", _display_value(file_base, default=""))


def _build_uploader_targets(remote_files: list[str]) -> list[dict[str, str]]:
    targets: list[dict[str, str]] = []
    seen_file_ids: set[str] = set()

    for remote_path in remote_files:
        normalized_path = _display_value(remote_path, default="").strip()
        if not normalized_path:
            continue

        original_name = PurePosixPath(normalized_path).name
        lowered_name = original_name.lower()
        file_id = ""
        upload_name = original_name

        if lowered_name.endswith(".motion.mp4"):
            file_base = _normalize_recovery_file_base(original_name[: -len(".motion.mp4")])
            if not file_base:
                continue
            file_id = f"{file_base}motion"
            upload_name = f"{file_id}.mp4"
        else:
            segmented_match = re.match(r"^(?P<base>.+)\.(?P<segment>\d+)\.mp4$", original_name, re.IGNORECASE)
            if segmented_match:
                file_base = _normalize_recovery_file_base(segmented_match.group("base"))
                segment = segmented_match.group("segment")
                if not file_base:
                    continue
                file_id = f"{file_base}{segment}"
                upload_name = f"{file_id}.mp4"
            elif lowered_name.endswith(".mp4"):
                file_base = _normalize_recovery_file_base(original_name[:-4])
                if not file_base:
                    continue
                file_id = file_base
                upload_name = f"{file_id}.mp4"

        if not file_id or file_id in seen_file_ids:
            continue
        seen_file_ids.add(file_id)
        targets.append(
            {
                "remotePath": normalized_path,
                "fileId": file_id,
                "uploadName": upload_name,
                "sourceName": original_name,
            }
        )

    return targets


class UploadResultUnknown(Exception):
    """복구 요청을 보낸 뒤에 처리 결과를 확인하지 못한 경우."""


def _transfer_device_files(
    host: str,
    port: int,
    remote_files: list[str],
    *,
    deadline: float,
    publish: Callable[[str, BinaryIO], dict[str, Any]],
    result_key: str,
) -> dict[str, Any]:
    """한 연결에서 파일을 순서대로 받아 전송하고, 중단돼도 앞서 완료한 결과는 유지한다."""
    remaining_seconds(deadline)
    temp_dir = _ensure_device_temp_dir()
    _cleanup_device_temp_dir()
    connection = _connect_device_ssh_client(host, port, deadline=deadline)
    if not connection.get("ok"):
        return {"ok": False, "reason": connection.get("reason"), result_key: []}

    client = connection["client"]
    sftp = None
    items: list[dict[str, Any]] = []
    stop_reason = ""
    try:
        # open_sftp 자체도 서버의 subsystem 승인과 버전 응답을 무한정 기다릴 수 있다.
        with watch_device_ssh(
            client, deadline, timeout_sec=cs.DEVICE_FILE_IDLE_TIMEOUT_SEC, timeout_reason="sftp_open_timeout",
        ):
            sftp = client.open_sftp()
        for remote_path in remote_files:
            try:
                with receive_device_file(client, sftp, remote_path, temp_dir, deadline) as local:
                    items.append(publish(remote_path, local))
            except (FileNotFoundError, PermissionError):
                # 검색 뒤 이동되거나 삭제된 파일은 다운로드 목록에서만 빼고 다음 영상을 확인한다.
                if result_key != "downloads":
                    raise
                items.append({
                    "ok": False, "fileName": PurePosixPath(remote_path).name, "reason": "sftp_file_unavailable",
                })
    except FileOperationTimeout as exc:
        stop_reason = str(exc)
    except UploadResultUnknown:
        stop_reason = "uploader_result_unknown"
    except (paramiko.SSHException, paramiko.SFTPError, EOFError, OSError):
        # 업로드 단계의 오류는 각 전송처에서 구분한다. SSH 경로나 예외 원문을 노출하지 않는다.
        stop_reason = "sftp_download_failed"
    finally:
        # 먼저 전용 transport를 닫아 SFTP 종료 패킷을 보내다 다시 대기하지 않도록 한다.
        with suppress(EOFError, OSError, paramiko.SSHException):
            client.close()
        if sftp is not None:
            with suppress(EOFError, OSError, paramiko.SSHException):
                sftp.close()

    return {
        "ok": any(item["ok"] for item in items),
        "reason": stop_reason or next((item["reason"] for item in items if not item["ok"]), "ok"),
        "stopReason": stop_reason,
        result_key: items,
    }


def _upload_device_files_to_uploader(
    host: str,
    port: int,
    remote_files: list[str],
    *,
    deadline: float,
    barcode: str,
    device_name: str,
    log_date: str,
    started_time: str,
    added_time: str,
    spawned_time: str,
    session_start_time: str,
) -> dict[str, Any]:
    if requests is None:
        return {
            "ok": False,
            "reason": "requests_missing",
            "uploads": [],
        }

    uploader_base_url = (cs.BOX_UPLOADER_BASE_URL or "").strip().rstrip("/")
    uploader_path = (cs.BOX_UPLOADER_RECORDING_PATH or "").strip()
    if not uploader_base_url or not uploader_path:
        return {
            "ok": False,
            "reason": "missing_uploader_config",
            "uploads": [],
        }

    targets = _build_uploader_targets(remote_files)
    if not targets:
        return {
            "ok": False,
            "reason": "recording_file_missing",
            "uploads": [],
        }

    recorded_at_ms = _build_uploader_recorded_at_ms(
        log_date,
        started_time,
        added_time,
        spawned_time,
        session_start_time,
    )
    if not recorded_at_ms:
        return {
            "ok": False,
            "reason": "missing_recorded_at",
            "uploads": [],
        }

    by_path = {target["remotePath"]: target for target in targets}
    token = _build_uploader_bearer_token(device_name)

    def upload_recording(remote_path: str, local: BinaryIO) -> dict[str, Any]:
        """한 파일을 한 번만 복구한다. 응답을 못 받으면 다음 파일도 보내지 않는다."""
        target = by_path[remote_path]
        upload_name = target["uploadName"]
        timeout = min(max(1, cs.BOX_UPLOADER_TIMEOUT_SEC), remaining_seconds(deadline))
        _mark_company_api_mutation_attempted()
        try:
            response = requests.post(
                f"{uploader_base_url}{uploader_path}",
                headers={"Authorization": f"Bearer {token}"},
                data={
                    "deviceName": device_name,
                    "barcode": barcode,
                    "fileId": target["fileId"],
                    "recordedAt": recorded_at_ms,
                },
                files={"recording": (upload_name, local, "video/mp4")},
                timeout=timeout,
                allow_redirects=False,
            )
            payload = response.json()
            # 게이트웨이 실패나 응답 계약 위반은 저장 여부를 확정할 수 없다.
            if not isinstance(payload, dict) or 300 <= response.status_code < 400 or response.status_code >= 500:
                raise UploadResultUnknown
        except (requests.RequestException, ValueError) as exc:
            raise UploadResultUnknown from exc

        status = _display_value(payload.get("status"), default="")
        if response.status_code < 300 and not status:
            raise UploadResultUnknown
        data = payload.get("data") if isinstance(payload.get("data"), dict) else {}
        ok = response.status_code < 300 and status in {"success", "alreadyExists"}
        return {
            "ok": ok,
            "reason": "ok" if ok else (
                f"uploader_http_{response.status_code}" if response.status_code >= 400 else "uploader_request_failed"
            ),
            "status": status or "unknown",
            "fileNames": [upload_name],
            "sourceFileName": target["sourceName"],
            "uploadedFileId": target["fileId"],
            "ultrasoundSeq": _display_value(data.get("ultrasoundSeq"), default=""),
            "mdaUrl": f"{cs.MDA_UI_BASE_URL}/cs?search={barcode}",
            "message": _display_value(payload.get("message"), default=""),
        }

    return _transfer_device_files(
        host, port, list(by_path), deadline=deadline, publish=upload_recording, result_key="uploads",
    )


def _download_device_files_to_s3(
    s3_client: Any,
    host: str,
    port: int,
    remote_files: list[str],
    *,
    deadline: float,
) -> dict[str, Any]:
    bucket = (cs.DEVICE_FILE_DOWNLOAD_BUCKET or "").strip()
    if not bucket:
        return {"ok": False, "reason": "missing_download_bucket", "downloads": []}

    def upload_to_s3(remote_path: str, local: BinaryIO) -> dict[str, Any]:
        """수신이 완료된 파일만 S3에 올리고 서명이 끝난 링크만 전달 대상으로 남긴다."""
        file_name = PurePosixPath(remote_path).name
        key = _build_device_download_s3_key(file_name)
        reason = "s3_upload_failed"
        try:
            remaining_seconds(deadline)
            _mark_company_api_mutation_attempted()
            s3_client.upload_file(local.name, bucket, key, Callback=lambda _: remaining_seconds(deadline))
            reason = "presigned_url_failed"
            url = s3_client.generate_presigned_url(
                "get_object",
                Params={"Bucket": bucket, "Key": key},
                ExpiresIn=max(60, cs.DEVICE_FILE_DOWNLOAD_PRESIGNED_EXPIRES_SEC),
            )
        except FileOperationTimeout:
            raise
        except Exception:  # noqa: BLE001 - SDK의 예외 원문과 서명 주소는 파일별 결과에 남기지 않는다.
            remaining_seconds(deadline)
            return {"ok": False, "fileName": file_name, "key": key, "reason": reason}
        return {"ok": True, "fileName": file_name, "key": key, "url": url}

    return _transfer_device_files(
        host, port, remote_files, deadline=deadline, publish=upload_to_s3, result_key="downloads",
    )


def _probe_device_files_for_record(
    record: dict[str, Any],
    *,
    deadline: float,
) -> dict[str, Any]:
    device_name = str(record.get("deviceName") or "").strip()
    if not device_name:
        return {
            "sshReady": False,
            "sshReason": "missing_device_name",
        }

    # 파일 작업은 장비별로 한 번만 준비한다. 조회 실패나 시간 초과로 SSH를 다시 열지 않는다.
    remaining_seconds(deadline)
    wait_result = _wait_for_mda_device_agent_ssh(
        device_name, operation_deadline=deadline, resend_enabled=False,
    )
    remaining_seconds(deadline)
    device_info = wait_result.get("device") if isinstance(wait_result, dict) else {}
    agent_ssh = (device_info or {}).get("agentSsh") if isinstance(device_info, dict) else None
    if not wait_result.get("ready") or not isinstance(agent_ssh, dict):
        return {
            "sshReady": False,
            "sshReason": "agent_ssh_not_ready",
            "opened": wait_result.get("opened"),
            "pollCount": wait_result.get("pollCount"),
            "reusedExisting": bool(wait_result.get("reusedExisting")),
        }

    host = _display_value(agent_ssh.get("host"), default="")
    port = int(agent_ssh.get("port") or 0)
    results = []
    # 같은 녹화가 여러 세션에 걸쳐 반복돼도 동일 장비의 파일 검색은 한 번만 실행한다.
    file_ids = dict.fromkeys(str(session.get("fileId") or "").strip() for session in record["sessions"])
    for file_id in file_ids:
        if not file_id:
            results.append({"fileId": "", "ok": False, "reason": "file_id_missing", "files": []})
            continue
        probe = _find_device_files_by_file_id(host, port, file_id, deadline=deadline)
        remaining_seconds(deadline)
        results.append({"fileId": file_id, **probe})

    return {
        "sshReady": True,
        "sshReason": "ready",
        "agentSsh": {
            "host": host,
            "port": port,
            "status": _display_value(agent_ssh.get("status"), default=""),
        },
        "opened": wait_result.get("opened"),
        "pollCount": wait_result.get("pollCount"),
        "reusedExisting": bool(wait_result.get("reusedExisting")),
        "results": results,
    }


def _build_session_file_candidate_entry(
    source_lines: list[str],
    session: dict[str, Any],
    session_error_lines: list[tuple[int, str]],
) -> dict[str, Any]:
    first_ffmpeg_error = _find_first_ffmpeg_error_context(session_error_lines, [session])
    recovery_context = _find_recording_recovery_context(
        source_lines,
        session,
    )

    added_recording = (recovery_context or {}).get("addedRecording") or {}
    started_recording = (recovery_context or {}).get("startedRecording") or {}
    spawned_recording = (recovery_context or {}).get("spawnedRecordingFfmpeg") or {}
    spawned_motion = (recovery_context or {}).get("spawnedMotionFfmpeg") or {}

    return {
        "startTime": _display_value(session.get("start_time_label"), default="시간미상"),
        "stopTime": _display_value(session.get("stop_time_label"), default="미확인"),
        "stopToken": _display_value(session.get("stop_token"), default=""),
        "fileId": _display_value((recovery_context or {}).get("fileId"), default=""),
        "addedRecordingTime": _display_value(added_recording.get("timeLabel"), default=""),
        "startedRecordingTime": _display_value(started_recording.get("timeLabel"), default=""),
        "spawnedRecordingTime": _display_value(spawned_recording.get("timeLabel"), default=""),
        "spawnedMotionTime": _display_value(spawned_motion.get("timeLabel"), default=""),
        "firstFfmpegErrorTime": _display_value(
            (first_ffmpeg_error or {}).get("timeLabel"),
            default="",
        ),
        "probe": None,
        "download": None,
    }


def _append_device_file_list(lines: list[str], record: dict[str, Any], file_names: list[str]) -> None:
    """검색 실패나 시간 초과를 장비에 영상이 없는 것으로 안내하지 않는다."""
    probe = record.get("deviceProbe") or {}
    failures = {
        _display_device_probe_reason(item.get("reason"))
        for item in probe.get("results", [])
        if not item["ok"]
    }
    if probe and not probe.get("sshReady"):
        failures.add(_display_device_probe_reason(probe.get("sshReason")))
    if file_names or not failures:
        lines.append(f"• 장비에 존재하는 영상 목록: `{len(file_names)}개`")
        lines.extend(f"  - `{name}`" for name in file_names)
    for failure in sorted(failures):
        lines.append(f"• 장비 파일 확인: 실패 ({failure})")


def _render_file_candidate_result(
    *,
    barcode: str,
    log_date: str,
    mapped_device_count: int,
    records: list[dict[str, Any]],
    used_expanded_scope: bool,
    logs_found_any: int,
    compact_file_list: bool = False,
    compact_file_id: bool = False,
    compact_download: bool = False,
    compact_recovery: bool = False,
    stop_reason: str = "",
) -> str:
    if stop_reason:
        lines = [f"바코드 `{barcode}`, 날짜 `{log_date}`", _file_interruption_message(stop_reason)]
        if compact_recovery:
            # 이미 처리된 본편과 모션을 다시 요청하지 않도록 완료한 파일을 한 번씩 명시한다.
            completed = dict.fromkeys(
                name
                for record in records
                for session in record["sessions"]
                for item in (session.get("upload") or {}).get("uploads", [])
                if item["ok"]
                for name in item["fileNames"]
            )
            if completed:
                lines.append("• 복구 확인 완료 " + ", ".join(f"`{name}`" for name in completed))
            lines.append(f"• MDA 🎣 <{cs.MDA_UI_BASE_URL}/cs?search={barcode}|열기>")
        return "\n".join(lines)

    if logs_found_any == 0:
        return (
            "*파일 확인 대상 세션 조회 결과*\n"
            f"• 바코드: `{barcode}`\n"
            f"• 날짜: `{log_date}`\n"
            f"• 매핑 장비: `{mapped_device_count}개`\n"
            "• 확인한 로그 파일: `0개`"
        )

    if not records:
        lines = [
            "*파일 확인 대상 세션 조회 결과*",
            f"• 바코드: `{barcode}`",
            f"• 날짜: `{log_date}`",
            f"• 매핑 장비: `{mapped_device_count}개`",
            f"• 확인한 로그 파일: `{logs_found_any}개`",
            "• 결과: 요청 바코드 세션을 찾지 못했어",
        ]
        if used_expanded_scope:
            lines.append("• 참고: 매핑 장비 외 같은 병원 장비도 함께 검색했어")
        return "\n".join(lines)

    if compact_file_list:
        lines = [
            "*장비에 존재하는 영상 목록 조회 결과*",
            f"• 바코드: `{barcode}`",
            f"• 날짜: `{log_date}`",
            f"• 세션이 확인된 장비: `{len(records)}개`",
        ]
        if used_expanded_scope:
            lines.append("• 참고: 매핑 장비 외 같은 병원 장비도 함께 검색했어")

        for record in records:
            lines.append("")
            lines.append(f"• 장비: `{_display_value(record.get('deviceName'), default='미확인')}`")
            lines.append(f"• 병원: `{_display_value(record.get('hospitalName'), default='미확인')}`")
            lines.append(f"• 병실: `{_display_value(record.get('roomName'), default='미확인')}`")
            file_names: list[str] = []
            seen: set[str] = set()
            for session in record.get("sessions") or []:
                probe = session.get("probe") if isinstance(session.get("probe"), dict) else None
                if not probe or not probe.get("ok"):
                    continue
                for found_file in probe.get("files") or []:
                    file_name = PurePosixPath(_display_value(found_file, default="")).name
                    if file_name and file_name not in seen:
                        seen.add(file_name)
                        file_names.append(file_name)
            _append_device_file_list(lines, record, file_names)
        return _truncate_text("\n".join(lines), 38000)

    if compact_file_id:
        file_ids: list[str] = []
        for record in records:
            for session in record.get("sessions") or []:
                file_id = _display_value(session.get("fileId"), default="").strip()
                if file_id and file_id not in file_ids:
                    file_ids.append(file_id)

        if not file_ids:
            return (
                "*fileId 조회 결과*\n"
                f"• 바코드: `{barcode}`\n"
                f"• 날짜: `{log_date}`\n"
                "• fileId: `미추출`"
            )

        if len(file_ids) == 1:
            return (
                "*fileId 조회 결과*\n"
                f"• fileId: `{file_ids[0]}`"
            )

        lines = [
            "*fileId 조회 결과*",
            f"• fileId: `{len(file_ids)}개`",
        ]
        for index, file_id in enumerate(file_ids, start=1):
            lines.append(f"- 세션 {index}: `{file_id}`")
        return "\n".join(lines)

    if compact_download:
        lines = [
            "*장비 영상 다운로드 결과*",
            f"• 바코드: `{barcode}`",
            f"• 날짜: `{log_date}`",
        ]
        if used_expanded_scope:
            lines.append("• 참고: 매핑 장비 외 같은 병원 장비도 함께 검색했어")

        for record in records:
            lines.append("")
            lines.append(f"• 장비: `{_display_value(record.get('deviceName'), default='미확인')}`")
            lines.append(f"• 병원: `{_display_value(record.get('hospitalName'), default='미확인')}`")
            lines.append(f"• 병실: `{_display_value(record.get('roomName'), default='미확인')}`")
            lines.append(f"• 날짜: `{log_date}`")

            file_names: list[str] = []
            seen_files: set[str] = set()
            download_items: list[dict[str, Any]] = []
            seen_download_names: set[str] = set()
            download_failures: list[str] = []

            for session in record.get("sessions") or []:
                probe = session.get("probe") if isinstance(session.get("probe"), dict) else None
                if probe and probe.get("ok"):
                    for found_file in probe.get("files") or []:
                        file_name = PurePosixPath(_display_value(found_file, default="")).name
                        if file_name and file_name not in seen_files:
                            seen_files.add(file_name)
                            file_names.append(file_name)

                download = session.get("download") if isinstance(session.get("download"), dict) else None
                if not download:
                    continue
                download_entries = [
                    item
                    for item in (download.get("downloads") or [])
                    if isinstance(item, dict)
                ]
                if download_entries:
                    for item in download_entries:
                        if not item.get("ok"):
                            reason = _display_device_probe_reason(item.get("reason"))
                            if reason not in download_failures:
                                download_failures.append(reason)
                            continue
                        file_name = _display_value(item.get("fileName"), default="")
                        if not file_name or file_name in seen_download_names:
                            continue
                        seen_download_names.add(file_name)
                        download_items.append(item)
                else:
                    failure_reason = _display_device_probe_reason(download.get("reason"))
                    if failure_reason not in download_failures:
                        download_failures.append(failure_reason)

            _append_device_file_list(lines, record, file_names)

            if download_items:
                lines.append(f"• 다운로드 링크: `{len(download_items)}개` (1시간)")
                for item in download_items:
                    file_name = _display_value(item.get("fileName"), default="파일")
                    url = _display_value(item.get("url"), default="")
                    if url:
                        lines.append(f"  - 🎣 <{url}|{file_name}>")
                    else:
                        lines.append(f"  - 🎣 `{file_name}`")
            elif download_failures:
                lines.append(f"• 다운로드 준비: 실패 ({', '.join(download_failures)})")
            else:
                lines.append("• 다운로드 링크: `0개`")

        return _truncate_text("\n".join(lines), 38000)

    if compact_recovery:
        lines = [
            "*장비 영상 복구 결과*",
            f"• 바코드: `{barcode}`",
            f"• 날짜: `{log_date}`",
        ]
        if used_expanded_scope:
            lines.append("• 참고: 매핑 장비 외 같은 병원 장비도 함께 검색했어")

        for record in records:
            lines.append("")
            lines.append(f"• 장비: `{_display_value(record.get('deviceName'), default='미확인')}`")
            lines.append(f"• 병원: `{_display_value(record.get('hospitalName'), default='미확인')}`")
            lines.append(f"• 병실: `{_display_value(record.get('roomName'), default='미확인')}`")
            lines.append(f"• 날짜: `{log_date}`")

            file_names: list[str] = []
            seen_files: set[str] = set()
            upload_items: list[dict[str, Any]] = []
            seen_uploads: set[str] = set()
            upload_failures: list[str] = []

            for session in record.get("sessions") or []:
                probe = session.get("probe") if isinstance(session.get("probe"), dict) else None
                if probe and probe.get("ok"):
                    for found_file in probe.get("files") or []:
                        file_name = PurePosixPath(_display_value(found_file, default="")).name
                        if file_name and file_name not in seen_files:
                            seen_files.add(file_name)
                            file_names.append(file_name)

                upload = session.get("upload") if isinstance(session.get("upload"), dict) else None
                if not upload:
                    continue
                upload_entries = [
                    item
                    for item in (upload.get("uploads") or [])
                    if isinstance(item, dict)
                ]
                if upload_entries:
                    for item in upload_entries:
                        for file_name in item.get("fileNames") or []:
                            normalized_name = _display_value(file_name, default="")
                            if not normalized_name:
                                continue
                            dedupe_key = f"{normalized_name}|{_display_value(item.get('status'), default='')}"
                            if dedupe_key not in seen_uploads:
                                seen_uploads.add(dedupe_key)
                                upload_items.append(
                                    {
                                        "fileName": normalized_name,
                                        "status": _display_value(item.get("status"), default="unknown"),
                                        "mdaUrl": _display_value(item.get("mdaUrl"), default=""),
                                    }
                                )
                else:
                    failure_reason = _display_device_probe_reason(upload.get("reason"))
                    if failure_reason not in upload_failures:
                        upload_failures.append(failure_reason)

            _append_device_file_list(lines, record, file_names)

            if upload_items:
                lines.append(f"• 복구 업로드 결과: `{len(upload_items)}개`")
                for item in upload_items:
                    status = _display_value(item.get("status"), default="unknown")
                    lines.append(f"  - `{item['fileName']}` | `{status}`")
                lines.append(f"• MDA URL: 🎣 <{cs.MDA_UI_BASE_URL}/cs?search={barcode}|열기>")
            elif upload_failures:
                lines.append(f"• 복구 업로드: 실패 ({', '.join(upload_failures)})")
            else:
                lines.append("• 복구 업로드 결과: `0개`")

        return _truncate_text("\n".join(lines), 38000)

    lines = [
        "*파일 확인 대상 세션 조회 결과*",
        f"• 바코드: `{barcode}`",
        f"• 날짜: `{log_date}`",
        f"• 매핑 장비: `{mapped_device_count}개`",
        f"• 세션이 확인된 장비: `{len(records)}개`",
    ]
    if used_expanded_scope:
        lines.append("• 참고: 매핑 장비 외 같은 병원 장비도 함께 검색했어")

    for record in records:
        lines.append("")
        lines.append(f"• 장비: `{_display_value(record.get('deviceName'), default='미확인')}`")
        lines.append(f"• 병원: `{_display_value(record.get('hospitalName'), default='미확인')}`")
        lines.append(f"• 병실: `{_display_value(record.get('roomName'), default='미확인')}`")
        lines.append(f"• 파일: `{_display_value(record.get('logKey'), default='미확인')}`")
        lines.append(f"• 세션 수: `{len(record.get('sessions') or [])}건`")

        for index, session in enumerate(record.get("sessions") or [], start=1):
            lines.append("")
            lines.append(
                f"*세션 {index}* (`{_display_value(session.get('startTime'), default='시간미상')}`"
                f" ~ `{_display_value(session.get('stopTime'), default='미확인')}`)"
            )
            stop_token = _display_value(session.get("stopToken"), default="")
            if stop_token:
                lines.append(f"• 종료 토큰: `{stop_token}`")
            file_id = _display_value(session.get("fileId"), default="미추출")
            lines.append(f"• fileId: `{file_id}`")

            added_time = _display_value(session.get("addedRecordingTime"), default="")
            started_time = _display_value(session.get("startedRecordingTime"), default="")
            spawned_time = _display_value(session.get("spawnedRecordingTime"), default="")
            spawned_motion_time = _display_value(session.get("spawnedMotionTime"), default="")
            first_ffmpeg_error_time = _display_value(session.get("firstFfmpegErrorTime"), default="")
            start_logs: list[str] = []
            if added_time:
                start_logs.append(f"addRecording `{added_time}`")
            if started_time:
                start_logs.append(f"Started recording `{started_time}`")
            if spawned_time:
                start_logs.append(f"RECORDING ffmpeg 시작 `{spawned_time}`")
            if spawned_motion_time and not spawned_time:
                start_logs.append(f"MOTION ffmpeg 시작 `{spawned_motion_time}`")
            if start_logs:
                lines.append(f"• fileId 근거 로그: {', '.join(start_logs)}")
            if first_ffmpeg_error_time:
                lines.append(f"• 첫 ffmpeg 오류: `{first_ffmpeg_error_time}`")

            probe = session.get("probe") if isinstance(session.get("probe"), dict) else None
            if probe:
                if probe.get("ok"):
                    found_files = probe.get("files") or []
                    lines.append(f"• 장비 파일 확인: `{len(found_files)}개`")
                    for found_file in found_files:
                        file_name = PurePosixPath(_display_value(found_file, default="")).name
                        lines.append(f"  - `{file_name}`")
                else:
                    reason = _display_device_probe_reason(probe.get("reason"))
                    lines.append(f"• 장비 파일 확인: 실패 ({reason})")

            upload = session.get("upload") if isinstance(session.get("upload"), dict) else None
            if upload:
                upload_items = [
                    item
                    for item in (upload.get("uploads") or [])
                    if isinstance(item, dict)
                ]
                if upload_items:
                    lines.append(f"• 복구 업로드 결과: `{len(upload_items)}개`")
                    for item in upload_items:
                        file_names = [name for name in (item.get("fileNames") or []) if _display_value(name, default="")]
                        joined_names = ", ".join(f"`{_display_value(name, default='')}`" for name in file_names) or "`파일`"
                        status = _display_value(item.get("status"), default="unknown")
                        lines.append(f"  - {joined_names} | `{status}`")
                    lines.append(f"• MDA URL: 🎣 <{cs.MDA_UI_BASE_URL}/cs?search={barcode}|열기>")
                else:
                    reason = _display_device_probe_reason(upload.get("reason"))
                    lines.append(f"• 복구 업로드: 실패 ({reason})")

        record_probe = record.get("deviceProbe") if isinstance(record.get("deviceProbe"), dict) else None
        if record_probe and not record_probe.get("sshReady"):
            lines.append(
                f"• 장비 파일 확인: 실패 ({_display_device_probe_reason(record_probe.get('sshReason'))})"
            )

    return _truncate_text("\n".join(lines), 38000)


def _process_device_file_records(
    s3_client: Any,
    records: list[dict[str, Any]],
    *,
    barcode: str,
    log_date: str,
    download: bool,
    recover: bool,
    deadline: float,
) -> str:
    """장비별 조회 결과를 세션에 연결하고 중단 사유가 있으면 남은 장비와 세션을 건너뛴다."""
    for record in records:
        device_probe = _probe_device_files_for_record(record, deadline=deadline)
        record["deviceProbe"] = device_probe
        agent_ssh = device_probe.get("agentSsh") or {}
        host = str(agent_ssh.get("host") or "").strip()
        port = int(agent_ssh.get("port") or 0)
        results = {item["fileId"]: item for item in device_probe.get("results", [])}
        # 한 장비에서 동일한 파일을 가리킨 세션은 한 번만 전송한다.
        # 복구는 녹화별 fileId와 시각이 다를 수 있어 기존 구분을 유지한다.
        cache: dict[tuple[str, tuple[str, ...]], dict[str, Any]] = {}
        for session in record["sessions"]:
            file_id = str(session.get("fileId") or "").strip()
            probe = results.get(file_id)
            session["probe"] = probe
            if not (download or recover) or not host or not port or not probe or not probe.get("ok"):
                continue
            paths = tuple(dict.fromkeys(path for path in probe.get("files", []) if path.strip()))
            if not paths:
                continue
            cache_key = (file_id if recover else "", paths)
            if cache_key not in cache:
                remaining_seconds(deadline)
                if download:
                    # 같은 요청의 로그 조회와 파일 저장은 동일한 국가 설정과 S3 연결을 사용한다.
                    cache[cache_key] = _download_device_files_to_s3(
                        s3_client, host, port, list(paths), deadline=deadline,
                    )
                else:
                    cache[cache_key] = _upload_device_files_to_uploader(
                        host, port, list(paths),
                        deadline=deadline,
                        barcode=barcode,
                        device_name=_display_value(record.get("deviceName"), default=""),
                        log_date=log_date,
                        started_time=_display_value(session.get("startedRecordingTime"), default=""),
                        added_time=_display_value(session.get("addedRecordingTime"), default=""),
                        spawned_time=_display_value(session.get("spawnedRecordingTime"), default=""),
                        session_start_time=_display_value(session.get("startTime"), default=""),
                    )
            transfer = cache[cache_key]
            session["download" if download else "upload"] = transfer
            if transfer.get("stopReason"):
                return transfer["stopReason"]
    return ""


def _locate_barcode_file_candidates(
    s3_client: Any,
    barcode: str,
    log_date: str,
    *,
    deadline: float,
    recordings_context: dict[str, Any] | None = None,
    device_contexts: list[dict[str, Any]] | None = None,
    allow_hospital_expansion: bool = True,
    probe_remote_files: bool = False,
    download_remote_files: bool = False,
    compact_file_list: bool = False,
    compact_file_id: bool = False,
    compact_download: bool = False,
    recover_remote_files: bool = False,
    compact_recovery: bool = False,
) -> tuple[str, dict[str, Any]]:
    mapped_device_contexts = device_contexts
    if mapped_device_contexts is None:
        mapped_device_contexts = _lookup_device_contexts_by_barcode(
            barcode,
            recordings_context=recordings_context,
        )

    if not mapped_device_contexts:
        result_text = (
            "*파일 확인 대상 세션 조회 결과*\n"
            f"• 바코드: `{barcode}`\n"
            f"• 날짜: `{log_date}`\n"
            "• devices에서 장비 매핑 정보를 찾지 못했어"
        )
        return result_text, {
            "route": "device_file_candidate_lookup",
            "request": {"barcode": barcode, "date": log_date},
            "records": [],
        }

    mapped_device_count = len(mapped_device_contexts)
    all_device_contexts, used_expanded_scope = mapped_device_contexts, False
    if allow_hospital_expansion:
        remaining_seconds(deadline)
        all_device_contexts, used_expanded_scope = _merge_device_contexts_with_recordings_hospital_scope(
            recordings_context,
            mapped_device_contexts,
        )
    max_devices = _device_analysis_limit(include_hospital_scope=used_expanded_scope)
    target_device_contexts = all_device_contexts[:max_devices]
    logs_found_any = 0
    records: list[dict[str, Any]] = []

    def _analyze_batch(device_context_batch: list[dict[str, Any]]) -> None:
        nonlocal logs_found_any
        for device_context in device_context_batch:
            device_name = str(device_context.get("deviceName") or "").strip()
            if not device_name:
                continue

            remaining_seconds(deadline)
            log_data = _fetch_s3_device_log_lines(
                s3_client,
                device_name,
                log_date,
                tail_only=False,
            )
            if not log_data["found"]:
                continue

            logs_found_any += 1
            source_lines = log_data["lines"]
            events = _extract_scan_events_with_line_no(source_lines)
            sessions = _extract_recording_sessions(
                source_lines,
                barcode,
                cs.LOG_SESSION_SAFETY_LINES,
                scan_events=events,
            )
            if not sessions:
                continue

            error_lines = _find_error_lines(source_lines)
            session_entries: list[dict[str, Any]] = []
            for session in sessions:
                session_entries.append(
                    _build_session_file_candidate_entry(
                        source_lines,
                        session,
                        _error_lines_in_session(error_lines, session),
                    )
                )

            records.append(
                {
                    "deviceName": device_name,
                    "deviceSeq": device_context.get("deviceSeq"),
                    "hospitalSeq": device_context.get("hospitalSeq"),
                    "hospitalRoomSeq": device_context.get("hospitalRoomSeq"),
                    "hospitalName": _display_value(device_context.get("hospitalName"), default="미확인"),
                    "roomName": _display_value(device_context.get("roomName"), default="미확인"),
                    "logKey": _display_value(log_data.get("key"), default="미확인"),
                    "sessions": session_entries,
                    "deviceProbe": None,
                }
            )

    stop_reason = ""
    try:
        _analyze_batch(target_device_contexts)
        remaining_seconds(deadline)
        if probe_remote_files:
            stop_reason = _process_device_file_records(
                s3_client,
                records,
                barcode=barcode,
                log_date=log_date,
                download=download_remote_files,
                recover=recover_remote_files,
                deadline=deadline,
            )
    except FileOperationTimeout as exc:
        stop_reason = str(exc)

    result_text = _render_file_candidate_result(
        barcode=barcode,
        log_date=log_date,
        mapped_device_count=mapped_device_count,
        records=records,
        used_expanded_scope=used_expanded_scope,
        logs_found_any=logs_found_any,
        compact_file_list=compact_file_list,
        compact_file_id=compact_file_id,
        compact_download=compact_download,
        compact_recovery=compact_recovery,
        stop_reason=stop_reason,
    )
    payload = {
        "route": "device_file_candidate_lookup",
        "source": "box_db+s3",
        "stopReason": stop_reason,
        "request": {
            "barcode": barcode,
            "date": log_date,
            "usedExpandedScope": used_expanded_scope,
            "probeRemoteFiles": probe_remote_files,
            "downloadRemoteFiles": download_remote_files,
            "recoverRemoteFiles": recover_remote_files,
            "compactFileList": compact_file_list,
            "compactFileId": compact_file_id,
            "compactDownload": compact_download,
            "compactRecovery": compact_recovery,
        },
        "summary": {
            "recordCount": len(records),
            "logsFound": logs_found_any,
            "mappedDeviceCount": mapped_device_count,
            "deviceCount": len(all_device_contexts),
        },
        "records": records,
    }
    return result_text, payload


def _build_device_file_scope_request_message(barcode: str, reason: str) -> str:
    return _build_phase2_scope_request_message(
        barcode,
        reason,
        "*파일 확인 대상 세션 조회 결과*",
        example_action="파일 있나",
    )
