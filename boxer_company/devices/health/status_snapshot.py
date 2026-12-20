"""기존 LED 점검과 같은 호스트의 API가 마지막 연결 상태 한 건을 공유한다."""

import json
import logging
import os
import time
from pathlib import Path
from tempfile import NamedTemporaryFile

from boxer_company.config.deployment import get_deployment_profile
from boxer_company.devices.health.event_log import device_health_event_log_dir

_LOG = logging.getLogger(__name__)


def _path(country: str) -> Path:
    return device_health_event_log_dir() / f"connections-{country}.json"


def publish_connections(states: dict) -> None:
    """점검에서 이미 읽은 값만 게시한다. 저장 실패가 장비 점검이나 알림을 막으면 안 된다."""
    try:
        path = _path(get_deployment_profile().country)
        rows = {}
        for name, pair in states.items():
            device = pair.get("deviceState") or {}
            agent = pair.get("agentState") or {}
            # 스크린샷, USB 목록과 접속 정보는 API로 넘기지 않는다. 누락과 false를 구분한다.
            rows[name] = {
                "deviceState": {k: device.get(k) for k in ("updatedAt", "status", "isConnected")},
                "agentState": {"isConnected": agent.get("isConnected")},
            }
        # API가 작성 중인 파일을 읽지 않도록 같은 전용 디렉터리 안에서 0600으로 교체한다.
        with NamedTemporaryFile(dir=path.parent, delete=False) as temp:
            try:
                temp.write(json.dumps({"observed": time.time(), "states": rows}, separators=(",", ":")).encode())
                temp.flush()
                os.replace(temp.name, path)
            finally:
                Path(temp.name).unlink(missing_ok=True)
    except Exception as exc:  # noqa: BLE001 - 지도 캐시 오류로 LED 점검을 중단하지 않는다.
        _LOG.warning("Device connection snapshot unavailable error_type=%s", type(exc).__name__)


def read_connections(country: str) -> dict:
    """점검이 두 주기 이상 지연되면 미확인으로 닫고 공용 Redis를 다시 조회하지 않는다."""
    data = json.loads(_path(country).read_bytes())
    if not 0 <= time.time() - data["observed"] < 150:
        raise ValueError("connection_snapshot_expired")
    states = data["states"]
    if not isinstance(states, dict):
        raise TypeError("connection_snapshot_invalid")
    return states
