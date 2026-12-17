"""한국 운영 지도에서 박서가 확인한 병원별 주소와 좌표 조회."""

import hashlib
import logging
import sqlite3
from collections.abc import Mapping
from contextlib import closing
from math import isclose
from pathlib import Path

from boxer_company.config import settings

Point = tuple[float, float]
# 운영 DB와 이전 병원 모델에서 사용한 미입력 기본값. FLOAT의 저장 오차만 허용한다.
_DEFAULTS = ((37.4981, 127.036), (37.498070, 127.036360))
_LOGGER = logging.getLogger(__name__)


def valid_point(lat: object, lng: object) -> Point | None:
    try:
        lat, lng = float(lat), float(lng)
    except (TypeError, ValueError, OverflowError):
        return None
    if not (33 <= lat <= 38.7 and 124.5 <= lng <= 132):
        return None
    for y, x in _DEFAULTS:
        if isclose(lat, y, abs_tol=0.00002) and isclose(lng, x, abs_tol=0.00002):
            return None
    return lat, lng


def review_key(row: Mapping) -> str:
    # 개별 확인한 주소는 이전, 개명, 등록 정보 변경 뒤에 재사용하지 않는다.
    fields = ("hospitalSeq", "hospitalName", "hospitalZipcode", "hospitalCity", "hospitalAddress")
    identity = "\n".join(str(row.get(field) or "").strip() for field in fields)
    return hashlib.sha256(identity.encode()).hexdigest()


def verified_locations() -> dict[str, tuple[Point, str]]:
    """스냅샷마다 병원별 검증본을 한 번 읽는다. 주소 대조와 외부 조회는 요청 경로에서 실행하지 않는다."""
    try:
        path = Path(settings.HOSPITAL_LOCATIONS_PATH).resolve()
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
            locations = {}
            for key, lat, lng, address in db.execute("SELECT fingerprint, lat, lng, address FROM hospital_locations"):
                if isinstance(address, str) and address.strip() and (point := valid_point(lat, lng)):
                    locations[key] = (point, address)
            return locations
    except (OSError, sqlite3.Error) as exc:
        # 검증본을 읽지 못해도 유효한 원본 좌표와 장비 현황은 유지한다.
        _LOGGER.warning("Hospital locations unavailable error_type=%s", type(exc).__name__)
        return {}
