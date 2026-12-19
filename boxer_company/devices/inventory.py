"""장비 목록과 상태 감시가 공통으로 쓰는 관리 대상 조회."""

from collections.abc import Sequence
from typing import Any

from boxer.core import settings
from boxer.retrieval.connectors.db import _create_db_connection


def load_managed_device_rows(
    *,
    device_names: Sequence[str] | None = None,
    include_contacts: bool = False,
    include_coordinates: bool = False,
) -> list[dict[str, Any]]:
    names = tuple(dict.fromkeys(name.strip() for name in device_names or () if name.strip()))
    if device_names is not None and not names:
        return []
    if not settings.DB_QUERY_ENABLED:
        raise RuntimeError("DB query is disabled")

    # 설치와 활성 정보가 없는 기존 장비는 현행 감시 대상 기준을 유지한다.
    # 연락처는 장비 감시에서만 읽고, 기존 문자 대상 판정에 쓰는 열 이름을 유지한다.
    contacts = (
        ", h.telephone AS hospitalTelephone, h.deviceAlertPhone AS hospitalDeviceAlertPhone"
        if include_contacts else ""
    )
    # FLOAT를 그대로 읽으면 반환 시 유효숫자 6자리로 잘려 인접 병원이 같은 점으로 보인다.
    # 한국 지도에서만 주소와 순회 기준의 무료병원 여부(핑크 적용일 유무)를 조회한다.
    coordinates = (
        ", h.lat + 0e0 AS hospitalLat, h.lng + 0e0 AS hospitalLng, "
        "h.address AS hospitalAddress, h.zipcode AS hospitalZipcode, h.city AS hospitalCity, h.isPinkBarcode"
        if include_coordinates else ""
    )
    query = (
        "SELECT d.seq AS deviceSeq, d.deviceName, d.hospitalSeq, "
        "d.hospitalRoomSeq, h.hospitalName, hr.roomName, d.version "
        f"{contacts}{coordinates} "
        "FROM devices d "
        "INNER JOIN hospitals h ON d.hospitalSeq = h.seq "
        "LEFT JOIN hospital_rooms hr ON d.hospitalRoomSeq = hr.seq "
        "WHERE d.hospitalSeq IS NOT NULL "
        "AND COALESCE(d.deviceName, '') <> '' "
        "AND COALESCE(h.hospitalName, '') NOT REGEXP '^[0-9]+_' "
        "AND COALESCE(d.activeFlag, 1) = 1 "
        "AND COALESCE(d.installFlag, 1) = 1 "
    )
    if device_names is not None:
        placeholders = ", ".join("%s" for _ in names)
        query += f"AND d.deviceName IN ({placeholders}) "
    query += (
        "ORDER BY d.hospitalSeq ASC, COALESCE(hr.roomName, '') ASC, "
        "d.deviceName ASC, d.seq DESC"
    )
    connection = _create_db_connection(settings.DB_QUERY_TIMEOUT_SEC)
    try:
        with connection.cursor() as cursor:
            cursor.execute(query, names)
            return cursor.fetchall() or []
    finally:
        connection.close()
