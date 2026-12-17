"""심평원 병원정보서비스와 개별 검토 결과로 한국 관리 병원별 주소와 좌표를 확정한다."""

import argparse
import csv
import json
import math
import os
import re
import sqlite3
import tempfile
import zipfile
from collections import defaultdict
from collections.abc import Mapping
from contextlib import closing
from datetime import UTC, datetime
from io import TextIOWrapper
from pathlib import Path
from typing import NamedTuple

from boxer_company.config import settings
from boxer_company.config.deployment import get_deployment_profile
from boxer_company.devices.hospital_locations import Point, review_key, valid_point
from boxer_company.devices.inventory import load_managed_device_rows

_HIRA = "https://www.data.go.kr/data/15051059/fileData.do"
_ROAD = re.compile(r"(?:^|[\s,])([^\s,()]+(?:로|길))\s*(\d+(?:-\d+)?)(?=$|[,\s(])")


class _Provider(NamedTuple):
    name: str
    address: str
    point: Point


def address_key(zipcode: str, address: str) -> str | None:
    # '흥덕2로 87번길'과 '흥덕2로87번길', 건물번호의 생략된 부번 0을 같은 주소로 본다.
    street = re.sub(r"([로길])\s+(\d+번길)", r"\1\2", address)
    match = _ROAD.search(street)
    if not match or not re.fullmatch(r"[0-9]{5}", zipcode):
        return None
    return f"{zipcode} {match[1]} {match[2].removesuffix('-0')}"


def _name(value: str) -> str:
    return "".join(value.split()).casefold()


def _distance(a: Point, b: Point) -> float:
    # 국내 두 지점의 직선거리. 기본값이나 범위 밖 좌표는 비교에 넣지 않는다.
    lat1, lat2 = math.radians(a[0]), math.radians(b[0])
    lng = math.radians(b[1] - a[1])
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(lng / 2) ** 2
    return 12_742_000 * math.asin(math.sqrt(h))


def _read_providers(archive: Path) -> tuple[str, dict[str, list[_Provider]]]:
    providers = defaultdict(list)
    with zipfile.ZipFile(archive) as source:
        files = [name for name in source.namelist() if name.startswith("1.") and name.endswith(".csv")]
        if len(files) != 1:
            raise ValueError("병원정보서비스 파일을 확인해 주세요.")
        with source.open(files[0]) as raw, TextIOWrapper(raw, encoding="cp949", newline="") as stream:
            for row in csv.DictReader(stream):
                address = " ".join(row["주소"].split())
                key = address_key(row["우편번호"].strip(), address)
                point = valid_point(row["좌표(Y)"], row["좌표(X)"])
                if key and point:
                    providers[key].append(_Provider(row["요양기관명"].strip(), address, point))
    if not providers:
        raise ValueError("병원정보서비스에 유효한 좌표가 없습니다.")
    return files[0], providers


def _resolve(row: Mapping, providers: dict[str, list[_Provider]], review: dict) -> tuple[_Provider, str, str]:
    # 자동 확정은 우편번호, 도로명, 건물번호와 기관명이 모두 일치하는 단일 기관만 허용한다.
    # 별도 검토는 운영 정보의 해시와 검토한 공개 명부의 이름, 주소를 함께 고정한다.
    if review:
        key, name = review["address"], review["name"]
    else:
        key = address_key(str(row.get("hospitalZipcode") or "").strip(), row.get("hospitalAddress") or "")
        name = row["hospitalName"].split("(")[0]
    if key:
        group = providers.get(key, [])
        if "full_address" in review:
            # 여성병원 별관, 신설 기관처럼 명부와 다른 경우 확인한 건물의 주소와 근거를 보존한다.
            address = review["full_address"]
            if address_key(key[:5], address) != key or not review.get("url", "").startswith("https://"):
                raise ValueError("별도 주소의 공개 출처와 도로명주소를 확인해 주세요.")
            if "point" in review:
                point = valid_point(*review["point"])
                if point and review.get("point_url", "").startswith("https://"):
                    return _Provider(name, address, point), key[:5], "site"
            elif group and all(_distance(group[0].point, other.point) <= 10 for other in group):
                return _Provider(name, address, group[0].point), key[:5], "building"
        else:
            matches = [item for item in group if _name(item.name) == _name(name)]
            if len(matches) == 1:
                return matches[0], key[:5], "review" if review else "exact"
    raise ValueError(f"병원 {row['hospitalSeq']}의 주소와 기관명을 다시 확인해 주세요.")


def build_directory(archive: Path, destination: Path, hospitals: Mapping[int, dict], reviews: Path | None = None) -> int:
    if not hospitals:
        raise ValueError("검증할 관리 병원이 없습니다.")
    entries = {}
    if reviews:
        for line in reviews.read_text(encoding="utf-8").splitlines():
            entry = json.loads(line)
            digest = entry["fingerprint"]
            if not re.fullmatch("[a-f0-9]{64}", digest) or digest in entries:
                raise ValueError("검토한 병원 식별값을 확인해 주세요.")
            entries[digest] = entry

    source, providers = _read_providers(archive)
    checked_at = datetime.now(UTC).isoformat(timespec="seconds")
    records = []
    for seq, row in hospitals.items():
        digest = review_key(row)
        review = entries.get(digest, {})
        provider, zipcode, method = _resolve(row, providers, review)
        original = valid_point(row.get("hospitalLat"), row.get("hospitalLng"))
        distance = round(_distance(original, provider.point), 1) if original else None
        # 100m 이상 차이가 나면 도로명주소 외에 다른 건물이나 이전 여부도 별도로 확인한다.
        if distance is not None and distance >= 100 and not review.get("url", "").startswith("https://"):
            raise ValueError(f"병원 {seq}의 원본 좌표와 100m 이상 차이가 있어 개별 확인이 필요합니다.")
        records.append((
            seq, digest, row["hospitalName"], provider.name, zipcode, provider.address, *provider.point,
            method, source, review.get("url", _HIRA), review.get("point_url", _HIRA), distance, checked_at,
        ))

    # 미확정 행이나 중복이 있으면 이전 검증본을 보존한다. 요청 중인 파일에는 쓰지 않는다.
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as folder:
        path = Path(folder) / "locations.sqlite3"
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""CREATE TABLE hospital_locations (
                hospital_seq INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL UNIQUE,
                hospital_name TEXT NOT NULL, provider_name TEXT NOT NULL, zipcode TEXT NOT NULL,
                address TEXT NOT NULL, lat REAL NOT NULL, lng REAL NOT NULL,
                method TEXT NOT NULL, dataset TEXT NOT NULL, address_url TEXT NOT NULL,
                point_url TEXT NOT NULL, original_distance_m REAL, checked_at TEXT NOT NULL
            )""")
            db.executemany("INSERT INTO hospital_locations VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)", records)
        path.chmod(0o600)
        os.replace(path, destination)
    return len(records)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path, help="심평원 전국 병의원 및 약국 현황 ZIP")
    parser.add_argument("--reviews", type=Path, help="개별 검토한 병원 목록(JSONL)")
    parser.add_argument("--output", type=Path, default=Path(settings.HOSPITAL_LOCATIONS_PATH))
    args = parser.parse_args()
    if get_deployment_profile().country != "kr":
        parser.error("한국 관리 병원 전용 명령입니다.")
    rows = load_managed_device_rows(include_coordinates=True)
    hospitals = {row["hospitalSeq"]: row for row in rows}
    count = build_directory(args.archive, args.output, hospitals, args.reviews)
    print(f"병원 {count:,}곳의 주소와 좌표 저장 완료")


if __name__ == "__main__":
    main()
