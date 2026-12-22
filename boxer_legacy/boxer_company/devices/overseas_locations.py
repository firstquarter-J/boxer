"""해외 운영 명부용 오프라인 위치 등록. 운영 DB 연결이나 실시간 장비 조회는 하지 않는다."""

import argparse
import json
import os
import sqlite3
import tempfile
from contextlib import closing
from datetime import datetime
from pathlib import Path

# 운영 서버 코드와 실제 소재지를 따로 보존한다. 미국 서버에는 멕시코 지점도 있다.
_BOUNDS = {
    "us": (17, 72, -180, -64),
    "mx": (14, 33, -119, -86),
    "id": (-12, 7, 94, 142),
    "vn": (7, 24, 101, 111),
}
_COLUMNS = (
    "country", "hospital_seq", "hospital_name", "fingerprint", "device_count", "as_of",
    "site_country", "kind", "provider_name", "address", "lat", "lng", "method", "dataset",
    "address_url", "point_url", "checked_at", "listed_address",
)


def _validate(row: dict) -> None:
    country, site = row["country"], row["site_country"]
    if country not in {"us", "id", "vn"} or (site != country and (country, site) != ("us", "mx")):
        raise ValueError("운영 국가와 소재지 불일치")
    for key in ("as_of", "checked_at"):
        if not datetime.fromisoformat(row[key]).tzinfo:
            raise ValueError("시간대 없는 시각")
    if not row["hospital_name"].strip() or len(row["fingerprint"]) != 64:
        raise ValueError("병원 식별 정보 확인 필요")
    if row["kind"] in {"pending", "excluded"}:
        if any(row[field] is not None for field in ("lat", "lng", "address")):
            raise ValueError("미확정 위치 및 주소 등록 불가")
        return
    south, north, west, east = _BOUNDS[site]
    if not (south <= row["lat"] <= north and west <= row["lng"] <= east):
        raise ValueError("소재지 범위 밖 좌표")
    if not row["address"] or not row["dataset"] or not (row["point_url"] or "").startswith("https://"):
        raise ValueError("주소 또는 좌표 근거 누락")


def build_directory(reviews: Path, destination: Path) -> None:
    # 검증에 실패한 경우 이전 파일을 유지한다. 운영 웹은 교체된 파일을 읽기 전용으로 연다.
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=destination.parent) as folder:
        path = Path(folder) / "locations.sqlite3"
        with closing(sqlite3.connect(path)) as db, db, reviews.open(encoding="utf-8") as source:
            db.execute("""CREATE TABLE hospital_locations (
                country TEXT NOT NULL, hospital_seq INTEGER NOT NULL CHECK(hospital_seq > 0),
                hospital_name TEXT NOT NULL, fingerprint TEXT NOT NULL,
                device_count INTEGER NOT NULL CHECK(device_count > 0), as_of TEXT NOT NULL,
                site_country TEXT NOT NULL, kind TEXT NOT NULL
                    CHECK(kind IN ('facility','address','interpolated','pending','excluded')),
                provider_name TEXT, address TEXT, lat REAL, lng REAL, method TEXT NOT NULL,
                dataset TEXT, address_url TEXT, point_url TEXT, checked_at TEXT NOT NULL, listed_address TEXT,
                PRIMARY KEY(country, hospital_seq), UNIQUE(country, fingerprint)
            )""")
            insert = "INSERT INTO hospital_locations VALUES (" + ",".join(":" + key for key in _COLUMNS) + ")"
            for line in source:
                row = json.loads(line)
                _validate(row)
                db.execute(insert, row)
            countries = db.execute("""SELECT country FROM hospital_locations WHERE kind != 'excluded'
                GROUP BY country HAVING COUNT(DISTINCT as_of) = 1 AND COUNT(lat) > 0""")
            if {country for country, in countries} != {"us", "id", "vn"}:
                raise ValueError("국가별 위치 또는 명부 기준 시각 확인 필요")
        path.chmod(0o600)
        os.replace(path, destination)


def load_directory(path: Path, country: str | None = None, seq: int | None = None) -> list[sqlite3.Row]:
    # 원본 주소(listed_address)는 대조용으로만 보관한다. 미확정 병원은 이름 검색만 허용한다. 본사, 테스트 등 제외 행은 반환하지 않는다.
    query = """SELECT country, hospital_seq, hospital_name, device_count, as_of,
        site_country, kind, lat, lng, address, dataset, point_url FROM hospital_locations
        WHERE country IN ('us','id','vn') AND kind != 'excluded'"""
    params = ()
    if country is not None or seq is not None:
        query += " AND country = ? AND hospital_seq = ?"
        params = (country, seq)
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.row_factory = sqlite3.Row
        return db.execute(query + " ORDER BY country, hospital_seq", params).fetchall()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reviews", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    build_directory(args.reviews, args.output)
