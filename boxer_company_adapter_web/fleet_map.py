"""권한을 확인한 운영 웹 요청에 국가별 장비 상태와 검토한 병원 위치를 결합한다."""

import asyncio
import json
import logging
import re
import sqlite3
from datetime import datetime, time
from typing import Literal
from zoneinfo import ZoneInfo

from starlette.concurrency import run_in_threadpool

from boxer_company.devices.overseas_locations import load_directory

from .company_api import (
    FLEET_COUNTRIES,
    CompanyApi,
    CountryHospitals,
    FleetCountry,
    Hospital,
    HospitalCounts,
    HospitalDetail,
    Hospitals,
    WebProblem,
)
from .config import WebSettings

_LOGGER = logging.getLogger(__name__)


async def _directory(
    settings: WebSettings, country: FleetCountry | None = None, seq: int | None = None,
) -> list[sqlite3.Row]:
    if settings.demo or settings.overseas_locations_path is None:
        return []
    try:
        return await run_in_threadpool(load_directory, settings.overseas_locations_path, country, seq)
    except (OSError, sqlite3.Error) as exc:
        _LOGGER.warning("Overseas directory unavailable error_type=%s", type(exc).__name__)
        return []


def _directory_hospital(row: sqlite3.Row, live: Hospital | None = None) -> Hospital:
    # 좌표와 실제 소재지(미국 서버의 멕시코 지점 포함)는 명부에서만 가져온다.
    count = live.deviceCount if live else row["device_count"]
    metrics = live.metrics if live else None
    if metrics and not metrics.region and row["site_country"] == "us":
        # 도로명에서 도시를 추정하지 않는다. 미국 ZIP 앞에 명시된 주 코드만 사용한다.
        address = row["address"] or ""
        state = re.search(r"\b([A-Z]{2})\s+\d{5}(?:-\d{4})?\b", address)
        if state:
            metrics = metrics.model_copy(update={"region": state[1]})
    return Hospital(
        hospitalSeq=row["hospital_seq"], hospitalName=row["hospital_name"], deviceCount=count,
        lat=row["lat"], lng=row["lng"], locationVerified=row["kind"] == "facility",
        locationKind=row["kind"], siteCountry=row["site_country"],
        metrics=metrics,
        counts=live.counts if live else HospitalCounts(attention=0, unknown=count, healthy=0),
    )


def _matches(row: sqlite3.Row, hospital: Hospital) -> bool:
    # 테스트, 본사 등 검토에서 제외된 병원과 번호가 재사용된 병원에 기존 핀을 연결하지 않는다.
    return (
        row["hospital_seq"] == hospital.hospitalSeq
        and row["hospital_name"].strip().casefold() == hospital.hospitalName.strip().casefold()
    )


async def _snapshot(company: CompanyApi, actor: str, country: FleetCountry, at: datetime | None) -> Hospitals | Literal["api"] | None:
    try:
        return await company.hospitals(actor, country, at)
    except WebProblem as exc:
        if at is not None and exc.status == 404:
            return None
        # 한 국가의 지연이나 응답 오류가 다른 국가의 지도 조회까지 실패시키지 않게 한다.
        _LOGGER.warning("Map query unavailable country=%s code=%s request_id=%s", country, exc.code, exc.request_id)
        return "api" if at is not None else None


def _country_hospitals(
    country: FleetCountry, records: list[sqlite3.Row], snapshots: dict[FleetCountry, Hospitals | Literal["api"] | None],
    *, demo: bool, historical: bool,
) -> CountryHospitals:
    snapshot = snapshots.get(country)
    if snapshot == "api":
        return CountryHospitals(country=country, status="unavailable", sourceErrors=["api"])
    if snapshot is None:
        if historical:
            return CountryHospitals(country=country, status="unavailable", sourceErrors=["history"])
        # API 미연동과 일시 장애를 구분한다. 명부만 있을 때는 장비 상태를 전부 미확인으로 둔다.
        errors = ["api"] if country in snapshots else []
        if not records:
            return CountryHospitals(country=country, status="unavailable", sourceErrors=errors)
        return CountryHospitals(
            country=country, status="ready", source="directory", asOf=records[0]["as_of"],
            sourceErrors=errors, hospitals=[_directory_hospital(row) for row in records],
        )

    hospitals = snapshot.hospitals
    errors = snapshot.sourceErrors
    if country != "kr" and not demo:
        # 해외 실시간과 과거 관측 모두 해당 국가 명부의 번호와 병원명이 일치하는 항목만 표시한다.
        live = {item.hospitalSeq: item for item in hospitals}
        hospitals = []
        for row in records:
            item = live.get(row["hospital_seq"])
            if item and _matches(row, item):
                hospitals.append(_directory_hospital(row, item))
        if not hospitals:
            return CountryHospitals(country=country, status="unavailable", sourceErrors=["directory"])
        if len(hospitals) != len(records):
            errors = [*errors, "directory"]
    return CountryHospitals(
        country=country, status="ready", source="history" if historical else "live", asOf=snapshot.asOf,
        historyStart=snapshot.historyStart, historyEnd=snapshot.historyEnd,
        sourceErrors=errors, hospitals=hospitals,
    )


async def fleet_countries(company: CompanyApi, actor: str, at: datetime | None = None) -> list[CountryHospitals]:
    sources = company.map_countries
    rows, snapshots = await asyncio.gather(
        _directory(company.settings),
        asyncio.gather(*(_snapshot(company, actor, country, at) for country in sources)),
    )
    by_country = dict(zip(sources, snapshots, strict=True))
    directory: dict[FleetCountry, list[sqlite3.Row]] = {key: [] for key in FLEET_COUNTRIES}
    for row in rows:
        directory[row["country"]].append(row)
    return [
        _country_hospitals(country, directory[country], by_country, demo=company.settings.demo, historical=at is not None)
        for country in FLEET_COUNTRIES
    ]


async def fleet_hospital(
    company: CompanyApi, actor: str, country: FleetCountry, seq: int, *, include_recordings: bool = False,
) -> HospitalDetail:
    missing = WebProblem(404, "hospital_not_found", "병원 정보를 확인할 수 없습니다.")
    if not 0 < seq < 2**63:
        raise missing
    if country == "kr" or company.settings.demo:
        return await company.hospital(actor, country, seq, include_recordings=include_recordings)

    rows = await _directory(company.settings, country, seq)
    if not rows:
        raise missing
    row = rows[0]
    live = None
    errors = []
    if country in company.map_countries:
        try:
            live = await company.hospital(actor, country, seq, include_recordings=include_recordings)
        except WebProblem as exc:
            if exc.status < 500:
                raise
            errors = ["api"]
        if live and not _matches(row, live.hospital):
            raise missing
    return HospitalDetail(
        country=country, source="live" if live else "directory",
        snapshotId=live.snapshotId if live else f"directory-{country}-{row['as_of']}",
        asOf=live.asOf if live else row["as_of"], sourceErrors=live.sourceErrors if live else errors,
        hospital=_directory_hospital(row, live.hospital if live else None), devices=live.devices if live else [],
        todayRecordings=live.todayRecordings if live else None,
        directoryAddress=row["address"], locationSource=row["dataset"], locationUrl=row["point_url"],
    )


def apply_hours(settings: WebSettings, countries: list[CountryHospitals]) -> bool:
    """명시된 병원별 현지 시간표와 휴진 예외만 사용한다. 자료가 없으면 미확인."""
    if not settings.hours_path:
        return True
    try:
        schedules = json.loads(settings.hours_path.read_text(encoding="utf-8"))
        if not isinstance(schedules, dict):
            return False
    except (OSError, ValueError):
        return False
    valid = True
    for country in countries:
        if not country.asOf:
            continue
        for hospital in country.hospitals:
            schedule = schedules.get(f"{country.country}-{hospital.hospitalSeq}")
            if schedule is None or hospital.metrics is None:
                continue
            try:
                if schedule["name"] != hospital.hospitalName:
                    valid = False
                    continue
                moment = datetime.fromisoformat(country.asOf).astimezone(ZoneInfo(schedule["timezone"]))
                # 예외일의 빈 목록은 휴진이다. 주간표에서 누락한 요일은 미확인으로 남긴다.
                day = moment.date().isoformat()
                ranges = schedule.get("dates", {}).get(day, schedule["week"].get(str(moment.isoweekday())))
                if ranges is None:
                    continue
                if not isinstance(ranges, list):
                    raise TypeError
                opened = False
                for start, end in ranges:
                    begin, finish = time.fromisoformat(start), time.fromisoformat(end)
                    if begin >= finish:
                        raise ValueError
                    opened |= begin <= moment.time() < finish
                hospital.metrics.openNow = opened
            except (KeyError, ValueError, TypeError, AttributeError):
                valid = False
    return valid
