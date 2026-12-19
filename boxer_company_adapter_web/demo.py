"""로컬 데모 지도, 장비와 녹화 조회 데이터."""

from __future__ import annotations

import json
import re
from collections import Counter
from datetime import datetime, timedelta

import httpx

from boxer_company.devices.fleet_query import interpret

_AS_OF = "2026-12-04T15:00:00+09:00"
_END = datetime.fromisoformat(_AS_OF)
_START = _END - timedelta(days=1)
_TODAY = _AS_OF[:10]
_YESTERDAY = "2026-12-03"
_SNAPSHOT = "demo-20261204"
_REASONS = {
    "healthy": "장비와 에이전트 연결 확인",
    "attention": "최근 캡처보드 이상",
    "unknown": "장비 보고 기한 초과",
}
_EVENTS = {
    1: [{"kind": "capture_board", "occurredAt": f"{_TODAY}T14:25:14+09:00"}],
    2: [{"kind": "led_missing", "occurredAt": f"{_TODAY}T13:55:21+09:00"}],
    3: [{"kind": "recording", "occurredAt": f"{_TODAY}T11:44:06+09:00"}],
    9: [{"kind": "captureboard", "occurredAt": f"{_TODAY}T14:48:00+09:00"}],
}
_RECORDINGS = {
    _TODAY: ((1, "10:20:31"), (2, "12:05:28"), (1, "10:05:12"), (0, None),
             (3, "13:12:26"), (7, "14:21:10"), (2, "09:36:31"), (4, "11:53:15"),
             (0, None), (1, "10:15:41"), (15, "14:55:34")),
    _YESTERDAY: ((1, "09:40:31"), (0, None), (2, "12:05:37"), (1, "09:12:10"),
                 (3, "12:06:35"), (4, "13:25:44"), (3, "11:35:14"), (2, "10:39:01"),
                 (10, "13:56:07"), (8, "14:26:02"), (12, "14:51:20")),
}
_REGIONS = {
    "kr": ("서울 용산구", "부산 부산진구", "대구 중구", "대전 서구", "서울 중구", "서울 마포구", "서울 강남구"),
    "us": ("로스앤젤레스", "뉴욕"), "id": ("자카르타", "수라바야"), "vn": ("하노이", "호찌민"),
}
# 번호와 예시 좌표는 국가별로 관리한다. 해외 병원의 모의 장비 상태는 좌표 뒤에 방 순서대로 둔다.
_MAP_HOSPITALS = {
    "kr": (
        (1, "미래해봄병원", 37.5548, 126.9722),
        (2, "한별여성병원", 35.1595, 129.0554),
        (3, "푸른산부인과", 35.8714, 128.6014),
        (4, "온빛여성병원", 36.3504, 127.3845),
        (5, "서울늘봄 데모병원", 37.5637, 126.9864),
        (6, "마포햇살 데모병원", 37.5492, 126.9484),
        (7, "강남별빛 데모병원", 37.4994, 127.0328),
    ),
    "us": (
        (1, "로스앤젤레스 데모 클리닉", 34.0522, -118.2437, "healthy", "attention"),
        (2, "뉴욕 데모 클리닉", 40.7128, -74.0060, "healthy"),
    ),
    "id": (
        (1, "자카르타 데모 클리닉", -6.2088, 106.8456, "healthy"),
        (2, "수라바야 데모 클리닉", -7.2575, 112.7521, "unknown"),
    ),
    "vn": (
        (1, "하노이 데모 클리닉", 21.0278, 105.8342, "attention"),
        (2, "호찌민 데모 클리닉", 10.8231, 106.6297, "healthy", "healthy"),
    ),
}


def _recordings(seq: int, day: str):
    count, last = _RECORDINGS[day][seq - 1]
    return count, f"{day}T{last}+09:00" if last else None


def _build_devices() -> list[dict]:
    # 지도와 장비 목록, 대화가 같은 병원과 고정된 데모 시각을 사용한다.
    names = {seq: name for seq, name, _, _ in _MAP_HOSPITALS["kr"]}
    rows = (
        (1, 1, "3진료실", "attention", "14:59:03", None),
        (2, 2, "1진료실", "attention", "14:59:10", "기존 LED 점검에서 연결 누락 확인"),
        (3, 3, "2진료실", "attention", "14:59:13", "최근 녹화 오류"),
        (4, 4, "2진료실", "unknown", "10:13:01", None),
        (5, 1, "1진료실", "healthy", "14:59:20", None),
        (6, 3, "1진료실", "healthy", "14:59:44", None),
        (7, 2, "2진료실", "healthy", "14:59:51", None),
        (8, 4, "1진료실", "healthy", "14:59:53", None),
        (9, 5, "1진료실", "attention", "14:59:19", "연결 끊김 보고"),
        (10, 6, "2진료실", "attention", "14:59:39", "연결 끊김 보고"),
        (11, 7, "1진료실", "healthy", "14:59:48", None),
    )
    values = []
    for seq, hospital, room, status, reported, reason in rows:
        count, last = _recordings(seq, _TODAY)
        values.append({
            "deviceSeq": seq, "deviceName": f"MB2-X{seq:05d}", "hospitalName": names[hospital],
            "roomName": room, "version": "2.11.321" if seq == 11 else "2.11.317",
            "status": status, "reason": reason or _REASONS[status],
            "lastReportedAt": f"{_TODAY}T{reported}+09:00", "recordingCount": count,
            "lastRecordedAt": last, "events": _EVENTS.get(seq, []),
        })
    return values


_DEVICES = _build_devices()


def _counts(devices: list[dict]) -> dict[str, int]:
    counts = dict.fromkeys(_REASONS, 0)
    for device in devices:
        counts[device["status"]] += 1
    return counts


def _recordings_until(seq: int, moment: datetime) -> int:
    # 예시의 하루 합계와 마지막 녹화 시각은 그대로 두고 그 이전 녹화만 오전 9시부터 분산한다.
    total, last = _recordings(seq, moment.date().isoformat())
    if last is None or moment >= datetime.fromisoformat(last):
        return total
    start = moment.replace(hour=9, minute=0)
    if moment < start or total == 1:
        return 0
    elapsed = (moment - start) / (datetime.fromisoformat(last) - start)
    return 1 + int((total - 1) * elapsed)


def _map_metrics(country: str, seq: int, devices: list[dict], moment: datetime) -> dict:
    kr = country == "kr"
    stamp = moment.isoformat()
    offline = {5: f"{_TODAY}T14:56:00+09:00", 6: f"{_TODAY}T14:58:00+09:00"}.get(seq) if kr else None
    since = None
    versions = {}
    for device in devices:
        if device["status"] == "attention":
            start = (device["events"][0]["occurredAt"] if device["events"]
                     else offline or f"{_TODAY}T14:52:00+09:00")
            if stamp < start:
                device["status"] = "healthy"
            else:
                since = min(since or start, start)
        if kr and device["deviceSeq"] == 11 and stamp < f"{_TODAY}T14:10:00+09:00":
            device["version"] = "2.11.317"
        version = versions.setdefault(device["version"], {"count": 0, "attention": 0, "unknown": 0})
        version["count"] += 1
        version["unknown"] += int(device["status"] == "unknown")
        version["attention"] += int(device["status"] == "attention")

    alerts = Counter()
    if kr and seq in (1, 5):
        # 이번 주 이전 발생분과 오늘의 신규 이벤트를 구분한다.
        alerts["captureboard"] = (2 if seq == 1 else 1) + int(bool(since))
    elif kr and seq == 3 and since:
        alerts["recording"] = 1
    elif not kr and since:
        alerts["captureboard"] = 1
    updates = {}
    if kr and seq == 7 and stamp >= f"{_TODAY}T14:10:00+09:00":
        updates["success"] = 1
        versions["2.11.321"]["changed"] = 1
    if kr and seq in (4, 5, 6) and stamp >= f"{_TODAY}T14:57:00+09:00":
        updates["failed" if seq == 5 else "requested"] = 1
    return {
        "region": _REGIONS[country][seq - 1], "contract": ("free" if seq % 2 else "paid") if kr else None,
        "recordings": sum(_recordings_until(row["deviceSeq"], moment) for row in devices) if kr else None,
        "baseline": max(0, min(9, moment.hour - 9)) * 1.5 if kr else None,
        "openNow": 9 <= moment.hour < 18 if kr else None,
        "versions": versions, "alerts": dict(alerts), "attentionSince": since,
        "disconnected": int(offline is not None and stamp >= offline),
        "offlineSince": offline if offline and stamp >= offline else None,
        "updates": updates, "added": int(kr and seq == 7), "removed": int(kr and seq == 2),
    }


def _map_response(country: str, path: str, at: str | None = None) -> httpx.Response:
    rows = _MAP_HOSPITALS.get(country, ())
    if not rows:
        return httpx.Response(404, json={"code": "not_found"})
    moment = _END
    if at is not None:
        requested = datetime.fromisoformat(at)
        if not requested.tzinfo or requested < _START or requested > _END:
            return httpx.Response(404, json={"code": "not_found"})
        moment = requested.astimezone(_END.tzinfo).replace(second=0, microsecond=0)
    snapshot = _SNAPSHOT if country == "kr" else f"{_SNAPSHOT}-{country}"
    base = {
        "country": country,
        # 한국 지도 장비를 선택하면 기존 장비와 같은 스냅샷으로 대화를 연다.
        "snapshotId": snapshot if at is None else f"{snapshot}-{int(moment.timestamp())}",
        "asOf": moment.isoformat(), "historyStart": _START.isoformat(), "historyEnd": _AS_OF,
        "sourceErrors": [],
    }
    hospitals = []
    for seq, name, lat, lng, *states in rows:
        if country == "kr":
            # 재생용 상태 변경이 이후 실시간 조회나 대화에 남지 않도록 사본에서만 계산한다.
            devices = [device.copy() for device in _DEVICES if device["hospitalName"] == name]
        else:
            devices = []
            for room, status in enumerate(states, start=1):
                device_seq = seq * 10 + room
                devices.append({
                    "deviceSeq": device_seq, "deviceName": f"MB2-DEMO-{country.upper()}-{device_seq:03d}",
                    "hospitalName": name, "roomName": f"{room}진료실", "version": "2.11.317",
                    "status": status, "reason": _REASONS[status],
                    "lastReportedAt": _AS_OF if status != "unknown" else None, "events": [],
                })
        metrics = _map_metrics(country, seq, devices, moment)
        hospital = {
            "hospitalSeq": seq, "hospitalName": name, "lat": lat, "lng": lng,
            "deviceCount": len(devices),
            "counts": _counts(devices), "metrics": metrics,
        }
        if path.endswith(f"/{seq}"):
            return httpx.Response(200, json={**base, "hospital": hospital, "devices": devices})
        hospitals.append(hospital)
    if path.endswith("/query"):
        return httpx.Response(200, json={**base, "hospitals": hospitals})
    return httpx.Response(404, json={"code": "not_found"})


class DemoCompanyApi:
    def __init__(self) -> None:
        self.context: dict[tuple[str, str], int] = {}

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        # 회사 API와 같은 계약을 모의 데이터로 응답한다. 네트워크 연결은 없다.
        body = json.loads(request.content)
        path = request.url.path
        if path == "/internal/v1/assistant/turns":
            return self.turn(request, body)
        snapshot = body.get("snapshotId")
        if snapshot and snapshot != _SNAPSHOT:
            return httpx.Response(409, json={"code": "snapshot_expired"})
        if path.startswith("/internal/v1/dashboard/hospitals/"):
            if body.get("mapQuestion"):
                return httpx.Response(200, json=interpret(body["mapQuestion"]))
            return _map_response(request.headers["X-Boxer-Country"], path, body.get("at"))

        base = {
            "snapshotId": _SNAPSHOT, "asOf": _AS_OF, "sourceErrors": [],
            "sourceAsOf": {"devices": _AS_OF, "states": _AS_OF, "events": _AS_OF, "recordings": _AS_OF},
            "recordingDate": _TODAY,
        }
        if path == "/internal/v1/dashboard/devices/query":
            search = body.get("search", "").casefold().split()
            matches = _DEVICES
            if search:
                matches = []
                for item in _DEVICES:
                    text = " ".join(item[key] for key in ("deviceName", "hospitalName", "roomName")).casefold()
                    if all(token in text for token in search):
                        matches.append(item)
            status = body.get("status")
            visible = [item for item in matches if not status or item["status"] == status]
            return httpx.Response(200, json={
                **base, "counts": _counts(matches), "total": len(matches), "nextPage": None,
                "devices": visible if body.get("page", 1) == 1 else [],
            })

        seq = int(path.rsplit("/", maxsplit=1)[-1])
        if not 1 <= seq <= len(_DEVICES):
            return httpx.Response(404, json={"code": "device_not_found"})
        return httpx.Response(200, json={**base, "device": _DEVICES[seq - 1]})

    def turn(self, request: httpx.Request, body: dict) -> httpx.Response:
        question = body["question"]
        selection = body["webContext"].get("deviceSeq")
        key = body["actorId"], body["conversationId"]
        device = re.search(r"\bMB2-X(\d{5})\b", question, re.IGNORECASE)
        explicit = int(device.group(1)) if device else None
        outcome = "answered"
        evidence = []
        if re.search(r"업데이트|복구해|다운로드해|재시작|전송해|재부팅|삭제", question):
            return httpx.Response(403, json={"code": "caller_not_allowed"})
        if selection and explicit is not None and selection != explicit:
            outcome = "needs_input"
            answer = "선택한 장비와 질문의 장비가 다릅니다. 조회할 장비를 다시 선택해 주세요."
        else:
            seq = selection if selection is not None else explicit
            if seq is None:
                seq = self.context.get(key, 1 if re.search(r"\b81000000000\b", question) else 0)
            if 1 <= seq <= len(_DEVICES):
                item = _DEVICES[seq - 1]
                if re.search(r"상태|연결|보고", question) and not re.search(r"녹화 수|건수|몇 건", question):
                    answer = f"{item['deviceName']}의 상태는 {item['reason']}입니다. 기준 시각은 12월 4일 15:00입니다."
                else:
                    explicit_day = re.search(r"\b\d{4}-\d{2}-\d{2}\b", question)
                    day = explicit_day.group() if explicit_day else (_YESTERDAY if "어제" in question else _TODAY)
                    if day not in _RECORDINGS:
                        outcome = "no_evidence"
                        answer = "데모 녹화 기록은 2026년 12월 3일과 4일을 지원합니다."
                    else:
                        count, last = _recordings(seq, day)
                        when = last[11:19] if last else "없음"
                        answer = f"{item['deviceName']}의 {day} 녹화 기록은 {count}건입니다. 마지막 녹화 시각은 {when}입니다."
                        evidence = [{
                            "source": "recordings", "deviceSeq": seq, "deviceName": item["deviceName"],
                            "startDate": day, "endDate": day, "queriedAt": _AS_OF,
                            "count": count, "lastRecordedAt": last,
                        }]
                        if len(self.context) >= 512:
                            self.context.pop(next(iter(self.context)))
                        self.context[key] = seq
            else:
                outcome = "needs_input"
                answer = "장비를 선택하거나 데모 장비명을 포함해 질문해 주세요."
        return httpx.Response(200, json={
            "requestId": request.headers["X-Request-ID"], "outcome": outcome,
            "route": "demo_read", "messages": [{"body": answer, "deliveryScope": "conversation"}],
            "evidence": evidence,
        })
