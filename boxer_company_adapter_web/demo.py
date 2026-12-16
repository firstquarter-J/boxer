"""로컬 데모 지도, 장비와 녹화 조회 데이터."""

from __future__ import annotations

from datetime import date
import json
import re

import httpx

_AS_OF = "2026-12-04T15:00:00+09:00"
_SNAPSHOT = "demo-20261204"
_DEVICES = (
    (1, "미래해봄병원", "3진료실", "attention", "최근 캡처보드 이상", "14:59:03"),
    (2, "한별여성병원", "1진료실", "attention", "기존 LED 점검에서 연결 누락 확인", "14:59:10"),
    (3, "푸른산부인과", "2진료실", "attention", "최근 녹화 오류", "14:59:13"),
    (4, "온빛여성병원", "2진료실", "unknown", "장비 보고 기한 초과", "10:13:01"),
    (5, "미래해봄병원", "1진료실", "healthy", "장비와 에이전트 연결 확인", "14:59:20"),
    (6, "푸른산부인과", "1진료실", "healthy", "장비와 에이전트 연결 확인", "14:59:44"),
    (7, "한별여성병원", "2진료실", "healthy", "장비와 에이전트 연결 확인", "14:59:51"),
    (8, "온빛여성병원", "1진료실", "healthy", "장비와 에이전트 연결 확인", "14:59:53"),
)
_EVENTS = {
    1: [{"kind": "capture_board", "occurredAt": "2026-12-04T14:25:14+09:00"}],
    2: [{"kind": "led_missing", "occurredAt": "2026-12-04T13:55:21+09:00"}],
    3: [{"kind": "recording", "occurredAt": "2026-12-04T11:44:06+09:00"}],
}
_RECORDINGS = {
    "2026-12-04": ((1, "10:20:31"), (2, "12:05:28"), (1, "10:05:12"), (0, None),
                   (3, "13:12:26"), (7, "14:21:10"), (2, "09:36:31"), (4, "11:53:15")),
    "2026-12-03": ((1, "09:40:31"), (0, None), (2, "12:05:37"), (1, "09:12:10"),
                   (3, "12:06:35"), (4, "13:25:44"), (3, "11:35:14"), (2, "10:39:01")),
}
# 운영 병원과 관계없는 예시 좌표다. 병원 번호는 국가 안에서만 고유하다.
_MAP_HOSPITALS = {
    "kr": (
        (1, "미래해봄병원", 37.5548, 126.9722),
        (2, "한별여성병원", 35.1595, 129.0554),
        (3, "푸른산부인과", 35.8714, 128.6014),
        (4, "온빛여성병원", 36.3504, 127.3845),
    ),
    "us": (
        (1, "로스앤젤레스 데모 클리닉", 34.0522, -118.2437),
        (2, "뉴욕 데모 클리닉", 40.7128, -74.0060),
    ),
    "id": (
        (1, "자카르타 데모 클리닉", -6.2088, 106.8456),
        (2, "수라바야 데모 클리닉", -7.2575, 112.7521),
    ),
    "vn": (
        (1, "하노이 데모 클리닉", 21.0278, 105.8342),
        (2, "호찌민 데모 클리닉", 10.8231, 106.6297),
    ),
}
_MAP_DEVICE_STATES = {
    "us": (("healthy", "attention"), ("healthy",)),
    "id": (("healthy",), ("unknown",)),
    "vn": (("attention",), ("healthy", "healthy")),
}
_MAP_REASONS = {
    "healthy": "장비와 에이전트 연결 확인",
    "attention": "최근 캡처보드 이상",
    "unknown": "장비 보고 기한 초과",
}


def _recordings(seq: int, day: str):
    count, last = _RECORDINGS.get(day, ((0, None),) * len(_DEVICES))[seq - 1]
    return count, f"{day}T{last}+09:00" if last else None


def _devices() -> list[dict]:
    values = []
    for seq, hospital, room, status, reason, reported in _DEVICES:
        count, last = _recordings(seq, "2026-12-04")
        values.append({
            "deviceSeq": seq, "deviceName": f"MB2-X{seq:05d}", "hospitalName": hospital,
            "roomName": room, "version": "2.11.317", "status": status, "reason": reason,
            "lastReportedAt": f"2026-12-04T{reported}+09:00", "recordingCount": count,
            "lastRecordedAt": last, "events": _EVENTS.get(seq, []),
        })
    return values


def _map_response(country: str, path: str, kr_devices: list[dict]) -> httpx.Response:
    rows = _MAP_HOSPITALS.get(country, ())
    if not rows:
        return httpx.Response(404, json={"code": "not_found"})
    base = {
        "country": country,
        # 한국 지도 장비를 선택하면 기존 장비와 같은 스냅샷으로 대화를 연다.
        "snapshotId": _SNAPSHOT if country == "kr" else f"{_SNAPSHOT}-{country}",
        "asOf": _AS_OF,
        "sourceErrors": [],
    }
    hospitals = []
    for seq, name, lat, lng in rows:
        if country == "kr":
            devices = [device for device in kr_devices if device["hospitalName"] == name]
        else:
            devices = []
            for room, status in enumerate(_MAP_DEVICE_STATES[country][seq - 1], start=1):
                device_seq = seq * 10 + room
                devices.append({
                    "deviceSeq": device_seq, "deviceName": f"MB2-DEMO-{country.upper()}-{device_seq:03d}",
                    "hospitalName": name, "roomName": f"{room}진료실", "version": "2.11.317",
                    "status": status, "reason": _MAP_REASONS[status],
                    "lastReportedAt": _AS_OF if status != "unknown" else None, "events": [],
                })
        hospital = {
            "hospitalSeq": seq, "hospitalName": name, "lat": lat, "lng": lng,
            "deviceCount": len(devices),
            "counts": {
                status: sum(device["status"] == status for device in devices)
                for status in _MAP_REASONS
            },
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
        base = {
            "snapshotId": _SNAPSHOT, "asOf": _AS_OF, "sourceErrors": [],
            "sourceAsOf": {"devices": _AS_OF, "states": _AS_OF, "events": _AS_OF, "recordings": _AS_OF},
            "recordingDate": _AS_OF[:10],
        }
        devices = _devices()
        if path.startswith("/internal/v1/dashboard/hospitals/"):
            return _map_response(request.headers["X-Boxer-Country"], path, devices)
        if path == "/internal/v1/dashboard/devices/query":
            search = body.get("search", "").casefold().split()
            matches = [
                item for item in devices if all(
                    token in " ".join(item[key] for key in ("deviceName", "hospitalName", "roomName")).casefold()
                    for token in search
                )
            ]
            counts = {
                key: sum(x["status"] == key for x in matches)
                for key in ("unknown", "attention", "healthy")
            }
            status = body.get("status")
            visible = [item for item in matches if not status or item["status"] == status]
            return httpx.Response(200, json={
                **base, "counts": counts, "total": len(matches), "nextPage": None,
                "devices": visible if body.get("page", 1) == 1 else [],
            })

        seq = int(path.rsplit("/", maxsplit=1)[-1])
        if not 1 <= seq <= len(devices):
            return httpx.Response(404, json={"code": "device_not_found"})
        return httpx.Response(200, json={**base, "device": devices[seq - 1]})

    def turn(self, request: httpx.Request, body: dict) -> httpx.Response:
        question = body["question"]
        selection = body["webContext"].get("deviceSeq")
        key = body["actorId"], body["conversationId"]
        device = re.search(r"\bMB2-X(\d{5})\b", question, re.I)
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
                item = _devices()[seq - 1]
                if re.search(r"상태|연결|보고", question) and not re.search(r"녹화 수|건수|몇 건", question):
                    answer = f"{item['deviceName']}의 상태는 {item['reason']}입니다. 기준 시각은 12월 4일 15:00입니다."
                else:
                    explicit_day = re.search(r"\b\d{4}-\d{2}-\d{2}\b", question)
                    day = explicit_day.group() if explicit_day else (
                        "2026-12-03" if "어제" in question else "2026-12-04"
                    )
                    try:
                        date.fromisoformat(day)
                    except ValueError:
                        day = ""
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
