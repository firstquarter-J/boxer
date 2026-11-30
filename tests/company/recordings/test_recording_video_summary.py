import json

import pytest

from boxer_company.recordings.media.video_summary import (
    format_recording_flicker_summary,
    format_recording_freeze_summary,
    format_recording_video_summary,
    normalize_recording_video_details,
)


def flicker_details() -> dict:
    return {"durationSec": 600, "video": {"visualAnalysis": {"flicker": {
        "status": "complete", "detected": True, "windowSec": 10,
        "minFlashes": 6, "minBlackRatio": 0.2, "minFlashDurationSec": 0.05,
        "maxFlashDurationSec": 0.8, "blackPixelThreshold": 32,
        "blackFrameThresholdPct": 95, "firstDetectedAtSec": 101.2,
        "stderr": "private-log", "window": {"startSec": 100, "endSec": 110,
        "flashCount": 10, "blackDurationSec": 2, "blackRatio": 0.2,
        "path": "/private/video.mp4"},
    }}}}


def conservative_flicker_details() -> dict:
    details = flicker_details()
    details["video"]["visualAnalysis"]["flicker"].update({
        "policyVersion": 2,
        "minFlashes": 10,
        "minFlashDurationSec": 0.15,
        "nearBlackFrameThresholdPct": 99,
        "recoveryFrameThresholdPct": 90,
        "minRecoveryDurationSec": 0.1,
    })
    return details


def test_flicker_window_survives_reload_without_claiming_whole_video_totals() -> None:
    # 기준을 넘긴 같은 10초 창의 횟수와 비율을 묶어 보존한다.
    normalized = normalize_recording_video_details(flicker_details())
    restored = json.loads(json.dumps(normalized, allow_nan=False))
    assert normalize_recording_video_details(restored) == normalized
    text = format_recording_flicker_summary(restored)
    assert "깜빡임 감지 창: 01:40~01:50 (영상 시작 기준)" in text
    assert "감지 창 내 깜빡임 10회" in text
    assert "감지 창 내 검은 화면 00:02 (창의 20.0%)" in text
    assert "0.05~0.8초 검은 화면 6회 이상" in text
    assert "policyVersion" not in restored["video"]["visualAnalysis"]["flicker"]
    assert "전체" not in text
    assert "private" not in json.dumps(restored)


def test_conservative_flicker_preserves_its_policy_after_reload() -> None:
    normalized = normalize_recording_video_details(conservative_flicker_details())
    restored = json.loads(json.dumps(normalized, allow_nan=False))
    assert normalize_recording_video_details(restored) == normalized
    assert restored["video"]["visualAnalysis"]["flicker"]["policyVersion"] == 2
    text = format_recording_flicker_summary(restored)
    assert "깜빡임 감지 창: 01:40~01:50 (영상 시작 기준)" in text
    assert "감지 창 내 검은 화면 00:02 (창의 20.0%)" in text
    assert "0.15~0.8초 검은 화면 10회 이상" in text
    assert "검은 픽셀 95% 이상인 구간에서 99% 이상이 0.15초 이상 연속" in text
    assert "90% 이하로 0.1초 이상 연속 복귀" in text
    assert "private" not in json.dumps(restored)


@pytest.mark.parametrize(("key", "value"), [
    ("status", "unavailable"), ("status", "unsupported"), ("detected", False),
    ("windowSec", 1), ("minFlashes", True), ("minBlackRatio", 0.01),
    ("blackPixelThreshold", "32"), ("blackFrameThresholdPct", 0),
    ("firstDetectedAtSec", 99), ("firstDetectedAtSec", 110),
    ("firstDetectedAtSec", float("nan")), ("window", None),
    ("policyVersion", None), ("policyVersion", 2),
    ("nearBlackFrameThresholdPct", 99), ("recoveryFrameThresholdPct", 90),
    ("minRecoveryDurationSec", 0.1),
])
def test_unfinished_or_changed_flicker_contract_never_claims_detection(key: str, value: object) -> None:
    details = flicker_details()
    details["video"]["visualAnalysis"]["flicker"][key] = value
    assert normalize_recording_video_details(details)["video"]["visualAnalysis"]["flicker"] is None
    assert "확인 필요" in format_recording_flicker_summary(details)


@pytest.mark.parametrize(("key", "value"), [
    ("policyVersion", 1), ("policyVersion", 3), ("policyVersion", "2"),
    ("policyVersion", 2.0), ("policyVersion", True),
    ("minFlashes", 6), ("minFlashDurationSec", 0.05),
    ("nearBlackFrameThresholdPct", 95), ("recoveryFrameThresholdPct", 91),
    ("minRecoveryDurationSec", None),
])
def test_conservative_flicker_rejects_unknown_version_and_changed_policy(key: str, value: object) -> None:
    details = conservative_flicker_details()
    details["video"]["visualAnalysis"]["flicker"][key] = value
    assert normalize_recording_video_details(details)["video"]["visualAnalysis"]["flicker"] is None


def test_conservative_flicker_requires_its_policy_version() -> None:
    details = conservative_flicker_details()
    del details["video"]["visualAnalysis"]["flicker"]["policyVersion"]
    assert normalize_recording_video_details(details)["video"]["visualAnalysis"]["flicker"] is None


@pytest.mark.parametrize(("first_detected", "valid"), [(101.1, True), (101.2, False)])
def test_conservative_flicker_window_must_fit_blackouts_and_between_recoveries(
    first_detected: float, valid: bool,
) -> None:
    # 열 번의 0.8초 암전과 아홉 번의 0.1초 복귀는 8.9초가 필요하다.
    details = conservative_flicker_details()
    flicker = details["video"]["visualAnalysis"]["flicker"]
    flicker["firstDetectedAtSec"] = first_detected
    flicker["window"].update(blackDurationSec=8, blackRatio=0.8)
    assert (normalize_recording_video_details(details)["video"]["visualAnalysis"]["flicker"] is not None) is valid


@pytest.mark.parametrize(("key", "value"), [
    ("startSec", -1), ("endSec", 601), ("endSec", 109),
    ("flashCount", 5), ("flashCount", True), ("flashCount", 10.0), ("flashCount", 201),
    ("blackDurationSec", 1.9), ("blackDurationSec", 9),
    ("blackRatio", 0.9), ("blackRatio", float("inf")),
])
def test_inconsistent_flicker_window_is_not_displayed(key: str, value: object) -> None:
    details = flicker_details()
    details["video"]["visualAnalysis"]["flicker"]["window"][key] = value
    normalized = normalize_recording_video_details(details)
    assert normalized["video"]["visualAnalysis"]["flicker"] is None
    json.dumps(normalized, allow_nan=False)


def test_freeze_preserves_first_detection_and_threshold_without_inventing_ranges() -> None:
    # 처음 감지된 구간과 최장 구간의 동일성을 알 수 없으므로 합쳐서 끝 시각을 만들지 않는다.
    details = {"durationSec": 600, "video": {"visualAnalysis": {"freeze": {
        "firstDetectedAtSec": 8.333, "maxDurationSec": 270.933, "thresholdSec": 60,
    }}}}
    normalized = normalize_recording_video_details(details)
    restored = json.loads(json.dumps(normalized))
    assert normalize_recording_video_details(restored) == normalized
    text = format_recording_freeze_summary(restored)
    assert "첫 정지 감지 시작: 00:08.333" in text
    assert "정지 알림 기준: 최장 연속 구간이 영상 전체의 50% 이상" in text
    assert "정지 감지 기준: 연속 01:00 이상" in text
    assert "전체 정지 구간·합계·비율: 확인 필요" in text
    assert "~" not in text
    assert "(전체의" not in text
    restored["video"]["visualAnalysis"]["freeze"]["firstDetectedAtSec"] = 601
    assert "첫 정지 감지 시작" not in format_recording_freeze_summary(restored)


def video_details() -> dict:
    # 최초 구간과 최장 구간이 달라 최초 시작+최장 길이로 끝을 만들면 안 된다.
    return {"durationSec": 50, "video": {
        "path": "/private/recording.mp4", "stderr": "raw-log",
        "visualAnalysis": {"uniformColor": {
            "thresholdSec": 10, "firstDetectedAtSec": 2, "maxDurationSec": 15,
            "timeline": {"status": "complete", "videoDurationSec": 40,
                         "intervals": [{"startSec": 2, "endSec": 12}, {"startSec": 25, "endSec": 40}],
                         "intervalCount": 2, "durationSec": 25},
        }},
    }}


def test_uniform_intervals_survive_reload_and_use_video_length_for_ratio() -> None:
    normalized = normalize_recording_video_details(video_details())
    restored = json.loads(json.dumps(normalized, allow_nan=False))
    assert normalize_recording_video_details(restored) == normalized
    text = format_recording_video_summary(restored)
    assert "영상 길이 00:40" in text
    assert "단색 감지 합계 00:25 (전체의 62.5%)" in text
    assert "단색 감지 구간: 00:02~00:12, 00:25~00:40" in text
    assert "단색 알림 기준: 최장 연속 구간이 영상 전체의 50% 이상" in text
    assert "감지 기준: 연속 10초 이상" in text
    assert "private" not in json.dumps(restored)
    assert "raw-log" not in json.dumps(restored)


def test_legacy_actual_metrics_never_invent_end_or_total_from_first_and_longest() -> None:
    # 실제 81988 알림에는 최초 시작과 최장 길이만 있고 전체 구간 목록이 없다.
    details = {"durationSec": 567.734, "video": {"visualAnalysis": {"uniformColor": {
        "thresholdSec": 10, "firstDetectedAtSec": 8.33333, "maxDurationSec": 10.9,
    }}}}
    text = format_recording_video_summary(details)
    assert "첫 단색 감지 시작: 00:08.333" in text
    assert "최장 연속 단색: 00:10.9" in text
    assert "확인 필요" in text
    assert "~" not in text
    assert "(전체의" not in text


@pytest.mark.parametrize(("key", "value"), [
    ("status", "partial"), ("videoDurationSec", 0), ("videoDurationSec", True),
    ("durationSec", 24), ("durationSec", float("nan")), ("durationSec", 41),
    ("intervalCount", 3), ("intervalCount", True), ("intervals", []),
    ("intervals", [{"startSec": -1, "endSec": 12}, {"startSec": 25, "endSec": 40}]),
    ("intervals", [{"startSec": 2, "endSec": 12}, {"startSec": 5, "endSec": 20}]),
    ("intervals", [{"startSec": 2, "endSec": 12}, {"startSec": 35, "endSec": 50}]),
])
def test_invalid_or_partial_timeline_does_not_claim_total(key: str, value: object) -> None:
    details = video_details()
    details["video"]["visualAnalysis"]["uniformColor"]["timeline"][key] = value
    text = format_recording_video_summary(details)
    assert "확인 필요" in text
    assert "~" not in text
    assert "(전체의" not in text
    json.dumps(normalize_recording_video_details(details), allow_nan=False)


@pytest.mark.parametrize("value", [None, {}, [], True, "10", -1, float("inf"), 10 ** 400])
def test_invalid_measurements_are_not_displayed(value: object) -> None:
    details = {"video": {"visualAnalysis": {"uniformColor": {
        "thresholdSec": value, "firstDetectedAtSec": value, "maxDurationSec": value, "timeline": value,
    }}}}
    text = format_recording_video_summary(details)
    assert text == "영상 길이 확인 필요\n단색 알림 기준: 최장 연속 구간이 영상 전체의 50% 이상\n전체 단색 구간·합계·비율: 확인 필요 (완료된 구간 분석 없음)"
    json.dumps(normalize_recording_video_details(details), allow_nan=False)


def test_threshold_and_long_list_keep_full_aggregate_without_claiming_short_segments() -> None:
    details = video_details()
    uniform = details["video"]["visualAnalysis"]["uniformColor"]
    uniform["thresholdSec"] = 11
    assert "확인 필요" in format_recording_video_summary(details)
    uniform["thresholdSec"] = 10
    uniform["timeline"] = {
        "status": "complete", "videoDurationSec": 1200,
        "intervals": [{"startSec": i * 12, "endSec": i * 12 + 10} for i in range(20)],
        "intervalCount": 100, "durationSec": 1000,
    }
    text = format_recording_video_summary(details)
    assert "16:40 (전체의 83.3%)" in text
    assert "외 96구간 (합계에 포함)" in text
    assert len(text) < 700
