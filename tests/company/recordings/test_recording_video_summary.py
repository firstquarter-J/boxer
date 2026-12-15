from boxer_company.recordings.media.video_summary import format_recording_video_summary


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
