from __future__ import annotations

from unittest.mock import Mock

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings.media.diagnosis_route import (
    RecordingMediaDiagnosisAssistantRoute,
)

_ALERT = """확인 완료 녹화 영상 이상
장비 MB2-B00164
바코드 69421066701
세션 시작 2026-11-02 17:19:43 KST
감지 내용 영상 디코딩 실패
감지 시각 2026-11-02 17:24:31 KST"""


def _request(question: str, *texts: str) -> CompanyAssistantRequest:
    return CompanyAssistantRequest(
        request_id="media-diagnosis-1",
        tenant_id="T1",
        actor_id="U1",
        channel="slack",
        conversation_id="123.456",
        question=question,
        locale="ko",
        context_entries=tuple(
            {"kind": "message", "source": "slack", "author_id": "BOT", "text": text}
            for text in texts
        ),
        metadata={"route_group": "operations"},
    )


def test_conversation_recall_does_not_request_slack_history() -> None:
    from boxer_company.recordings.media.scope import (
        needs_recording_media_diagnosis_context,
    )

    # 기억 질문의 원문 재수집 금지를 일반적인 '왜' 후속 질문이 우회하지 않는다.
    assert not needs_recording_media_diagnosis_context(
        "어제 대화에서 누가 왜 그런 얘기를 했어?"
    )
    assert not needs_recording_media_diagnosis_context(
        "내 대화에서 어떤 문제가 있었는지 확인해줘"
    )


def test_existing_flicker_window_does_not_claim_current_decode_retested_flicker() -> None:
    # 재진단은 영상 디코딩만 실행하므로 깜빡임 수치는 기존 장비 검사로 분리한다.
    evidence = _evidence("completed", "unknown")
    evidence.update({
        "notificationIssues": ["video_flicker"],
        "notificationDetails": {"durationSec": 600, "video": {"visualAnalysis": {"flicker": {
            "status": "complete", "detected": True, "windowSec": 10,
            "minFlashes": 6, "minBlackRatio": 0.2, "minFlashDurationSec": 0.05,
            "maxFlashDurationSec": 0.8, "blackPixelThreshold": 32,
            "blackFrameThresholdPct": 95, "firstDetectedAtSec": 101.2,
            "window": {"startSec": 100, "endSec": 110, "flashCount": 10,
                       "blackDurationSec": 2, "blackRatio": 0.2},
        }}}},
    })
    body = (RecordingMediaDiagnosisAssistantRoute(Mock(return_value=evidence))
            .handle(_request("영상 오류 확인", _ALERT)).messages[0].body)
    assert "기존 장비 알림: 반복 깜빡임" in body
    assert "기존 장비 검사 결과:" in body and "감지 창 내 깜빡임 10회" in body
    assert "창의 20.0%" in body and "전체의 20.0%" not in body
    assert "이번 재검사 범위는 영상 디코딩" in body


def test_media_diagnosis_requires_a_complete_command_and_target() -> None:
    diagnose = Mock(return_value=_evidence())
    route = RecordingMediaDiagnosisAssistantRoute(diagnose)
    assert route.handle(_request("영상 디코딩 오류일 때 어떻게 조치해?")) is None
    assert route.handle(_request("영상 디코딩 오류 확인")) is None
    assert route.handle(_request("영상 오류 확인하지 마", _ALERT)) is None
    assert route.handle(_request("`알림 번호 42 영상 디코딩 오류 확인`")) is None
    command = _request("바코드 `69421066701` `MB2-B00164` 2026-11-02 영상 디코딩 오류 확인")
    assert route.handle(command).outcome == "answered"
    diagnose.assert_called_once()
    assert diagnose.call_args.kwargs["barcode"] == "69421066701"
    assert diagnose.call_args.kwargs["device_name"] == "MB2-B00164"


def test_ambiguous_targets_never_call_service() -> None:
    diagnose = Mock()
    route = RecordingMediaDiagnosisAssistantRoute(diagnose)
    assert route.handle(_request("알림 번호 42 알림 번호 43 영상 오류 확인")).outcome == "needs_input"
    result = route.handle(
        _request("영상 오류 확인", _ALERT, _ALERT.replace("69421066701", "69421066702"))
    )
    assert result.outcome == "needs_input"
    diagnose.assert_not_called()


def _evidence(strict: str = "decode_error", normal: str = "completed") -> dict:
    return {
        "status": "analyzed",
        "durationSec": 234.867,
        "notificationIssues": ["video_decode_failed"],
        "strictDecode": {
            "status": strict,
            "lastDecodedSec": 118.433,
            "diagnosticCode": "h264_corrupt_frame",
        },
        "normalDecode": {"status": normal},
        "stderr": "secret raw path",
        "fileId": "private-file",
    }


def test_corruption_and_tolerant_completion_explain_normal_looking_playback() -> None:
    diagnose = Mock(return_value=_evidence())
    result = RecordingMediaDiagnosisAssistantRoute(diagnose).handle(
        _request("영상 왜 디코딩 실패?", _ALERT)
    )
    assert result.outcome == "answered" and not result.used_llm
    body = result.messages[0].body
    assert "1분 58초" in body and "H.264 영상 프레임 오류" in body
    assert "일반 디코딩은 영상 끝 시각까지 진행" in body and "정상처럼 보일 수" in body
    assert "일반 디코딩은 끝까지 완료" not in body
    assert "03:54.867" in body and "범위는 영상 디코딩" in body
    assert "secret" not in body and "private-file" not in body
    diagnose.assert_called_once_with(
        notification_id=None,
        barcode="69421066701",
        device_name="MB2-B00164",
        log_date="2026-11-02",
        file_id=None,
        recorded_at="2026-11-02 17:19:43",
    )
