import logging
import unittest
from unittest.mock import Mock

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings.barcode_log_route import (
    BarcodeLogAssistantRoute,
    _build_barcode_log_error_summary_session_payload,
    _needs_barcode_log_error_summary_session_fallback,
)
from boxer_company.recordings.context import RequestScopedRecordingsContext

_BARCODE = "12345678910"


def _session_entry(detail: dict) -> dict:
    return {
        "barcode": _BARCODE,
        "deviceName": "MB2-T00001",
        "hospitalName": "테스트병원",
        "roomName": "1진료실",
        "date": "2026-07-20",
        "recordingsOnDateCount": 0,
        "deviceSessionCount": 1,
        "detail": {
            "index": 1,
            "startTime": "10:00:00",
            "stopTime": "10:05:00",
            "normalClosed": True,
            "restartDetected": False,
            "errorLineCount": 0,
            "videoStatus": "정상 녹화",
            **detail,
        },
    }


class BarcodeLogAssistantRouteTests(unittest.TestCase):
    def test_mismatched_device_scope_is_denied_before_lookup(self) -> None:
        loader, composer = Mock(), Mock()
        route = BarcodeLogAssistantRoute(
            RequestScopedRecordingsContext(barcode=_BARCODE, loader=loader),
            lambda: "S3-CLIENT",
            composer,
            s3_query_enabled=lambda: True,
            db_configured=lambda: True,
            logger=logging.getLogger(__name__),
        )
        request = CompanyAssistantRequest(
            request_id="REQ-BARCODE-LOG",
            tenant_id="TENANT-1",
            actor_id="ACTOR-1",
            channel="test",
            conversation_id="CONVERSATION-1",
            question=f"{_BARCODE} MB2-C00002 2026-07-20 로그 분석",
            locale="ko",
            metadata={"barcode": _BARCODE, "device_name": "MB2-C00001"},
        )
        result = route.handle(request)
        self.assertEqual(result.outcome, "denied")
        self.assertEqual(
            result.fallback_reason,
            "device_scope_mismatch",
        )
        loader.assert_not_called()
        composer.compose.assert_not_called()

    def test_session_validator_rejects_lost_failure_evidence(self) -> None:
        stall_entry = _session_entry(
            {
                "errorLineCount": 2,
                "videoStatus": "녹화 실패",
                "errorGroups": [
                    {
                        "component": "RecordingMonitor",
                        "signature": "Recording may be stalled",
                        "count": 2,
                    },
                    {
                        "component": "ffmpeg",
                        "signature": "killed with signal SIGTERM",
                        "count": 1,
                    },
                ],
            }
        )
        payload = _build_barcode_log_error_summary_session_payload(
            {
                "source": "box_db+s3",
                "request": {
                    "mode": "error",
                    "barcode": _BARCODE,
                    "date": "2026-07-20",
                },
            },
            stall_entry,
        )
        generic = (
            f"• 바코드: `{_BARCODE}`\n"
            "• 핵심 원인: app 오류\n"
            "• 영향: 확인 필요\n"
            "• 조치: 장비 확인"
        )
        grounded = (
            f"• 바코드: `{_BARCODE}`\n"
            "• 핵심 원인: ffmpeg stall과 캡처보드 이상으로 "
            "녹화 & 업로드 실패\n"
            "• 영향: DB 영상 기록 없음\n"
            "• 조치: 캡처보드와 영상 입력 확인"
        )

        self.assertTrue(
            _needs_barcode_log_error_summary_session_fallback(
                generic,
                payload,
            )
        )
        self.assertFalse(
            _needs_barcode_log_error_summary_session_fallback(
                grounded,
                payload,
            )
        )

        pre_stop_entry = _session_entry(
            {
                "preRecordingStopDetected": True,
                "preRecordingStopLabel": "모션 감지 단계에서 종료 스캔",
            }
        )
        pre_stop_payload = (
            _build_barcode_log_error_summary_session_payload(
                {
                    "source": "box_db+s3",
                    "request": {
                        "mode": "error",
                        "barcode": _BARCODE,
                        "date": "2026-07-20",
                    },
                },
                pre_stop_entry,
            )
        )
        self.assertTrue(
            _needs_barcode_log_error_summary_session_fallback(
                generic,
                pre_stop_payload,
            )
        )
        self.assertFalse(
            _needs_barcode_log_error_summary_session_fallback(
                grounded.replace(
                    "ffmpeg stall과 캡처보드 이상으로 "
                    "녹화 & 업로드 실패",
                    "본 녹화 시작 전 종료 스캔으로 녹화 취소",
                ),
                pre_stop_payload,
            )
        )


if __name__ == "__main__":
    unittest.main()
