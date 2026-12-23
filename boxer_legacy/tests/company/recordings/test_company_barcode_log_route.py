import logging
import unittest
from unittest.mock import Mock, patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings.barcode_log_route import BarcodeLogAssistantRoute
from boxer_company.recordings.context import RequestScopedRecordingsContext

_BARCODE = "12345678910"


class BarcodeLogAssistantRouteTests(unittest.TestCase):
    def test_mismatched_device_scope_is_denied_before_lookup(self) -> None:
        loader = Mock()
        route = BarcodeLogAssistantRoute(
            RequestScopedRecordingsContext(barcode=_BARCODE, loader=loader),
            lambda: "S3-CLIENT",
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

    def test_partial_delivery_keeps_session_causes_without_repeating_timeline(self) -> None:
        # 이전 호출 방식도 본문은 한 번만 전달하고 세션별 근거는 확정된 판정으로 표시한다.
        route = BarcodeLogAssistantRoute(
            RequestScopedRecordingsContext(barcode=_BARCODE, loader=Mock()),
            lambda: "S3-CLIENT",
            s3_query_enabled=lambda: True,
            db_configured=lambda: True,
        )
        request = CompanyAssistantRequest(
            request_id="REQ-BARCODE-LOG", tenant_id="TENANT-1", actor_id="ACTOR-1",
            channel="test", conversation_id="CONVERSATION-1", locale="ko",
            question=f"{_BARCODE} 2026-07-20 로그 분석",
        )
        payload = {
            "request": {"barcode": _BARCODE},
            "summary": {"errorLineCount": 3, "abnormalSessionCount": 1},
            "records": [{
                # 같은 날 다른 영상 한 건이 있어도 첫 세션의 DB 영상은 0건이다.
                "recordingsOnDateCount": 1,
                "sessions": {"sessionCount": 3, "abnormalCount": 1},
                "sessionDetails": [
                    {
                        "index": 1, "normalClosed": True, "errorLineCount": 2, "sessionRecordingsCount": 0,
                        "errorGroups": [
                            {"component": "RecordingMonitor", "signature": "Recording may be stalled"},
                            {"component": "ffmpeg", "signature": "killed with signal SIGTERM"},
                        ],
                    },
                    {"index": 2, "normalClosed": False, "preRecordingStopDetected": True},
                    {
                        "index": 3, "normalClosed": True, "errorLineCount": 1,
                        "sessionRecordingsCount": None, "recordingsMatchAmbiguous": True,
                    },
                ],
            }],
        }
        delivered = []
        with patch.object(route, "_analyze", return_value=("원본 타임라인", payload)) as analyze:
            result = route.handle_with_progress(request, delivered.append)
        analyze.assert_called_once()
        self.assertEqual([r.messages[0].body for r in delivered], ["원본 타임라인"])
        self.assertEqual(len(result.messages), 1)
        summary = result.messages[0].body
        self.assertIn("녹화 & 업로드 실패", summary)
        self.assertIn("캡처보드", summary)
        self.assertIn("녹화 취소", summary)
        self.assertIn("DB 영상을 특정할 수 없어", summary)
        self.assertNotIn("원본 타임라인", summary)
        self.assertFalse(result.used_llm)


if __name__ == "__main__":
    unittest.main()
