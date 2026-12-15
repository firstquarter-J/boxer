from __future__ import annotations

import logging
import unittest
from unittest.mock import Mock, patch

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.recordings.context import RequestScopedRecordingsContext
from boxer_company.recordings.failure_route import RecordingFailureAssistantRoute

_BARCODE = "12345678910"


class RecordingFailureAssistantRouteTests(unittest.TestCase):
    @patch(
        "boxer_company.recordings.failure_route."
        "_narrow_recording_failure_analysis_evidence"
    )
    @patch(
        "boxer_company.recordings.failure_route."
        "_build_recording_failure_analysis_evidence",
        return_value={"request": {}, "records": [{}, {}]},
    )
    @patch(
        "boxer_company.recordings.failure_route."
        "_analyze_barcode_log_errors",
        return_value=("기존 분석", {"raw": True}),
    )
    def test_multiple_sessions_without_actor_selector_returns_needs_input(
        self,
        analyze_errors,
        build_evidence,
        narrow_evidence,
    ) -> None:
        def require_selector(payload, selector):
            self.assertIn("이전 녹화 실패 원인", selector)
            self.assertNotIn("세션 1", selector)
            return None, "세션이 여러 건이라 분석 대상을 지정해줘"

        narrow_evidence.side_effect = require_selector
        composer = Mock()
        recordings = RequestScopedRecordingsContext(
            barcode=_BARCODE,
            loader=Mock(return_value={"summary": {"recordingCount": 1}, "rows": [{"deviceSeq": 7}]}),
        )
        route = RecordingFailureAssistantRoute(
            recordings,
            get_s3_client=lambda: object(),
            composer=composer,
            s3_query_enabled=True,
            db_configured=True,
            logger=logging.getLogger(__name__),
        )
        entries = (
            {
                "kind": "message",
                "source": "slack",
                "author_id": "OTHER-ACTOR",
                "text": "세션 1",
            },
            {
                "kind": "message",
                "source": "slack",
                "author_id": "ACTOR-1",
                "text": "이전 녹화 실패 원인",
            },
        )

        request = CompanyAssistantRequest(
            request_id="REQ-FAILURE-1",
            tenant_id="TENANT-1",
            actor_id="ACTOR-1",
            channel="test",
            conversation_id="CONVERSATION-1",
            question=f"{_BARCODE} 2026-07-20 녹화 실패 원인 분석",
            locale="ko",
            context_entries=entries,
        )
        result = route.handle(request)
        self.assertIsNotNone(result)
        self.assertEqual(result.outcome, "needs_input")
        self.assertEqual(
            result.fallback_reason,
            "session_selector_required",
        )
        self.assertIn("분석 대상을 지정", result.messages[0].body)
        composer.compose.assert_not_called()


if __name__ == "__main__":
    unittest.main()
