import unittest
from datetime import date, datetime
from unittest.mock import patch

from boxer_company.recordings.barcode_log import (
    _analyze_barcode_log_errors,
    _analyze_barcode_log_phase1_window,
    _analyze_barcode_log_scan_events,
    _append_session_card,
    _build_session_card_context,
    _build_session_recording_result_text,
    _extract_motion_events_with_line_no,
    _extract_scan_events_with_line_no,
    _is_normal_video_status,
    _match_recordings_rows_to_sessions,
)


class BarcodeLogVideoStatusTests(unittest.TestCase):
    def test_free_barcode_blocked_scan_is_reported_as_scan_only(self) -> None:
        # 무료 바코드 차단은 Scanned 로그가 있어도 녹화 세션으로 만들면 안 된다.
        source_lines = [
            "2026-06-22_16:34:26.585 [app] info: Scanned : 43078716167",
            "2026-06-22_16:34:26.595 [BarcodeManager] info: Free barcode detected: 43078716167. Blocking recording.",
            "2026-06-22_16:34:26.596 [app] info: Barcode validation result: barcode=43078716167, result=FREE",
            "2026-06-22_16:34:26.596 [app] info: Free Barcode: 43078716167",
        ]

        with patch(
            "boxer_company.recordings.barcode_log._fetch_s3_device_log_lines",
            return_value={
                "found": True,
                "lines": source_lines,
                "key": "MB2-C00375/log-2026-06-22.log",
                "content_length": 1234,
            },
        ):
            result_text, payload = _analyze_barcode_log_scan_events(
                None,
                "43078716167",
                "2026-06-22",
                recordings_context=None,
                device_contexts=[
                    {
                        "deviceName": "MB2-C00375",
                        "hospitalName": "에덴메디여성병원(수원)",
                        "roomName": "입체초음파",
                    }
                ],
                # 장비 SSH lifecycle 보강은 이제 명시적으로만 연다.
                include_live_enrichment=True,
            )

        self.assertIn("바코드 스캔은 확인됐지만 녹화 세션은 생성되지 않았어", result_text)
        self.assertIn("무료 바코드로 검증되어 장비가 녹화를 차단했어", result_text)
        self.assertIn("result=FREE", result_text)
        self.assertEqual(payload["summary"]["sessionCount"], 0)
        self.assertEqual(payload["summary"]["scanEventCount"], 1)
        self.assertTrue(payload["records"][0]["scanOnly"])

    def test_post_stop_app_restart_without_upload_marks_zero_byte_suspicion(self) -> None:
        # 세션 종료 스캔 뒤 파일 마무리 전에 앱이 내려가면 0바이트/미완성 파일 가능성을 드러낸다.
        source_lines = [
            "[12:20:29] Scanned : 33682817209",
            "[12:20:32] addRecording(en3xakpqa0ppx56v)",
            "[12:22:13] motion detection passed",
            "[12:22:16] Started recording : en3xakpqa0ppx56v | 33682817209 ||| segment : 0",
            "[12:22:16] Spawned RECORDING ffmpeg with command : ffmpeg /home/mommytalk/AppData/Videos/en3xakpqa0ppx56v.mp4",
            "[12:24:22] Scanned : C_STOPSESS",
            "[12:24:24] Stopping recording...",
            "[12:27:59] SIGINT received App Exiting. code : SIGINT : app cleanup, sending log",
            "[12:28:04] cleanup finished, sending SIGTERM...",
            "[12:30:40] Initializing Mommybox - MB2-C01040",
            "[12:30:45] Checking for available uploads after endpoint connection...",
            "[12:30:45] Check upload available recording",
            "[12:30:45] Uploadable Recording: none",
        ]
        scan_events = _extract_scan_events_with_line_no(source_lines)
        motion_events = _extract_motion_events_with_line_no(source_lines)
        session = {
            "start_line_no": 1,
            "start_time_label": "12:20:29",
            "stop_line_no": 6,
            "stop_time_label": "12:24:22",
            "stop_token": "C_STOPSESS",
            "end_line_no": len(source_lines),
        }

        result, _, post_stop_context = _build_session_recording_result_text(
            source_lines,
            session,
            [],
            [],
            scan_events,
            recordings_on_date_count=0,
            session_motion_events=motion_events,
            session_recordings_rows=[],
        )

        self.assertIn("녹화 & 업로드 실패로 판단", result)
        self.assertIn("세션 종료 스캔 후 녹화 파일 마무리·업로드 처리 전 앱 종료/재시작", result)
        self.assertIn("본 mp4 미완성·0바이트 가능성", result)
        self.assertIn("재시작 후 업로드 대상 없음", result)
        self.assertFalse(_is_normal_video_status(result))
        self.assertEqual(post_stop_context["severity"], "high")
        self.assertIn("recording_interrupted_before_upload", post_stop_context["tags"])
        self.assertIn("post_restart_upload_none", post_stop_context["tags"])

        context = _build_session_card_context(
            source_lines,
            session,
            motion_events,
            [],
            [],
            scan_events,
            recordings_on_date_count=0,
            session_recordings_rows=[],
        )

        self.assertIn("세션 종료 스캔 후 녹화 파일 마무리·업로드 처리 전 앱 종료/재시작", context["anomalyText"])
        self.assertIn("본 mp4 미완성·0바이트 가능성", context["anomalyText"])
        self.assertIn("재시작 후 업로드 대상 없음", context["anomalyText"])

        card_lines: list[str] = []
        _append_session_card(
            card_lines,
            index=1,
            source_lines=source_lines,
            session=session,
            session_scan_events=scan_events,
            session_motion_events=motion_events,
            session_restart_events=[],
            session_error_lines=[],
            diagnostic_scan_events=scan_events,
            recordings_on_date_count=0,
            session_recordings_rows=[],
        )
        rendered_card = "\n".join(card_lines)

        self.assertIn("• 종료 방식: 앱 종료 신호(SIGINT, 앱 크래시 아님, 원인은 OS 로그 필요)", rendered_card)
        self.assertIn("• scanned 이벤트: *2건* (종료 원인 *1건* 함께 표시)", rendered_card)
        self.assertIn("12:27:59  종료 원인: 앱 종료 신호(SIGINT, 앱 크래시 아님)", rendered_card)
        self.assertIn("OS 종료 방식 확인 필요", rendered_card)
        self.assertNotIn("12:28:04  앱 종료 완료(SIGTERM)", rendered_card)
        self.assertNotIn("12:30:40  앱 재시작 감지", rendered_card)
        self.assertNotIn("12:30:45  업로드 대상 없음", rendered_card)

    def test_read_only_log_analyzers_never_fetch_device_lifecycle(
        self,
    ) -> None:
        source_lines = [
            "[12:20:29] Scanned : 33682817209",
            "[12:24:22] Scanned : C_STOPSESS",
            "[12:27:59] SIGINT received App Exiting. code : SIGINT",
        ]
        device_contexts = [
            {
                "deviceName": "MB2-C01040",
                "hospitalName": "미즈맘의원(당진)",
                "roomName": "1진료실",
            }
        ]
        recordings_context = {
            "summary": {"recordingCount": 1},
            "rows": [],
        }
        with (
            patch(
                "boxer_company.recordings.barcode_log._fetch_s3_device_log_lines",
                return_value={
                    "found": True,
                    "lines": source_lines,
                    "key": "MB2-C01040/log-2026-05-26.log",
                    "content_length": 1234,
                },
            ),
            patch(
                "boxer_company.recordings.barcode_log._fetch_device_os_lifecycle_events_for_sessions"
            ) as fetch_os_events,
            patch(
                "boxer_company.recordings.barcode_log._extract_phase1_date_window",
                return_value=(date(2026, 5, 26), date(2026, 5, 26)),
            ),
            patch(
                "boxer_company.recordings.barcode_log._lookup_device_contexts_by_barcode",
                return_value=device_contexts,
            ),
            patch(
                "boxer_company.recordings.barcode_log._merge_device_contexts_with_recordings_hospital_scope",
                return_value=(device_contexts, False),
            ),
            patch(
                "boxer_company.recordings.barcode_log._load_recordings_rows_on_date_by_barcode",
                return_value=[],
            ),
        ):
            _analyze_barcode_log_phase1_window(
                None,
                "33682817209",
                recordings_context,
                1,
                include_live_enrichment=False,
            )
            _analyze_barcode_log_scan_events(
                None,
                "33682817209",
                "2026-05-26",
                recordings_context=recordings_context,
                device_contexts=device_contexts,
                include_live_enrichment=False,
            )
            _analyze_barcode_log_errors(
                None,
                "33682817209",
                "2026-05-26",
                recordings_context=recordings_context,
                device_contexts=device_contexts,
                include_live_enrichment=False,
            )

        fetch_os_events.assert_not_called()

    def test_stop_scan_during_motion_stage_is_failure_even_with_db_row(self) -> None:
        source_lines = [
            "[09:37:58] Scanned : 87752940438",
            "[09:37:59] motion detection process initiated successfully",
            "[09:38:02] Scanned : C_STOPSESS",
            "[09:38:02] Stopping motion detection. Motion detected: false, Error: false",
        ]
        scan_events = _extract_scan_events_with_line_no(source_lines)
        motion_events = _extract_motion_events_with_line_no(source_lines)
        session = {
            "start_line_no": 1,
            "start_time_label": "09:37:58",
            "stop_line_no": 3,
            "stop_time_label": "09:38:02",
            "stop_token": "C_STOPSESS",
            "end_line_no": 4,
        }

        result, _, _ = _build_session_recording_result_text(
            source_lines,
            session,
            [],
            [],
            scan_events,
            recordings_on_date_count=1,
            session_motion_events=motion_events,
        )

        self.assertIn("정상 녹화 실패로 판단", result)
        self.assertIn("모션 감지 단계에서 종료 스캔", result)
        self.assertFalse(_is_normal_video_status(result))

        context = _build_session_card_context(
            source_lines,
            session,
            motion_events,
            [],
            [],
            scan_events,
            recordings_on_date_count=1,
        )

        self.assertTrue(context["preRecordingStopDetected"])
        self.assertEqual(context["preRecordingStopLabel"], "모션 감지 단계에서 종료 스캔")
        self.assertEqual(context["terminationStatus"], "녹화 취소 (모션 감지 단계에서 `C_STOPSESS` 확인)")
        self.assertIn("모션 감지 단계에서 종료 스캔", context["anomalyText"])

    def test_recordings_rows_are_matched_to_the_closest_session(self) -> None:
        source_lines = [
            "[14:02:35] Scanned : 23318551080",
            "[14:02:37] motion detection process initiated successfully",
            "[14:06:51] Scanned : C_STOPSESS",
            "[14:06:52] Stopping motion detection. Motion detected: false, Error: false",
            "[14:06:53] Scanned : 23318551080",
            "[14:06:54] motion detection process initiated successfully",
            "[14:21:30] Scanned : C_STOPSESS",
            "[14:21:30] Stopping motion detection. Motion detected: false, Error: false",
            "[14:22:12] Scanned : 23318551080",
            "[14:22:14] motion detection process initiated successfully",
            "[14:22:40] motion detection passed",
            "[14:33:03] Scanned : C_STOPSESS",
        ]
        sessions = [
            {
                "start_line_no": 1,
                "start_time_label": "14:02:35",
                "stop_line_no": 3,
                "stop_time_label": "14:06:51",
                "stop_token": "C_STOPSESS",
                "end_line_no": 4,
            },
            {
                "start_line_no": 5,
                "start_time_label": "14:06:53",
                "stop_line_no": 7,
                "stop_time_label": "14:21:30",
                "stop_token": "C_STOPSESS",
                "end_line_no": 8,
            },
            {
                "start_line_no": 9,
                "start_time_label": "14:22:12",
                "stop_line_no": 12,
                "stop_time_label": "14:33:03",
                "stop_token": "C_STOPSESS",
                "end_line_no": 12,
            },
        ]
        recordings_rows = [
            {
                "createdAt": datetime(2026, 4, 7, 5, 6, 53),
                "recordedAt": datetime(2026, 4, 7, 5, 21, 30),
                "videoLength": 0,
            },
            {
                "createdAt": datetime(2026, 4, 7, 5, 22, 40),
                "recordedAt": datetime(2026, 4, 7, 5, 33, 3),
                "videoLength": 622,
            },
        ]

        matched_rows = _match_recordings_rows_to_sessions(
            source_lines,
            sessions,
            recordings_rows,
        )

        self.assertEqual(len(matched_rows[1]), 0)
        self.assertEqual(len(matched_rows[2]), 1)
        self.assertEqual(len(matched_rows[3]), 1)


if __name__ == "__main__":
    unittest.main()
