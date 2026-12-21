import logging
import unittest
from typing import Any, Self
from unittest.mock import patch

from boxer_company_adapter_slack.hpa.routes import (
    HpaChangeRequest,
    HpaChangeRoutesConfig,
    HpaChangeRoutesContext,
    HpaChangeRoutesDeps,
    HpaChangeSubmissionResult,
    HpaChangeSubmissionStatus,
    _handle_hpa_change_request,
    _looks_like_hpa_change_request,
    _looks_like_hpa_clarification_followup,
)


class _FakeSlackClient:
    def __init__(
        self,
        pages: dict[str, dict[str, Any]] | None = None,
        *,
        permalinks: dict[str, str] | None = None,
        fetch_error: Exception | None = None,
    ) -> None:
        self.pages = pages or {
            "": {
                "messages": [
                    {
                        "ts": "1.0",
                        "user": "UJUSTIN",
                        "text": "HPA CR 반영 요청",
                    }
                ],
                "response_metadata": {"next_cursor": ""},
            }
        }
        self.permalinks = permalinks or {}
        self.fetch_error = fetch_error
        self.reply_calls: list[dict[str, Any]] = []
        self.permalink_calls: list[dict[str, str]] = []
        self.token = "xoxb-test-token"

    def conversations_replies(self, **kwargs) -> dict[str, Any]:
        self.reply_calls.append(kwargs)
        if self.fetch_error is not None:
            raise self.fetch_error
        return self.pages[str(kwargs.get("cursor") or "")]

    def chat_getPermalink(self, *, channel: str, message_ts: str) -> dict[str, str]:
        self.permalink_calls.append({"channel": channel, "message_ts": message_ts})
        if message_ts in self.permalinks:
            return {"permalink": self.permalinks[message_ts]}
        return {"permalink": f"https://workspace.slack.com/archives/{channel}/p{message_ts}"}


class _FakeDownloadResponse:
    def __init__(
        self,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        chunks: list[bytes] | None = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {"Content-Length": "3"}
        self._chunks = chunks or [b"abc"]

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def raise_for_status(self) -> None:
        return None

    def iter_content(self, *, chunk_size: int) -> list[bytes]:
        return self._chunks


def _payload() -> dict[str, Any]:
    return {
        "raw_text": "<@UBOXER> HPA CR 반영 요청",
        "text": "<@uboxer> hpa cr 반영 요청",
        "question": "HPA CR 반영 요청",
        "user_id": "UJUSTIN",
        "workspace_id": "TWORK",
        "channel_id": "CHPA",
        "current_ts": "2.0",
        "thread_ts": "1.0",
        "request_log": {},
    }


def _config(**overrides: Any) -> HpaChangeRoutesConfig:
    values: dict[str, Any] = {
        "enabled": True,
        "allowed_channel_ids": frozenset({"CHPA"}),
        "max_thread_chars": 60_000,
        "max_attachment_count": 3,
        "max_attachment_bytes": 100,
        "max_total_attachment_bytes": 180,
    }
    values.update(overrides)
    return HpaChangeRoutesConfig(**values)


def _context(
    client: _FakeSlackClient,
    replies: list[tuple[str, dict[str, Any]]],
    *,
    question: str = "HPA CR 반영 요청",
    payload: dict[str, Any] | None = None,
    user_id: str | None = "UJUSTIN",
    channel_id: str = "CHPA",
    current_ts: str = "2.0",
    thread_ts: str = "1.0",
    logger: logging.Logger | None = None,
) -> HpaChangeRoutesContext:
    actual_payload = payload or _payload()
    return HpaChangeRoutesContext(
        question=question,
        payload=actual_payload,  # type: ignore[arg-type]
        user_id=user_id,
        workspace_id="TWORK",
        channel_id=channel_id,
        current_ts=current_ts,
        thread_ts=thread_ts,
        reply=lambda text, **kwargs: replies.append((text, kwargs)),
        client=client,
        logger=logger or logging.getLogger(f"{__name__}.silent"),
    )


class HpaChangeRoutesTests(unittest.TestCase):
    def test_discussion_or_quoted_reply_cannot_open_or_resume_a_job(self) -> None:
        client = _FakeSlackClient()
        deps = HpaChangeRoutesDeps(
            submit_request=lambda _: self.fail("변경 접수 금지"),
            lookup_thread_job=lambda *_: self.fail("이전 작업 재개 금지"),
        )
        for question in (
            "CR PR 왜 실패했어?", "HPA 구현하지 마", "인용한 내용\n답변: 진행해",
            "요구사항 검토: 변경 요청 취소해줘!!", "답변: 진행하지 마", "답변: ...",
        ):
            context = _context(client, [], question=question)
            self.assertFalse(_handle_hpa_change_request(context, _config(), deps))
        self.assertFalse(client.reply_calls)
        self.assertTrue(_looks_like_hpa_change_request("요구사항 검토\n취소 버튼을 숨기지 마"))
        self.assertTrue(_looks_like_hpa_clarification_followup("답변: 아니요"))

    def test_thread_lookup_error_fails_closed_without_fresh_hpa_request(self) -> None:
        client = _FakeSlackClient()
        replies: list[tuple[str, dict[str, Any]]] = []
        submitted: list[HpaChangeRequest] = []

        handled = _handle_hpa_change_request(
            _context(client, replies, question="HPA 구현 진행해"),
            _config(),
            HpaChangeRoutesDeps(
                submit_request=lambda request: submitted.append(request),  # type: ignore[func-returns-value]
                lookup_thread_job=lambda *_args: (_ for _ in ()).throw(
                    RuntimeError("db unavailable")
                ),
            ),
        )

        self.assertTrue(handled)
        self.assertEqual(client.reply_calls, [])
        self.assertEqual(submitted, [])
        self.assertIn("조회 오류", replies[0][0])
        self.assertIn("새 작업으로 우회하지 않았어", replies[0][0])

    def test_direct_requirements_review_keeps_channel_allowlist(self) -> None:
        question = "요구사항 검토\n- Basic과 Bonus 발송 버튼 분리"
        client = _FakeSlackClient()
        replies: list[tuple[str, dict[str, Any]]] = []
        submitted: list[HpaChangeRequest] = []

        handled = _handle_hpa_change_request(
            _context(client, replies, question=question, channel_id="COTHER"),
            _config(),
            HpaChangeRoutesDeps(
                submit_request=lambda request: submitted.append(request)  # type: ignore[func-returns-value]
            ),
        )

        self.assertTrue(handled)
        self.assertIn("이 채널에서는", replies[0][0])
        self.assertEqual(client.reply_calls, [])
        self.assertEqual(submitted, [])

    def test_linked_reply_selects_only_that_message_and_keeps_command_thread(self) -> None:
        root_ts = "1720580000.000001"
        target_ts = "1720580000.000023"
        command_ts = "1800000000.000001"
        permalink = (
            "https://workspace.slack.com/archives/CSOURCE/p1720580000000023"
            "?thread_ts=1720580000.000001&cid=CSOURCE"
        )
        target_content = b"export const delivery = 'basic-only';\n"
        pages = {
            "": {
                "messages": [
                    {
                        "ts": root_ts,
                        "user": "UOTHER",
                        "text": "Bonus 프롬프트 변경 요청",
                        "files": [
                            {
                                "id": "F_ROOT",
                                "name": "root.ts",
                                "mimetype": "text/plain",
                                "size": 3,
                                "url_private": "https://files.slack.com/files-pri/F_ROOT",
                            }
                        ],
                    },
                    {
                        "ts": target_ts,
                        "thread_ts": root_ts,
                        "user": "U0629HDSJHG",
                        "text": "Basic만 발송할 수 있게 분리 요청",
                        "files": [
                            {
                                "id": "F_TARGET",
                                "name": "basic-only.ts",
                                "mimetype": "text/plain",
                                "size": len(target_content),
                                "url_private": "https://files.slack.com/files-pri/F_TARGET",
                            }
                        ],
                    },
                    {
                        "ts": "1720580000.000024",
                        "thread_ts": root_ts,
                        "user": "UOTHER",
                        "text": "Motion 변경 요청",
                    },
                ],
                "response_metadata": {"next_cursor": ""},
            }
        }
        client = _FakeSlackClient(
            pages,
            permalinks={target_ts: permalink},
        )
        replies: list[tuple[str, dict[str, Any]]] = []
        submitted: list[HpaChangeRequest] = []
        downloaded: list[str] = []

        def download_file(_client: Any, item: dict[str, Any], _limit: int) -> bytes:
            downloaded.append(str(item["name"]))
            return target_content

        handled = _handle_hpa_change_request(
            _context(
                client,
                replies,
                question=f"HPA 변경 요청 검토 이 댓글만 <{permalink}|저스틴 댓글>",
                user_id="U0629HDSJHG",
                channel_id="CHPA",
                current_ts=command_ts,
                thread_ts=command_ts,
            ),
            _config(
                allowed_channel_ids=frozenset({"CHPA", "CSOURCE"}),
            ),
            HpaChangeRoutesDeps(
                submit_request=lambda request: submitted.append(request)
                or HpaChangeSubmissionResult(
                    HpaChangeSubmissionStatus.ACCEPTED,
                    request_id="TASK-LINKED",
                ),
                download_file=download_file,
            ),
        )

        self.assertTrue(handled)
        self.assertEqual(len(submitted), 1)
        request = submitted[0]
        # 링크는 입력만 고르고 응답 목적지는 새로 멘션한 글의 thread로 유지한다.
        self.assertEqual(request.channel_id, "CHPA")
        self.assertEqual(request.thread_ts, command_ts)
        self.assertEqual(request.requester_user_id, "U0629HDSJHG")
        self.assertEqual(request.initiator_user_id, "U0629HDSJHG")
        self.assertEqual(request.source_channel_id, "CSOURCE")
        self.assertEqual(request.source_message_ts, target_ts)
        self.assertEqual(request.selection_mode, "linked_message")
        self.assertEqual(request.thread_url, permalink)
        self.assertIn("/archives/CHPA/", request.response_thread_url)
        self.assertIn("Basic만 발송", request.thread_text)
        self.assertNotIn("Bonus 프롬프트", request.thread_text)
        self.assertNotIn("Motion 변경", request.thread_text)
        self.assertEqual([item.name for item in request.attachments], ["basic-only.ts"])
        self.assertEqual(downloaded, ["basic-only.ts"])
        self.assertEqual(client.reply_calls[0]["channel"], "CSOURCE")
        self.assertEqual(client.reply_calls[0]["ts"], root_ts)
        self.assertEqual(
            client.permalink_calls,
            [
                {"channel": "CSOURCE", "message_ts": target_ts},
                {"channel": "CHPA", "message_ts": command_ts},
            ],
        )
        self.assertIn("선택 댓글 1개", replies[0][0])

    def test_linked_reply_rejects_unallowed_channel_before_fetch(self) -> None:
        permalink = "https://workspace.slack.com/archives/COTHER/p1720580000000023"
        client = _FakeSlackClient()
        replies: list[tuple[str, dict[str, Any]]] = []
        submitted: list[HpaChangeRequest] = []

        handled = _handle_hpa_change_request(
            _context(
                client,
                replies,
                question=f"HPA 변경 요청 검토 {permalink}",
                user_id="UHYUN",
            ),
            _config(),
            HpaChangeRoutesDeps(
                submit_request=lambda request: submitted.append(request)  # type: ignore[func-returns-value]
            ),
        )

        self.assertTrue(handled)
        self.assertIn("허용 채널이 아니야", replies[0][0])
        self.assertEqual(client.reply_calls, [])
        self.assertEqual(submitted, [])

    def test_linked_reply_rejects_different_human_actor(self) -> None:
        target_ts = "1720580000.000023"
        permalink = "https://workspace.slack.com/archives/CSOURCE/p1720580000000023"
        pages = {
            "": {
                "messages": [
                    {
                        "ts": target_ts,
                        "user": "UOTHER",
                        "text": "HPA 변경 요청",
                    }
                ],
                "response_metadata": {"next_cursor": ""},
            }
        }
        client = _FakeSlackClient(pages, permalinks={target_ts: permalink})
        replies: list[tuple[str, dict[str, Any]]] = []
        submitted: list[HpaChangeRequest] = []

        _handle_hpa_change_request(
            _context(
                client,
                replies,
                question=f"HPA 변경 요청 검토 {permalink}",
                user_id="UHYUN",
            ),
            _config(
                allowed_channel_ids=frozenset({"CHPA", "CSOURCE"}),
            ),
            HpaChangeRoutesDeps(
                submit_request=lambda request: submitted.append(request)  # type: ignore[func-returns-value]
            ),
        )

        self.assertIn("요청자 본인이 작성한 것만", replies[-1][0])
        self.assertEqual(submitted, [])

    def test_rejects_path_traversal_attachment(self) -> None:
        pages = {
            "": {
                "messages": [
                    {
                        "ts": "1.0",
                        "user": "UJUSTIN",
                        "text": "HPA 반영 요청",
                        "files": [
                            {
                                "id": "F_BAD",
                                "name": "../../secret.ts",
                                "size": 5,
                                "url_private": "https://files.slack.com/files-pri/F_BAD",
                            }
                        ],
                    }
                ],
                "response_metadata": {"next_cursor": ""},
            }
        }
        client = _FakeSlackClient(pages)
        replies: list[tuple[str, dict[str, Any]]] = []
        submitted: list[HpaChangeRequest] = []
        downloaded: list[bool] = []

        handled = _handle_hpa_change_request(
            _context(client, replies),
            _config(),
            HpaChangeRoutesDeps(
                submit_request=lambda request: submitted.append(request),  # type: ignore[func-returns-value]
                download_file=lambda *args: downloaded.append(True) or b"bad",
            ),
        )

        self.assertTrue(handled)
        self.assertIn("경로 문자가 포함", replies[0][0])
        self.assertEqual(downloaded, [])
        self.assertEqual(submitted, [])

    def test_fetch_and_submit_errors_do_not_log_request_or_file_content(self) -> None:
        logger = logging.getLogger(f"{__name__}.no_raw")
        logger.setLevel(logging.WARNING)
        secret = "VERY_SECRET_SOURCE_TEXT"

        with self.assertLogs(logger, level="WARNING") as captured:
            replies: list[tuple[str, dict[str, Any]]] = []
            _handle_hpa_change_request(
                _context(
                    _FakeSlackClient(fetch_error=RuntimeError(secret)),
                    replies,
                    question="HPA 변경 요청 검토하고 PR 만들어줘",
                    logger=logger,
                ),
                _config(),
                HpaChangeRoutesDeps(
                    submit_request=lambda request: HpaChangeSubmissionResult(
                        HpaChangeSubmissionStatus.ACCEPTED
                    )
                ),
            )
        self.assertNotIn(secret, "\n".join(captured.output))
        self.assertIn("history 권한", replies[0][0])

        with self.assertLogs(logger, level="WARNING") as captured:
            replies = []

            def fail_submit(_request: HpaChangeRequest) -> HpaChangeSubmissionResult:
                raise RuntimeError(secret)

            _handle_hpa_change_request(
                _context(_FakeSlackClient(), replies, logger=logger),
                _config(),
                HpaChangeRoutesDeps(submit_request=fail_submit),
            )
        self.assertNotIn(secret, "\n".join(captured.output))
        self.assertIn("작업 큐에 접수하지 못했어", replies[0][0])

    @patch("boxer_company_adapter_slack.hpa.routes.requests.get")
    def test_downloads_slack_file_without_forwarding_auth_on_redirect(
        self,
        get_request: Any,
    ) -> None:
        # Slack 파일 endpoint의 redirect도 허용 호스트 안에서만 따라가고 토큰은 첫 요청에만 보낸다.
        get_request.side_effect = [
            _FakeDownloadResponse(
                status_code=302,
                headers={"Location": "https://files-origin.slack.com/files-pri/F_TS/download"},
                chunks=[],
            ),
            _FakeDownloadResponse(),
        ]

        deps = HpaChangeRoutesDeps(
            submit_request=lambda request: HpaChangeSubmissionResult(HpaChangeSubmissionStatus.ACCEPTED),
        )
        content = deps.download_file(
            _FakeSlackClient(),
            {"url_private_download": "https://files.slack.com/files-pri/F_TS/download"},
            10,
        )

        self.assertEqual(content, b"abc")
        self.assertEqual(get_request.call_args_list[0].kwargs, {
            "headers": {"Authorization": "Bearer xoxb-test-token"},
            "stream": True,
            "timeout": 10,
            "allow_redirects": False,
        })
        self.assertEqual(get_request.call_args_list[1].kwargs, {
            "headers": {},
            "stream": True,
            "timeout": 10,
            "allow_redirects": False,
        })
        self.assertEqual(get_request.call_args_list[0].args, (
            "https://files.slack.com/files-pri/F_TS/download",
        ))
        self.assertEqual(get_request.call_args_list[1].args, (
            "https://files-origin.slack.com/files-pri/F_TS/download",
        ))


if __name__ == "__main__":
    unittest.main()
