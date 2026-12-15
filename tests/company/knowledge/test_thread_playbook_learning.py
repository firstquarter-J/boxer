import json
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from boxer_company.knowledge.thread_learning import (
    ThreadPlaybookDraft,
    ThreadPlaybookSaveResult,
    _build_slack_thread_source_key,
    _build_thread_source_index_line,
    _learn_slack_thread_playbook,
)


def _notion_text_block(
    block_id: str,
    block_type: str,
    text: str,
    *,
    created_time: str | None = None,
) -> dict[str, object]:
    block: dict[str, object] = {
        "id": block_id,
        "type": block_type,
        block_type: {"rich_text": [{"plain_text": text}]},
    }
    if created_time:
        block["created_time"] = created_time
    return block


class ThreadPlaybookLearningTests(unittest.TestCase):
    def test_company_notion_learning_does_not_fallback_to_personal_settings(self) -> None:
        kwargs = {
            "workspace_id": "W123",
            "channel_id": "C123",
            "thread_ts": "1.0",
            "claude_client": object(),
        }
        with (
            patch("boxer_company.knowledge.playbooks.cs.NOTION_TOKEN_COMPANY", ""),
            patch("boxer.core.settings.NOTION_TOKEN_PERSONAL", "personal-token"),
            patch("boxer_company.knowledge.thread_learning._generate_thread_playbook_draft") as generate_mock,
            patch("boxer_company.knowledge.thread_learning._notion_request") as notion_mock,
            self.assertRaises(RuntimeError),
        ):
            _learn_slack_thread_playbook(
                "스레드 본문",
                root_page_id="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                **kwargs,
            )
        generate_mock.assert_not_called()
        notion_mock.assert_not_called()

        with (
            patch("boxer_company.knowledge.playbooks.cs.NOTION_TOKEN_COMPANY", "company-token"),
            patch("boxer_company.knowledge.playbooks.cs.THREAD_PLAYBOOK_NOTION_ROOT_PAGE_ID", ""),
            # 공개 설정에서 제거된 구 개인 페이지 키가 주입돼도 회사
            # Notion root로 fallback하지 않는 호환 경계를 검증한다.
            patch(
                "boxer.core.settings.NOTION_TEST_PAGE_ID",
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                create=True,
            ),
            patch("boxer_company.knowledge.thread_learning._generate_thread_playbook_draft") as generate_mock,
            patch("boxer_company.knowledge.thread_learning._notion_request") as notion_mock,
            self.assertRaises(RuntimeError),
        ):
            _learn_slack_thread_playbook("스레드 본문", **kwargs)
        generate_mock.assert_not_called()
        notion_mock.assert_not_called()

    def test_retry_repairs_rag_index_after_partial_failure(self) -> None:
        root_page_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        created_page_id = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        source_key = _build_slack_thread_source_key("W123", "C123", "1.0")
        root_blocks: list[dict[str, object]] = []
        calls = {"page": 0, "reserve": 0, "finalize": 0, "rag": 0, "block": 0}
        draft = ThreadPlaybookDraft(
            title="자동 녹화 플레이북",
            symptom="자동 녹화",
            cause="설정 기준",
            answer_template="설정 기준으로 동작해.",
            checks=["설정 확인"],
            keywords=["자동 녹화"],
            source_notes=["확정 답변"],
        )

        def append_payload_blocks(payload: dict[str, object]) -> list[dict[str, object]]:
            created_blocks: list[dict[str, object]] = []
            for child in payload.get("children", []):  # type: ignore[union-attr]
                block = dict(child)
                block_type = str(block["type"])
                rich_text = block[block_type]["rich_text"]  # type: ignore[index]
                text = "".join(str(part.get("text", {}).get("content") or "") for part in rich_text)
                calls["block"] += 1
                stored_block = _notion_text_block(f"{calls['block']:032x}", block_type, text)
                root_blocks.append(stored_block)
                created_blocks.append(stored_block)
            return created_blocks

        def fake_notion_request(path: str, *, method: str = "GET", payload=None, token=None):
            self.assertEqual(token, "company-token")
            if path == "/pages":
                calls["page"] += 1
                root_blocks.append(
                    {
                        "id": created_page_id,
                        "type": "child_page",
                        "child_page": {"title": draft.title},
                    }
                )
                return {"id": created_page_id, "url": "https://notion.example/playbook"}

            if path != f"/blocks/{root_page_id}/children":
                block_id = path.rsplit("/", 1)[-1]
                if method == "DELETE":
                    root_blocks[:] = [block for block in root_blocks if block.get("id") != block_id]
                    return {}
                if method == "GET":
                    return next(block for block in root_blocks if block.get("id") == block_id)
                rich_text = (payload or {}).get("bulleted_list_item", {}).get("rich_text", [])
                text = "".join(str(part.get("text", {}).get("content") or "") for part in rich_text)
                for index, block in enumerate(root_blocks):
                    if block.get("id") == block_id:
                        root_blocks[index] = _notion_text_block(block_id, "bulleted_list_item", text)
                        break
                if "source_key=" in text and "page_id=" in text:
                    calls["finalize"] += 1
                return {}

            children = list((payload or {}).get("children") or [])
            rendered = json.dumps(children, ensure_ascii=False)
            if "status=pending" in rendered:
                calls["reserve"] += 1
            elif "page_id=" in rendered:
                calls["rag"] += 1
                if calls["rag"] == 1:
                    raise RuntimeError("RAG index write failed")
            return {"results": append_payload_blocks(payload or {})}

        def fake_fetch(*args, **kwargs):
            self.assertEqual(kwargs.get("token"), "company-token")
            self.assertEqual(kwargs.get("max_blocks"), 0)
            return list(root_blocks)

        with (
            patch("boxer_company.knowledge.thread_learning._is_company_notion_configured", return_value=True),
            patch("boxer_company.knowledge.thread_learning._company_notion_token", return_value="company-token"),
            patch("boxer_company.knowledge.thread_learning._fetch_all_notion_blocks", side_effect=fake_fetch),
            patch("boxer_company.knowledge.thread_learning._notion_request", side_effect=fake_notion_request),
            patch("boxer_company.knowledge.thread_learning._generate_thread_playbook_draft", return_value=draft) as generate_mock,
            patch(
                "boxer_company.knowledge.thread_learning._load_notion_page_content_cached",
                return_value={
                    "title": draft.title,
                    "url": "https://notion.example/playbook",
                    "lines": [
                        "관련 키워드",
                        "자동 녹화",
                        "출처",
                        f"- Slack source key: {source_key}",
                    ],
                },
            ),
            patch("boxer_company.knowledge.thread_learning._invalidate_notion_playbook_cache"),
        ):
            with self.assertRaisesRegex(RuntimeError, "RAG index write failed"):
                _learn_slack_thread_playbook(
                    "스레드 본문",
                    workspace_id="W123",
                    channel_id="C123",
                    thread_ts="1.0",
                    root_page_id=root_page_id,
                    claude_client=object(),
                )

            result = _learn_slack_thread_playbook(
                "스레드 본문",
                workspace_id="W123",
                channel_id="C123",
                thread_ts="1.0",
                root_page_id=root_page_id,
                claude_client=object(),
            )

        self.assertFalse(result.created)
        self.assertEqual(result.page_id, created_page_id)
        self.assertEqual(calls["page"], 1)
        self.assertEqual(calls["reserve"], 1)
        self.assertEqual(calls["finalize"], 1)
        self.assertEqual(calls["rag"], 2)
        generate_mock.assert_called_once()

    def test_concurrent_learning_creates_one_page_per_source_key(self) -> None:
        page_id = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
        state: dict[str, str] = {}
        state_lock = threading.Lock()
        start_barrier = threading.Barrier(2)
        calls = {"generate": 0, "save": 0}
        draft = ThreadPlaybookDraft("제목", "증상", "원인", "답변", [], ["키워드"], [])

        def fake_root_blocks(*args, **kwargs):
            with state_lock:
                existing_page_id = state.get("page_id")
            blocks = [
                _notion_text_block("1" * 32, "heading_2", "Slack 스레드 소스 인덱스"),
                _notion_text_block(
                    "2" * 32,
                    "bulleted_list_item",
                    "migration=slack-permalink:v1 | status=complete",
                ),
            ]
            if existing_page_id:
                source_key = _build_slack_thread_source_key("W123", "C123", "1.0")
                blocks.insert(
                    1,
                    _notion_text_block(
                        "3" * 32,
                        "bulleted_list_item",
                        _build_thread_source_index_line(source_key, page_id=existing_page_id),
                    ),
                )
            return blocks

        def fake_generate(*args, **kwargs):
            calls["generate"] += 1
            time.sleep(0.05)
            return draft

        def fake_save(*args, **kwargs):
            calls["save"] += 1
            with state_lock:
                state["page_id"] = page_id
            return ThreadPlaybookSaveResult(
                "제목",
                page_id,
                "https://notion.example/page",
                ["키워드"],
            )

        def run_learning() -> ThreadPlaybookSaveResult:
            start_barrier.wait()
            return _learn_slack_thread_playbook(
                "스레드 본문",
                workspace_id="W123",
                channel_id="C123",
                thread_ts="1.0",
                root_page_id="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                claude_client=object(),
            )

        with (
            patch("boxer_company.knowledge.thread_learning._is_company_notion_configured", return_value=True),
            patch(
                "boxer_company.knowledge.thread_learning._ensure_legacy_thread_sources_migrated",
                side_effect=fake_root_blocks,
            ),
            patch(
                "boxer_company.knowledge.thread_learning._load_company_root_blocks",
                side_effect=fake_root_blocks,
            ),
            patch(
                "boxer_company.knowledge.thread_learning._reserve_thread_source_index_entry",
                return_value="4" * 32,
            ),
            patch("boxer_company.knowledge.thread_learning._refresh_thread_source_reservation"),
            patch("boxer_company.knowledge.thread_learning._find_page_with_source_key") as find_page_mock,
            patch("boxer_company.knowledge.thread_learning._generate_thread_playbook_draft", side_effect=fake_generate),
            patch("boxer_company.knowledge.thread_learning._save_thread_playbook_to_notion", side_effect=fake_save),
            patch(
                "boxer_company.knowledge.thread_learning._build_existing_thread_playbook_result",
                return_value=ThreadPlaybookSaveResult(
                    "제목",
                    page_id,
                    "https://notion.example/page",
                    ["키워드"],
                    created=False,
                ),
            ),
            ThreadPoolExecutor(max_workers=2) as executor,
        ):
            results = list(executor.map(lambda _: run_learning(), range(2)))

        self.assertEqual(calls, {"generate": 1, "save": 1})
        find_page_mock.assert_not_called()
        self.assertEqual({result.page_id for result in results}, {page_id})
        self.assertEqual(sorted(result.created for result in results), [False, True])


if __name__ == "__main__":
    unittest.main()
