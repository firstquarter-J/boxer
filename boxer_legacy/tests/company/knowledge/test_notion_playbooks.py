import unittest
from unittest.mock import patch

from boxer_company.knowledge.playbooks import (
    _NOTION_INDEX_CACHE,
    _invalidate_notion_playbook_cache,
    _load_notion_rag_index,
    _select_notion_references,
)


def _notion_text_block(block_id: str, block_type: str, text: str) -> dict[str, object]:
    return {
        "id": block_id,
        "type": block_type,
        block_type: {"rich_text": [{"plain_text": text}]},
    }


class NotionPlaybooksTests(unittest.TestCase):
    def test_product_question_prefers_matching_page_over_index_and_process_guide(self) -> None:
        # 같은 제품명이 포함돼도 질문의 말투만으로 다른 문서를 우선하지 않는다.
        index = [
            {"pageId": "b" * 32, "title": "마미박스 프로세스 순서"},
            {"pageId": "c" * 32, "title": "마미박스"},
        ]
        with (
            patch("boxer_company.knowledge.playbooks.cs.NOTION_TOKEN_COMPANY", "company"),
            patch("boxer_company.knowledge.playbooks._load_notion_rag_index", return_value=index),
            patch("boxer_company.knowledge.playbooks._load_notion_page_content_cached", return_value={}) as page,
        ):
            references = _select_notion_references("마미박스는 뭐야", root_page_id="a" * 32, max_results=1)

        self.assertEqual([ref["title"] for ref in references], ["마미박스"])
        page.assert_called_once_with("c" * 32, token="company")

    def test_company_notion_lookup_does_not_fallback_to_personal_settings(self) -> None:
        with (
            patch("boxer_company.knowledge.playbooks.cs.NOTION_TOKEN_COMPANY", ""),
            patch("boxer_company.knowledge.playbooks.cs.THREAD_PLAYBOOK_NOTION_ROOT_PAGE_ID", "a" * 32),
            patch("boxer.core.settings.NOTION_TOKEN_PERSONAL", "personal-token"),
            patch("boxer_company.knowledge.playbooks._fetch_all_notion_blocks") as fetch_mock,
        ):
            references = _select_notion_references("마미박스 녹화 프로세스 설명해줘")

        self.assertTrue(references)
        self.assertEqual(references[0]["title"], "마미박스 프로세스 순서")
        fetch_mock.assert_not_called()

    def test_rag_index_cache_is_separated_and_invalidated_by_token(self) -> None:
        root_page_id = "a" * 32
        fetch_tokens: list[str | None] = []
        _NOTION_INDEX_CACHE.clear()

        def fake_fetch(page_id: str, *, token=None, max_blocks=None):
            fetch_tokens.append(token)
            learned_page_id = "b" * 32 if token == "token-A" else "c" * 32
            title = "A 문서" if token == "token-A" else "B 문서"
            return [
                _notion_text_block("1" * 32, "heading_2", "RAG 인덱스"),
                _notion_text_block(
                    "2" * 32,
                    "bulleted_list_item",
                    f"page_id={learned_page_id} | section=가이드 | kind=guide | priority=high | "
                    f"title={title} | keywords=테스트",
                ),
            ]

        with (
            patch("boxer_company.knowledge.playbooks._fetch_all_notion_blocks", side_effect=fake_fetch),
            patch("boxer_company.knowledge.playbooks._invalidate_notion_page_cache"),
        ):
            token_a_first = _load_notion_rag_index(root_page_id, token="token-A")
            token_b_first = _load_notion_rag_index(root_page_id, token="token-B")
            token_a_second = _load_notion_rag_index(root_page_id, token="token-A")
            _invalidate_notion_playbook_cache(root_page_id, token="token-A")
            token_b_second = _load_notion_rag_index(root_page_id, token="token-B")
            token_a_after_invalidation = _load_notion_rag_index(root_page_id, token="token-A")

        self.assertEqual(token_a_first, token_a_second)
        self.assertEqual(token_b_first, token_b_second)
        self.assertNotEqual(token_a_first, token_b_first)
        self.assertEqual(token_a_first, token_a_after_invalidation)
        self.assertEqual(fetch_tokens, ["token-A", "token-B", "token-A"])
        self.assertFalse(any("token-A" in cache_key or "token-B" in cache_key for cache_key in _NOTION_INDEX_CACHE))
        _NOTION_INDEX_CACHE.clear()


if __name__ == "__main__":
    unittest.main()
