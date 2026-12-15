import unittest
from unittest.mock import patch

from boxer_company.config import settings as cs
from boxer_company.knowledge.workspace_search import (
    _CONTENT_CACHE,
    _PARENT_CACHE,
    _load_company_notion_page_lines,
    _search_company_notion,
)

_ROOT_ID = "11111111111111111111111111111111"
_COLUMN_ID = "22222222222222222222222222222222"
_COLUMN_LIST_ID = "33333333333333333333333333333333"
_COMMERCE_PAGE_ID = "44444444444444444444444444444444"
_OUTSIDE_PAGE_ID = "55555555555555555555555555555555"
_UNRELATED_PAGE_ID = "88888888888888888888888888888888"
_ARCHIVED_PAGE_ID = "99999999999999999999999999999999"
_TOGGLE_BLOCK_ID = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
_CHILD_PAGE_BLOCK_ID = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"


def _page_result(object_id: str, title: str, parent: dict[str, str]) -> dict[str, object]:
    return {
        "object": "page",
        "id": object_id,
        "url": f"https://app.notion.com/p/{object_id}",
        "last_edited_time": "2026-07-16T05:33:00.000Z",
        "parent": parent,
        "properties": {
            "title": {
                "type": "title",
                "title": [{"plain_text": title}],
            }
        },
    }


def _text_block(
    block_id: str,
    text: str,
    *,
    block_type: str = "paragraph",
    has_children: bool = False,
) -> dict[str, object]:
    payload: dict[str, object]
    if block_type == "child_page":
        payload = {"title": text}
    else:
        payload = {"rich_text": [{"plain_text": text}]}
    return {
        "object": "block",
        "id": block_id,
        "type": block_type,
        block_type: payload,
        "has_children": has_children,
    }


class CompanyNotionSearchTests(unittest.TestCase):
    def setUp(self) -> None:
        _PARENT_CACHE.clear()

    def test_search_keeps_only_work_board_descendants(self) -> None:
        calls: list[tuple[str, str, dict[str, object] | None, str | None]] = []

        def fake_request(
            path: str,
            *,
            method: str = "GET",
            payload: dict[str, object] | None = None,
            token: str | None = None,
        ) -> dict[str, object]:
            calls.append((path, method, payload, token))
            if path == "/search":
                archived_page = _page_result(
                    _ARCHIVED_PAGE_ID,
                    "Commerce Archive",
                    {"type": "block_id", "block_id": _COLUMN_ID},
                )
                archived_page["archived"] = True
                return {
                    "results": [
                        _page_result(
                            _COMMERCE_PAGE_ID,
                            "Commerce",
                            {"type": "block_id", "block_id": _COLUMN_ID},
                        ),
                        _page_result(
                            _OUTSIDE_PAGE_ID,
                            "Commerce Private",
                            {"type": "workspace", "workspace": True},
                        ),
                        _page_result(
                            _UNRELATED_PAGE_ID,
                            "Product Weekly",
                            {"type": "block_id", "block_id": _COLUMN_ID},
                        ),
                        archived_page,
                    ]
                }
            if path == f"/blocks/{_COLUMN_ID}":
                return {"parent": {"type": "block_id", "block_id": _COLUMN_LIST_ID}}
            if path == f"/blocks/{_COLUMN_LIST_ID}":
                return {"parent": {"type": "page_id", "page_id": _ROOT_ID}}
            raise AssertionError(f"unexpected path: {path}")

        with (
            patch("boxer_company.knowledge.workspace_search._notion_request", side_effect=fake_request),
            patch.object(cs, "COMPANY_NOTION_SEARCH_PARENT_MAX_DEPTH", 8),
        ):
            results = _search_company_notion(
                "Commerce",
                root_page_id=_ROOT_ID,
                token="company-token",
                max_results=5,
                max_candidates=7,
            )

        self.assertEqual([result.title for result in results], ["Commerce"])
        self.assertEqual(calls[0][0:2], ("/search", "POST"))
        self.assertEqual(calls[0][2], {"query": "Commerce", "page_size": 7})
        self.assertTrue(all(call[3] == "company-token" for call in calls))


class CompanyNotionContentTests(unittest.TestCase):
    def setUp(self) -> None:
        _CONTENT_CACHE.clear()

    def test_page_lines_follow_nested_blocks_and_pagination_without_crossing_child_page(self) -> None:
        calls: list[tuple[str, str | None, int, str | None]] = []

        def fake_fetch_children(
            block_id: str,
            *,
            start_cursor: str | None = None,
            page_size: int = 100,
            token: str | None = None,
        ) -> dict[str, object]:
            calls.append((block_id, start_cursor, page_size, token))
            if block_id == _COMMERCE_PAGE_ID and start_cursor is None:
                return {
                    "results": [
                        _text_block("cccccccccccccccccccccccccccccccc", "페이지 개요"),
                        _text_block(
                            _TOGGLE_BLOCK_ID,
                            "영업 목표",
                            block_type="toggle",
                            has_children=True,
                        ),
                        _text_block(
                            _CHILD_PAGE_BLOCK_ID,
                            "별도 하위 페이지",
                            block_type="child_page",
                            has_children=True,
                        ),
                    ],
                    "has_more": True,
                    "next_cursor": "cursor-2",
                }
            if block_id == _TOGGLE_BLOCK_ID:
                return {
                    "results": [
                        _text_block(
                            "dddddddddddddddddddddddddddddddd",
                            "하반기 영업 목표는 신규 병원 20곳이야",
                        )
                    ],
                    "has_more": False,
                }
            if block_id == _COMMERCE_PAGE_ID and start_cursor == "cursor-2":
                return {
                    "results": [
                        _text_block("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", "마지막 문단")
                    ],
                    "has_more": False,
                }
            raise AssertionError(f"unexpected child lookup: {block_id} {start_cursor}")

        with patch(
            "boxer_company.knowledge.workspace_search._fetch_notion_block_children",
            side_effect=fake_fetch_children,
        ):
            content = _load_company_notion_page_lines(
                _COMMERCE_PAGE_ID,
                token="company-token",
                max_depth=2,
                max_blocks=20,
            )

        self.assertEqual(
            content,
            {
                "lines": [
                    "페이지 개요",
                    "영업 목표",
                    "하반기 영업 목표는 신규 병원 20곳이야",
                    "별도 하위 페이지",
                    "마지막 문단",
                ],
                "blockCount": 5,
                "truncated": False,
            },
        )
        self.assertEqual(
            [(block_id, cursor) for block_id, cursor, _, _ in calls],
            [
                (_COMMERCE_PAGE_ID, None),
                (_TOGGLE_BLOCK_ID, None),
                (_COMMERCE_PAGE_ID, "cursor-2"),
            ],
        )
        self.assertNotIn(_CHILD_PAGE_BLOCK_ID, [block_id for block_id, _, _, _ in calls])
        self.assertTrue(all(token == "company-token" for _, _, _, token in calls))


if __name__ == "__main__":
    unittest.main()
