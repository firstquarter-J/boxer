import io
import unittest
import urllib.error
from unittest.mock import MagicMock, patch

from boxer.retrieval.connectors.notion import (
    _fetch_all_notion_blocks,
    _notion_cache_key,
    _notion_request,
)


class NotionConnectorTests(unittest.TestCase):
    def test_page_cache_key_is_separated_by_token(self) -> None:
        page_id = "11111111111111111111111111111111"

        self.assertNotEqual(
            _notion_cache_key(page_id, "personal-token"),
            _notion_cache_key(page_id, "company-token"),
        )

    def test_block_fetch_rejects_repeated_pagination_cursor(self) -> None:
        responses = [
            {"results": [], "has_more": True, "next_cursor": "C1"},
            {"results": [], "has_more": True, "next_cursor": "C1"},
        ]
        with (
            patch("boxer.retrieval.connectors.notion._fetch_notion_block_children", side_effect=responses),
            self.assertRaises(RuntimeError),
        ):
            _fetch_all_notion_blocks(
                "11111111111111111111111111111111",
                token="company-token",
                max_blocks=0,
            )

    def test_notion_write_callback_runs_after_preflight_without_retry(self) -> None:
        rate_limit_error = urllib.error.HTTPError(
            "https://api.notion.test/pages",
            429,
            "rate limited",
            {"Retry-After": "0"},
            io.BytesIO(b'{"message":"slow down"}'),
        )
        before_request = MagicMock()

        with (
            patch(
                "boxer.retrieval.connectors.notion.urllib.request.urlopen",
                side_effect=rate_limit_error,
            ) as urlopen_mock,
            patch("boxer.retrieval.connectors.notion.time.sleep") as sleep_mock,
            self.assertRaisesRegex(RuntimeError, "Notion API 오류: 429"),
        ):
            _notion_request(
                "/pages",
                method="POST",
                payload={"parent": {"page_id": "root"}},
                token="company-token",
                before_request=before_request,
                retry_rate_limit=False,
            )

        before_request.assert_called_once_with()
        self.assertEqual(urlopen_mock.call_count, 1)
        sleep_mock.assert_not_called()

if __name__ == "__main__":
    unittest.main()
