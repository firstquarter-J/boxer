import unittest

from boxer.context.windowing import (
    _render_context_text,
    window_context_entries,
)


class ContextWindowingTests(unittest.TestCase):
    def test_char_window_drops_stale_entries_when_latest_is_too_large(
        self,
    ) -> None:
        entries = [
            {"author_id": "U1", "text": "세션 1로 봐줘"},
            {"author_id": "U1", "text": "x" * 100},
        ]

        self.assertEqual(
            window_context_entries(entries, max_chars=50),
            [],
        )
        self.assertEqual(
            _render_context_text(entries, max_chars=50),
            "",
        )


if __name__ == "__main__":
    unittest.main()
