import unittest

import boxer_adapter_slack
from boxer_adapter_slack import common


class SlackPublicApiTests(unittest.TestCase):
    def test_public_exports_remain_available_at_the_previous_import_path(self) -> None:
        self.assertIs(boxer_adapter_slack.create_slack_app, common.create_slack_app)
        self.assertIs(boxer_adapter_slack.set_request_log_route, common.set_request_log_route)
        self.assertIs(
            boxer_adapter_slack.merge_request_log_metadata,
            common.merge_request_log_metadata,
        )

    def test_public_request_log_route_setter_updates_payload(self) -> None:
        # 기존 context 재사용과 빈 payload 초기화는 같은 공개 setter 계약이다.
        for payload in ({}, {"request_log": {}}):
            with self.subTest(existing_context="request_log" in payload):
                boxer_adapter_slack.set_request_log_route(
                    payload, "example_default", route_mode="faq", handler_type="lookup", status="handled",
                )
                self.assertEqual(payload["request_log"]["route_name"], "example_default")
                self.assertEqual(payload["request_log"]["route_mode"], "faq")
                self.assertEqual(payload["request_log"]["handler_type"], "lookup")
                self.assertEqual(payload["request_log"]["status"], "handled")
                self.assertNotIn("request_audit", payload)


if __name__ == "__main__":
    unittest.main()
