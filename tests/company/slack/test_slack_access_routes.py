import logging
import re
import unittest
from unittest.mock import Mock, patch

from boxer_company.access.membership import (
    BaseAccessMutationResult,
    StoreUnavailable,
)
from boxer_company_adapter_slack.dispatch import access as access_routes

_HYUN_USER_ID = "U0629HDSJHG"
_TARGET_USER_ID = "U037PL53L76"
_BOXER_USER_ID = "U08MWNAD5TM"
_WORKSPACE_ID = "T_LIFEX"


def _payload(question: str, *, actor_user_id: str = _HYUN_USER_ID) -> dict:
    return {
        "raw_text": f"<@{_BOXER_USER_ID}> {question}",
        "text": question.lower(),
        "question": re.sub(r"<@[^>]+>", "", question).strip(),
        "user_id": actor_user_id,
        "workspace_id": _WORKSPACE_ID,
        "channel_id": "C_TEST",
        "current_ts": "1784800000.000002",
        "thread_ts": "1784800000.000002",
        "request_log": {},
    }


def _runtime(store: Mock | None) -> access_routes.SlackBaseAccessRuntime:
    return access_routes.SlackBaseAccessRuntime(
        store=store,
        logger=logging.getLogger("test.slack_access"),
    )


def _active_internal_user(**overrides) -> dict:
    user = {
        "id": _TARGET_USER_ID,
        "team_id": _WORKSPACE_ID,
        "name": "zion",
        "real_name": "Zion",
        "deleted": False,
        "is_bot": False,
        "is_app_user": False,
        "is_restricted": False,
        "is_ultra_restricted": False,
        "is_stranger": False,
        "profile": {"display_name": "Zion"},
    }
    user.update(overrides)
    return user


class SlackBaseAccessRuntimeTests(unittest.TestCase):
    def test_runtime_fails_closed_for_missing_identity_store_or_error(self) -> None:
        store = Mock()
        store.is_allowed.side_effect = StoreUnavailable("down")

        self.assertFalse(_runtime(None).is_allowed(_WORKSPACE_ID, _TARGET_USER_ID))
        self.assertFalse(_runtime(store).is_allowed("", _TARGET_USER_ID))
        self.assertFalse(_runtime(store).is_allowed(_WORKSPACE_ID, ""))
        self.assertFalse(_runtime(store).is_allowed(_WORKSPACE_ID, _TARGET_USER_ID))

class SlackBaseAccessManagementTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = Mock()
        self.store.set_allowed.return_value = BaseAccessMutationResult(
            allowed=True,
            changed=True,
            stale=False,
        )
        self.runtime = _runtime(self.store)
        self.client = Mock()
        self.client.auth_test.return_value = {
            "team_id": _WORKSPACE_ID,
            "user_id": _BOXER_USER_ID,
        }
        self.client.users_list.return_value = {
            "members": [_active_internal_user()],
            "response_metadata": {"next_cursor": ""},
        }
        self.client.users_info.return_value = {"user": _active_internal_user()}
        self.replies: list[tuple[str, dict]] = []

    def _handle(
        self,
        question: str,
        *,
        actor_user_id: str = _HYUN_USER_ID,
        configured_hyun_user_id: str = _HYUN_USER_ID,
    ) -> bool:
        def reply(text: str, **kwargs) -> None:
            self.replies.append((text, kwargs))

        with patch.object(
            access_routes.cs,
            "HYUN_USER_ID",
            configured_hyun_user_id,
        ):
            return access_routes.handle_base_access_management_command(
                _payload(question, actor_user_id=actor_user_id),
                reply,
                self.client,
                logging.getLogger("test.slack_access.management"),
                runtime=self.runtime,
            )

    def test_only_hyun_can_mutate_and_hyun_cannot_revoke_self(self) -> None:
        self.assertTrue(
            self._handle(
                f"<@{_TARGET_USER_ID}> 박서 사용 가능",
                actor_user_id="U_OTHER",
            )
        )
        self.assertTrue(self._handle(f"<@{_HYUN_USER_ID}> 박서 사용 불가"))
        self.assertTrue(
            self._handle(
                "Zion 박서 사용 가능",
                actor_user_id="U_OTHER",
            )
        )

        self.store.set_allowed.assert_not_called()
        self.client.auth_test.assert_not_called()
        self.client.users_list.assert_not_called()

    def test_grant_validates_active_internal_human_and_uses_slack_ts_order(self) -> None:
        handled = self._handle(f"<@{_TARGET_USER_ID}> 박서 사용 가능")

        self.assertTrue(handled)
        self.client.auth_test.assert_called_once_with()
        self.client.users_info.assert_called_once_with(user=_TARGET_USER_ID)
        self.store.set_allowed.assert_called_once_with(
            _WORKSPACE_ID,
            _TARGET_USER_ID,
            True,
            "Zion",
            _HYUN_USER_ID,
            "00000000001784800000.000002",
        )
        self.assertNotIn("client_msg_id", self.replies[-1][1])

    def test_plain_name_lookup_detects_ambiguous_users_across_pages(self) -> None:
        self.client.users_list.side_effect = (
            {
                "members": [_active_internal_user()],
                "response_metadata": {"next_cursor": "PAGE_2"},
            },
            {
                "members": [_active_internal_user(id="U0999999995")],
                "response_metadata": {"next_cursor": ""},
            },
        )

        self.assertTrue(self._handle("Zion 박서 사용 가능"))

        self.client.users_info.assert_not_called()
        self.store.set_allowed.assert_not_called()
        self.assertEqual(
            self.replies[-1][0],
            "같은 이름의 사용자가 여러 명이야. 대상 사용자를 @멘션해줘",
        )

    def test_grant_rejects_non_human_external_deleted_and_boxer_accounts(self) -> None:
        invalid_users = (
            _active_internal_user(is_bot=True),
            _active_internal_user(bot_id="B123"),
            _active_internal_user(profile={"api_app_id": "A123"}),
            _active_internal_user(deleted=True),
            _active_internal_user(is_restricted=True),
            _active_internal_user(is_stranger=True),
            _active_internal_user(id=_BOXER_USER_ID),
            _active_internal_user(id="USLACK"),
            _active_internal_user(id="USLACKBOT"),
            _active_internal_user(team_id="T_OTHER"),
        )
        for user in invalid_users:
            with self.subTest(user=user):
                self.store.reset_mock()
                self.client.users_info.return_value = {"user": user}
                self._handle(f"<@{user['id']}> 박서 사용 가능")
                self.store.set_allowed.assert_not_called()

if __name__ == "__main__":
    unittest.main()
