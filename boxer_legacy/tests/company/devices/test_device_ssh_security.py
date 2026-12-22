import unittest

from boxer_company.devices import ssh_security as security


class DeviceSshSecurityTests(unittest.TestCase):
    def test_api_automation_allows_one_open_for_each_device(self) -> None:
        with security.company_api_device_ssh_context(
            per_device_open_budget=True,
        ) as state:
            security._mark_company_api_device_ssh_open_attempted(
                "MB2-C00419"
            )
            security._mark_company_api_device_ssh_open_attempted(
                "MB2-C00420"
            )
            with self.assertRaisesRegex(
                security.DeviceSshSecurityError,
                "device_ssh_open_budget_exhausted",
            ):
                security._mark_company_api_device_ssh_open_attempted(
                    "mb2-c00419"
                )

        self.assertEqual(
            state.opened_device_names,
            {"mb2-c00419", "mb2-c00420"},
        )
        self.assertTrue(state.mutation_attempted)
