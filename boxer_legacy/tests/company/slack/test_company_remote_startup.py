from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from boxer_company_adapter_slack.api.client import (
    CompanyApiClientSettings,
    CompanyApiContractError,
)
from boxer_company_adapter_slack.runtime import app as company


class CompanyRemoteStartupTests(unittest.TestCase):
    def test_ec2_startup_rejects_static_aws_keys_without_disclosing_them(self) -> None:
        with self.assertRaises(RuntimeError) as error:
            company._validate_ec2_runtime_aws_env(
                env={"AWS_SECRET_ACCESS_KEY": "must-not-leak"}, is_ec2=True,
            )
        self.assertNotIn("must-not-leak", str(error.exception))

    def test_legacy_no_batch_journal_stops_before_api_clients(self) -> None:
        settings = CompanyApiClientSettings(
            base_url="http://127.0.0.1:8010", token="x" * 48, automation_tenant_id="lifex",
        )
        with (
            patch.object(company, "_validate_ec2_runtime_aws_env"),
            patch.object(
                company,
                "load_company_api_client_settings",
                return_value=settings,
            ),
            patch.dict(
                os.environ,
                {"BOXER_COMPANY_API_AUTOMATION_SCHEDULER_ENABLED": "true"},
                clear=False,
            ),
            patch.object(
                company,
                "validate_automation_delivery_journal_preflight",
                side_effect=CompanyApiContractError(
                    "company_api_automation_delivery_batch_missing"
                ),
            ),
            patch.object(company, "CompanyAssistantApiClient") as client,
            self.assertRaisesRegex(CompanyApiContractError, "company_api_automation_delivery_batch_missing"),
        ):
            company.create_app()

        client.assert_not_called()


if __name__ == "__main__":
    unittest.main()
