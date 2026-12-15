from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from boxer_company.automation.contracts import build_automation_delivery_batch_id
from boxer_company_api.config.settings import (
    CompanyApiSettings,
    company_api_local_readiness,
    load_company_api_settings,
)
from boxer_company_api.scheduling.coordinator import automation_state_key


class CompanyApiSettingsTests(unittest.TestCase):
    _AUTOMATION_CAPABILITIES = (
        "assistant.turn.read",
        "assistant.device.probe",
        "assistant.device.ssh.open",
        "assistant.operation.execute",
        "assistant.device.alert.execute",
        "assistant.automation.transport",
        "assistant.hpa.change.execute",
    )

    @staticmethod
    def _registry(
        *,
        capabilities: list[str] | tuple[str, ...] | None = None,
    ) -> str:
        return json.dumps(
            [
                {
                    "callerId": "slack-prod",
                    "token": "z" * 48,
                    "tenantIds": ["TENANT-1"],
                    "channels": ["slack"],
                    "actorIds": ["*"],
                    "capabilities": capabilities
                    or ["assistant.turn.read"],
                }
            ]
        )

    def test_operations_requires_audit_and_caller_but_keeps_route_kill_switches(
        self,
    ) -> None:
        base_env = {
            "BOXER_COMPANY_API_CALLERS_JSON": self._registry(
                capabilities=self._AUTOMATION_CAPABILITIES
            ),
            "BOXER_COMPANY_API_OPERATIONS_ENABLED": "true",
            "REQUEST_LOG_SQLITE_ENABLED": "true",
            "REQUEST_LOG_SQLITE_PATH": (
                "/var/lib/boxer-company-api/request_log.db"
            ),
            "DB_QUERY_ENABLED": "true",
            "DB_HOST": "db.internal",
            "DB_USERNAME": "readonly",
            "DB_PASSWORD": "not-logged",
            "DB_DATABASE": "box",
            "S3_QUERY_ENABLED": "true",
            "AWS_REGION": "ap-northeast-2",
            "S3_ULTRASOUND_BUCKET": "ultrasound-bucket",
            "S3_LOG_BUCKET": "device-log-bucket",
            "APP_USER_API_URL": "https://app-user.example.invalid/query",
            "APP_USER_API_TIMEOUT_SEC": "8",
            "MDA_GRAPHQL_URL": "https://mda.example.invalid/graphql",
            "MDA_ADMIN_USER_PASSWORD": "not-logged",
            "THREAD_PLAYBOOK_LEARNING_ENABLED": "false",
        }
        configured = load_company_api_settings(base_env)
        missing_audit = load_company_api_settings(
            {
                key: value
                for key, value in base_env.items()
                if not key.startswith("REQUEST_LOG_SQLITE_")
            }
        )
        missing_scope = load_company_api_settings(
            {
                **base_env,
                "BOXER_COMPANY_API_CALLERS_JSON": self._registry(),
            }
        )
        disabled_s3 = load_company_api_settings(
            {
                **base_env,
                "S3_QUERY_ENABLED": "false",
            }
        )
        disabled_db = load_company_api_settings(
            {
                **base_env,
                "DB_QUERY_ENABLED": "false",
            }
        )

        self.assertIsNone(configured.configuration_error)
        self.assertTrue(configured.operations_enabled)
        self.assertEqual(
            missing_audit.configuration_error,
            "request_log_configuration_invalid",
        )
        self.assertEqual(
            missing_scope.configuration_error,
            "operations_caller_configuration_invalid",
        )
        # 기존 Slack처럼 data-source kill switch는 해당 route만 막고
        # operations와 나머지 assistant route의 readiness는 유지한다.
        self.assertIsNone(disabled_s3.configuration_error)
        self.assertTrue(disabled_s3.operations_enabled)
        self.assertIsNone(disabled_db.configuration_error)
        self.assertTrue(disabled_db.operations_enabled)

    def test_enabled_automation_requires_exact_slack_caller_capabilities(
        self,
    ) -> None:
        settings = load_company_api_settings(
            {
                "BOXER_COMPANY_API_CALLERS_JSON": self._registry(
                    capabilities=[
                        *self._AUTOMATION_CAPABILITIES,
                        "assistant.unexpected.execute",
                    ]
                ),
                "WEEKLY_RECORDINGS_REPORT_ENABLED": "true",
                "SMS_DELIVERY_OUTBOX_PATH": (
                    "/var/lib/boxer-company-api/"
                    "sms_delivery_outbox.json"
                ),
                "DB_QUERY_ENABLED": "true",
                "DB_HOST": "db.internal",
                "DB_USERNAME": "readonly",
                "DB_PASSWORD": "not-logged",
                "DB_DATABASE": "box",
            }
        )

        self.assertEqual(settings.callers, ())
        self.assertEqual(
            settings.configuration_error,
            "automation_caller_configuration_invalid",
        )

    def test_local_readiness_requires_private_writable_state_directory(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            # macOS의 /var symlink 자체는 protected-parent 검증 대상이므로
            # 실제 inode 경로를 사용해 Linux StateDirectory 조건을 재현한다.
            state_directory = Path(temporary_directory).resolve()
            os.chmod(state_directory, 0o700)
            settings = CompanyApiSettings(
                host="127.0.0.1",
                port=8010,
                callers=(),
                automation_state_path=str(
                    state_directory / "automation_state.json"
                ),
                sms_delivery_outbox_path=str(
                    state_directory / "sms_delivery_outbox.json"
                ),
                enforce_local_readiness=True,
                automation_storage_required=True,
                sms_delivery_storage_required=True,
            )

            self.assertTrue(company_api_local_readiness(settings))
            state_file = Path(settings.automation_state_path)
            sms_file = Path(settings.sms_delivery_outbox_path)
            state_file.write_text(
                '{"version":1,"cycles":{}}',
                encoding="utf-8",
            )
            os.chmod(state_file, 0o400)
            self.assertFalse(company_api_local_readiness(settings))
            os.chmod(state_file, 0o600)
            sms_file.write_text("{}", encoding="utf-8")
            os.chmod(sms_file, 0o600)
            self.assertTrue(company_api_local_readiness(settings))
            # owner만 접근할 수 있어도 executable bit가 붙은 0700은 runtime
            # JSON 계약과 달라 automation/SMS 어느 파일에서도 거부한다.
            os.chmod(state_file, 0o700)
            self.assertFalse(company_api_local_readiness(settings))
            os.chmod(state_file, 0o600)
            os.chmod(sms_file, 0o700)
            self.assertFalse(company_api_local_readiness(settings))
            os.chmod(sms_file, 0o600)
            os.chmod(state_directory, 0o755)
            self.assertFalse(company_api_local_readiness(settings))

    def test_readiness_rejects_legacy_pending_without_rewriting_state(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            state_directory = Path(temporary_directory).resolve()
            os.chmod(state_directory, 0o700)
            state_path = state_directory / "automation_state.json"
            settings = CompanyApiSettings(
                host="127.0.0.1",
                port=8010,
                callers=(),
                automation_state_path=str(state_path),
                enforce_local_readiness=True,
                automation_storage_required=True,
            )
            tenant_id = "TENANT-1"
            cycle = "device_notification_alert"
            cycle_key = "continuous"
            delivery_id = "device_notification_alert:event:1"
            state_key = automation_state_key(tenant_id, cycle, cycle_key)
            batch_id = build_automation_delivery_batch_id(
                tenant_id=tenant_id, cycle=cycle, cycle_key=cycle_key, delivery_ids=(delivery_id,),
            )
            pending = [
                {
                    "deliveryId": delivery_id,
                    "kind": cycle,
                    "payload": {"alert": {"device": "MB2-TEST"}},
                }
            ]
            current_state = {
                "identity": {
                    "tenantId": tenant_id,
                    "cycle": cycle,
                    "cycleKey": cycle_key,
                },
                "deliveryTarget": {
                    "channelId": "C123456",
                    "conversation": {"mode": "root"},
                },
                "pendingDeliveries": pending,
                "pendingScheduledAt": "2026-08-27T14:00:00+09:00",
                "pendingBatchId": batch_id,
            }

            def _write_state(state: dict[str, object]) -> bytes:
                raw = json.dumps(
                    {"version": 1, "cycles": {state_key: state}},
                    sort_keys=True,
                ).encode("utf-8")
                state_path.write_bytes(raw)
                os.chmod(state_path, 0o600)
                return raw

            _write_state(current_state)
            self.assertTrue(company_api_local_readiness(settings))

            missing_batch = dict(current_state)
            missing_batch.pop("pendingBatchId")
            missing_batch_raw = _write_state(missing_batch)
            self.assertFalse(company_api_local_readiness(settings))
            self.assertEqual(state_path.read_bytes(), missing_batch_raw)

            # 구 /cycles pending은 identity/target/batch 정본이 없어도 비어
            # 있다고 간주하지 않고, 운영자가 exact 복원할 때까지 닫는다.
            legacy_raw = _write_state(
                {
                    "pendingDeliveries": pending,
                    "lastCompletedAt": "2026-08-27T14:00:00+09:00",
                }
            )
            self.assertFalse(company_api_local_readiness(settings))
            self.assertEqual(state_path.read_bytes(), legacy_raw)

    def test_missing_or_invalid_registry_fails_closed_without_secret_detail(self) -> None:
        cases = (
            ({}, "caller_registry_missing"),
            (
                {
                    "BOXER_COMPANY_API_CALLERS_JSON": (
                        '[{"callerId":"slack","token":"secret-value"}]'
                    )
                },
                "caller_registry_invalid",
            ),
        )
        for env, expected_code in cases:
            with self.subTest(expected_code=expected_code):
                settings = load_company_api_settings(env)

                self.assertEqual(settings.callers, ())
                self.assertEqual(settings.configuration_error, expected_code)
                self.assertNotIn("secret-value", str(settings))

    def test_duplicate_tokens_fail_closed(self) -> None:
        token = "d" * 48
        caller = {
            "token": token,
            "tenantIds": ["TENANT-1"],
            "channels": ["slack"],
            "actorIds": ["*"],
            "capabilities": ["assistant.turn.read"],
        }
        settings = load_company_api_settings(
            {
                "BOXER_COMPANY_API_CALLERS_JSON": json.dumps(
                    [
                        {"callerId": "one", **caller},
                        {"callerId": "two", **caller},
                    ]
                )
            }
        )

        self.assertEqual(settings.callers, ())
        self.assertEqual(
            settings.configuration_error,
            "caller_registry_invalid",
        )

    def test_wildcard_or_missing_turn_capability_fails_closed(self) -> None:
        base_caller = {
            "callerId": "slack-prod",
            "token": "c" * 48,
            "tenantIds": ["TENANT-1"],
            "channels": ["slack"],
            "actorIds": ["*"],
        }
        for capabilities in (
            ["*"],
            ["unrelated.read"],
            ["assistant.device.probe"],
        ):
            with self.subTest(capabilities=capabilities):
                settings = load_company_api_settings(
                    {
                        "BOXER_COMPANY_API_CALLERS_JSON": json.dumps(
                            [
                                {
                                    **base_caller,
                                    "capabilities": capabilities,
                                }
                            ]
                        )
                    }
                )

                self.assertEqual(settings.callers, ())
                self.assertEqual(
                    settings.configuration_error,
                    "caller_registry_invalid",
                )

if __name__ == "__main__":
    unittest.main()
