from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from boxer_company.config.deployment import (
    load_deployment_profile,
    sms_sending_enabled,
    validate_deployment_settings,
)
from boxer_company_api.app import (
    create_company_api_app,
)
from boxer_company_api.config.settings import (
    CompanyApiCallerSettings,
    CompanyApiSettings,
)


class DeploymentProfileTests(unittest.TestCase):
    def test_invalid_country_region_or_timezone_does_not_fall_back_to_korea(self) -> None:
        for env in (
            {"BOXER_COMPANY_COUNTRY": "unknown"},
            {"BOXER_COMPANY_COUNTRY": "us", "AWS_REGION": "ap-northeast-2"},
            {"BOXER_COMPANY_COUNTRY": "us", "BOXER_COMPANY_TIMEZONE": "typo/zone"},
            {"BOXER_COMPANY_COUNTRY": "us", "TZ": "Asia/Seoul"},
            {"BOXER_COMPANY_COUNTRY": "kr", "TZ": "typo/zone"},
        ):
            with self.subTest(env=env), self.assertRaisesRegex(ValueError, "configuration_invalid"):
                load_deployment_profile(env)

    @staticmethod
    def _us_env(**overrides: str) -> dict[str, str]:
        env = {
            "BOXER_COMPANY_COUNTRY": "us",
            "AWS_REGION": "us-east-1",
            "BOXER_COMPANY_TIMEZONE": "America/New_York",
            "BOXER_COMPANY_SMS_ENABLED": "false",
            "DEVICE_HEALTH_MONITOR_SMS_PROVIDER": "none",
        }
        env.update(overrides)
        return env

    def test_us_startup_checks_active_data_country_and_known_urls(self) -> None:
        env = self._us_env(
            DB_QUERY_ENABLED="true",
            DB_HOST="cluster.cluster-ro-example.us-east-1.rds.amazonaws.com",
            S3_QUERY_ENABLED="true",
            S3_LOG_BUCKET="mmb-log-prod-us",
            S3_ULTRASOUND_BUCKET="ultrasound-prod-us",
            MDA_GRAPHQL_URL="https://mdaapi.us.mmtalkbox.com/graphql",
            DEVICE_STATE_REDIS_HOST="us-box-endpoint.example.use1.cache.amazonaws.com",
        )
        self.assertEqual(validate_deployment_settings(env, role="api").country, "us")
        for key, value in (
            ("DB_HOST", "cluster.ap-northeast-2.rds.amazonaws.com"),
            ("DB_HOST", ""),
            ("S3_LOG_BUCKET", "mmb-log-prod-kr"),
            ("S3_ULTRASOUND_BUCKET", "ultrasound-prod-kr"),
            ("MDA_GRAPHQL_URL", "https://mdaapi.kr.mmtalkbox.com/graphql"),
            ("MDA_GRAPHQL_URL", "https://mdaapi.us.mmtalkbox.com.evil.test/graphql"),
            ("BABY_MAGIC_CDN_BASE_URL", "https://cdn-kr.mmtalkbox.com"),
            ("DEVICE_STATE_REDIS_HOST", "kr.example.apn2.cache.amazonaws.com"),
            ("REQUEST_LOG_SQLITE_S3_BACKUP_BUCKET", "boxer-request-log-prod-kr"),
            ("APP_USER_API_URL", "https://api.us.mmtalkbox.com/app-user"),
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "configuration_invalid"):
                validate_deployment_settings({**env, key: value}, role="api")

    def test_us_disabled_features_cannot_be_opened_by_mistaken_env(self) -> None:
        for key in (
            "BOXER_COMPANY_SMS_ENABLED", "SMS_DELIVERY_REPORTER_ENABLED",
            "BOXER_COMPANY_API_MEMORY_ENABLED", "BOXER_COMPANY_API_MEMORY_READ_ENABLED",
            "BOXER_COMPANY_SLACK_MEMORY_ENABLED", "HPA_CHANGE_REQUEST_ENABLED",
            "DAILY_DEVICE_ROUND_AUTO_UPDATE_BOX_FREE", "DAILY_DEVICE_ROUND_AUTO_UPDATE_BOX_PAID",
            "DAILY_DEVICE_ROUND_AUTO_POWER_OFF", "DAILY_DEVICE_ROUND_AUTO_CLEANUP_TRASHCAN",
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "configuration_invalid"):
                validate_deployment_settings(self._us_env(**{key: "true"}), role="api")
        # provider만 남은 설정도 발송 가능성이 있으므로 미국 startup을 닫는다.
        with self.assertRaisesRegex(ValueError, "configuration_invalid"):
            validate_deployment_settings(self._us_env(DEVICE_HEALTH_MONITOR_SMS_PROVIDER="solapi"), role="api")

    def test_fleet_only_countries_require_local_sources_and_reject_other_roles(self) -> None:
        vn = {
            "BOXER_COMPANY_COUNTRY": "vn", "BOXER_COMPANY_TIMEZONE": "Asia/Ho_Chi_Minh",
            "AWS_REGION": "ap-southeast-1", "DB_QUERY_ENABLED": "true",
            "DB_HOST": "box.cluster-ro-example.ap-southeast-1.rds.amazonaws.com",
            "DEVICE_STATE_REDIS_HOST": "reader.example.apse1.cache.amazonaws.com",
        }
        indonesia = {
            "BOXER_COMPANY_COUNTRY": "id", "BOXER_COMPANY_TIMEZONE": "Asia/Jakarta",
            "AWS_REGION": "ap-southeast-3", "DB_QUERY_ENABLED": "true",
            "DB_HOST": "box.cluster-ro-example.ap-southeast-3.rds.amazonaws.com",
            "DEVICE_STATE_REDIS_HOST": "reader.example.apse3.cache.amazonaws.com",
        }
        for env in (vn, indonesia):
            self.assertEqual(validate_deployment_settings(env, role="fleet").country, env["BOXER_COMPANY_COUNTRY"])
            self.assertFalse(sms_sending_enabled(env))
        for role, env in (("api", vn), ("slack", indonesia), ("fleet", self._us_env())):
            with self.subTest(role=role), self.assertRaisesRegex(ValueError, "configuration_invalid"):
                validate_deployment_settings(env, role=role)

        # 두 나라의 현지 시각이 같아도 시간대, DB와 Redis는 서로 바꿀 수 없다.
        for key, value in (
            ("BOXER_COMPANY_TIMEZONE", indonesia["BOXER_COMPANY_TIMEZONE"]),
            ("AWS_REGION", indonesia["AWS_REGION"]),
            ("DB_HOST", indonesia["DB_HOST"]),
            ("DB_HOST", vn["DB_HOST"].replace("cluster-ro-", "cluster-")),
            ("DEVICE_STATE_REDIS_HOST", indonesia["DEVICE_STATE_REDIS_HOST"]),
            ("DB_HOST", vn["DB_HOST"] + " "),  # 커넥터가 RDS 호스트로 간주하지 않는 입력
            ("DB_QUERY_ENABLED", "false"),
            ("DEVICE_STATE_REDIS_HOST", ""),
            ("BOXER_COMPANY_SMS_ENABLED", "true"),
            ("BOXER_COMPANY_API_AUTOMATION_SCHEDULER_ENABLED", "true"),
            ("DAILY_DEVICE_ROUND_AUTO_UPDATE_AGENT", "true"),
            ("DEVICE_HEALTH_MONITOR_ENABLED", "true"),
            ("MDA_GRAPHQL_URL", "https://mdaapi.kr.mmtalkbox.com/graphql"),
        ):
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "configuration_invalid"):
                validate_deployment_settings({**vn, key: value}, role="fleet")


class DeploymentCountryAdmissionTests(unittest.TestCase):
    @staticmethod
    def _app(country: str):
        # runtime과 coordinator는 주입해 국가 admission 자체만 외부 실행 없이 검사한다.
        with patch.dict(os.environ, {"BOXER_COMPANY_COUNTRY": country}, clear=True):
            return create_company_api_app(
                settings=CompanyApiSettings(
                    host="127.0.0.1", port=8010, callers=(),
                    deployment_country=country,
                    deployment_aws_region="us-east-1" if country == "us" else "ap-northeast-2",
                    deployment_timezone_name="America/New_York" if country == "us" else "Asia/Seoul",
                ),
                assistant_runtime=None,
                readiness_probe=lambda: False,
                automation_coordinator=None,
                automation_delivery_broker=None,
                hpa_change_coordinator=None,
            )

    def test_country_mismatch_is_rejected_before_auth_or_payload_execution(self) -> None:
        for country, supplied in (("kr", "us"), ("us", "kr"), ("us", None)):
            with self.subTest(country=country, supplied=supplied):
                client = TestClient(self._app(country))
                headers = {} if supplied is None else {"X-Boxer-Country": supplied}
                for path in (
                    "/internal/v1/assistant/turns",
                    "/internal/v1/automation/deliveries/pull",
                    "/internal/v1/automation/deliveries/ack",
                    "/internal/v1/memory/sources",
                    "/internal/v1/hpa-change/requests",
                ):
                    response = client.post(path, headers=headers, content=b"invalid-json")
                    self.assertEqual(response.status_code, 403)
                    self.assertEqual(response.json()["code"], "deployment_country_mismatch")
                    self.assertEqual(response.headers["X-Boxer-Country"], country)

class DeploymentProviderSnapshotTests(unittest.TestCase):
    @staticmethod
    def _settings() -> CompanyApiSettings:
        return CompanyApiSettings(
            host="127.0.0.1", port=8010,
            callers=(CompanyApiCallerSettings(
                caller_id="slack-us", token="x" * 48,
                tenant_ids=frozenset({"TENANT-1"}), channels=frozenset({"slack"}),
                actor_ids=frozenset({"ACTOR-1"}), capabilities=frozenset({"assistant.turn.read"}),
            ),),
            deployment_country="us", deployment_aws_region="us-east-1",
            deployment_timezone_name="America/Los_Angeles",
            automation_storage_required=True, automation_scheduler_enabled=True,
            memory_enabled=True,
        )

    def test_default_providers_do_not_use_korean_env_for_us_snapshot(self) -> None:
        # 명시 설정만 미국으로 바꿔도 한국 provider factory나 상태 파일을 열지 않는다.
        with (
            patch.dict(os.environ, {}, clear=True),
            patch("boxer_company.assistant.factory.create_company_assistant_runtime") as runtime_factory,
            patch("boxer_company_api.app.create_hpa_change_coordinator") as hpa_factory,
            patch("boxer_company_api.app.build_default_automation_cycle_service") as automation_factory,
            patch("boxer_company_api.app._create_memory_service") as memory_factory,
        ):
            app = create_company_api_app(settings=self._settings())
            self.assertEqual(TestClient(app).get("/health/ready").status_code, 503)
            runtime_factory.assert_not_called()
            hpa_factory.assert_not_called()
            automation_factory.assert_not_called()
            memory_factory.assert_not_called()

if __name__ == "__main__":
    unittest.main()
