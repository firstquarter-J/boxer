import unittest

from boxer_adapter_slack.apps.loader import load_entrypoint


class CompanyAdapterFactoryCompatibilityTests(unittest.TestCase):
    def test_keeps_company_entrypoint_in_company_package(self) -> None:
        factory = load_entrypoint("boxer_company_adapter_slack.runtime.app:create_app")

        # 이전 배포에서 저장한 이름과 기능별 이름이 한 팩토리를 가리켜야 한다.
        self.assertEqual(factory.__module__, "boxer_company_adapter_slack.company")
        self.assertIs(load_entrypoint(f"{factory.__module__}:{factory.__name__}"), factory)

    def test_rejects_removed_legacy_company_entrypoint(self) -> None:
        with self.assertRaises(RuntimeError):
            load_entrypoint("boxer.adapters.company.slack:create_app")


if __name__ == "__main__":
    unittest.main()
