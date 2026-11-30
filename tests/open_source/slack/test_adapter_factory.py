import unittest

from boxer_adapter_slack.apps.loader import load_entrypoint


class AdapterFactoryCompatibilityTests(unittest.TestCase):
    def test_saved_sample_entrypoints_resolve_to_the_same_factory(self) -> None:
        factory = load_entrypoint("boxer_adapter_slack.apps.sample:create_app")

        # 저장된 함수 이름과 두 세대의 설정 경로가 같은 샘플 앱을 찾아야 한다.
        self.assertEqual((factory.__module__, factory.__name__), ("boxer_adapter_slack.sample", "create_app"))
        for path in (f"{factory.__module__}:{factory.__name__}", "boxer.adapters.slack:create_app"):
            with self.subTest(path=path):
                self.assertIs(load_entrypoint(path), factory)

    def test_rejects_invalid_entrypoint_format(self) -> None:
        with self.assertRaises(RuntimeError):
            load_entrypoint("not-a-valid-entrypoint")


if __name__ == "__main__":
    unittest.main()
