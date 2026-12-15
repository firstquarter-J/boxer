import unittest
from unittest.mock import patch

from boxer_company.accounts.app_user import (
    _analyze_app_user_baby_selection_by_barcode,
)

_BARCODE = "16326662589"


def _baby(
    nickname: str,
    birth_date: str | None,
    *,
    twin_flag: int = 0,
    twin_key: str | None = None,
) -> dict[str, object]:
    return {
        "babySeq": 1,
        "babyNickname": nickname,
        "twinFlag": twin_flag,
        "twinKey": twin_key,
        "birthDate": birth_date,
    }


class AppUserBabySelectionAnalysisTests(unittest.TestCase):
    def test_does_not_claim_cause_when_birth_date_is_missing_or_tied(
        self,
    ) -> None:
        scenarios = (
            [
                _baby("똑딱", "2027-05-04"),
                _baby("쑥쑥이", None),
            ],
            [
                _baby("똑딱", "2027-05-04"),
                _baby("쑥쑥이", "2027-05-04"),
            ],
        )

        for babies in scenarios:
            with self.subTest(babies=babies):
                with patch(
                    "boxer_company.accounts.app_user."
                    "_request_app_users_by_barcode",
                    return_value=[{"babies": babies}],
                ):
                    result = (
                        _analyze_app_user_baby_selection_by_barcode(
                            _BARCODE
                        )
                    )

                self.assertIn("확정할 수 없어", result)
                self.assertNotIn("선택되고", result)

if __name__ == "__main__":
    unittest.main()
