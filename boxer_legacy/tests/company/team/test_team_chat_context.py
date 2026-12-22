import unittest
from unittest.mock import patch

from boxer_company.team import context as tcc


class TeamChatContextTests(unittest.TestCase):
    def _registered_profiles(self, *names: str):
        # 실제 환경의 팀원 ID와 무관하게 작성자와 등록 인물의 연결을 검증한다.
        profiles = tuple(
            {**tcc._PROFILE_BY_NAME[name], "user_id": f"U_{name.upper()}"}
            for name in names
        )
        return patch.multiple(
            tcc,
            TEAM_MEMBER_PROFILES=profiles,
            _PROFILE_BY_NAME={str(profile["name"]): profile for profile in profiles},
            _PROFILE_BY_USER_ID={str(profile["user_id"]).lower(): profile for profile in profiles},
        )

    def test_factual_identity_context_keeps_all_structured_participants_without_profile_facts(self) -> None:
        # 발언 요약에는 모든 이름 연결만 전달하고 정적 제보를 실제 대화 근거로 섞지 않는다.
        names = ("Hyun", "Mark", "DD", "Paul", "Roy", "Maru", "Olivia")
        entries = (
            {"kind": "message", "source": "slack", "author_id": "U_MARK", "text": "확인했어"},
            {"kind": "message", "source": "slack", "author_id": "U_DD", "text": "로이에게 물어봤어"},
            {"kind": "message", "source": "slack", "author_id": "U_PAUL", "text": "올리비아가 확인했어"},
        )
        with self._registered_profiles(*names):
            context = tcc.build_team_identity_context(
                "오늘 마루가 한 말 요약해줘",
                speaker_user_id="U_HYUN",
                context_entries=entries,
            )
            for name in names:
                profile = tcc._PROFILE_BY_NAME[name]
                self.assertIn(f"{name} = U_{name.upper()}", context)
                self.assertNotIn(str(profile["profile_fact"]), context)
                self.assertNotIn(str(profile["title"]), context)
            for unsupported in ("MBTI", "화자 지침", "반응 지침", "전투력", "fictional framing"):
                self.assertNotIn(unsupported, context)


if __name__ == "__main__":
    unittest.main()
