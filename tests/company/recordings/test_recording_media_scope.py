"""알림 카드의 전화번호가 영상 조회용 바코드로 해석되지 않는지 확인한다."""

from __future__ import annotations

from types import SimpleNamespace

from boxer_company.recordings.media.scope import resolve_recording_media_diagnosis_scope

_ROOT_TS = "1793614260.000001"
_CARD = """✅ 확인 완료, 녹화 영상 이상
담당자 <@USER1>, `2026-11-03 00:01:00 KST`
🏥 *127 합성병원*
⚙️ *장비*
*<https://mda.kr.mmtalkbox.com/monitoring?hospitalSeq=127&focusDevice=MB2-X00001|MB2-X00001>*
🚪 *병실*
`합성 진료실`
🏷️ *바코드*
`81000000000`
🕐 *세션 시작*
2026-11-02 19:11:00 KST
🔎 *감지 내용*
영상 디코딩 실패
📞 *전화*
01011112222
💬 *문자*
01033334444"""


def _request(card: str, comment: str):
    return SimpleNamespace(
        question="영상 어떤 이상 있어?",
        metadata={"route_group": "operations"},
        conversation_id=_ROOT_TS,
        context_entries=(
            {"kind": "message", "source": "slack", "text": card, "created_at": _ROOT_TS},
            {"kind": "message", "source": "slack", "text": comment, "created_at": "1793614261.000001"},
        ),
    )


def test_invalid_card_barcode_cannot_fall_back_to_phone_or_comment() -> None:
    card = _CARD.replace("81000000000", "")
    result = resolve_recording_media_diagnosis_scope(_request(card, "영상 디코딩 실패, 바코드 81000000000"))
    assert result.reason == "invalid_barcode"
