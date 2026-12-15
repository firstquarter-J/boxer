import logging
import re
import time
from typing import Any

from boxer.retrieval.connectors.notion import (
    _extract_block_text,
    _fetch_all_notion_blocks,
    _invalidate_notion_page_cache,
    _is_notion_configured,
    _load_notion_page_content_cached,
    _normalize_notion_id,
    _notion_token_scope,
)
from boxer_company.config import settings as cs

logger = logging.getLogger(__name__)

_RAG_INDEX_HEADING = "RAG 인덱스"
_RAG_INDEX_LINE_PATTERN = re.compile(
    r"page_id=(?P<page_id>[0-9a-fA-F-]{32,36})\s*\|\s*"
    r"section=(?P<section>[^|]+?)\s*\|\s*"
    r"kind=(?P<kind>[^|]+?)\s*\|\s*"
    r"priority=(?P<priority>[^|]+?)\s*\|\s*"
    r"title=(?P<title>[^|]+?)\s*\|\s*"
    r"keywords=(?P<keywords>.*)$"
)
_NOTION_CACHE_TTL_SEC = 300
_NOTION_INDEX_CACHE: dict[str, dict[str, Any]] = {}
_NOTION_OVERVIEW_QUERY_TOKENS = ("설명", "소개", "뭐야", "무엇", "개요", "알려줘")
_NOTION_OVERVIEW_SECTION_TITLES = (
    "마미박스 장애 대응",
    "베이비매직",
    "마미박스 가이드",
    "마미박스 설치",
    "마미박스 설정",
    "마미박스 장비 구성",
)
_LOW_SIGNAL_NOTION_TERMS = {
    "가이드",
    "기록",
    "로그",
    "녹화",
    "마미박스",
    "문제",
    "반복",
    "분석",
    "실패",
    "업로드",
    "영상",
    "이슈",
    "장비",
    "조치",
    "초음파",
    "확인",
}
_BARCODE_BLOCKING_POLICY_PAGE_ID = "local-playbook:pink-barcode-validation-policy"
_BARCODE_BLOCKING_POLICY_TITLE = "바코드 차단 정책: 1년 차단, 핑크 차단, 핑크 기간 차단"
# 라우터가 인정하는 정책 별칭도 띄어쓰기 유무와 관계없이 같은 로컬 근거를 선택한다.
_BARCODE_BLOCKING_POLICY_ALIASES = (
    "12개월 차단",
    "12개월차단",
    "일년 차단",
    "일년차단",
    "무료 차단",
    "무료차단",
    "무료 기간 차단",
    "무료 기간차단",
    "무료기간차단",
)
_LOCAL_PLAYBOOKS: tuple[dict[str, Any], ...] = (
    {
        "pageId": "local-playbook:mommybox-led-state-guide",
        "section": "마미박스 가이드",
        "kind": "guide",
        "priority": "high",
        "title": "마미박스 장비 LED 상태표시등",
        "keywords": (
            "led",
            "엘이디",
            "초록불",
            "빨간불",
            "파란불",
            "warning",
            "error",
            "ready",
            "busy",
            "깜빡",
            "패턴",
            "증상",
            "의미",
            "어떨 때",
        ),
        "requiredTokenGroups": (
            (
                "led",
                "엘이디",
                "초록불",
                "빨간불",
                "파란불",
            ),
            (
                "상태",
                "증상",
                "패턴",
                "의미",
                "뜻",
                "어떨 때",
                "깜빡",
                "warning",
                "error",
                "ready",
                "busy",
            ),
        ),
        "previewLines": (
            "매핑: ready=LC:ON:G: / motion=LC:ON:B: / recording=LC:BR:R: / paused=LC:BL:B: / busy=LC:3C:",
            "warning: LC:FBL:R:G: 는 현장 알림 피드백이 켜진 장비 기준 이미지 품질 이상, recording stalled, video duration mismatch 때 사용해",
            "error: LC:FBL:R:B: 는 image_uniform_color, 입력 없음, 화면 어두움, 캡처 입력 이상 같은 에러 상태에서 사용해",
            "해석 기준: 초록불 길게 깜빡이다가 빨간불이 잠시 반복된다고 들리면 warning 계열로 먼저 보고 영상 품질 이상, 녹화 정체, 비디오 길이 불일치를 확인해",
            "주의: 네트워크 오프라인은 LED 패턴 변경이 아니라 internet 음성 안내로 처리해",
            "운영: 재부팅 후 아예 안 켜지면 LED 의미와 별개로 전원, 어댑터, 하드웨어 문제를 분리해서 봐야 해",
        ),
    },
    {
        "pageId": "local-playbook:mommybox-recording-process",
        "section": "마미박스 가이드",
        "kind": "guide",
        "priority": "high",
        "title": "마미박스 프로세스 순서",
        "keywords": (
            "마미박스",
            "녹화 프로세스",
            "프로세스",
            "순서",
            "흐름",
            "단계",
            "과정",
            "세션",
            "녹화",
            "모션 감지",
            "녹화 취소",
            "취소 음성",
            "취소 안내 음성",
            "종료 스캔",
            "중지 스캔",
            "cancel",
            "SESSION",
            "RECORDING",
            "업로드",
        ),
        "requiredTokenGroups": (
            (
                "마미박스",
                "mommybox",
                "녹화 취소",
                "취소 음성",
                "취소 안내 음성",
                "종료 스캔",
            ),
            (
                "프로세스",
                "순서",
                "흐름",
                "단계",
                "과정",
                "세션 진행",
                "녹화 취소",
                "취소 음성",
                "취소 안내 음성",
                "종료 스캔",
                "중지 스캔",
            ),
        ),
        "previewLines": (
            "순서: 바코드 스캔 후 준비 음성이 나오고 세션이 생성된 뒤 모션 감지가 시작돼",
            "상태: 모션 감지 단계의 MDA 상태는 RECORDING이 아니라 SESSION이야",
            "전환: 모션 감지 성공 또는 타임아웃이면 녹화 시작 음성 후 본 녹화가 시작되고 상태가 RECORDING으로 바뀌어",
            "주의: 모션 감지 단계에서 종료 스캔하면 본 녹화 종료가 아니라 취소 성격으로 처리될 수 있어",
            "음성: 모션 감지 단계에서 종료 스캔하면 녹화 취소 안내 음성이 나올 수 있고, 아직 본 녹화는 시작되지 않은 상태야",
            "종료: 녹화 중 종료 스캔하면 종료 음성이 나오고 파일을 마무리한 뒤 업로드를 시도해",
            "주의: 모션 감지 성공만 녹화 시작 조건인 건 아니고 타임아웃도 본 녹화 시작 경로야",
        ),
    },
    # Notion live 연동이 없어도 반복 운영 케이스는 자유답변에서 바로 참고할 수 있게 둔다.
    {
        "pageId": "local-playbook:mommybox-motion-disabled-auto-recording-timeout",
        "section": "마미박스 장애 대응",
        "kind": "runbook",
        "priority": "high",
        "title": "모션감지 사용안함 상태에서 바코드 스캔 후 1시간 뒤 자동 녹화 시작",
        "keywords": (
            "모션감지 사용안함",
            "모션 감지 사용안함",
            "모션 감지 사용 안함",
            "모션감지 off",
            "모션감지 꺼짐",
            "자동 녹화",
            "자동 녹화 시작",
            "녹화 자동 시작",
            "자동으로 녹화",
            "녹화시작",
            "바코드 스캔",
            "1시간",
            "한 시간",
            "v2.11.300",
        ),
        "requiredTokenGroups": (
            (
                "모션감지 사용안함",
                "모션 감지 사용안함",
                "모션 감지 사용 안함",
                "모션감지 off",
                "모션 감지 off",
                "모션감지 꺼",
                "모션 감지 꺼",
            ),
            (
                "자동 녹화",
                "자동 녹화 시작",
                "녹화 자동 시작",
                "자동으로 녹화",
                "녹화시작",
                "녹화 시작",
                "바코드 스캔",
                "1시간",
                "한 시간",
            ),
        ),
        "previewLines": (
            "원인: v2.11.300부터 모션감지 사용안함 설정에서는 바코드 스캔 후 1시간이 지나면 자동으로 녹화를 시작해",
            "증상: 녹화시작을 누르지 않았거나 리모컨 작동 이력이 없어도 바코드 스캔 약 1시간 뒤 녹화가 시작될 수 있어",
            "확인: 장비 설정이 모션감지 사용안함인지, 바코드 스캔 시각과 녹화 시작 시각 차이가 약 1시간인지 확인해",
            "확인: 리모컨 작동 버튼 이력이나 시작 QR 스캔 이력이 없으면 이 스펙 동작으로 먼저 봐",
            "답변: 모션감지 사용안함 설정에서는 바코드 스캔 후 1시간이 지나면 자동 녹화가 시작돼. v2.11.300 버전부터 해당 방식으로 동작하고 있어",
            "주의: 파란 LED 모션 감지 대기나 종료 직후 재스캔 실패 케이스와는 다른 케이스야",
        ),
    },
    {
        "pageId": "local-playbook:mommybox-auto-recording-retry-gap",
        "section": "마미박스 장애 대응",
        "kind": "runbook",
        "priority": "high",
        "title": "자동 녹화 시작 후 즉시 재녹화 실패",
        "keywords": (
            "자동 녹화",
            "자동 녹화 시작",
            "녹화 자동 시작",
            "자동으로 녹화",
            "녹화가 시작",
            "녹화 시작 음성",
            "녹화시작 안내음성",
            "녹화준비완료",
            "녹화 준비 완료",
            "파란 LED",
            "파란 led",
            "파란불",
            "모션 감지 대기",
            "모션감지 대기",
            "화면 변화",
            "프로브 움직임",
            "재녹화",
            "재 스캔",
            "두번째 스캔",
            "두 번째 스캔",
            "종료 후 재스캔",
            "바로 재스캔",
            "C_STOPSESS",
            "ffmpeg",
            "resource busy",
            "Device or resource busy",
            "/dev/video0",
            "캡처보드 점유",
            "10초",
        ),
        "requiredTokenGroups": (
            (
                "자동 녹화",
                "자동 녹화 시작",
                "녹화 자동 시작",
                "자동으로 녹화",
                "녹화가 시작",
                "녹화 시작 음성",
                "녹화시작 안내음성",
                "녹화준비완료",
                "녹화 준비 완료",
                "파란 LED",
                "파란 led",
                "resource busy",
                "Device or resource busy",
                "/dev/video0",
                "ffmpeg",
            ),
            (
                "파란 LED",
                "파란 led",
                "파란불",
                "모션 감지 대기",
                "모션감지 대기",
                "재녹화",
                "재 스캔",
                "두번째 스캔",
                "두 번째 스캔",
                "종료 후 재스캔",
                "바로 재스캔",
                "C_STOPSESS",
                "ffmpeg",
                "resource busy",
                "Device or resource busy",
                "/dev/video0",
            ),
        ),
        "previewLines": (
            "상태: 파란 LED는 모션 감지 대기 상태야",
            "원인: 파란 LED 상태에서 프로브 움직임이나 장비가 전달받는 영상 화면 변화가 있으면 모션 감지로 녹화 시작 음성이 나올 수 있어",
            "판단: 첫 녹화와 세 번째 녹화는 정상인데 종료 직후 두 번째 재스캔만 실패하면 캡처보드 단선보다 직전 FFmpeg 정리 전 재진입으로 먼저 봐",
            "로그 패턴: C_STOPSESS 후 4~6초 안에 같은 바코드를 다시 스캔하면 모션 FFmpeg가 /dev/video0: Device or resource busy로 실패할 수 있어",
            "영향: 이때는 바코드 입력은 들어왔지만 캡처보드 장치가 아직 점유되어 녹화 준비 단계에서 실패하고 DB 영상 기록이 남지 않을 수 있어",
            "조치: 동일 증상 발생 시 바로 재녹화하지 말고 종료 후 약 10초 이상 기다린 뒤 다시 스캔하도록 안내해",
            "조치: 반복되면 해당 시각 로그에서 C_STOPSESS와 재스캔 간격, 첫 FFmpeg error, /dev/video0 busy 여부를 같이 확인해",
        ),
    },
    # 2026-10-27 확인: mmb-device-admin ae0f5f6의 barcode-sync MIN(history.createdAt),
    # recording.service 삭제/이전과 mmb-mommybox-v2 0b97b5c의 BarcodeManager 검증을 근거로 둔다.
    # 첫 영상과 최초 등록 이력을 구분하고, 장비별 만료 차단 설정까지 함께 전달한다.
    {
        "pageId": "local-playbook:barcode-expiry-recording-transfer-policy",
        "section": "운영 정책",
        "kind": "policy",
        "priority": "high",
        "title": "바코드 사용 기간: 영상 삭제와 이전 후 만료 유지",
        "keywords": (
            "바코드",
            "사용 기간",
            "사용기간",
            "유효기간",
            "만료",
            "1년",
            "12개월",
            "첫영상",
            "첫 영상",
            "삭제",
            "이전",
            "재사용",
            "재지급",
            "다른 산모",
            "사용 가능",
        ),
        "requiredTokenGroups": (
            ("바코드",),
            (
                "사용 기간", "사용기간", "유효기간", "만료", "1년", "일년", "12개월",
                "재사용", "재지급", "다른 산모", "다른산모", "삭제", "이전",
            ),
            # 단순 영상 이전 절차와 구분해 사용 기간이나 사용 가능 여부가 있는 사례만 선택한다.
            (
                "사용 기간", "사용기간", "유효기간", "만료", "1년", "일년", "12개월",
                "재사용", "재지급", "사용 가능", "사용가능", "사용이 가능", "사용할 수",
                "사용할수", "쓸 수", "쓸수", "가능해질", "가능할", "초기화",
            ),
        ),
        "previewLines": (
            "결론: 첫 영상을 삭제하거나 다른 바코드로 이전해도 기존 바코드의 사용 기간은 자동 초기화되지 않아",
            "기준: 만료는 영상 삭제일이 아니라 최초 병원 등록 이력에서 동기화한 registeredAt 기준 12개월이야. 영상 삭제와 이전은 이 등록 이력을 바꾸지 않아",
            "확인: 1년 지난 바코드 차단이 켜진 장비에서는 계속 차단돼. 실제 사용 가능 여부는 장비 버전과 검증 설정, 동기화 상태를 확인해야 해",
            "설정: v2.11.307부터 만료 차단을 별도로 켜거나 끌 수 있어. 분리 설정이 없거나 -1이면 기존 바코드 유효성 검사 설정을 따라",
        ),
    },
    {
        "pageId": "local-playbook:pink-barcode-overview",
        "section": "운영 정책",
        "kind": "overview",
        "priority": "high",
        "title": "핑크 바코드: 운영 개요",
        "keywords": (
            "핑크 바코드",
            "핑크바코드",
            "무료 바코드",
            "분만 병원",
            "개요",
            "정리",
            "전체",
            "설명",
            "뭐야",
            "구분",
            "차이",
        ),
        "requiredTokenGroups": (
            (
                "핑크 바코드",
                "핑크바코드",
                "무료 바코드",
            ),
            (
                "개요",
                "정리",
                "전체",
                "설명",
                "뭐야",
                "구분",
                "차이",
            ),
        ),
        "previewLines": (
            "개요: 핑크 바코드 질문은 동기화, 앱 표시, 검증 정책 3가지로 나눠 봐야 해",
            "1) 동기화: 분만 병원에서 원래 막혀야 할 무료 바코드가 스캔되는 경우",
            "2) 표시: 첫 촬영 병원 영향으로 앱에 핑크 바코드처럼 보이는 경우",
            "3) 검증 정책: 핑크 바코드만 따로 예외 허용할 수 있는지",
            "운영 기준: 질문이 어느 축인지 먼저 나눠야 답변이 안 섞여",
        ),
    },
    {
        "pageId": "local-playbook:barcode-first-recording-hospital-edge-case",
        "section": "운영 정책",
        "kind": "policy",
        "priority": "high",
        "title": "바코드 표시: 구매 병원과 첫 촬영 병원이 다른 경우",
        "keywords": (
            "첫 촬영",
            "첫 녹화",
            "첫 recording",
            "첫 사용",
            "첫 기록",
            "핑크 바코드",
            "하얀색 바코드",
            "무료 바코드",
            "유료 바코드",
            "분만 병원",
            "비분만 병원",
            "구매 후",
            "구매 이후",
            "신규 바코드 구매",
            "추가 구매",
        ),
        "requiredTokenGroups": (
            ("첫 촬영", "첫 녹화", "첫 recording", "첫 사용", "첫 기록"),
            (
                "핑크 바코드",
                "하얀색 바코드",
                "무료 바코드",
                "유료 바코드",
                "분만 병원",
                "비분만 병원",
                "구매 후",
                "구매 이후",
                "신규 바코드 구매",
                "추가 구매",
            ),
        ),
        "previewLines": (
            "정책 첫 녹화가 발생한 병원 기준으로 앱의 바코드 표시가 정해질 수 있어",
            "실제 사례 분만 병원에서 하얀 바코드를 받았어도 그 병원에서 촬영이 없고 비분만 병원에서 첫 촬영이 먼저 나가면 앱에는 핑크 바코드로 보일 수 있어",
            "영향 표시상 엣지케이스라 실제 녹화가 차단되거나 신규 바코드 구매가 바로 필요한 상황은 아니야",
            "확인 포인트 첫 recording hospital이 어디인지와 분만 병원에서 실제 첫 촬영이 없었는지 먼저 확인해",
            "조치 고객에게 앱 표시와 실제 사용 가능 여부가 다를 수 있다고 안내하고 추가 구매는 필요 없다고 설명해",
        ),
    },
    # V2 0b97b5c의 검증 로직과 2026-10-29 확정한 설명 범위를 따른다.
    # 세 정책과 예시, 기존 사용자 적용, 조합을 합성 입력의 다섯 줄 안에 보존한다.
    {
        "pageId": _BARCODE_BLOCKING_POLICY_PAGE_ID,
        "section": "운영 정책",
        "kind": "policy",
        "priority": "high",
        "title": _BARCODE_BLOCKING_POLICY_TITLE,
        "keywords": (
            "바코드 차단 정책",
            "바코드 차단",
            *_BARCODE_BLOCKING_POLICY_ALIASES,
            "1년 차단",
            "핑크 차단",
            "핑크 기간 차단",
            "기간 차단",
            "60일",
            "핑크 바코드",
            "핑크바코드",
            "무료 바코드",
            "유료 바코드",
            "유료화",
            "미유료",
            "유효성 검사",
            "분만 병원",
            "바코드 검증",
            "유효성 검증",
            "검증 해제",
            "검증 풀면",
            "녹화 차단",
            "녹화 가능",
            "녹화 불가능",
            "녹화 진행",
            "invalid barcode",
            "invalid_barcode",
            "ln_invalid_barcode",
        ),
        "requiredTokenGroups": (
            (
                "핑크 바코드",
                "핑크바코드",
                "무료 바코드",
                "유료화",
                "미유료",
                "바코드",
                "핑크 차단",
                "핑크차단",
                "핑크 기간",
                "핑크기간",
                "1년 차단",
                "1년차단",
                *_BARCODE_BLOCKING_POLICY_ALIASES,
                "박스",
                "invalid barcode",
                "invalid_barcode",
                "ln_invalid_barcode",
            ),
            (
                "차단",
                "정책",
                "규칙",
                "검증",
                "유효성 검사",
                "유효성 검증",
                "검증 해제",
                "검증 풀면",
                "녹화 차단",
                "녹화 가능",
                "녹화 불가능",
                "녹화 진행",
            ),
        ),
        "previewLines": (
            "1년 차단: 일반 바코드와 핑크바코드는 최초 등록 후 12개월이 지나면 새 녹화를 막아. 예: 2025년 10월 1일 등록 → 2026년 10월 1일 같은 시각부터 차단.",
            "핑크 차단: 예외 승인된 번호를 제외한 핑크바코드는 사용 기간과 관계없이 막아. 예: 오늘 처음 사용하는 핑크바코드도 차단.",
            "핑크 기간 차단: 핑크바코드만 최초 등록 후 설정한 일수가 지나면 막아. 기본은 60일이고 예외 승인된 번호는 제외돼. 예: 10월 1일 낮 12시 등록 → 11월 30일 낮 12시부터 차단.",
            "기간 기준: 최초 병원 이력의 첫 영상 서버 등록 시점이야. 설정 전 사용자도 포함해 이미 기간이 지났으면 다음 스캔부터 막아. 설정이 반영된 장비의 새 녹화에 적용하고 기존 영상 조회와 진행 중인 녹화에는 영향이 없어.",
            "설정 조합: 켜진 정책 중 하나라도 조건에 걸리면 차단돼. 핑크바코드를 60일 동안 허용하려면 핑크 차단은 끄고 핑크 기간 차단을 60일로 켜야 해. 1년 차단을 함께 켜면 일반은 12개월, 핑크는 60일 기준이야.",
        ),
    },
)


def _company_notion_token() -> str:
    # 회사 레이어는 개인 Notion 토큰으로 절대 fallback하지 않는다.
    return str(cs.NOTION_TOKEN_COMPANY or "").strip()


def _resolve_company_notion_token(token: str | None = None) -> str:
    resolved_token = str(token or "").strip() or _company_notion_token()
    if not resolved_token:
        raise RuntimeError("NOTION_TOKEN_COMPANY가 필요해")
    return resolved_token


def _resolve_notion_root_page_id(root_page_id: str | None = None) -> str:
    # 테스트용 공개 설정과 회사 운영 문서 root를 명확히 분리한다.
    return str(root_page_id or cs.THREAD_PLAYBOOK_NOTION_ROOT_PAGE_ID or "").strip()


def _is_company_notion_configured(root_page_id: str | None = None) -> bool:
    notion_token = _company_notion_token()
    return bool(
        notion_token
        and _resolve_notion_root_page_id(root_page_id)
        and _is_notion_configured(token=notion_token)
    )


def _notion_index_token_scope(token: str | None = None) -> str:
    return _notion_token_scope(token)


def _notion_index_cache_key(root_page_id: str, token: str | None = None) -> str:
    return f"{_notion_index_token_scope(token)}:{_normalize_notion_id(root_page_id)}"


_NOTION_QUERY_EXPANSIONS = (
    {
        "tokens": (
            "핑크 바코드",
            "무료 바코드",
            "유료 바코드",
            "바코드 동기화",
            "cfg1_barcode_sync_date",
        ),
        "aliases": (
            "핑크 바코드",
            "무료 바코드",
            "유료 바코드",
            "바코드 동기화",
            "분만 병원",
            "비분만 병원",
            "온라인 상태",
        ),
    },
    {
        "tokens": (
            "바코드 차단",
            "1년 차단",
            "핑크 차단",
            "핑크 기간 차단",
            *_BARCODE_BLOCKING_POLICY_ALIASES,
            "유효성 검사",
            "유효성 검증",
            "바코드 검증",
            "invalid barcode",
            "invalid_barcode",
            "ln_invalid_barcode",
        ),
        "aliases": (
            "바코드 검증",
            "유효성 검증",
            "검증 해제",
            "녹화 차단",
            "핑크 바코드",
        ),
    },
    {
        "tokens": ("restart_detected", "재시작", "restart", "reboot"),
        "aliases": ("재시작", "재부팅", "restart", "reboot", "멈춤", "비정상 재부팅"),
    },
    {
        "tokens": ("ffmpeg_sigterm", "sigterm"),
        "aliases": ("ffmpeg", "sigterm", "녹화 실패", "업로드 실패"),
    },
    {
        "tokens": (
            "자동 녹화",
            "녹화 자동 시작",
            "녹화 시작 음성",
            "녹화시작 안내음성",
            "재녹화",
            "resource busy",
            "/dev/video0",
        ),
        "aliases": (
            "자동 녹화 시작",
            "파란 LED",
            "모션 감지 대기",
            "C_STOPSESS",
            "ffmpeg",
            "Device or resource busy",
            "캡처보드 점유",
            "10초 대기",
        ),
    },
    {
        "tokens": ("stalled", "stall"),
        "aliases": ("stalled", "stall", "recording may be stalled", "녹화 지연"),
    },
    {
        "tokens": ("timestamp", "dts", "pts", "invalid dropping"),
        "aliases": ("timestamp", "dts", "pts", "invalid dropping", "캡처보드", "영상 입력"),
    },
    {
        "tokens": ("eai_again", "jwt", "uploader", "endpoint", "네트워크"),
        "aliases": ("네트워크", "통신", "업로드", "dns", "jwt", "eai_again"),
    },
    {
        "tokens": (
            "방화벽",
            "firewall",
            "mda",
            "status none",
            "ssh",
            "원격 접속",
            "원격 연결",
            "모니터링",
            "에이전트",
        ),
        "aliases": (
            "병원 방화벽",
            "방화벽",
            "MDA",
            "원격 접속",
            "원격 연결",
            "SSH",
            "status NONE",
            "모니터링",
            "영상 업로드 정상",
            "네트워크",
        ),
    },
    {
        "tokens": ("노이즈", "잡음", "아티팩트", "지지직", "울림", "웅"),
        "aliases": (
            "노이즈",
            "잡음",
            "소리 잡음",
            "화면 잡음",
            "전기적 아티팩트",
            "그라운드 루프",
            "ei 코어",
            "페라이트",
        ),
    },
)
_NOTION_PLAYBOOK_TOPIC_RULES = (
    {
        "tokens": (
            "led",
            "엘이디",
            "초록불",
            "빨간불",
            "파란불",
            "warning",
            "error",
            "ready",
            "busy",
            "깜빡",
            "패턴",
            "증상",
        ),
        "titles": (
            "마미박스 장비 LED 상태표시등",
        ),
    },
    {
        "tokens": (
            "설명",
            "소개",
            "개요",
            "뭐야",
            "무엇",
            "대해",
            "녹화 취소",
            "취소 음성",
            "취소 안내 음성",
            "종료 스캔",
            "중지 스캔",
            "cancel",
        ),
        "titles": (
            "마미박스 프로세스 순서",
            "마미박스 버전별 운용 장비 목록",
            "마미박스 장비 캡처보드",
        ),
    },
    {
        "tokens": ("ffmpeg", "sigterm", "stall", "stalled", "thumbnail", "recording", "녹화", "업로드"),
        "titles": (
            "자동 녹화 시작 후 즉시 재녹화 실패",
            "초음파 영상 업로드 이슈 분석 가이드",
            "초음파 영상 업로드 반복 실패",
            "초음파 영상 녹화불가(화면 신호 없음)",
            "초음파 영상 확인",
            "로그 패턴 분석 가이드",
        ),
    },
    {
        "tokens": (
            "자동 녹화",
            "녹화 자동 시작",
            "녹화 시작 음성",
            "녹화시작 안내음성",
            "재녹화",
            "resource busy",
            "Device or resource busy",
            "파란 LED",
            "파란 led",
            "모션 감지 대기",
        ),
        "titles": (
            "자동 녹화 시작 후 즉시 재녹화 실패",
        ),
    },
    {
        "tokens": (
            "방화벽",
            "firewall",
            "mda",
            "status none",
            "ssh",
            "원격 접속",
            "원격 연결",
            "모니터링",
            "에이전트",
        ),
        "titles": (
            "병원 방화벽으로 MDA/원격 접속이 안 될 때",
            "초음파 영상 업로드 안됨(네트워크 이슈)",
            "네트워크 환경 가이드라인",
        ),
    },
    {
        "tokens": ("network", "dns", "jwt", "eai_again", "업로드", "네트워크", "통신"),
        "titles": (
            "초음파 영상 업로드 안됨(네트워크 이슈)",
            "초음파 영상 업로드 반복 실패",
            "초음파 영상 업로드 이슈 분석 가이드",
        ),
    },
    {
        "tokens": ("/dev/video", "video device", "timestamp", "dts", "pts", "화면 신호 없음", "캡처보드", "영상 입력"),
        "titles": (
            "초음파 영상 녹화불가(화면 신호 없음)",
            "초음파 영상 확인",
            "로그 패턴 분석 가이드",
            "마미박스 장비 캡처보드",
        ),
    },
    {
        "tokens": ("noise", "audio", "소리", "오디오", "노이즈", "잡음"),
        "titles": (
            "초음파 영상 소리 잡음(노이즈)",
            "마미박스 소리 없음",
            "마미박스 장비 스피커",
            "마미박스 장비 사운드케이블(2RCA or 3.5mm to 3.5mm)",
        ),
    },
    {
        "tokens": ("artifact", "아티팩트", "전기적", "화면 잡음"),
        "titles": (
            "초음파 화면 잡음(전기적 아티팩트)",
            "마미박스 장비 그라운드 루프 아이솔레이터",
            "마미박스 장비 RGB 케이블 및 RGB to HDMI 컨버터",
        ),
    },
    {
        "tokens": (
            "reboot",
            "restart",
            "restart_detected",
            "memory",
            "메모리",
            "재부팅",
            "재시작",
            "멈춤",
            "비정상 종료",
        ),
        "titles": (
            "299버전 메모리 문제 확인 및 조치",
            "마미박스 멈춤 & 비정상 재부팅",
            "마미박스 부팅 불가(파일 시스템 손상)",
        ),
    },
    {
        "tokens": ("capture", "captured", "이미지 캡처", "캡처 불가"),
        "titles": (
            "마미박스 초음파 이미지 캡처 불가",
            "초음파 영상 확인",
        ),
    },
    {
        "tokens": (
            "핑크 바코드",
            "무료 바코드",
            "유료 바코드",
            "바코드 동기화",
            "cfg1_barcode_sync_date",
            "분만 병원",
            "비분만 병원",
            "동기화",
        ),
        "titles": (
            "바코드 동기화: 분만 병원에서 핑크 바코드가 스캔되는 경우",
        ),
    },
    {
        "tokens": (
            "유효성 검사",
            "유효성 검증",
            "바코드 검증",
            "invalid barcode",
            "invalid_barcode",
            "ln_invalid_barcode",
        ),
        "titles": (
            _BARCODE_BLOCKING_POLICY_TITLE,
        ),
    },
    {
        "tokens": ("scanner", "barcode scanner", "바코드 스캐너"),
        "titles": (
            "바코드 스캐너 작동 문제",
        ),
    },
)
_PLAYBOOK_PRIORITY_WEIGHT = {
    "high": 3,
    "medium": 2,
    "low": 1,
}


def _resolve_playbook_page_id(value: object) -> str:
    raw = str(value or "").strip()
    normalized = _normalize_notion_id(raw)
    return normalized or raw


def _normalize_notion_lookup_text(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").strip().lower())


def _extract_notion_lookup_terms(text: str) -> list[str]:
    parts = re.split(r"[^0-9A-Za-z가-힣._+-]+", text or "")
    return [part for part in parts if len(part.strip()) >= 2]


def _build_notion_preview_lines(lines: list[str] | None, query_text: str, *, max_lines: int = 8) -> list[str]:
    query_terms = {
        _normalize_notion_lookup_text(term)
        for term in _extract_notion_lookup_terms(query_text)
        if _normalize_notion_lookup_text(term)
    }
    scored: list[tuple[int, int, str]] = []
    seen: set[str] = set()

    for index, raw_line in enumerate(lines or []):
        stripped = str(raw_line or "").strip()
        if not stripped:
            continue
        normalized = _normalize_notion_lookup_text(stripped)
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)

        score = 0
        if ":" in stripped:
            score += 4
        if stripped.startswith("- "):
            score += 2
        if stripped.startswith("#"):
            score -= 2
        if len(stripped) <= 18 and ":" not in stripped:
            score -= 2
        if any(term and term in normalized for term in query_terms):
            score += 7
        if any(
            token in stripped
            for token in (
                "정책:",
                "전제:",
                "확인 포인트:",
                "운영 기준",
                "재부팅",
                "재시작",
                "동기화",
                "원인",
                "조치",
                "실제 사례",
            )
        ):
            score += 4

        scored.append((score, index, stripped[:160]))

    scored.sort(key=lambda item: (item[0], -item[1]), reverse=True)
    return [line for _, _, line in scored[: max(1, max_lines)]]


def _parse_notion_rag_index_line(text: str) -> dict[str, Any] | None:
    matched = _RAG_INDEX_LINE_PATTERN.match((text or "").strip())
    if not matched:
        return None

    raw_keywords = [keyword.strip() for keyword in matched.group("keywords").split(",") if keyword.strip()]
    return {
        "pageId": _normalize_notion_id(matched.group("page_id")),
        "section": matched.group("section").strip(),
        "kind": matched.group("kind").strip(),
        "priority": matched.group("priority").strip().lower(),
        "title": matched.group("title").strip(),
        "keywords": raw_keywords,
    }


def _build_fallback_notion_rag_index(
    root_page_id: str,
    *,
    token: str | None = None,
    blocks: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    notion_token = _resolve_company_notion_token(token)
    root_blocks = blocks
    if root_blocks is None:
        root_blocks = _fetch_all_notion_blocks(root_page_id, token=notion_token, max_blocks=0)
    current_section = ""
    entries: list[dict[str, Any]] = []
    for block in root_blocks:
        if not isinstance(block, dict):
            continue
        block_type = block.get("type")
        if block_type == "heading_1":
            current_section = _extract_block_text(block)
            continue
        if block_type != "child_page":
            continue
        title = _extract_block_text(block)
        if not title:
            continue
        section = current_section or "기타"
        entries.append(
            {
                "pageId": _normalize_notion_id(str(block.get("id") or "")),
                "section": section,
                "kind": "runbook" if "장애" in section or "문제" in title or "불가" in title else "guide",
                "priority": "high" if "장애" in section else "medium",
                "title": title,
                "keywords": _extract_notion_lookup_terms(title)[:8],
            }
        )
    return entries


def _load_notion_rag_index(root_page_id: str, *, token: str | None = None) -> list[dict[str, Any]]:
    notion_token = _resolve_company_notion_token(token)
    normalized_root_id = _normalize_notion_id(root_page_id)
    cache_key = _notion_index_cache_key(normalized_root_id, notion_token)
    now = time.time()
    cached = _NOTION_INDEX_CACHE.get(cache_key)
    if isinstance(cached, dict) and float(cached.get("expires_at") or 0) > now:
        cached_entries = cached.get("entries")
        if isinstance(cached_entries, list):
            return cached_entries

    # 운영 root의 인덱스는 기본 preview 제한을 넘어갈 수 있으므로 끝까지 읽는다.
    blocks = _fetch_all_notion_blocks(normalized_root_id, token=notion_token, max_blocks=0)
    entries: list[dict[str, Any]] = []
    in_index = False
    for block in blocks:
        if not isinstance(block, dict):
            continue
        block_type = block.get("type")
        text = _extract_block_text(block)
        if block_type == "heading_2" and text == _RAG_INDEX_HEADING:
            in_index = True
            continue
        if not in_index:
            continue
        if block_type in {"heading_1", "heading_2", "heading_3"}:
            break
        if block_type != "bulleted_list_item":
            continue
        entry = _parse_notion_rag_index_line(text)
        if entry is not None:
            entries.append(entry)

    fallback_entries = _build_fallback_notion_rag_index(
        normalized_root_id,
        token=notion_token,
        blocks=blocks,
    )
    seen_page_ids = {
        _normalize_notion_id(str(entry.get("pageId") or ""))
        for entry in entries
        if isinstance(entry, dict) and str(entry.get("pageId") or "").strip()
    }
    for entry in fallback_entries:
        if not isinstance(entry, dict):
            continue
        page_id = _normalize_notion_id(str(entry.get("pageId") or ""))
        if page_id in seen_page_ids:
            continue
        seen_page_ids.add(page_id)
        entries.append(entry)

    _NOTION_INDEX_CACHE[cache_key] = {
        "expires_at": now + _NOTION_CACHE_TTL_SEC,
        "entries": entries,
    }
    return entries


def _build_notion_lookup_query(question: str, evidence_payload: dict[str, Any] | None = None) -> str:
    parts = [(question or "").strip()]
    if not isinstance(evidence_payload, dict):
        return _normalize_notion_lookup_text(" ".join(part for part in parts if part))

    route = str(evidence_payload.get("route") or "").strip()
    if route:
        parts.append(route)

    if isinstance(evidence_payload.get("analysisResult"), str):
        parts.append(str(evidence_payload.get("analysisResult") or "")[:2000])

    request = evidence_payload.get("request") if isinstance(evidence_payload.get("request"), dict) else {}
    for key in ("mode", "question", "date"):
        value = request.get(key)
        if isinstance(value, str) and value.strip():
            parts.append(value.strip())

    values = evidence_payload.get("classificationTags")
    if isinstance(values, list):
        parts.extend(str(value).strip() for value in values if str(value).strip())

    for record in (evidence_payload.get("records") or [])[:2]:
        if not isinstance(record, dict):
            continue
        if isinstance(record.get("classificationTags"), list):
            parts.extend(
                str(value).strip()
                for value in record.get("classificationTags") or []
                if str(value).strip()
            )
        for field in ("recordingResult", "topErrorMessage", "firstFfmpegError", "causeHint"):
            value = record.get(field)
            if isinstance(value, str) and value.strip():
                parts.append(value.strip())
        for group in (record.get("topErrorGroups") or [])[:3]:
            if not isinstance(group, dict):
                continue
            for field in ("component", "signature", "sampleMessage"):
                value = group.get(field)
                if isinstance(value, str) and value.strip():
                    parts.append(value.strip())

    session = evidence_payload.get("session") if isinstance(evidence_payload.get("session"), dict) else {}
    if isinstance(session, dict):
        if isinstance(session.get("classificationTags"), list):
            parts.extend(
                str(value).strip()
                for value in session.get("classificationTags") or []
                if str(value).strip()
            )
        for field in ("routerCauseHint", "firstFfmpegError", "recordingResult"):
            value = session.get(field)
            if isinstance(value, str) and value.strip():
                parts.append(value.strip())
        representative = session.get("representativeErrorGroup")
        if isinstance(representative, dict):
            for field in ("component", "signature", "sampleMessage"):
                value = representative.get(field)
                if isinstance(value, str) and value.strip():
                    parts.append(value.strip())

    raw_query = " ".join(part for part in parts if part)
    normalized_query = _normalize_notion_lookup_text(raw_query)
    expansion_terms: list[str] = []
    for rule in _NOTION_QUERY_EXPANSIONS:
        tokens = tuple(_normalize_notion_lookup_text(token) for token in (rule.get("tokens") or ()))
        if not any(token and token in normalized_query for token in tokens):
            continue
        expansion_terms.extend(str(alias).strip() for alias in (rule.get("aliases") or ()) if str(alias).strip())

    if expansion_terms:
        normalized_query = _normalize_notion_lookup_text(f"{raw_query} {' '.join(expansion_terms)}")
    return normalized_query


def _score_notion_playbook_entry(entry: dict[str, Any], query_text: str, route: str) -> tuple[int, list[str]]:
    score = 0
    matched_terms: list[str] = []
    seen_tokens: set[str] = set()
    normalized_title = _normalize_notion_lookup_text(str(entry.get("title") or ""))
    normalized_section = _normalize_notion_lookup_text(str(entry.get("section") or ""))
    normalized_priority = _normalize_notion_lookup_text(str(entry.get("priority") or "medium"))

    if not query_text:
        return 0, matched_terms

    if route in {"barcode_log_analysis", "barcode_log_error_summary_session", "recording_failure_analysis"}:
        if normalized_section == "마미박스 장애 대응":
            score += 6
        if _normalize_notion_lookup_text(str(entry.get("kind") or "")) == "runbook":
            score += 4

    title_terms = _extract_notion_lookup_terms(str(entry.get("title") or ""))
    keywords = [str(keyword).strip() for keyword in (entry.get("keywords") or []) if str(keyword).strip()]
    if normalized_title and normalized_title in query_text:
        score += 12
        matched_terms.append(str(entry.get("title") or ""))

    for token in [*keywords, *title_terms]:
        normalized_token = _normalize_notion_lookup_text(token)
        if not normalized_token or normalized_token in seen_tokens or normalized_token not in query_text:
            continue
        seen_tokens.add(normalized_token)
        if token not in matched_terms:
            matched_terms.append(token)
        base_weight = 5 if token in keywords else 3
        if normalized_token in _LOW_SIGNAL_NOTION_TERMS:
            base_weight = 1
        score += base_weight

    for rule in _NOTION_PLAYBOOK_TOPIC_RULES:
        tokens = tuple(_normalize_notion_lookup_text(token) for token in rule.get("tokens") or [])
        if not any(token and token in query_text for token in tokens):
            continue
        title_matches = {_normalize_notion_lookup_text(title) for title in (rule.get("titles") or [])}
        if normalized_title in title_matches:
            score += 20

    # 우선순위만 높은 무관한 페이지를 읽거나 답변의 근거로 선택하지 않는다.
    if score > 0:
        score += _PLAYBOOK_PRIORITY_WEIGHT.get(normalized_priority, 0)
    return score, matched_terms[:6]


def _is_notion_overview_query(question: str) -> bool:
    text = (question or "").strip()
    if not text:
        return False
    if not any(token in text for token in ("마미박스", "베이비매직")):
        return False
    return any(token in text for token in _NOTION_OVERVIEW_QUERY_TOKENS)


def _build_notion_overview_reference(root_page_id: str, *, token: str | None = None) -> dict[str, Any]:
    payload = _load_notion_page_content_cached(
        root_page_id,
        token=_resolve_company_notion_token(token),
    )
    lines = [str(line or "").strip() for line in (payload.get("lines") or [])]
    preview_lines = [str(payload.get("title") or "").strip() or "마미박스 운영 문서"]
    seen_sections: set[str] = set()

    for index, raw_line in enumerate(lines):
        line = raw_line.strip()
        if line not in _NOTION_OVERVIEW_SECTION_TITLES or line in seen_sections:
            continue
        seen_sections.add(line)
        summary = ""
        for next_line in lines[index + 1 : index + 6]:
            candidate = next_line.strip()
            if not candidate or candidate in _NOTION_OVERVIEW_SECTION_TITLES:
                if candidate in _NOTION_OVERVIEW_SECTION_TITLES:
                    break
                continue
            if candidate in {"문서 사용 순서", "RAG 인덱스"}:
                continue
            if candidate.startswith("- page_id=") or candidate.startswith("- ") or candidate.startswith("1. "):
                continue
            summary = candidate
            break
        preview_lines.append(f"{line}: {summary}" if summary else line)
        if len(preview_lines) >= 6:
            break

    return {
        "pageId": _normalize_notion_id(root_page_id),
        "title": str(payload.get("title") or "").strip() or "마미박스 운영 문서",
        "section": "루트",
        "kind": "overview",
        "priority": "high",
        "keywords": ["마미박스", "운영", "문서", "개요"],
        "matchedKeywords": ["마미박스", "개요"],
        "score": 100,
        "url": payload.get("url") or "",
        "previewLines": preview_lines,
        "plainText": "\n".join(preview_lines[:8]).strip(),
    }


def _select_notion_playbooks(
    question: str,
    *,
    evidence_payload: dict[str, Any] | None = None,
    root_page_id: str | None = None,
    max_results: int = 3,
) -> list[dict[str, Any]]:
    notion_token = _company_notion_token()
    target_root_page_id = _resolve_notion_root_page_id(root_page_id)
    if not _is_company_notion_configured(target_root_page_id):
        return []

    route = ""
    if isinstance(evidence_payload, dict):
        route = str(evidence_payload.get("route") or "").strip().lower()

    query_text = _build_notion_lookup_query(question, evidence_payload)
    if not query_text:
        return []

    scored_entries: list[tuple[int, dict[str, Any], list[str]]] = []
    for entry in _load_notion_rag_index(target_root_page_id, token=notion_token):
        if not isinstance(entry, dict):
            continue
        score, matched_terms = _score_notion_playbook_entry(entry, query_text, route)
        if score <= 0:
            continue
        scored_entries.append((score, entry, matched_terms))

    scored_entries.sort(
        key=lambda item: (
            item[0],
            _PLAYBOOK_PRIORITY_WEIGHT.get(str((item[1] or {}).get("priority") or "medium").lower(), 0),
            str((item[1] or {}).get("title") or ""),
        ),
        reverse=True,
    )

    selected: list[dict[str, Any]] = []
    seen_page_ids: set[str] = set()
    for score, entry, matched_terms in scored_entries:
        page_id = _resolve_playbook_page_id(entry.get("pageId"))
        if page_id in seen_page_ids:
            continue
        seen_page_ids.add(page_id)
        page_content = _load_notion_page_content_cached(page_id, token=notion_token)
        preview_lines = _build_notion_preview_lines(
            page_content.get("lines") or [],
            query_text,
            max_lines=8,
        )
        selected.append(
            {
                "pageId": page_id,
                "title": entry.get("title"),
                "section": entry.get("section"),
                "kind": entry.get("kind"),
                "priority": entry.get("priority"),
                "keywords": entry.get("keywords") or [],
                "matchedKeywords": matched_terms,
                "score": score,
                "url": page_content.get("url") or "",
                "previewLines": preview_lines,
                "plainText": str(page_content.get("plainText") or "")[:2000],
            }
        )
        if len(selected) >= max(1, max_results):
            break

    return selected


def _matches_local_playbook_query(entry: dict[str, Any], query_text: str) -> bool:
    for group in entry.get("requiredTokenGroups") or ():
        normalized_group = [
            _normalize_notion_lookup_text(token)
            for token in group
            if _normalize_notion_lookup_text(token)
        ]
        if normalized_group and not any(token in query_text for token in normalized_group):
            return False
    return True


def _select_local_playbooks(
    question: str,
    *,
    evidence_payload: dict[str, Any] | None = None,
    max_results: int = 3,
) -> list[dict[str, Any]]:
    route = ""
    if isinstance(evidence_payload, dict):
        route = str(evidence_payload.get("route") or "").strip().lower()

    query_text = _build_notion_lookup_query(question, evidence_payload)
    if not query_text:
        return []

    scored_entries: list[tuple[int, dict[str, Any], list[str]]] = []
    for entry in _LOCAL_PLAYBOOKS:
        if not _matches_local_playbook_query(entry, query_text):
            continue
        score, matched_terms = _score_notion_playbook_entry(entry, query_text, route)
        if score <= 0:
            continue
        scored_entries.append((score, entry, matched_terms))

    scored_entries.sort(
        key=lambda item: (
            item[0],
            _PLAYBOOK_PRIORITY_WEIGHT.get(str((item[1] or {}).get("priority") or "medium").lower(), 0),
            str((item[1] or {}).get("title") or ""),
        ),
        reverse=True,
    )

    selected: list[dict[str, Any]] = []
    seen_page_ids: set[str] = set()
    for score, entry, matched_terms in scored_entries:
        page_id = _resolve_playbook_page_id(entry.get("pageId"))
        if page_id in seen_page_ids:
            continue
        seen_page_ids.add(page_id)
        preview_lines = [
            str(line or "").strip()
            for line in (entry.get("previewLines") or [])
            if str(line or "").strip()
        ][:8]
        selected.append(
            {
                "pageId": page_id,
                "title": entry.get("title"),
                "section": entry.get("section"),
                "kind": entry.get("kind"),
                "priority": entry.get("priority"),
                "keywords": list(entry.get("keywords") or []),
                "matchedKeywords": matched_terms,
                "score": score,
                "url": str(entry.get("url") or "").strip(),
                "previewLines": preview_lines,
                "plainText": "\n".join(preview_lines)[:2000],
            }
        )
        if len(selected) >= max(1, max_results):
            break

    return selected


def _select_notion_references(
    question: str,
    *,
    evidence_payload: dict[str, Any] | None = None,
    root_page_id: str | None = None,
    max_results: int = 3,
) -> list[dict[str, Any]]:
    notion_token = _company_notion_token()
    target_root_page_id = _resolve_notion_root_page_id(root_page_id)
    limit = max(1, max_results)

    selected: list[dict[str, Any]] = []
    seen_page_ids: set[str] = set()
    remote_failed = False

    local_playbooks = _select_local_playbooks(
        question,
        evidence_payload=evidence_payload,
        max_results=limit,
    )
    # 확정된 차단 정책에 예전 Notion 설명이나 일반 개요를 섞지 않는다.
    # 로컬 정책만으로 답할 수 있어 원격 문서 장애도 이 답변을 지연시키지 않는다.
    if local_playbooks and local_playbooks[0].get("pageId") == _resolve_playbook_page_id(_BARCODE_BLOCKING_POLICY_PAGE_ID):
        return local_playbooks[:1]

    notion_configured = _is_company_notion_configured(target_root_page_id)
    if notion_configured and _is_notion_overview_query(question):
        try:
            overview_reference = _build_notion_overview_reference(target_root_page_id, token=notion_token)
        except (RuntimeError, TimeoutError, ValueError):
            # 원격 문서 장애가 로컬 운영 플레이북 답변까지 막지 않게 격리한다.
            logger.warning("Failed to load company Notion overview", exc_info=True)
            remote_failed = True
        else:
            overview_page_id = _resolve_playbook_page_id(overview_reference.get("pageId"))
            seen_page_ids.add(overview_page_id)
            selected.append(overview_reference)

    for item in local_playbooks:
        if not isinstance(item, dict):
            continue
        page_id = _resolve_playbook_page_id(item.get("pageId"))
        if page_id in seen_page_ids:
            continue
        seen_page_ids.add(page_id)
        selected.append(item)
        if len(selected) >= limit:
            return selected[:limit]

    if notion_configured and not remote_failed:
        try:
            playbooks = _select_notion_playbooks(
                question,
                evidence_payload=evidence_payload,
                root_page_id=target_root_page_id,
                max_results=limit,
            )
        except (RuntimeError, TimeoutError, ValueError):
            logger.warning("Failed to load company Notion playbooks", exc_info=True)
            playbooks = []
    else:
        playbooks = []

    for item in playbooks:
        if not isinstance(item, dict):
            continue
        page_id = _resolve_playbook_page_id(item.get("pageId"))
        if page_id in seen_page_ids:
            continue
        seen_page_ids.add(page_id)
        selected.append(item)
        if len(selected) >= limit:
            break

    return selected[:limit]


def _invalidate_notion_playbook_cache(
    root_page_id: str | None = None,
    *,
    token: str | None = None,
) -> None:
    normalized_root_id = ""
    if root_page_id:
        try:
            normalized_root_id = _normalize_notion_id(root_page_id)
        except ValueError:
            normalized_root_id = ""

    if normalized_root_id and token is not None:
        _NOTION_INDEX_CACHE.pop(_notion_index_cache_key(normalized_root_id, token), None)
    elif normalized_root_id:
        root_suffix = f":{normalized_root_id}"
        for cache_key in tuple(_NOTION_INDEX_CACHE):
            if cache_key.endswith(root_suffix):
                _NOTION_INDEX_CACHE.pop(cache_key, None)
    elif token is not None:
        token_prefix = f"{_notion_index_token_scope(token)}:"
        for cache_key in tuple(_NOTION_INDEX_CACHE):
            if cache_key.startswith(token_prefix):
                _NOTION_INDEX_CACHE.pop(cache_key, None)
    else:
        _NOTION_INDEX_CACHE.clear()

    # root의 child/page/index 변경은 connector의 page snapshot도 함께 무효화해야 한다.
    if normalized_root_id:
        _invalidate_notion_page_cache(
            normalized_root_id,
            token=token,
            all_tokens=token is None,
        )
    elif token is not None:
        _invalidate_notion_page_cache(token=token)
    else:
        _invalidate_notion_page_cache()
