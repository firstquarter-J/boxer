"""웹 지도 검색. 모델은 화면의 읽기 필터 이름만 고를 수 있다."""

import re
from collections.abc import Callable

_FILTERS = {
    "openZero": "진료시간 중 녹화 0건", "zero": "오늘 녹화 0건", "drop": "평소보다 녹화량 급감", "recordings": "녹화량 순위",
    "attention": "확인 필요", "healthy": "양호", "unknown": "장비 상태 미확인",
    "offline": "연결 끊김 보고", "alerts": "최근 7일 장비 알림",
    "captureboard": "최근 7일 캡처보드 이상", "recording": "최근 7일 녹화 이상",
    "older": "관측 최고 버전 미만", "versions": "앱 버전 분포", "failed": "업데이트 실패",
    "afterAlert": "버전 변경 후 알림", "success": "업데이트 완료", "requested": "업데이트 요청", "compare": "검색된 병원의 공통점",
    "paid": "유료병원", "free": "무료병원", "all": "조건 초기화", "unsupported": "지원 외 질문",
}
_REGIONS = (
    "서울", "경기", "인천", "강원", "부산", "대구", "광주", "대전", "울산", "세종", "제주",
    "충북", "충남", "전북", "전남", "경북", "경남", "광명", "수원", "성남", "강남구", "송파구",
    "뉴욕", "로스앤젤레스", "자카르타", "하노이",
)
_COUNTRIES = {"한국": "kr", "국내": "kr", "미국": "us", "베트남": "vn", "인도네시아": "id"}
_RULES = (
    ("compare", "공통|비교해|비슷한점"),
    ("all", "초기화|전부다시|전체보기|필터해제"),
    ("afterAlert", "(업데이트|배포|버전).*(후|뒤).*(문제|장애|이상|오류|알림)"),
    ("zero", r"(녹화|촬영).*((?<![0-9])0건|영건|한건도|한번도|하나도|없|안된|안했|안한|제로)"),
    ("drop", "(급감|감소|저조|줄어|줄었|떨어|적은)"),
    ("captureboard", "캡[쳐처]보드|captureboard"), ("recording", "(녹화|촬영).*(오류|실패|장애|에러|이상발생)"),
    ("recordings", "녹화|촬영"), ("older", "구버전|오래된버전|이전버전|낮은버전"),
    ("failed", "(업데이트|배포).*(실패|오류)"), ("success", "(업데이트|배포).*(성공|완료)"),
    ("requested", "업데이트.*(중|요청)"), ("versions", "버전|업데이트|배포현황"),
    ("unknown", "미확인|알수없|보고없"), ("offline", "끊|오프라인|연결안|단절"),
    ("alerts", "(장애|이상|알림|오류).*(빈도|발생|반복|횟수)|7일|일주일|한주간"),
    ("attention", "문제|점검|확인필요|이상|장애|주의"), ("healthy", "정상|양호"),
    ("free", "무료"), ("paid", "유료"),
)


def interpret(question: str, fallback: Callable | None = None) -> dict:
    text = re.sub(r"\s+", "", question.lower())
    # 민감 식별자나 변경 의도, 지원하지 않는 기간과 부정 조건은 모델에 전달하지 않는다.
    if not text or re.search(
        r"\d{7,}|@|https?://|바코드|환자|전화|주소록|비밀번호|토큰|[a-z0-9_-]{24,}|"
        r"재부팅|재시작|서버접속|삭제|설치해|업데이트해|발송|보내|다운로드|어제|지난달|"
        r"지난주|한달|제외|빼고|이하|미만(?!버전)|(?<!\d)(?!7일)\d+일", text,
    ):
        return {"filter": "unsupported"}
    country = next((key for name, key in _COUNTRIES.items() if name in text), None)
    area = next((value for value in _REGIONS if value in text), None)
    # 검증 주소에서 행정구역의 정식 명칭과 대조할 검색어만 만든다.
    for short, full in (("충북", "충청북도"), ("충남", "충청남도"), ("경북", "경상북도"), ("경남", "경상남도")):
        if short in text or full in text:
            area = full
            break
    version = re.search(r"([0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,5})", text)
    minimum = re.search(r"(\d{1,3}|한|두|세|네|다섯)(?:번|회|건)(?:이상|넘게|부터)", text)
    follow = any(word in text for word in ("그중", "거기", "그병원", "그럼", "이중", "여기서", "이병원들"))
    # '두 번 이상'의 이상은 장비 상태가 아니다. 이전 질문의 알림 종류를 그대로 적용한다.
    subject = text.replace(minimum.group(), "") if minimum else text
    focus = next((kind for kind, pattern in _RULES if re.search(pattern, subject)), None)
    if focus == "zero" and "진료" in text:
        focus = "openZero"
    if minimum and (focus is None or (follow and focus in {"attention", "alerts"})):
        focus = "refine"
    if not focus and version:
        focus = "versions"
    if not focus and (area or country) and follow:
        focus = "refine"
    if not focus and fallback:
        focus = fallback(question, _FILTERS)
        if not isinstance(focus, str) or focus not in _FILTERS:
            focus = "unsupported"
    if focus is None:
        focus = "unsupported"
    result = {"filter": focus, "follow": follow or focus in ("compare", "refine")}
    if country:
        result["country"] = country
    if area:
        result["region"] = area
    if version:
        result["version"] = version.group(1)
    if minimum:
        value = minimum.group(1)
        result["minimum"] = (int(value) if value.isdigit() else ("한", "두", "세", "네", "다섯").index(value) + 1)
        if "넘게" in minimum.group():
            result["minimum"] += 1
    return result
