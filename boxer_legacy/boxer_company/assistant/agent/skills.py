"""질문 해석에 필요한 스킬 정보만 공유한다. 실행 공급자와 인증 정보는 불러오지 않는다."""

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
)
from boxer_company.devices.voice import answer_voice_options

if TYPE_CHECKING:
    from boxer_company.assistant.answer_composer import EvidenceAnswer

QuestionHandler = Callable[[CompanyAssistantRequest, str], "CompanyAssistantResult | EvidenceAnswer | None"]


@dataclass(frozen=True, slots=True)
class Skill:
    """모델은 이름과 설명만 본다. 실행기 이름과 결과의 처리 범위는 서버에서 결정한다.

    API가 추가한 스킬은 기본적으로 단독 위임만 가능하다. 기존 실행기와 모델에
    보여 주는 이름이 다를 때만 executor를 지정한다.
    """

    name: str
    description: str
    executor: str | None = None
    group: Literal["summary", "analysis", "structured", "knowledge", "device", "incident", "delegated"] = "delegated"
    access: Literal["basic", "operations", "diagnostic"] = "basic"
    handler: QuestionHandler | None = None
    search_topic: str | None = None
    clarification: str | None = None

    @property
    def route_name(self) -> str:
        """전용 스킬이 공유하는 서버 실행기와 모델이 고른 이름을 구분한다."""
        return self.executor or self.name


_SKILLS = (
    # 운영 웹은 아래 녹화 집계 세 가지에만 접근한다. 슬랙에서도 같은 뜻으로 해석한다.
    Skill(
        "video_count",
        "전체, 하루 또는 기간별 녹화 건수. 개수를 물은 뒤 기간만 바꾼 후속 질문도 포함.",
        group="summary",
    ),
    Skill("last_recorded_at", "가장 최근 촬영 시각이나 날짜. 지정일의 마지막 녹화도 포함.", group="summary"),
    Skill("recorded_on_date", "지정한 하루에 촬영 기록이 있는지 확인.", group="summary"),
    Skill(
        "recording_failure_analysis",
        "특정 바코드의 영상 누락, 녹화나 업로드 실패 원인. 개수 조회 뒤 적은 이유를 묻는 경우도 포함.",
        group="analysis",
    ),
    Skill("barcode_log_analysis", "바코드의 일반 로그, 스캔 시점이나 이후 이벤트 흐름. 오류만 요청한 경우는 제외.", group="analysis"),
    Skill(
        "barcode_log_errors",
        "바코드 로그에서 오류만 확인하거나 오류 원인을 분석. 스캔 이력을 빼 달라는 경우도 포함.",
        executor="barcode_log_analysis", group="analysis",
    ),
    Skill("hospital_count", "조건에 맞는 병원의 수 또는 존재 여부.", group="structured"),
    Skill("hospital_list", "조건에 맞는 병원 목록.", group="structured"),
    Skill("room_count", "병원에 등록된 병실이나 진료실의 수 또는 존재 여부.", group="structured"),
    Skill("room_list", "병원에 등록된 병실이나 진료실 목록.", group="structured"),
    Skill(
        "device_count",
        "병원, 병실 또는 저장 상태별 장비 수와 존재 여부. 개별 장비 상태는 제외.",
        group="structured",
    ),
    Skill(
        "mommybox_overview",
        "마미박스(MommyBox)가 어떤 제품인지, 병원에서의 역할과 산모가 마미톡 앱으로 영상을 보는 과정. 설치 절차나 장애 조사는 제외.",
        group="knowledge",
    ),
    Skill(
        "barcode_validation",
        "한국 마미박스의 스캔 판정 정책. NOT_REGISTERED나 미등록 바코드의 녹화 허용 원리. 개별 번호의 상태 조회는 제외.",
        group="knowledge",
    ),
    Skill(
        "barcode_sync",
        "한국 마미박스의 바코드 목록 동기화 원리와 cfg1_barcode_sync_date의 의미. 특정 사건 조사나 동기화 실행은 제외.",
        group="knowledge",
    ),
    Skill(
        "upload_guide", "영상이 서버에 올라가지 않을 때의 일반 점검 방법.", group="knowledge",
        search_topic="초음파 영상 업로드 실패 점검", clarification="촬영본이 서버에 올라오지 않는 경우",
    ),
    Skill(
        "playback_guide", "앱에서 영상을 보거나 재생할 수 없을 때의 일반 점검 방법.", group="knowledge",
        search_topic="앱 영상 재생 오류 점검", clarification="앱에서 재생되지 않는 경우",
    ),
    Skill(
        "playbook",
        "병원 현장 운영, 장비 설치, 네트워크 구성과 원격 지원에 관한 일반 절차, 사내 정책과 기능 원리. 특정 건의 상태 조회나 작업 요청은 제외.",
        group="knowledge",
    ),
    Skill(
        "device_connection",
        "한 장비의 실시간 MDA 보고 상태. 앱, 에이전트 연결과 SSH 접속 정보 유무.",
        group="device",
    ),
    Skill("device_logs", "오늘 수집된 장비 로그의 SSH 오류, 앱 소켓 끊김과 재연결 이력.", group="device"),
    Skill("scan_validation", "사건의 녹화 기록, 스캔 당시 장비 판정과 허용 사유.", group="incident"),
    Skill("restriction_history", "서버 등록과 변경 시각, 예외 내역.", group="incident"),
    Skill("sync_history", "전후 설정, 동기화 시도와 기준일.", group="incident"),
    Skill("barcode_policy", "미등록 처리와 동기화 필드 의미를 해설하는 버전별 근거.", group="incident"),
)
# 전용 응답은 기존 실행기의 파일, 출처와 대화 계약을 그대로 유지한다.
CONVERSATION = Skill(
    "conversation",
    "인사, 일반 지식, 팀 대화와 글쓰기. 병원이나 장비 운영 가이드, 실제 상태 조회와 작업 요청은 제외.",
    "company_freeform",
)
QUESTION_SKILLS = (
    CONVERSATION,
    Skill(
        "voice_options",
        "장비에서 선택할 수 있는 음성의 종류나 이름을 묻는 질문. 설정 변경, 취소, 사용법이나 장애 질문은 제외.",
        access="operations", handler=answer_voice_options,
    ),
    Skill("usage_help", "박서 사용법, 지원하는 기능과 명령 안내."),
    Skill("company_notion", "회사 노션에서 특정 페이지나 업무 내용을 검색하거나 요약해 달라는 요청."),
    Skill("weekly_recordings_summary", "전체 녹화와 신규 바코드의 주간 또는 지정 기간 합계."),
    Skill("recordings_trend", "최근 여러 주의 녹화와 신규 바코드 추이, 연속 감소, 엑셀 보고서.", "weekly_recordings_summary"),
    Skill("device_led_log_analysis", "장비 LED 점등 이력을 저장 로그에서 분석."),
    Skill("device_led_pattern_guide", "LED 색이나 깜빡임 패턴의 의미와 대처 방법."),
    # 단일 바코드 영상 집계와 조건별 집계를 구분한다. 건수 조회에 파일 목록을 보내지 않는다.
    Skill("recording_count", "병원, 병실, 하루 또는 연도별 녹화 건수와 존재 여부. 단일 바코드는 video_count.", "structured"),
    Skill("recording_search", "병원, 병실, 하루 또는 연도별 녹화 목록. 단일 바코드는 video_list.", "structured"),
    Skill("capture_count", "바코드, 병원, 병실, 하루 또는 연도별 초음파 캡처 건수와 존재 여부.", "structured"),
    Skill("capture_search", "바코드, 병원, 병실, 하루 또는 연도별 초음파 캡처 목록.", "structured"),
    Skill("video_info", "바코드로 영상의 상세 정보 조회.", executor="barcode_query"),
    Skill("video_list", "바코드로 촬영한 영상 목록 조회.", executor="barcode_query"),
    Skill("video_length", "바코드별 영상 길이 목록 조회. 하루 지정 가능.", executor="barcode_query"),
    Skill("recording_dates", "바코드로 녹화한 날짜 목록 조회.", executor="barcode_query"),
    Skill("baby_ai_list", "바코드별 베이비매직, 베이비 AI 결과 목록 조회.", executor="barcode_query"),
    Skill("barcode_evidence_freeform", "현재 질문에 바코드 하나와 녹화 기록의 해석 요청을 명시한 경우. 날짜나 장비 조건은 제외."),
    Skill(
        "diagnostic_snapshot",
        "이 스레드에 이미 저장된 장비 진단 결과에 대한 후속 질문.",
        "device_diagnostic_followup", access="diagnostic",
    ),
)


BUILTIN_SKILLS = {skill.name: skill for skill in _SKILLS}
SUMMARY_TOOLS = frozenset(skill.name for skill in _SKILLS if skill.group == "summary")
# 구버전 분류기와 에이전트 모두 같은 등록 정보에서 조회 이름과 실행 범위를 얻는다.
READ_TOOLS = tuple(skill.name for skill in _SKILLS if skill.group in {"summary", "analysis", "structured", "knowledge"})
STRUCTURED_READ_INTENTS = frozenset(skill.name for skill in _SKILLS if skill.group == "structured")
PLAYBOOK_TOPICS = {skill.name: skill.search_topic for skill in _SKILLS if skill.group == "knowledge"}
DEVICE_TOOLS = tuple(skill.name for skill in _SKILLS if skill.group == "device")
INCIDENT_TOOLS = tuple(skill.name for skill in _SKILLS if skill.group == "incident")
REQUIRED_INCIDENT_TOOLS = tuple(name for name in INCIDENT_TOOLS if name != "barcode_policy")


def describe_skills(skills: tuple[Skill, ...]) -> str:
    """도구 열거형과 같은 목록을 설명해 권한이 없는 기능의 이름과 동작을 노출하지 않는다."""
    return "".join(f"- {skill.name} — {skill.description}\n" for skill in skills)


# 구버전의 단일 의도 해석기도 일반 질문과 같은 이름과 설명을 사용한다.
READ_TOOL_DESCRIPTIONS = describe_skills(tuple(BUILTIN_SKILLS[name] for name in READ_TOOLS))
