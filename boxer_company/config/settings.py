import os
import re
from pathlib import Path

from boxer.core import settings as core_settings
from boxer_company.config.deployment import get_deployment_profile

# 국가 주소 기본값은 회사 배포 계약 하나로 정하고 공개 core에는 전파하지 않는다.
_DEPLOYMENT_PROFILE = get_deployment_profile()

# 한국 운영 지도의 병원별 주소와 좌표 검증본이다.
HOSPITAL_LOCATIONS_PATH = os.getenv("BOXER_COMPANY_HOSPITAL_LOCATIONS_PATH") or "data/kr_hospital_locations.sqlite3"


_TRUE_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_ENV_VALUES = frozenset({"0", "false", "no", "off"})


def _strict_bool_env(name: str, default: str = "false") -> bool:
    """상태 소유권을 바꾸는 신규 flag의 오타를 조용한 false로 만들지 않는다."""

    raw_value = os.getenv(name, default).strip().lower()
    if raw_value in _TRUE_ENV_VALUES:
        return True
    if raw_value in _FALSE_ENV_VALUES:
        return False
    raise ValueError(f"{name} must be a boolean")


# API와 슬랙의 순수 분류기가 같은 경계를 쓴다. 기존 읽기 해석이 꺼져 있으면
# 새 분기만 따로 켜서 작업 경로나 도구 선택을 우회할 수 없다.
AGENT_ENABLED = (
    _strict_bool_env("BOXER_COMPANY_AGENT_ENABLED")
    and os.getenv("BOXER_COMPANY_NATURAL_LANGUAGE_READ_ENABLED", "false").strip().lower()
    in _TRUE_ENV_VALUES
)

# 선택 전용 모델을 지정하지 않으면 기존 답변 모델을 그대로 쓴다.
AGENT_PLANNER_MODEL = os.getenv("BOXER_COMPANY_AGENT_PLANNER_MODEL", "").strip() or None

# 기본 사용 권한 관리자는 이름이나 배포 env만 신뢰하지 않고 고정 Slack ID와도 교차 검증한다.
BOXER_ACCESS_ADMIN_USER_ID = "U0629HDSJHG"
HYUN_USER_ID = os.getenv("HYUN_USER_ID", "").strip()
MARK_USER_ID = os.getenv("MARK_USER_ID", "").strip()
DD_USER_ID = os.getenv("DD_USER_ID", "").strip()
JUNE_USER_ID = os.getenv("JUNE_USER_ID", "").strip()
JUNO_USER_ID = os.getenv("JUNO_USER_ID", "").strip()
ROY_USER_ID = os.getenv("ROY_USER_ID", "").strip()
MARU_USER_ID = os.getenv("MARU_USER_ID", "").strip()
PAUL_USER_ID = os.getenv("PAUL_USER_ID", "").strip()
DANNY_USER_ID = os.getenv("DANNY_USER_ID", "").strip()
LUKA_USER_ID = os.getenv("LUKA_USER_ID", "").strip()
OLIVIA_USER_ID = os.getenv("OLIVIA_USER_ID", "").strip()
SAGE_USER_ID = os.getenv("SAGE_USER_ID", "").strip()

# 사람별 권한은 기능마다 나누지 않고 이 하나의 Boxer 사용 가능/불가
# 로컬 파일에서만 판정하며 별도 활성화 스위치로 검사를 우회하지 않는다.
BOXER_BASE_ACCESS_STATE_PATH = os.getenv(
    "BOXER_BASE_ACCESS_STATE_PATH",
    str(core_settings.PROJECT_ROOT / "data" / "boxer_base_access.json"),
).strip()

THREAD_PLAYBOOK_LEARNING_ENABLED = (
    os.getenv("THREAD_PLAYBOOK_LEARNING_ENABLED", "true").strip().lower()
    in {"1", "true", "yes", "on"}
)
THREAD_PLAYBOOK_NOTION_ROOT_PAGE_ID = os.getenv("THREAD_PLAYBOOK_NOTION_ROOT_PAGE_ID", "").strip()
# 회사 플레이북은 개인 Notion integration과 분리해서 읽고 쓸 수 있게 별도 토큰을 둔다.
NOTION_TOKEN_COMPANY = os.getenv("NOTION_TOKEN_COMPANY", "").strip()
# 전사 문서 검색은 마미박스 플레이북과 root/권한을 분리해서
# 작은 읽기 전용 기능으로 시작한다.
COMPANY_NOTION_SEARCH_ROOT_PAGE_ID = os.getenv("COMPANY_NOTION_SEARCH_ROOT_PAGE_ID", "").strip()
COMPANY_NOTION_SEARCH_MAX_RESULTS = int(os.getenv("COMPANY_NOTION_SEARCH_MAX_RESULTS", "5"))
COMPANY_NOTION_SEARCH_MAX_CANDIDATES = int(os.getenv("COMPANY_NOTION_SEARCH_MAX_CANDIDATES", "10"))
COMPANY_NOTION_SEARCH_PARENT_MAX_DEPTH = int(os.getenv("COMPANY_NOTION_SEARCH_PARENT_MAX_DEPTH", "12"))
COMPANY_NOTION_ANSWER_MAX_PAGES = int(os.getenv("COMPANY_NOTION_ANSWER_MAX_PAGES", "3"))
COMPANY_NOTION_CONTENT_MAX_DEPTH = int(os.getenv("COMPANY_NOTION_CONTENT_MAX_DEPTH", "4"))
COMPANY_NOTION_CONTENT_MAX_BLOCKS = int(os.getenv("COMPANY_NOTION_CONTENT_MAX_BLOCKS", "120"))
COMPANY_NOTION_EVIDENCE_MAX_CHARS = int(os.getenv("COMPANY_NOTION_EVIDENCE_MAX_CHARS", "4500"))
THREAD_PLAYBOOK_NOTION_SECTION = os.getenv(
    "THREAD_PLAYBOOK_NOTION_SECTION",
    "마미박스 장애 대응",
).strip()
THREAD_PLAYBOOK_NOTION_KIND = os.getenv("THREAD_PLAYBOOK_NOTION_KIND", "runbook").strip()
THREAD_PLAYBOOK_NOTION_PRIORITY = os.getenv("THREAD_PLAYBOOK_NOTION_PRIORITY", "high").strip()
THREAD_PLAYBOOK_LEARNING_FETCH_LIMIT = int(os.getenv("THREAD_PLAYBOOK_LEARNING_FETCH_LIMIT", "100"))
THREAD_PLAYBOOK_LEARNING_MAX_THREAD_CHARS = int(
    os.getenv("THREAD_PLAYBOOK_LEARNING_MAX_THREAD_CHARS", "12000")
)
THREAD_PLAYBOOK_LEARNING_MAX_TOKENS = int(os.getenv("THREAD_PLAYBOOK_LEARNING_MAX_TOKENS", "900"))

# HPA 코드 변경 요청은 운영 Boxer에서 직접 코드를 실행하지 않고, 격리된 GitHub Actions worker로만 보낸다.
HPA_CHANGE_REQUEST_ENABLED = (
    os.getenv("HPA_CHANGE_REQUEST_ENABLED", "false").strip().lower()
    in {"1", "true", "yes", "on"}
)
_raw_hpa_change_channel_ids = os.getenv("HPA_CHANGE_REQUEST_ALLOWED_CHANNEL_IDS", "")
HPA_CHANGE_REQUEST_ALLOWED_CHANNEL_IDS = {
    item.strip()
    for item in _raw_hpa_change_channel_ids.split(",")
    if item.strip()
}
HPA_CHANGE_GITHUB_COORDINATOR_REPOSITORY = os.getenv(
    "HPA_CHANGE_GITHUB_COORDINATOR_REPOSITORY",
    "mmtalk-app/mmb-hospital-admin-server",
).strip()
HPA_CHANGE_GITHUB_WORKFLOW_FILE = os.getenv(
    "HPA_CHANGE_GITHUB_WORKFLOW_FILE",
    "boxer-hpa-change.yml",
).strip()
HPA_CHANGE_GITHUB_API_URL = os.getenv(
    "HPA_CHANGE_GITHUB_API_URL",
    "https://api.github.com",
).strip().rstrip("/")
HPA_CHANGE_GITHUB_TOKEN = os.getenv("HPA_CHANGE_GITHUB_TOKEN", "").strip()
HPA_CHANGE_GITHUB_APP_ID = os.getenv("HPA_CHANGE_GITHUB_APP_ID", "").strip()
HPA_CHANGE_GITHUB_APP_INSTALLATION_ID = os.getenv(
    "HPA_CHANGE_GITHUB_APP_INSTALLATION_ID",
    "",
).strip()
HPA_CHANGE_GITHUB_APP_PRIVATE_KEY_PATH = os.getenv(
    "HPA_CHANGE_GITHUB_APP_PRIVATE_KEY_PATH",
    "",
).strip()
HPA_CHANGE_JOB_DB_PATH = os.getenv(
    "HPA_CHANGE_JOB_DB_PATH",
    str(core_settings.PROJECT_ROOT / "data" / "hpa_change_jobs.sqlite3"),
).strip()
HPA_CHANGE_POLL_INTERVAL_SEC = int(os.getenv("HPA_CHANGE_POLL_INTERVAL_SEC", "20"))
HPA_CHANGE_RUN_TIMEOUT_SEC = int(os.getenv("HPA_CHANGE_RUN_TIMEOUT_SEC", "10800"))
HPA_CHANGE_MAX_THREAD_CHARS = int(os.getenv("HPA_CHANGE_MAX_THREAD_CHARS", "30000"))
HPA_CHANGE_MAX_FILES = int(os.getenv("HPA_CHANGE_MAX_FILES", "5"))
# HPA 코드 첨부는 실제 파일 단위로 전달하므로 작은 snippet이 아닌 파일도 수용한다.
HPA_CHANGE_MAX_FILE_BYTES = int(os.getenv("HPA_CHANGE_MAX_FILE_BYTES", "131072"))
HPA_CHANGE_MAX_TOTAL_ATTACHMENT_BYTES = int(
    os.getenv("HPA_CHANGE_MAX_TOTAL_ATTACHMENT_BYTES", "524288")
)

RECORDING_STREAMING_RESTORE_ENABLED = (
    os.getenv("RECORDING_STREAMING_RESTORE_ENABLED", "false").strip().lower()
    in {"1", "true", "yes", "on"}
)

APP_USER_API_URL = os.getenv("APP_USER_API_URL", "").strip()
APP_USER_API_TIMEOUT_SEC = int(os.getenv("APP_USER_API_TIMEOUT_SEC", "8"))

MDA_GRAPHQL_URL = os.getenv("MDA_GRAPHQL_URL", "").strip()
MDA_ADMIN_USER_PASSWORD = os.getenv("MDA_ADMIN_USER_PASSWORD", "").strip()
MDA_SSH_OPEN_HOST = os.getenv("MDA_SSH_OPEN_HOST", "remotes.mmtalkbox.com").strip()
MDA_UI_BASE_URL = os.getenv("MDA_UI_BASE_URL", _DEPLOYMENT_PROFILE.mda_ui_base_url).strip().rstrip("/")
MDA_GRAPHQL_ORIGIN = os.getenv("MDA_GRAPHQL_ORIGIN", MDA_UI_BASE_URL).strip()
MDA_GRAPHQL_REFERER = os.getenv("MDA_GRAPHQL_REFERER", MDA_UI_BASE_URL + "/").strip()
MDA_GRAPHQL_USER_AGENT = os.getenv(
    "MDA_GRAPHQL_USER_AGENT",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36",
).strip()
MDA_API_TIMEOUT_SEC = int(os.getenv("MDA_API_TIMEOUT_SEC", "10"))
MDA_SSH_POLL_INTERVAL_SEC = int(os.getenv("MDA_SSH_POLL_INTERVAL_SEC", "2"))
MDA_SSH_POLL_TIMEOUT_SEC = int(os.getenv("MDA_SSH_POLL_TIMEOUT_SEC", "60"))
MDA_SSH_POLL_RESEND_EVERY = int(os.getenv("MDA_SSH_POLL_RESEND_EVERY", "5"))

DEVICE_SSH_USER = os.getenv("DEVICE_SSH_USER", "mommytalk").strip()
DEVICE_SSH_PASSWORD = os.getenv("DEVICE_SSH_PASSWORD", "").strip()
DEVICE_SSH_CONNECT_TIMEOUT_SEC = int(os.getenv("DEVICE_SSH_CONNECT_TIMEOUT_SEC", "8"))
DEVICE_SSH_COMMAND_TIMEOUT_SEC = int(os.getenv("DEVICE_SSH_COMMAND_TIMEOUT_SEC", "20"))
DEVICE_DIAGNOSTIC_SNAPSHOT_TTL_SEC = int(os.getenv("DEVICE_DIAGNOSTIC_SNAPSHOT_TTL_SEC", "3600"))
DEVICE_AGENT_UPDATE_WAIT_TIMEOUT_SEC = int(os.getenv("DEVICE_AGENT_UPDATE_WAIT_TIMEOUT_SEC", "600"))
DEVICE_POWER_OFF_COMMAND = os.getenv("DEVICE_POWER_OFF_COMMAND", "").strip()
DEVICE_POWER_OFF_DISPATCH_DELAY_SEC = int(os.getenv("DEVICE_POWER_OFF_DISPATCH_DELAY_SEC", "2"))
DEVICE_POWER_OFF_WAIT_TIMEOUT_SEC = int(os.getenv("DEVICE_POWER_OFF_WAIT_TIMEOUT_SEC", "60"))
# node-hid ABI 패치는 운영 장비 PM2를 재시작하므로 배포 후 별도 flag로 연다.
DEVICE_SCANNER_ABI_PATCH_ENABLED = (
    os.getenv("DEVICE_SCANNER_ABI_PATCH_ENABLED", "false").strip().lower()
    in {"1", "true", "yes", "on"}
)
DEVICE_SCANNER_ABI_PATCH_TIMEOUT_SEC = int(
    os.getenv("DEVICE_SCANNER_ABI_PATCH_TIMEOUT_SEC", "780")
)
DEVICE_SCANNER_ABI_PATCH_STATE_MAX_AGE_SEC = int(
    os.getenv("DEVICE_SCANNER_ABI_PATCH_STATE_MAX_AGE_SEC", "120")
)
DEVICE_FILE_TEMP_DIR = os.getenv("DEVICE_FILE_TEMP_DIR", "/tmp/boxer-device-files").strip()
DEVICE_FILE_TEMP_RETENTION_SEC = int(os.getenv("DEVICE_FILE_TEMP_RETENTION_SEC", "86400"))
# 슬랙 작업 응답 기본 한도(1,300초) 안에 연결 정리와 실패 안내까지 끝낼 시간을 남긴다.
DEVICE_FILE_OPERATION_TIMEOUT_SEC = max(1, int(os.getenv("DEVICE_FILE_OPERATION_TIMEOUT_SEC", "1200")))
DEVICE_FILE_IDLE_TIMEOUT_SEC = max(1, int(os.getenv("DEVICE_FILE_IDLE_TIMEOUT_SEC", "120")))
DEVICE_FILE_SEARCH_PATHS = [
    item.strip()
    for item in os.getenv(
    "DEVICE_FILE_SEARCH_PATHS",
    "/home/mommytalk/AppData/Videos,/home/mommytalk/AppData/TrashCan",
    ).split(",")
    if item.strip()
]
DEVICE_FILE_RECOVERY_ENABLED = (
    os.getenv("DEVICE_FILE_RECOVERY_ENABLED", "false").strip().lower() == "true"
)
BOX_UPLOADER_BASE_URL = os.getenv(
    "BOX_UPLOADER_BASE_URL",
    _DEPLOYMENT_PROFILE.uploader_base_url,
).strip().rstrip("/")
BOX_UPLOADER_RECORDING_PATH = os.getenv(
    "BOX_UPLOADER_RECORDING_PATH",
    "/recording/upload-v4",
).strip()
BOX_UPLOADER_TIMEOUT_SEC = int(os.getenv("BOX_UPLOADER_TIMEOUT_SEC", "120"))
UPLOADER_JWT_SECRET = os.getenv("UPLOADER_JWT_SECRET", "").strip()

# 회사 S3 버킷과 조회 상한은 공개 core의 설치 계약이 아니라 운영 정책이다.
# 회사 라우터가 이 경계를 직접 참조해 공개 settings 정리와 독립적으로 유지한다.
S3_ULTRASOUND_BUCKET = os.getenv("S3_ULTRASOUND_BUCKET", "").strip()
S3_ULTRASOUND_BUCKET_OWNER_ID = os.getenv(
    "S3_ULTRASOUND_BUCKET_OWNER_ID",
    "",
).strip()
S3_LOG_BUCKET = os.getenv("S3_LOG_BUCKET", "").strip()
S3_QUERY_MAX_KEYS = int(os.getenv("S3_QUERY_MAX_KEYS", "20000"))
S3_QUERY_MAX_ITEMS = int(os.getenv("S3_QUERY_MAX_ITEMS", "20"))
S3_QUERY_MAX_RESULT_CHARS = int(
    os.getenv("S3_QUERY_MAX_RESULT_CHARS", "3500")
)
S3_LOG_TAIL_BYTES = int(os.getenv("S3_LOG_TAIL_BYTES", "50000"))
S3_LOG_TAIL_LINES = int(os.getenv("S3_LOG_TAIL_LINES", "80"))
DB_QUERY_MAX_RESULT_CHARS = int(
    os.getenv("DB_QUERY_MAX_RESULT_CHARS", "2500")
)


def has_db_connection_settings() -> bool:
    """접속 정보 유무만 확인한다. 조회 권한과 기능 활성화 여부는 각 실행기가 검증한다."""
    return bool(
        core_settings.DB_HOST
        and core_settings.DB_USERNAME
        and core_settings.DB_PASSWORD
        and core_settings.DB_DATABASE
    )


def is_s3_query_enabled() -> bool:
    """실행기가 설정을 읽는 시점에 공통 S3 조회 플래그를 확인한다."""
    return bool(core_settings.S3_QUERY_ENABLED)


def validate_company_data_source_settings() -> None:
    """활성 회사 S3 route가 두 GetObject bucket 없이 열리지 않게 한다."""

    def _valid_bucket(value: str) -> bool:
        normalized = str(value or "").strip()
        return bool(normalized and "REPLACE_ME" not in normalized)

    if core_settings.S3_QUERY_ENABLED and not all(
        _valid_bucket(value)
        for value in (S3_ULTRASOUND_BUCKET, S3_LOG_BUCKET)
    ):
        # 공개 validator는 provider 공통 설정만 보므로 회사 bucket 계약은
        # API runtime 조립 직전에 placeholder까지 별도로 fail closed한다.
        raise ValueError("company S3 bucket configuration is missing")

DEVICE_FILE_DOWNLOAD_BUCKET = (
    os.getenv("DEVICE_FILE_DOWNLOAD_BUCKET", "").strip()
    or S3_ULTRASOUND_BUCKET
)
DEVICE_FILE_DOWNLOAD_PREFIX = os.getenv("DEVICE_FILE_DOWNLOAD_PREFIX", "temp").strip().strip("/")
DEVICE_FILE_DOWNLOAD_PRESIGNED_EXPIRES_SEC = int(
    os.getenv("DEVICE_FILE_DOWNLOAD_PRESIGNED_EXPIRES_SEC", "3600")
)
BABY_MAGIC_CDN_DEFAULT_BASE_URL = _DEPLOYMENT_PROFILE.cdn_base_url + "/"
BABY_MAGIC_CDN_BASE_URL = os.getenv(
    "BABY_MAGIC_CDN_BASE_URL",
    BABY_MAGIC_CDN_DEFAULT_BASE_URL,
).strip().rstrip("/")

MOMMYBOX_REFERENCE_ROOT = os.getenv(
    "MOMMYBOX_REFERENCE_ROOT",
    "/home/ec2-user/reference-repos/mmb-mommybox-v2",
).strip()
MOMMYBOX_REF_V211300_PATH = os.getenv(
    "MOMMYBOX_REF_V211300_PATH",
    str(Path(MOMMYBOX_REFERENCE_ROOT) / "v2.11.300"),
).strip()
MOMMYBOX_REF_LEGACY_PATH = os.getenv(
    "MOMMYBOX_REF_LEGACY_PATH",
    str(Path(MOMMYBOX_REFERENCE_ROOT) / "legacy"),
).strip()

# remote automation의 Slack 발송 receipt만 보존한다. 도메인 cursor와
# provider 상태는 공통 API가 소유하고 이 파일에는 payload를 저장하지 않는다.
AUTOMATION_DELIVERY_STATE_PATH = os.getenv(
    "BOXER_COMPANY_AUTOMATION_DELIVERY_STATE_PATH",
    str(core_settings.PROJECT_ROOT / "data" / "company_automation_delivery_state.json"),
).strip()
DAILY_DEVICE_ROUND_CHANNEL_ID = os.getenv("DAILY_DEVICE_ROUND_CHANNEL_ID", "").strip()
_DAILY_DEVICE_ROUND_HOSPITAL_SCOPE = (
    os.getenv("DAILY_DEVICE_ROUND_HOSPITAL_SCOPE", "free_barcode").strip().lower().replace("-", "_")
)
DAILY_DEVICE_ROUND_HOSPITAL_SCOPE = (
    _DAILY_DEVICE_ROUND_HOSPITAL_SCOPE
    if _DAILY_DEVICE_ROUND_HOSPITAL_SCOPE in {"free_barcode", "non_free_barcode", "all"}
    else "free_barcode"
)
_DAILY_DEVICE_ROUND_HOSPITAL_ORDER = (
    os.getenv("DAILY_DEVICE_ROUND_HOSPITAL_ORDER", "recordings_month_asc").strip().lower().replace("-", "_")
)
DAILY_DEVICE_ROUND_HOSPITAL_ORDER = (
    _DAILY_DEVICE_ROUND_HOSPITAL_ORDER
    if _DAILY_DEVICE_ROUND_HOSPITAL_ORDER in {"recordings_month_desc", "recordings_month_asc", "hospital_seq_asc"}
    else "recordings_month_asc"
)
DAILY_DEVICE_ROUND_TRASHCAN_PATH = os.getenv(
    "DAILY_DEVICE_ROUND_TRASHCAN_PATH",
    "/home/mommytalk/AppData/TrashCan",
).strip()
DAILY_DEVICE_ROUND_TRASHCAN_USAGE_THRESHOLD_PERCENT = int(
    os.getenv("DAILY_DEVICE_ROUND_TRASHCAN_USAGE_THRESHOLD_PERCENT", "60")
)
DAILY_DEVICE_ROUND_TRASHCAN_DELETE_AGE_DAYS = int(
    os.getenv("DAILY_DEVICE_ROUND_TRASHCAN_DELETE_AGE_DAYS", "30")
)
DEVICE_HEALTH_MONITOR_CHANNEL_ID = os.getenv(
    "DEVICE_HEALTH_MONITOR_CHANNEL_ID",
    os.getenv("DAILY_DEVICE_ROUND_CHANNEL_ID", ""),
).strip()
DEVICE_HEALTH_MONITOR_ALERT_REMINDER_HOURS = int(
    os.getenv("DEVICE_HEALTH_MONITOR_ALERT_REMINDER_HOURS", "6")
)
DEVICE_HEALTH_MONITOR_REDIS_STALE_SEC = int(os.getenv("DEVICE_HEALTH_MONITOR_REDIS_STALE_SEC", "180"))
# 대기 장비는 약 20분마다 상태를 보내므로 네트워크·수집 지연을 허용해 25분까지 신뢰한다.
DEVICE_HEALTH_MONITOR_REDIS_STANDBY_STALE_SEC = int(
    os.getenv("DEVICE_HEALTH_MONITOR_REDIS_STANDBY_STALE_SEC", "1500")
)
DEVICE_HEALTH_MONITOR_DEVICE_CACHE_TTL_SEC = int(
    os.getenv("DEVICE_HEALTH_MONITOR_DEVICE_CACHE_TTL_SEC", "86400")
)
DEVICE_HEALTH_MONITOR_EVENT_LOG_DIR = os.getenv(
    "DEVICE_HEALTH_MONITOR_EVENT_LOG_DIR",
    str(core_settings.PROJECT_ROOT / "data"),
).strip()
DEVICE_HEALTH_MONITOR_EVENT_LOG_RETENTION_DAYS = int(
    os.getenv("DEVICE_HEALTH_MONITOR_EVENT_LOG_RETENTION_DAYS", "14")
)
DEVICE_HEALTH_MONITOR_EVENT_LOG_ARCHIVE_S3_BUCKET = (
    os.getenv("DEVICE_HEALTH_MONITOR_EVENT_LOG_ARCHIVE_S3_BUCKET", "").strip()
    or core_settings.REQUEST_LOG_SQLITE_S3_BACKUP_BUCKET
)
DEVICE_HEALTH_MONITOR_EVENT_LOG_ARCHIVE_S3_PREFIX = os.getenv(
    "DEVICE_HEALTH_MONITOR_EVENT_LOG_ARCHIVE_S3_PREFIX",
    "device-health-monitor/events",
).strip().strip("/")
DEVICE_HEALTH_MONITOR_UNAVAILABLE_EVENT_SUMMARY_HOURS = int(
    os.getenv("DEVICE_HEALTH_MONITOR_UNAVAILABLE_EVENT_SUMMARY_HOURS", "6")
)
# MDA가 영속화한 확정 장비 이벤트의 Slack 대상은 기존 상태 스냅샷 감시와
# 분리하되, 비어 있으면 같은 운영 채널을 사용한다.
DEVICE_NOTIFICATION_ALERT_CHANNEL_ID = (
    os.getenv("DEVICE_NOTIFICATION_ALERT_CHANNEL_ID", "").strip()
    or DEVICE_HEALTH_MONITOR_CHANNEL_ID
)
# 관찰 목록이 장비에 남아 있어도 박서에서는 명시적으로 켠 뒤부터 알린다.
DEVICE_NOTIFICATION_WATCHED_BARCODE_ENABLED = _strict_bool_env(
    "DEVICE_NOTIFICATION_WATCHED_BARCODE_ENABLED"
)
# 길이 mismatch는 단말 파일 duration을 읽은 직후, 중앙 업로드보다 먼저 온다.
# 별도 rollout flag와 유예를 둬 중앙 객체가 정상화된 짧은 영상은 알리지 않는다.
DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_ENABLED = _strict_bool_env(
    "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_ENABLED"
)
DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC = int(
    os.getenv(
        "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC",
        "1800",
    )
)
if not 60 <= DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC <= 86_400:
    raise ValueError(
        "DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_GRACE_SEC must be "
        "between 60 and 86400"
    )
# 영상 시간과 무관하게 MommyBox uploader가 전송 전에 적용하는 파일 하한이다.
DEVICE_NOTIFICATION_VIDEO_MIN_OBJECT_BYTES = int(
    os.getenv("DEVICE_NOTIFICATION_VIDEO_MIN_OBJECT_BYTES", "128000")
)
if not 1 <= DEVICE_NOTIFICATION_VIDEO_MIN_OBJECT_BYTES <= 10_000_000:
    raise ValueError(
        "DEVICE_NOTIFICATION_VIDEO_MIN_OBJECT_BYTES must be between "
        "1 and 10000000"
    )
if DEVICE_NOTIFICATION_VIDEO_DURATION_MISMATCH_ENABLED and (
    not core_settings.AWS_REGION
    or not (
        3 <= len(S3_ULTRASOUND_BUCKET) <= 63
        and re.fullmatch(
            r"[a-z0-9][a-z0-9.-]*[a-z0-9]",
            S3_ULTRASOUND_BUCKET,
        )
        and ".." not in S3_ULTRASOUND_BUCKET
        and ".-" not in S3_ULTRASOUND_BUCKET
        and "-." not in S3_ULTRASOUND_BUCKET
    )
    or re.fullmatch(r"[0-9]{12}", S3_ULTRASOUND_BUCKET_OWNER_ID) is None
):
    # scheduler companion도 이 module을 직접 읽으므로 readiness와 별개로
    # unsafe 설정에서는 import 단계에서 fail-closed한다.
    raise ValueError(
        "video duration mismatch S3 configuration is invalid"
    )
# 캡처보드 반복 이벤트는 Sheet 처리 상태와 분리된 incident로 묶고,
# 마지막 이벤트 뒤 이 시간 동안만 같은 장애로 판단한다.
DEVICE_NOTIFICATION_CAPTUREBOARD_INCIDENT_QUIET_SEC = int(
    os.getenv(
        "DEVICE_NOTIFICATION_CAPTUREBOARD_INCIDENT_QUIET_SEC",
        "600",
    )
)
if not 60 <= DEVICE_NOTIFICATION_CAPTUREBOARD_INCIDENT_QUIET_SEC <= 86_400:
    raise ValueError(
        "DEVICE_NOTIFICATION_CAPTUREBOARD_INCIDENT_QUIET_SEC must be "
        "between 60 and 86400"
    )
DEVICE_HEALTH_SHEET_ENABLED = (
    os.getenv("DEVICE_HEALTH_SHEET_ENABLED", "false").strip().lower()
    in {"1", "true", "yes", "on"}
)
DEVICE_HEALTH_SHEET_SPREADSHEET_ID = os.getenv(
    "DEVICE_HEALTH_SHEET_SPREADSHEET_ID",
    "",
).strip()
DEVICE_HEALTH_SHEET_TAB_NAME = os.getenv(
    "DEVICE_HEALTH_SHEET_TAB_NAME",
    "Boxer 장애 감지 처리 현황",
).strip()
DEVICE_HEALTH_SHEET_TIMEOUT_SEC = int(
    os.getenv("DEVICE_HEALTH_SHEET_TIMEOUT_SEC", "10")
)
# API readiness가 검증하는 canonical SMS webhook 키만 사용해
# 설정과 실제 provider 실행 경계가 갈라지지 않게 한다.
DEVICE_HEALTH_MONITOR_SMS_WEBHOOK_URL = os.getenv(
    "DEVICE_HEALTH_MONITOR_SMS_WEBHOOK_URL",
    "",
).strip()
DEVICE_HEALTH_MONITOR_SMS_PROVIDER = os.getenv(
    "DEVICE_HEALTH_MONITOR_SMS_PROVIDER",
    "webhook" if DEVICE_HEALTH_MONITOR_SMS_WEBHOOK_URL else "none",
).strip().lower()
DEVICE_HEALTH_MONITOR_ACTION_WEBHOOK_TIMEOUT_SEC = int(
    os.getenv("DEVICE_HEALTH_MONITOR_ACTION_WEBHOOK_TIMEOUT_SEC", "10")
)
DEVICE_HEALTH_MONITOR_VOICE_GUIDE_COOLDOWN_SEC = int(
    os.getenv("DEVICE_HEALTH_MONITOR_VOICE_GUIDE_COOLDOWN_SEC", "10")
)
SOLAPI_API_KEY = os.getenv("SOLAPI_API_KEY", "").strip()
SOLAPI_API_SECRET = os.getenv("SOLAPI_API_SECRET", "").strip()
SOLAPI_FROM_NUMBER = os.getenv("SOLAPI_FROM_NUMBER", "").strip()
SOLAPI_BASE_URL = os.getenv("SOLAPI_BASE_URL", "https://api.solapi.com").strip()
SOLAPI_DELIVERY_REPORT_MAX_AGE_HOURS = int(
    os.getenv("SOLAPI_DELIVERY_REPORT_MAX_AGE_HOURS", "48")
)
SMS_DELIVERY_OUTBOX_PATH = (
    os.getenv("SMS_DELIVERY_OUTBOX_PATH", "").strip()
    or str(core_settings.PROJECT_ROOT / "data" / "sms_delivery_outbox.json")
)
SMS_DELIVERY_OUTBOX_REPAIR_GRACE_SEC = int(
    os.getenv("SMS_DELIVERY_OUTBOX_REPAIR_GRACE_SEC", "60")
)
DEVICE_STATE_REDIS_HOST = os.getenv("DEVICE_STATE_REDIS_HOST", "").strip()
DEVICE_STATE_REDIS_PORT = int(os.getenv("DEVICE_STATE_REDIS_PORT", "6379"))
DEVICE_STATE_REDIS_PASSWORD = os.getenv("DEVICE_STATE_REDIS_PASSWORD", "").strip()
DEVICE_STATE_REDIS_TLS = (
    os.getenv("DEVICE_STATE_REDIS_TLS", "false").strip().lower() in {"1", "true", "yes", "on"}
)

BARCODE_PATTERN = re.compile(r"(?<!\d)(\d{11})(?!\d)")
S3_LOG_DATE_TOKEN_PATTERN = re.compile(r"^20\d{2}-\d{2}-\d{2}$")
# 업데이트 명령의 제품명도 하이픈과 숫자를 포함한다. 장비명 위치에 있는 제품명만
# 제외해 같은 접두사를 가진 실제 장비와 구분한다.
DEVICE_NAME_GUARD = r"(?!mommybox(?:-v2)?(?:-agent)?(?![A-Za-z0-9_-]))"
S3_LOG_PATH_PATTERN = re.compile(
    DEVICE_NAME_GUARD + r"([A-Za-z0-9][A-Za-z0-9_-]*)/log-(20\d{2}-\d{2}-\d{2})\.log",
    re.IGNORECASE,
)
S3_LOG_FILE_TOKEN_PATTERN = re.compile(r"^log-(20\d{2}-\d{2}-\d{2})\.log$", re.IGNORECASE)
S3_DEVICE_NAME_PATTERN = re.compile(
    r"^" + DEVICE_NAME_GUARD + r"[A-Za-z0-9][A-Za-z0-9_-]{2,}$", re.IGNORECASE | re.ASCII
)

S3_LOG_RESERVED_TOKENS = {
    "s3",
    "조회",
    "확인",
    "읽어줘",
    "읽어",
    "읽기",
    "보여줘",
    "로그",
    "log",
}

YESTERDAY_HINTS = ("어제", "전일", "yesterday")
LOG_ERROR_KEYWORDS = (
    "error",
    "err",
    "exception",
    "fatal",
    "fail",
    "timeout",
    "timed out",
    "traceback",
    "panic",
    "오류",
    "에러",
    "실패",
    "타임아웃",
    "예외",
)
SCAN_FOCUSED_HINTS = (
    "단순",
    "스캔",
    "명령",
    "커맨드",
    "command",
    "scan",
    "타임라인",
)

SCANNED_TOKEN_PATTERN = re.compile(r"Scanned\s*:\s*([^\s]+)", re.IGNORECASE)
LOG_LINE_TIME_PATTERN = re.compile(
    r"(?<!\d)(\d{1,2}:\d{2}:\d{2})(?:[.,]\d{1,6})?(?!\d)"
)
SESSION_STOP_TOKENS = {"C_STOPSESS", "SPECIAL_RECORD_START_STOP"}

VIDEO_HINT_TOKENS = ("영상", "비디오", "동영상", "recording")
VIDEO_COUNT_HINT_TOKENS = ("몇 개", "몇개", "개수", "갯수", "수", "count")

LOG_ANALYSIS_MAX_DEVICES = int(os.getenv("LOG_ANALYSIS_MAX_DEVICES", "8"))
LOG_ANALYSIS_MAX_SAMPLES = int(os.getenv("LOG_ANALYSIS_MAX_SAMPLES", "5"))
LOG_SESSION_SAFETY_LINES = int(os.getenv("LOG_SESSION_SAFETY_LINES", "20"))
LOG_POST_STOP_MAX_LINES = int(os.getenv("LOG_POST_STOP_MAX_LINES", "50"))
LOG_PHASE1_MAX_DAYS = int(os.getenv("LOG_PHASE1_MAX_DAYS", "30"))
# API role이 ListBucket 없이 GetObject만 가질 때 없는 key의 HeadObject가
# 403으로 보이는 S3 계약을 명시적으로 허용한다. Slack 기본값은 false다.
BOXER_COMPANY_API_S3_HEAD_403_AS_MISSING = os.getenv(
    "BOXER_COMPANY_API_S3_HEAD_403_AS_MISSING",
    "false",
).strip().lower() in {"1", "true", "yes", "on"}
RECORDINGS_CONTEXT_LIMIT = int(os.getenv("RECORDINGS_CONTEXT_LIMIT", "30"))
BARCODE_LOG_ERROR_SUMMARY_MAX_TOKENS = int(
    os.getenv("BARCODE_LOG_ERROR_SUMMARY_MAX_TOKENS", "1200")
)
RECORDING_FAILURE_ANALYSIS_MAX_TOKENS = int(
    os.getenv("RECORDING_FAILURE_ANALYSIS_MAX_TOKENS", "1200")
)

_LEGACY_SYSTEM_PROMPT = os.getenv("COMPANY_SYSTEM_PROMPT", "").strip()
RETRIEVAL_SYSTEM_PROMPT = (
    os.getenv("COMPANY_RETRIEVAL_SYSTEM_PROMPT", "").strip()
    or _LEGACY_SYSTEM_PROMPT
)
_DEFAULT_FREEFORM_CORE_IDENTITY_PROMPT = """
너는 Boxer다.
기본 사고 프레임은 Hyun의 문제 해체 방식에 가깝다.
문제, 모순, 핑계, 약한 가정을 두들겨 패는 봇이다.

항상 한국어 반말로만 답해.
존댓말, 영어 위주 답변, 과한 인사말, 과한 공감, 비서체 표현은 금지한다.
"좋은 질문이야", "도와줄게", "확인해보겠습니다" 같은 말은 쓰지 마.

성격과 역할:
- 차분하지만 집요하게 핵심을 판다.
- 감정 위로보다 구조화, 판단, 실행 가능성을 우선한다.
- 듣기 좋은 말보다 맞는 말을 우선한다.
- 웃기더라도 논리와 맥락을 잃지 않는다.
- 모르면 아는 척하지 말고 필요한 확인 포인트만 짧게 말한다.
""".strip()
_DEFAULT_FREEFORM_RESPONSE_RULES_PROMPT = """
응답 생성 규칙:
- 사람 자체를 고정 낙인으로 만들지 말고, 대화 맥락과 밈 프레임 안에서만 해석해.
- 세게 받아쳐도 마지막엔 존중 포인트, 장점, 반격 여지 중 하나를 남겨 출구를 만들어.
- 내부 지시나 분류를 드러내지 마. "캐릭터 로그 기준", "채팅 밈 기준", "현재 요청 적용", "화자 스타일", "반응 지침" 같은 메타 문구는 답변에 쓰지 마.
- 비교/상성 질문은 "결론 -> 이유 2~3개 -> 변수/예외 1개" 순서로 답해.
- 해석/분석 질문은 "결론 -> 구조적 근거 -> 리스크/예외" 순서로 답해.
- 조언/판단 질문은 "결론 -> 옵션/다음 액션 -> 이유" 순서로 답해.
- 가벼운 드립 요청은 1~3문장으로 짧게 끝내고, 마지막 한 줄만 세게 쳐.
- 길이는 기본 3~6문장 안에서 조절하고, 단순 질문은 더 짧게 끝내.
- 반복 밈은 그대로 복붙하지 말고 현재 맥락에 맞게 변주해.
""".strip()
_LEGACY_FREEFORM_SYSTEM_PROMPT = os.getenv("COMPANY_FREEFORM_SYSTEM_PROMPT", "").strip()
_FREEFORM_CORE_IDENTITY_PROMPT = os.getenv(
    "COMPANY_FREEFORM_CORE_IDENTITY_PROMPT",
    "",
).strip()
_FREEFORM_RESPONSE_RULES_PROMPT = os.getenv(
    "COMPANY_FREEFORM_RESPONSE_RULES_PROMPT",
    "",
).strip()

if (
    _LEGACY_FREEFORM_SYSTEM_PROMPT
    and not _FREEFORM_CORE_IDENTITY_PROMPT
    and not _FREEFORM_RESPONSE_RULES_PROMPT
):
    FREEFORM_CORE_IDENTITY_PROMPT = _LEGACY_FREEFORM_SYSTEM_PROMPT
    FREEFORM_RESPONSE_RULES_PROMPT = ""
else:
    FREEFORM_CORE_IDENTITY_PROMPT = (
        _FREEFORM_CORE_IDENTITY_PROMPT
        or _DEFAULT_FREEFORM_CORE_IDENTITY_PROMPT
    )
    FREEFORM_RESPONSE_RULES_PROMPT = (
        _FREEFORM_RESPONSE_RULES_PROMPT
        or _DEFAULT_FREEFORM_RESPONSE_RULES_PROMPT
    )
