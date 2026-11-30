import os
import re
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _env_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _resolve_dotenv_path(raw_path: str) -> Path:
    candidate = Path(raw_path).expanduser()
    if not candidate.is_absolute():
        candidate = PROJECT_ROOT / candidate
    return candidate


if not _env_flag("BOXER_SKIP_DOTENV"):
    dotenv_path_raw = os.getenv("BOXER_DOTENV_PATH", "").strip()
    dotenv_path = (
        _resolve_dotenv_path(dotenv_path_raw)
        if dotenv_path_raw
        else PROJECT_ROOT / ".env"
    )
    load_dotenv(dotenv_path=dotenv_path, override=False)


def _getenv_any(*names: str, default: str = "") -> str:
    for name in names:
        value = os.getenv(name)
        if value is not None:
            return value
    return default


def _env_default(name: str, default: str, *aliases: str) -> str:
    # 설정 예시의 빈 항목은 기본값을 쓴다. 명시된 값은 기존 변환과 검증에 넘긴다.
    value = _getenv_any(name, *aliases)
    return value if value.strip() else default


LLM_PROVIDER = os.getenv("LLM_PROVIDER", "").lower()
ANTHROPIC_API_KEY = os.getenv("ANTHROPIC_API_KEY", "")
ANTHROPIC_AUTH_TOKEN = os.getenv("ANTHROPIC_AUTH_TOKEN", "")
ANTHROPIC_AUTH_TOKEN_COMMAND = os.getenv("ANTHROPIC_AUTH_TOKEN_COMMAND", "")
ANTHROPIC_AUTH_TOKEN_COMMAND_TIMEOUT_SEC = int(
    _env_default("ANTHROPIC_AUTH_TOKEN_COMMAND_TIMEOUT_SEC", "5")
)
ANTHROPIC_MODEL = _env_default("ANTHROPIC_MODEL", "claude-sonnet-4-6")
ANTHROPIC_TIMEOUT_SEC = int(_env_default("ANTHROPIC_TIMEOUT_SEC", "60"))
ANTHROPIC_MAX_TOKENS = int(_env_default("ANTHROPIC_MAX_TOKENS", "700"))
OLLAMA_BASE_URL = _env_default("OLLAMA_BASE_URL", "http://127.0.0.1:11434").rstrip("/")
OLLAMA_MODEL = _env_default("OLLAMA_MODEL", "qwen2.5:1.5b")
OLLAMA_TIMEOUT_SEC = int(_env_default("OLLAMA_TIMEOUT_SEC", "300"))
OLLAMA_HEALTH_TIMEOUT_SEC = int(_env_default("OLLAMA_HEALTH_TIMEOUT_SEC", "2"))
OLLAMA_TEMPERATURE = float(_env_default("OLLAMA_TEMPERATURE", "0.0"))
LLM_SYNTHESIS_ENABLED = os.getenv("LLM_SYNTHESIS_ENABLED", "true").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
LLM_SYNTHESIS_MAX_EVIDENCE_CHARS = int(_env_default("LLM_SYNTHESIS_MAX_EVIDENCE_CHARS", "7000"))
LLM_SYNTHESIS_MASKING_ENABLED = _env_default("LLM_SYNTHESIS_MASKING_ENABLED", "true").lower() in {
    "1",
    "true",
    "yes",
    "on",
}
LLM_SYNTHESIS_INCLUDE_THREAD_CONTEXT = os.getenv(
    "LLM_SYNTHESIS_INCLUDE_THREAD_CONTEXT",
    "false",
).lower() in {"1", "true", "yes", "on"}
RETRIEVAL_SYNTHESIS_SYSTEM_PROMPT = _env_default(
    "RETRIEVAL_SYNTHESIS_SYSTEM_PROMPT",
    "You are a retrieval-grounded assistant. Answer briefly using only provided evidence. "
    "Match the user's language when it is clear from the question; otherwise answer in English. "
    "Prioritize Evidence(JSON) over thread context. Do not add recommendations unless evidence explicitly supports them. "
    "If evidence is insufficient, clearly say what is missing.",
)

THREAD_CONTEXT_FETCH_LIMIT = int(_env_default("THREAD_CONTEXT_FETCH_LIMIT", "100"))
THREAD_CONTEXT_MAX_MESSAGES = int(_env_default("THREAD_CONTEXT_MAX_MESSAGES", "12"))
THREAD_CONTEXT_MAX_CHARS = int(_env_default("THREAD_CONTEXT_MAX_CHARS", "5000"))

NOTION_API_BASE_URL = _env_default("NOTION_API_BASE_URL", "https://api.notion.com/v1").rstrip("/")
NOTION_API_VERSION = _env_default("NOTION_API_VERSION", "2022-06-28").strip()
# 개인/회사 integration을 분리하되 기존 설치의 NOTION_TOKEN도 읽어 마이그레이션 중 장애를 막는다.
NOTION_TOKEN_PERSONAL = (
    os.getenv("NOTION_TOKEN_PERSONAL", "").strip()
    or os.getenv("NOTION_TOKEN", "").strip()
)
NOTION_TOKEN = NOTION_TOKEN_PERSONAL
NOTION_API_TIMEOUT_SEC = int(_env_default("NOTION_API_TIMEOUT_SEC", "10"))
NOTION_MAX_BLOCKS = int(_env_default("NOTION_MAX_BLOCKS", "200"))

DB_QUERY_ENABLED = os.getenv("DB_QUERY_ENABLED", "").lower() in {"1", "true", "yes", "on"}

DB_HOST = os.getenv("DB_HOST", "")
DB_PORT = int(_env_default("DB_PORT", "3306"))
DB_USERNAME = os.getenv("DB_USERNAME", "")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_DATABASE = os.getenv("DB_DATABASE", "")

DB_QUERY_TIMEOUT_SEC = int(_env_default("DB_QUERY_TIMEOUT_SEC", "8"))
DB_QUERY_MAX_ROWS = int(_env_default("DB_QUERY_MAX_ROWS", "20"))
DB_QUERY_MAX_SQL_CHARS = int(_env_default("DB_QUERY_MAX_SQL_CHARS", "600"))

S3_QUERY_ENABLED = os.getenv("S3_QUERY_ENABLED", "").lower() in {"1", "true", "yes", "on"}
AWS_REGION = os.getenv("AWS_REGION", "").strip()
S3_QUERY_TIMEOUT_SEC = int(_env_default("S3_QUERY_TIMEOUT_SEC", "8"))

# REQUEST_AUDIT_*는 기존 공개 설치의 입력 호환으로만 읽는다. 새 설정값과
# module API는 REQUEST_LOG_* 이름 하나만 노출한다.
REQUEST_LOG_SQLITE_ENABLED = _getenv_any(
    "REQUEST_LOG_SQLITE_ENABLED",
    "REQUEST_AUDIT_SQLITE_ENABLED",
    default="false",
).lower() in {"1", "true", "yes", "on"}
REQUEST_LOG_SQLITE_PATH = _getenv_any(
    "REQUEST_LOG_SQLITE_PATH",
    "REQUEST_AUDIT_SQLITE_PATH",
    default=str(PROJECT_ROOT / "data" / "request_log.db"),
).strip()
REQUEST_LOG_SQLITE_TIMEOUT_SEC = int(
    _env_default("REQUEST_LOG_SQLITE_TIMEOUT_SEC", "5", "REQUEST_AUDIT_SQLITE_TIMEOUT_SEC")
)
REQUEST_LOG_SQLITE_BUSY_TIMEOUT_MS = int(
    _env_default("REQUEST_LOG_SQLITE_BUSY_TIMEOUT_MS", "5000", "REQUEST_AUDIT_SQLITE_BUSY_TIMEOUT_MS")
)
REQUEST_LOG_SQLITE_INIT_ON_STARTUP = _getenv_any(
    "REQUEST_LOG_SQLITE_INIT_ON_STARTUP",
    "REQUEST_AUDIT_SQLITE_INIT_ON_STARTUP",
    default="true",
).lower() in {"1", "true", "yes", "on"}
REQUEST_LOG_TIMEZONE = (
    _getenv_any(
        "REQUEST_LOG_TIMEZONE",
        "REQUEST_AUDIT_TIMEZONE",
        default="UTC",
    ).strip()
    or "UTC"
)
REQUEST_LOG_SQLITE_S3_BACKUP_ENABLED = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_BACKUP_ENABLED",
    "REQUEST_AUDIT_SQLITE_S3_BACKUP_ENABLED",
    default="false",
).lower() in {"1", "true", "yes", "on"}
REQUEST_LOG_SQLITE_S3_BACKUP_BUCKET = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_BACKUP_BUCKET",
    "REQUEST_AUDIT_SQLITE_S3_BACKUP_BUCKET",
    default="",
).strip()
REQUEST_LOG_SQLITE_S3_OBJECT_KEY = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_OBJECT_KEY",
    "REQUEST_AUDIT_SQLITE_S3_OBJECT_KEY",
    default="boxer-request-log.db",
).strip().strip("/")
REQUEST_LOG_SQLITE_S3_PREFIX = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_PREFIX",
    "REQUEST_AUDIT_SQLITE_S3_BACKUP_PREFIX",
    default="",
).strip().strip("/")
REQUEST_LOG_SQLITE_S3_STORAGE_CLASS = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_STORAGE_CLASS",
    "REQUEST_AUDIT_SQLITE_S3_STORAGE_CLASS",
    default="",
).strip()
REQUEST_LOG_SQLITE_S3_SERVER_SIDE_ENCRYPTION = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_SERVER_SIDE_ENCRYPTION",
    "REQUEST_AUDIT_SQLITE_S3_SERVER_SIDE_ENCRYPTION",
    default="",
).strip()
REQUEST_LOG_SQLITE_S3_RESTORE_ON_STARTUP = _getenv_any(
    "REQUEST_LOG_SQLITE_S3_RESTORE_ON_STARTUP",
    "REQUEST_AUDIT_SQLITE_S3_RESTORE_ON_STARTUP",
    default="false",
).lower() in {"1", "true", "yes", "on"}

DEFAULT_DB_QUERY = "SELECT NOW() AS now_time, DATABASE() AS db_name"

DB_READONLY_SQL_HEAD_PATTERN = re.compile(
    r"^(select|show|describe|desc|explain|with)\b",
    re.IGNORECASE,
)
DB_FORBIDDEN_SQL_PATTERN = re.compile(
    r"\b(insert|update|delete|drop|alter|truncate|create|grant|revoke|replace|rename|merge|upsert|call|do|handler|load|lock|unlock|analyze|optimize|repair)\b",
    re.IGNORECASE,
)
DB_FORBIDDEN_SQL_FRAGMENT_PATTERN = re.compile(
    r"\binto\s+(outfile|dumpfile)\b|\bload\s+data\b",
    re.IGNORECASE,
)
DB_LOCKING_READ_PATTERN = re.compile(
    r"\bfor\s+update\b|\block\s+in\s+share\s+mode\b",
    re.IGNORECASE,
)

DEFAULT_SYSTEM_PROMPT = (
    "You are a helpful assistant. Reply briefly, do not guess, and ask one clarifying question when needed."
)
