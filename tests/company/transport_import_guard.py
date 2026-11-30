"""전송 계약과 의도 판별기를 새 프로세스에서 실행한 뒤 실행 모듈 로딩을 검사한다."""

import sys


_EXECUTION_MODULES = (
    "anthropic",
    "boto3",
    "botocore",
    "cryptography",
    "google.auth",
    "paramiko",
    "pymysql",
    "redis",
    "boxer_company.routers",
    "boxer_company.accounts",
    "boxer_company.admin",
    "boxer_company.devices",
    "boxer_company.integrations",
    "boxer_company.knowledge",
    "boxer_company.assistant.freeform_route",
    "boxer_company.assistant.knowledge_routes",
    "boxer_company.assistant.operations",
    "boxer_company.assistant.structured_route",
    "boxer_company.automation.service",
    # 녹화 의도 판별은 media.scope, reports.options, reports.trend_query를 공유한다.
    "boxer_company.recordings.barcode_evidence_route",
    "boxer_company.recordings.barcode_log",
    "boxer_company.recordings.barcode_log_route",
    "boxer_company.recordings.barcode_query_route",
    "boxer_company.recordings.failure_analysis",
    "boxer_company.recordings.failure_route",
    "boxer_company.recordings.reports.weekly",
    "boxer_company.recordings.reports.weekly_route",
    "boxer_company.recordings.streaming_restore",
)


def loaded_execution_modules(*additional_prefixes: str) -> list[str]:
    prefixes = _EXECUTION_MODULES + additional_prefixes
    return sorted(
        name for name in sys.modules
        if any(name == prefix or name.startswith(prefix + ".") for prefix in prefixes)
    )
