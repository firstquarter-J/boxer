#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

PYTHON_BIN="${PYTHON_BIN:-.venv/bin/python}"
if [[ ! -x "${PYTHON_BIN}" ]]; then
  PYTHON_BIN="${PYTHON_FALLBACK_BIN:-python3.11}"
fi

export SLACK_BOT_TOKEN="${SLACK_BOT_TOKEN:-xoxb-sample-token}"
export SLACK_APP_TOKEN="${SLACK_APP_TOKEN:-xapp-sample-token}"
export SLACK_SIGNING_SECRET="${SLACK_SIGNING_SECRET:-sample-signing-secret}"
export ADAPTER_ENTRYPOINT="${ADAPTER_ENTRYPOINT:-boxer_adapter_slack.apps.sample:create_app}"
# smoke는 운영자 shell의 dotenv/provider/audit/S3 설정을 상속하지 않고 로컬·무상태로 실행한다.
export BOXER_SKIP_DOTENV=true
export LLM_SYNTHESIS_ENABLED=false
export REQUEST_LOG_SQLITE_ENABLED=false
export REQUEST_LOG_SQLITE_S3_RESTORE_ON_STARTUP=false
export REQUEST_LOG_SQLITE_S3_BACKUP_ENABLED=false

if ! "${PYTHON_BIN}" -c "import slack_bolt" >/dev/null 2>&1; then
  echo "[fail] slack_bolt import 불가. .venv 생성 후 pip install -e . && pip install -e ./boxer_adapter_slack 설치가 필요해" >&2
  exit 1
fi

"${PYTHON_BIN}" - <<'PY'
from slack_sdk.web.client import WebClient

WebClient.auth_test = lambda self, **kwargs: {  # type: ignore[method-assign]
    "ok": True,
    "user_id": "U_SAMPLE",
    "team_id": "T_SAMPLE",
    "bot_id": "B_SAMPLE",
}

from boxer_adapter_slack.apps.loader import create_app

app = create_app()
print(type(app).__name__)
PY

echo "[ok] sample adapter factory smoke test passed"
