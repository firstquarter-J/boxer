#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT_DIR}"

PYTHON_BIN="${PYTHON_BIN:-python3.11}"

check_absent() {
  local label="$1"
  local pattern="$2"
  shift 2

  echo "[check] ${label}"
  # 경로 누락이나 읽기 오류도 검증 실패로 처리한다. rg의 1만 일치 항목 없음이다.
  local status=0
  rg -n "${pattern}" "$@" || status=$?
  if [[ ${status} -eq 0 ]]; then
    echo "[fail] ${label}" >&2
    exit 1
  elif [[ ${status} -ne 1 ]]; then
    echo "[fail] ${label} (rg exit ${status})" >&2
    exit "${status}"
  fi
}

check_absent \
  "company keywords absent from reusable core/sample/example code" \
  "마미박스|베이비매직|barcode_log_error_summary|recording_failure_analysis" \
  boxer boxer_adapter_slack boxer_adapter_web widget examples

check_absent \
  "company imports absent from reusable core/sample/example code" \
  "boxer_company|boxer_company_adapter_slack|boxer\\.company|adapters\\.company|routers\\.company" \
  boxer boxer_adapter_slack boxer_adapter_web widget examples

check_absent \
  "sample/example messaging stays domain-neutral" \
  "회사용 기능|company 어댑터" \
  boxer_adapter_slack/apps/sample.py boxer_adapter_web widget examples

check_absent \
  "company-only scripts absent from public scripts" \
  "boxer_company|boxer_company_adapter_slack|boxer\\.company|adapters\\.company|routers\\.company|마미박스|베이비매직" \
  scripts/smoke_sample_adapter.sh

check_absent \
  "company env absent from core example" \
  "MOMMYBOX|HYUN_USER_ID|MARK_USER_ID|DD_USER_ID|APP_USER_|ANTHROPIC_API_KEY_HUMANSCAPE" \
  boxer/core .env.example

check_absent \
  "company query limits and barcode policy absent from public runtime" \
  "DB_QUERY_MAX_RESULT_CHARS|S3_ULTRASOUND_BUCKET|S3_LOG_BUCKET|S3_QUERY_MAX_KEYS|S3_QUERY_MAX_ITEMS|S3_QUERY_MAX_RESULT_CHARS|S3_LOG_TAIL_BYTES|S3_LOG_TAIL_LINES|another barcode|barcode/service" \
  boxer/core boxer/retrieval boxer_adapter_web .env.example

check_absent \
  "korea-specific defaults absent from open core" \
  "Answer in Korean|Answer briefly in Korean|default=\"Asia/Seoul\"|or \"Asia/Seoul\"|ap-northeast-2" \
  boxer/core boxer/context boxer/observability boxer/retrieval

echo "[check] compileall"
"${PYTHON_BIN}" -m compileall boxer boxer_adapter_slack boxer_adapter_web >/dev/null

echo "[ok] open core boundary verified"
