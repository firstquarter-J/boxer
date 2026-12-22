"""어시스턴트 요청의 감사 저장과 전달 영수증 반영, 저장소 준비 상태 확인."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
from typing import Any, Callable

from boxer.observability.request_log import _normalize_request_log_record
from boxer.observability.sqlite_store import _connect_sqlite
from boxer_company.assistant.contracts import AssistantMessage, CompanyAssistantResult
from boxer_company.assistant.request_log_contract import legacy_company_request_log_route_name
from boxer_company.assistant.routing.request_failure import (
    REQUEST_FAILURE_DIAGNOSIS_ROUTE,
    request_failure_message_link,
)
from boxer_company.devices.health.acknowledgement import ensure_device_health_alert_ack_schema
from boxer_company_api.assistant.schemas import AssistantTurnInput, RequestLogDeliveryActionInput


_BOT_ONLY_MENTION_REQUEST_TEXT = "[Boxer만 멘션한 요청]"

STRUCTURED_BARCODE_ROUTE_CONFLICT = "structured_barcode_route_conflict"
_FAILURE_EXPLANATIONS = {
    STRUCTURED_BARCODE_ROUTE_CONFLICT: (
        "슬랙에서 녹화 내역 조회를 선택했는데, API는 같은 질문을 바코드 유효성 확인으로 분류했어. "
        "두 분류가 달라 실제 조회 전에 요청이 중단됐어."
    ),
    "invalid_output": "모델의 조회 유형 분류 결과가 형식 검사를 통과하지 못해 답변이 중단됐어.",
    "timeout": "조회 유형을 분류하는 모델 호출이 시간 제한을 넘겨 답변이 중단됐어.",
    "provider_error": "조회 유형을 분류하는 모델 호출에 문제가 생겨 답변이 중단됐어.",
}


def diagnose_request_failure(
    turn: AssistantTurnInput, request_id: str, *, enabled: bool, db_path: str,
) -> CompanyAssistantResult:
    audit = turn.auditContext
    body = "이 스레드에서 확인할 수 있는 이전 실패 기록이 없어."
    outcome = "no_evidence"
    if (
        audit is not None
        and request_id == f"slack:{turn.tenantId}:{audit.channelId}:{audit.messageId}"
        and enabled
        and _secure_request_log_leaf(Path(db_path))
    ):
        target = request_failure_message_link(turn.question)
        if target is not None and target[0] != audit.channelId:
            body = "이 스레드의 질문 링크로 확인할 수 있어."
        else:
            try:
                failures = _read_thread_failures(turn, db_path, target[1] if target else None)
            except sqlite3.Error:
                outcome = "failed"
                body = "요청 실패 기록 조회 중 오류가 발생했어."
            else:
                if len(failures) > 1:
                    body = "이 스레드에 실패한 요청이 여러 건 있어. 확인할 질문의 슬랙 메시지 링크를 붙여줘."
                elif failures:
                    outcome = "answered"
                    body = _FAILURE_EXPLANATIONS.get(
                        failures[0] or "", "실패 기록은 확인했어. 기록에 남은 세부 원인은 없어.",
                    )
    return CompanyAssistantResult(
        route=REQUEST_FAILURE_DIAGNOSIS_ROUTE,
        outcome=outcome,
        messages=(AssistantMessage(body=body),),
    )


def _read_thread_failures(turn: AssistantTurnInput, db_path: str, target_ts: str | None) -> list[str | None]:
    audit = turn.auditContext
    assert audit is not None
    request_prefix = f"slack:{turn.tenantId}:{audit.channelId}:"
    # Slack 타임스탬프의 고정 소수점 자릿수를 사용해 현재 질문과 이후 요청을 제외한다.
    # requestKey는 audit 없이 저장된 읽기 요청과 audit가 있는 operations 모두에 존재한다.
    target_key = request_prefix + target_ts if target_ts else None
    connection = sqlite3.connect(f"{Path(db_path).as_uri()}?mode=ro", uri=True)
    try:
        rows = connection.execute(
            """
            SELECT requestKey, MAX(CASE WHEN json_valid(metadataJson)
                              THEN json_extract(metadataJson, '$.failureReason') END)
            FROM request_log
            WHERE sourcePlatform = 'slack' AND workspaceId = ? AND channelId = ?
              AND threadId = ? AND status IN ('failed', 'error', 'denied')
              AND routeName != ?
              AND requestKey >= ? AND requestKey < ?
              AND (? IS NULL OR requestKey = ?)
            GROUP BY requestKey
            ORDER BY requestKey DESC LIMIT 2
            """,
            (
                turn.tenantId, audit.channelId, audit.threadId,
                legacy_company_request_log_route_name(REQUEST_FAILURE_DIAGNOSIS_ROUTE),
                request_prefix + audit.threadId, request_prefix + audit.messageId,
                target_key, target_key,
            ),
        ).fetchall()
    finally:
        connection.close()
    return [reason for _, reason in rows]


def _safe_operation_request_log_metadata(
    operation_result: Any,
) -> dict[str, str]:
    """허용한 스캐너 패치 receipt만 중앙 감사 metadata로 축약한다."""

    if not isinstance(operation_result, dict) or frozenset(
        operation_result
    ) != {
        "kind",
        "deviceName",
        "status",
        "scriptSha256",
    }:
        return {}
    device_name = str(operation_result.get("deviceName") or "")
    status = str(operation_result.get("status") or "")
    script_sha = str(operation_result.get("scriptSha256") or "")
    if (
        operation_result.get("kind") != "device_scanner_abi_patch"
        or not re.fullmatch(r"MB2-[A-Z0-9]+", device_name)
        or status not in {"repair_success", "no_action_required"}
        or not re.fullmatch(r"[a-f0-9]{64}", script_sha)
    ):
        return {}
    return {
        "deviceName": device_name,
        "operationStatus": status,
        "scriptSha256": script_sha,
    }


def persist_turn_request_log(
    *,
    turn: AssistantTurnInput,
    request_id: str,
    route: str,
    outcome: str,
    message_count: int,
    enabled: bool,
    db_path: str,
    status_override: str | None = None,
    error_type: str | None = None,
    fallback_reason: str | None = None,
    operation_result: Any = None,
    secure_leaf: Callable[[Path], bool],
    save_record: Callable[..., None],
    emit_event: Callable[..., None],
) -> bool:
    """Slack과 분리된 API 프로세스가 회사 요청 감사 저장소를 소유한다."""

    if not enabled:
        return True
    if not secure_leaf(Path(db_path)):
        # startup 뒤 삭제·권한 교체된 DB를 schema helper가 빈 파일로
        # 재생성해 이전 감사 이력을 덮는 일을 막는다.
        return False
    audit_context = turn.auditContext
    channel_id = (
        audit_context.channelId
        if audit_context is not None
        else turn.scope.channelContextId
        if turn.scope is not None and turn.scope.channelContextId
        else turn.conversationId
    )
    # PII·SQL·mutation이 섞일 수 있는 operations 원문은 중앙 감사 DB에도
    # 복제하지 않고 route/outcome/correlation만 남긴다. 질문이 비어 있는
    # freeform은 legacy Slack의 bot-only mention 감사 의미만 안전하게 남긴다.
    if turn.routeGroup == "operations":
        request_text = "[민감 operations 요청]"
        normalized_question: str | None = request_text
    elif fallback_reason == STRUCTURED_BARCODE_ROUTE_CONFLICT:
        request_text = "[요청 분류 불일치]"
        normalized_question = request_text
    elif turn.routeGroup in {"question", "natural_language_read"}:
        # 분류로 처음 들어온 발화가 별도 원문 감사 기록을 늘리지 않게 한다.
        request_text = "[자연어 읽기 요청]"
        normalized_question = request_text
    elif turn.question:
        request_text = turn.question
        normalized_question = request_text
    else:
        request_text = _BOT_ONLY_MENTION_REQUEST_TEXT
        normalized_question = None
    # Slack renderer가 최종 전달 receipt를 보내기 전에는 답변 성공으로
    # 확정하지 않는다. auditContext 없는 기존 direct 호출 계약은 유지한다.
    pending_delivery = (
        turn.routeGroup == "operations" and audit_context is not None
    )
    record_status = (
        status_override
        or ("pending_delivery" if pending_delivery else outcome)
    )
    request_log_metadata = {
        "routeGroup": turn.routeGroup or "all",
        "domainOutcome": outcome,
    }
    if (
        (turn.routeGroup in {"question", "natural_language_read"} and fallback_reason in {"invalid_output", "timeout", "provider_error"})
        or fallback_reason == STRUCTURED_BARCODE_ROUTE_CONFLICT
    ):
        request_log_metadata["failureReason"] = fallback_reason
    request_log_metadata.update(
        _safe_operation_request_log_metadata(operation_result)
    )
    try:
        save_record(
            {
                "sourcePlatform": turn.channel,
                "workspaceId": turn.tenantId,
                "eventType": (
                    audit_context.eventType
                    if audit_context is not None
                    else "assistant_turn"
                ),
                "routeName": legacy_company_request_log_route_name(route),
                "routeMode": "remote",
                "handlerType": "company_api",
                "status": record_status,
                "userId": turn.actorId or "unknown",
                "userName": (
                    audit_context.userName
                    if audit_context is not None
                    else None
                ),
                "channelId": channel_id,
                "threadId": (
                    audit_context.threadId
                    if audit_context is not None
                    else turn.conversationId
                ),
                "messageId": (
                    audit_context.messageId
                    if audit_context is not None
                    else request_id
                ),
                "isThreadRoot": (
                    audit_context.isThreadRoot
                    if audit_context is not None
                    else False
                ),
                "permalink": (
                    audit_context.permalink
                    if audit_context is not None
                    else None
                ),
                "threadPermalink": (
                    audit_context.threadPermalink
                    if audit_context is not None
                    else None
                ),
                "requestText": request_text,
                "normalizedQuestion": normalized_question,
                "requestKey": request_id,
                "replyCount": (
                    0
                    if record_status
                    in {"pending_execution", "pending_delivery"}
                    else max(0, message_count)
                ),
                "errorType": error_type,
                "metadata": request_log_metadata,
            },
            db_path=db_path,
        )
        return True
    except Exception as exc:
        # 감사 저장 장애가 사용자 답변을 뒤집지 않게 하되, 질문·경로·원문은
        # 로그에 다시 쓰지 않고 안전한 상관 ID와 타입만 남긴다.
        emit_event(
            "company_api_request_log_persist_failed",
            request_id=request_id,
            status=500,
            error_type=type(exc).__name__,
        )
        return False


def persist_turn_request_log_delivery(
    *,
    turn: AssistantTurnInput,
    request_id: str,
    action: RequestLogDeliveryActionInput,
    enabled: bool,
    db_path: str,
    secure_leaf: Callable[[Path], bool],
    ensure_schema: Callable[..., Path],
    emit_event: Callable[..., None],
) -> str:
    """기존 pending row만 transaction 안에서 exact-once로 마감한다."""

    if not enabled:
        return "disabled"
    if not secure_leaf(Path(db_path)):
        return "failed"
    audit_context = turn.auditContext
    if audit_context is None:
        return "conflict"
    fingerprint_payload = {
        "delivered": action.delivered,
        "replyCount": action.replyCount,
        "firstRepliedAtUtc": action.firstRepliedAtUtc,
        "errorType": action.errorType,
    }
    receipt_fingerprint = hashlib.sha256(
        json.dumps(
            fingerprint_payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    connection = None
    try:
        # timezone 정규화까지 저장 실패 경계 안에 둬 raw 500이 transport로
        # 새지 않고 readiness latch와 typed problem 계약을 타게 한다.
        normalized_delivery = _normalize_request_log_record(
            {
                "sourcePlatform": "slack",
                "workspaceId": turn.tenantId,
                "eventType": audit_context.eventType,
                "routeName": "unknown",
                "routeMode": "remote",
                "handlerType": "unknown",
                "status": "error",
                "userId": turn.actorId or "unknown",
                "userName": audit_context.userName,
                "channelId": audit_context.channelId,
                "threadId": audit_context.threadId,
                "messageId": audit_context.messageId,
                "isThreadRoot": audit_context.isThreadRoot,
                "permalink": audit_context.permalink,
                "threadPermalink": audit_context.threadPermalink,
                "requestText": "[민감 operations 요청]",
                "normalizedQuestion": "[민감 operations 요청]",
                "requestKey": request_id,
                "replyCount": action.replyCount,
                "firstRepliedAtUtc": action.firstRepliedAtUtc,
                "errorType": action.errorType,
            }
        )
        actual_path = ensure_schema(db_path)
        connection = _connect_sqlite(actual_path)
        # check와 update 사이에 다른 receipt가 끼지 않도록 writer lock을
        # 먼저 잡는다. 서로 다른 request ID는 기존 row를 절대 덮지 못한다.
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            """
            SELECT
                seq,
                workspaceId,
                eventType,
                routeName,
                status,
                userId,
                userName,
                threadId,
                isThreadRoot,
                permalink,
                threadPermalink,
                requestKey,
                errorType,
                metadataJson
            FROM request_log
            WHERE sourcePlatform = ?
              AND channelId = ?
              AND messageId = ?
            """,
            (
                "slack",
                audit_context.channelId,
                audit_context.messageId,
            ),
        ).fetchone()
        expected_identity = (
            turn.tenantId,
            audit_context.eventType,
            turn.actorId or "unknown",
            audit_context.userName,
            audit_context.threadId,
            int(audit_context.isThreadRoot),
            audit_context.permalink,
            audit_context.threadPermalink,
            request_id,
        )
        actual_identity = (
            str(row["workspaceId"] or "") if row is not None else "",
            str(row["eventType"] or "") if row is not None else "",
            str(row["userId"] or "") if row is not None else "",
            row["userName"] if row is not None else None,
            str(row["threadId"] or "") if row is not None else "",
            int(row["isThreadRoot"] or 0) if row is not None else -1,
            row["permalink"] if row is not None else None,
            row["threadPermalink"] if row is not None else None,
            str(row["requestKey"] or "") if row is not None else "",
        )
        if (
            row is None
            or actual_identity != expected_identity
            or str(row["routeName"] or "") in {"", "unknown"}
        ):
            connection.execute("ROLLBACK")
            return "conflict"

        current_status = str(row["status"] or "")
        existing_metadata: dict[str, Any] = {}
        raw_metadata = str(row["metadataJson"] or "").strip()
        if raw_metadata:
            parsed_metadata = json.loads(raw_metadata)
            if not isinstance(parsed_metadata, dict):
                connection.execute("ROLLBACK")
                return "conflict"
            existing_metadata = parsed_metadata
        existing_fingerprint = str(
            existing_metadata.get("deliveryReceiptFingerprint") or ""
        ).strip()
        if existing_fingerprint:
            connection.execute("ROLLBACK")
            return (
                "replay"
                if existing_fingerprint == receipt_fingerprint
                else "conflict"
            )
        domain_outcome = str(
            existing_metadata.get("domainOutcome") or ""
        ).strip()
        pending_domain_outcomes = {
            "answered",
            "no_evidence",
            "needs_input",
            "denied",
            "failed",
        }
        exception_delivery = bool(
            current_status == "error"
            and domain_outcome in {"failed", "uncertain"}
        )
        if not (
            (
                current_status == "pending_delivery"
                and domain_outcome in pending_domain_outcomes
            )
            or exception_delivery
        ):
            connection.execute("ROLLBACK")
            return "conflict"
        normalized_delivery["status"] = (
            "error"
            if exception_delivery or not action.delivered
            else domain_outcome
        )
        if (
            exception_delivery
            and normalized_delivery["errorType"] is None
        ):
            # API 실행 오류를 Slack 실패 안내의 성공 receipt가 지우지 않게
            # 원래 안전한 오류 타입을 보존한다.
            normalized_delivery["errorType"] = row["errorType"]

        existing_metadata.update(
            {
                "routeGroup": "operations",
                "deliveryRequestId": request_id,
                "deliveryReceiptFingerprint": receipt_fingerprint,
            }
        )
        cursor = connection.execute(
            """
            UPDATE request_log
            SET status = ?,
                replyCount = ?,
                firstRepliedAtUtc = ?,
                firstRepliedAtLocal = ?,
                errorType = ?,
                metadataJson = ?
            WHERE seq = ?
              AND status = ?
              AND requestKey = ?
            """,
            (
                normalized_delivery["status"],
                normalized_delivery["replyCount"],
                normalized_delivery["firstRepliedAtUtc"],
                normalized_delivery["firstRepliedAtLocal"],
                normalized_delivery["errorType"],
                json.dumps(
                    existing_metadata,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ),
                row["seq"],
                current_status,
                request_id,
            ),
        )
        if cursor.rowcount != 1:
            connection.execute("ROLLBACK")
            return "conflict"
        connection.execute("COMMIT")
        return "applied"
    except Exception as exc:
        if connection is not None:
            try:
                connection.execute("ROLLBACK")
            except Exception:
                pass
        emit_event(
            "company_api_request_log_delivery_persist_failed",
            request_id=request_id,
            status=500,
            error_type=type(exc).__name__,
        )
        return "failed"
    finally:
        if connection is not None:
            connection.close()


def initialize_request_log_readiness(
    *,
    enabled: bool,
    db_path: str,
    secure_leaf: Callable[[Path], bool],
    initialize_storage: Callable[..., None],
    ensure_schema: Callable[..., Path],
    emit_event: Callable[..., None],
) -> bool:
    """private local 경계를 확인한 뒤 restore-before-schema로 준비한다."""

    if not enabled:
        return True
    try:
        path, was_missing = _prepare_request_log_local_path(
            db_path, secure_leaf=secure_leaf,
        )
        # core 정본이 configured S3 restore를 먼저 수행한 다음 schema를
        # 보장한다. 직접 settings를 주입한 테스트도 같은 순서를 유지한 채
        # 마지막 ensure로 schema 존재를 확인한다.
        initialize_storage(db_path=path)
        ensure_schema(path)
        # 확인 완료는 같은 SQLite 안의 회사 전용 unique claim을 정본으로
        # 쓴다. 서비스가 요청을 받기 전에 두 스키마를 함께 준비한다.
        ensure_device_health_alert_ack_schema(path)
        if was_missing:
            # restore/schema가 만든 leaf만 소유자·파일 종류를 먼저 확인한 뒤
            # 권한을 축소한다. 기존 unsafe leaf는 위 선검사에서 그대로 거부한다.
            if not _request_log_leaf_is_owned_regular(path):
                raise RuntimeError("request log SQLite file is unsafe")
            path.chmod(0o600)
        if not secure_leaf(path):
            raise RuntimeError("request log SQLite file is unsafe")
        return True
    except Exception as exc:
        emit_event(
            "company_api_request_log_startup_failed",
            status=503,
            error_type=type(exc).__name__,
        )
        return False


def _prepare_request_log_local_path(
    db_path: str, *, secure_leaf: Callable[[Path], bool],
) -> tuple[Path, bool]:
    """restore 전에 private parent와 기존 leaf만 검사하고 생성하지 않는다."""

    raw_path = Path(str(db_path or "").strip()).expanduser()
    if not raw_path.is_absolute() or raw_path == Path("/"):
        raise ValueError("request log SQLite path must be absolute")
    canonical_path = raw_path.resolve(strict=False)
    if canonical_path != raw_path:
        raise ValueError("request log SQLite path must be canonical")
    parent = raw_path.parent
    parent_stat = parent.lstat()
    if (
        parent.is_symlink()
        or not stat.S_ISDIR(parent_stat.st_mode)
        or parent_stat.st_uid != os.geteuid()
        or parent_stat.st_mode & 0o077
        or not os.access(parent, os.W_OK | os.X_OK)
    ):
        raise PermissionError("request log SQLite parent is unsafe")

    if raw_path.exists() or raw_path.is_symlink():
        if not secure_leaf(raw_path):
            raise PermissionError("request log SQLite file is unsafe")
        return raw_path, False
    # only_if_missing restore가 실제로 remote snapshot을 선택할 수 있도록
    # 빈 placeholder도 만들지 않는다. core initializer가 restore/schema를
    # 끝낸 뒤 소유자·regular file·0600을 다시 검증한다.
    return raw_path, True


def _request_log_leaf_is_owned_regular(path: Path) -> bool:
    try:
        leaf_stat = path.lstat()
    except OSError:
        return False
    return bool(
        not path.is_symlink()
        and stat.S_ISREG(leaf_stat.st_mode)
        and leaf_stat.st_uid == os.geteuid()
    )


def _secure_request_log_leaf(path: Path) -> bool:
    try:
        leaf_stat = path.lstat()
    except OSError:
        return False
    return bool(
        not path.is_symlink()
        and stat.S_ISREG(leaf_stat.st_mode)
        and leaf_stat.st_uid == os.geteuid()
        and stat.S_IMODE(leaf_stat.st_mode) == 0o600
        and os.access(path, os.R_OK | os.W_OK)
    )
