"""어시스턴트의 NDJSON 응답, heartbeat와 연결 단위 전송량 제한."""

from __future__ import annotations

import json
from queue import Empty, SimpleQueue
import threading
from typing import Any, Callable, Iterator

from fastapi import Request
from fastapi.responses import StreamingResponse

from boxer_company_api.assistant.schemas import serialize_result
from boxer_company_api.transport.problems import CompanyApiProblem


_NDJSON_MEDIA_TYPE = "application/x-ndjson"
STREAM_HEARTBEAT_SECONDS = 15.0
MAX_STREAM_BYTES = 1_048_576


def accepts_ndjson(request: Request) -> bool:
    """명시적으로 NDJSON을 요청한 내부 caller에만 stream transport를 연다."""

    return any(
        item.split(";", 1)[0].strip().lower() == _NDJSON_MEDIA_TYPE
        for item in str(request.headers.get("Accept") or "").split(",")
    )


def _encode_ndjson_frame(frame: dict[str, Any]) -> bytes:
    """frame 하나를 strict UTF-8 JSON object와 단일 newline으로 만든다."""

    return (
        json.dumps(
            frame,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        + b"\n"
    )


def _serialize_stream_problem(
    problem: CompanyApiProblem,
    request_id: str,
) -> dict[str, Any]:
    """응답 header가 이미 열린 뒤에도 raw 예외 없이 problem 계약만 보낸다."""

    effective_request_id = problem.request_id or request_id
    return {
        "type": f"urn:boxer-company-api:problem:{problem.code}",
        "title": problem.title,
        "status": problem.status,
        "code": problem.code,
        "requestId": effective_request_id,
        "retryable": problem.retryable,
    }


def _stream_ndjson_frames(
    frame_queue: SimpleQueue[tuple[str, bytes]],
    *,
    request_id: str,
    heartbeat_seconds: float,
    max_bytes: int,
) -> Iterator[bytes]:
    """worker terminal과 무관하게 연결이 살아 있는 동안 heartbeat를 보낸다."""

    emitted_bytes = 0
    budget_error = _encode_ndjson_frame(
        {
            "type": "error",
            "problem": _serialize_stream_problem(
                CompanyApiProblem(
                    status=500,
                    code="internal_error",
                    request_id=request_id,
                    retryable=False,
                ),
                request_id,
            ),
        }
    )

    def emit_budget_error() -> Iterator[bytes]:
        if emitted_bytes + len(budget_error) <= max_bytes:
            yield budget_error

    while True:
        try:
            frame_type, encoded = frame_queue.get(
                timeout=heartbeat_seconds
            )
        except Empty:
            encoded = _encode_ndjson_frame(
                {"type": "heartbeat", "requestId": request_id}
            )
            # 부분/heartbeat 뒤에도 terminal error 하나를 보낼 공간을 남겨
            # stream 전체가 client의 1 MiB 계약을 넘지 않게 한다.
            if (
                emitted_bytes + len(encoded) + len(budget_error)
                > max_bytes
            ):
                yield from emit_budget_error()
                return
            yield encoded
            emitted_bytes += len(encoded)
            continue
        if frame_type in {"final", "error"}:
            if emitted_bytes + len(encoded) > max_bytes:
                yield from emit_budget_error()
                return
            yield encoded
            return
        if (
            emitted_bytes + len(encoded) + len(budget_error)
            > max_bytes
        ):
            yield from emit_budget_error()
            return
        yield encoded
        emitted_bytes += len(encoded)


def start_turn_stream(
    *,
    request_id: str,
    execute_turn: Callable[[Callable[[Any], None]], dict[str, Any]],
    on_start_error: Callable[[Exception], None],
    heartbeat_seconds: float,
    max_bytes: int,
) -> StreamingResponse:
    """실행 worker를 시작한 뒤 부분 결과와 종료 프레임을 같은 응답으로 보낸다."""

    frame_queue: SimpleQueue[tuple[str, bytes]] = SimpleQueue()

    def enqueue(frame_type: str, **fields: Any) -> None:
        frame = _encode_ndjson_frame({"type": frame_type, **fields})
        frame_queue.put((frame_type, frame))

    def enqueue_partial(partial_result: Any) -> None:
        # callback 시점에 직렬화해 mutable 결과가 뒤에서 바뀌어도 순서를 보존한다.
        enqueue("partial", result=serialize_result(partial_result, request_id))

    def run_stream_worker() -> None:
        # 연결이 끊겨도 실행을 끝내고 guard와 감사를 마감한 뒤 종료 프레임을 보낸다.
        try:
            payload = execute_turn(enqueue_partial)
        except CompanyApiProblem as problem:
            enqueue("error", problem=_serialize_stream_problem(problem, request_id))
        except Exception:
            problem = CompanyApiProblem(
                status=500,
                code="internal_error",
                request_id=request_id,
                retryable=False,
            )
            enqueue("error", problem=_serialize_stream_problem(problem, request_id))
        else:
            enqueue("final", result=payload)

    worker = threading.Thread(
        target=run_stream_worker,
        name="boxer-company-api-turn-stream",
        daemon=True,
    )
    try:
        worker.start()
    except Exception as exc:
        on_start_error(exc)
        raise CompanyApiProblem(
            status=500, code="internal_error", request_id=request_id, retryable=True,
        ) from None
    return StreamingResponse(
        _stream_ndjson_frames(
            frame_queue,
            request_id=request_id,
            heartbeat_seconds=heartbeat_seconds,
            max_bytes=max_bytes,
        ),
        media_type=_NDJSON_MEDIA_TYPE,
        headers={
            "Cache-Control": "no-store",
            "X-Accel-Buffering": "no",
        },
    )
