"""한 질문의 장비 조회 도구들이 검증한 대상을 공유한다."""

from collections.abc import Callable
from dataclasses import dataclass
from functools import cached_property
from typing import Any

from pymysql import MySQLError

from boxer_company.assistant.agent.skills import DEVICE_TOOLS
from boxer_company.assistant.contracts import (
    CompanyAssistantRequest,
    CompanyAssistantResult,
    build_message_result,
)
from boxer_company.assistant.routing.common import _current_local_date
from boxer_company.devices.diagnostics.connection import read_device_connection
from boxer_company.devices.diagnostics.remote_access_logs import (
    summarize_remote_access_logs,
)
from boxer_company.devices.diagnostics.remote_access_scope import (
    RemoteAccessScopeError,
    has_thread_device_location,
    resolve_remote_access_target,
    split_device_name,
)
from boxer_company.recordings.query_dates import recording_count_dates

# 다른 작성자의 원문에는 환자 정보나 작업 지시가 섞일 수 있다. 고정된 기술 용어만
# 문맥으로 공유하며, 단어 유무로 도구를 실행하거나 대상을 변경하지 않는다.
_THREAD_TERMS = ("ssh", "포트", "터널", "원격", "접속", "연결", "에이전트", "네트워크", "업로드", "녹화")


@dataclass
class DeviceReads:
    request: CompanyAssistantRequest
    get_s3_client: Callable[[], Any]

    def thread_context(self) -> dict:
        """모델이 위치 생략을 이해하는 데 필요한 정보만 만들고, 선택 전에는 조회하지 않는다."""
        if not has_thread_device_location(self.request):
            return {}
        text = "\n".join(entry["text"] for entry in self.request.context_entries).lower()
        return {
            "thread_has_device_location": True,
            "thread_terms": [term for term in _THREAD_TERMS if term in text],
        }

    @cached_property
    def requested_day(self) -> str:
        """현재 상태와 당일 로그를 과거 시점의 근거로 대신 쓰지 않는다."""
        # 장비명 속 숫자와 댓글의 날짜를 빼고, 배포 현지 날짜로 한 번만 해석한다.
        _, conditions = split_device_name(self.request.question)
        today = _current_local_date()
        period = recording_count_dates(conditions, today)
        if period.ambiguous or period.end_date or (period.target_date and period.target_date != today):
            raise RemoteAccessScopeError("장비 연결은 현재 상태와 오늘 수집된 로그만 확인할 수 있어.")
        return today.isoformat()

    @cached_property
    def target(self) -> tuple[str, tuple[str, str] | None] | None:
        """두 도구가 다른 단계에서 호출돼도 동일한 설치 정보나 조회 실패를 재사용한다."""
        try:
            return resolve_remote_access_target(self.request)
        except (MySQLError, OSError, RuntimeError):
            return None

    def read(self, tool: str) -> CompanyAssistantResult:
        """도구 이름만 받는다. 대상이 모호하거나 설치 정보가 상충하면 추가 조회를 중단한다."""
        # 잘못된 이름은 설치 DB를 읽기 전에 거부한다.
        reader = _DEVICE_READERS.get(tool)
        if reader is None:
            raise ValueError("unsupported_device_tool")
        try:
            # 기간과 위치를 한 번만 검증하고 요청이 끝날 때까지 같은 설치 정보를 사용한다.
            day = self.requested_day
            if self.target is None:
                return build_message_result(
                    route=tool, outcome="failed", fallback_reason="device_lookup_failed",
                    body="설치 장비를 조회하지 못했어. 장비명을 알려줘.",
                )
            device, location = self.target
            return reader(self, device, location, day)
        except RemoteAccessScopeError as exc:
            return build_message_result(
                route=tool, outcome="needs_input", body=str(exc), fallback_reason="device_scope_unresolved",
            )

    def device_connection(
        self, device: str, location: tuple[str, str] | None, day: str,
    ) -> CompanyAssistantResult:
        """현재 설치와 대조한 MDA 보고 상태만 읽는다. 실패해도 별도 로그 조회는 허용한다."""
        try:
            details = read_device_connection(device, location)
        except (OSError, RuntimeError):
            return build_message_result(
                route="device_connection", outcome="failed", body=f"{device} MDA 연결 상태를 조회하지 못했어.",
                fallback_reason="device_connection_failed",
            )
        return build_message_result(route="device_connection", outcome="answered", body=f"{device} {details}")

    def device_logs(
        self, device: str, location: tuple[str, str] | None, day: str,
    ) -> CompanyAssistantResult:
        """검증한 장비와 날짜에 해당하는 저장 로그만 조회한다."""
        outcome, details = summarize_remote_access_logs(device, self.get_s3_client, day=day)
        return build_message_result(
            route="device_logs", outcome=outcome, body=f"{device} 저장 로그 {details}",
            fallback_reason="device_logs_failed" if outcome == "failed" else None,
        )


# 서버 등록부의 장비 스킬과 같은 이름의 실행 함수를 시작 시 한 번 연결한다.
# 구현이 빠진 등록은 즉시 실패한다. 모델 입력을 속성명으로 사용하지 않는다.
_DEVICE_READERS = {name: getattr(DeviceReads, name) for name in DEVICE_TOOLS}
