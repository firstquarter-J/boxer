"""운영 요청의 슬랙 발송, 요청자 DM과 발송 확인을 처리한다."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from boxer_adapter_slack.events.contracts import MentionPayload, SlackReplyFn
from boxer_adapter_slack.events.request_log import _set_request_log_status
from boxer_company.assistant.transport_contracts import (
    DEVICE_FILE_DOWNLOAD_ROUTE,
    DEVICE_OPERATION_DELIVERY_ACTION,
)
from boxer_company_adapter_slack.api.client import CompanyAssistantApiClient

PROGRESS_OPERATION_ROUTES = frozenset(
    {"device_box_update", "device_agent_update", "device_power_off"}
)


@dataclass(slots=True)
class OperationDelivery:
    """이 멘션에서 확인한 슬랙 전달 결과를 같은 요청의 API 영수증으로 보낸다."""

    payload: MentionPayload
    reply: SlackReplyFn
    actor_id: str | None
    client: Any
    logger: logging.Logger
    api: CompanyAssistantApiClient
    render_result: Callable[..., int]
    render_download: Callable[..., bool]

    def acknowledge_request_log(
        self,
        request: Any,
        *,
        delivered: bool,
        error_type: str | None = None,
    ) -> None:
        request_log = self.payload.get("request_log")
        log_context = (
            request_log if isinstance(request_log, dict) else {}
        )
        reply_count = max(
            0,
            int(log_context.get("reply_count") or 0),
        )
        try:
            receipt = (
                self.api
                .acknowledge_request_log_delivery(
                    request,
                    delivered=delivered,
                    reply_count=reply_count,
                    first_replied_at_utc=(
                        log_context.get("first_replied_at_utc")
                        if reply_count > 0
                        else None
                    ),
                    error_type=error_type,
                )
            )
            if (
                receipt.route != "request_log_delivery"
                or receipt.outcome != "answered"
            ):
                self.logger.warning(
                    "Company API request-log delivery receipt "
                    "rejected request_id=%s",
                    request.request_id,
                )
        except Exception as exc:
            self.logger.warning(
                "Company API request-log delivery receipt failed "
                "request_id=%s error_type=%s",
                request.request_id,
                type(exc).__name__,
            )
        _set_request_log_status(
            self.payload,
            "handled" if delivered else "error",
            error_type=error_type,
        )

    def render(
        self,
        request: Any,
        result: Any,
    ) -> bool:
        """요청한 결과가 모두 전달됐는지 반환한다. 발송 뒤 활동 기록 실패는 재전송하지 않는다."""
        operation_receipt = result.operation_result
        if (
            result.route == DEVICE_FILE_DOWNLOAD_ROUTE
            and isinstance(operation_receipt, dict)
            and operation_receipt.get("kind")
            == "device_file_download_delivery"
        ):
            delivered = self.render_download(
                result,
                reply=self.reply,
                actor_id=self.actor_id,
                client=self.client,
                logger=self.logger,
            )
            if delivered:
                try:
                    delivered_result = (
                        self.api
                        .acknowledge_device_file_download(
                            request,
                            operation_receipt,
                        )
                    )
                except Exception as exc:
                    # DM은 이미 전달됐다. activity receipt 실패는 Slack
                    # write나 재시도로 보상하지 않고 전달 성공을 보존한다.
                    self.logger.warning(
                        "Company API download delivery receipt failed "
                        "request_id=%s error_type=%s",
                        request.request_id,
                        type(exc).__name__,
                    )
                    self.reply(
                        "다운로드 링크는 DM으로 보냈지만 완료 내역을 "
                        "기록하지 못했어. 잠시 후 관리자에게 확인해줘"
                    )
                    return True
                self.render_result(
                    delivered_result,
                    reply=self.reply,
                    actor_id=self.actor_id,
                    client=self.client,
                    logger=self.logger,
                )
            return delivered

        sent_count = self.render_result(
            result,
            reply=self.reply,
            actor_id=self.actor_id,
            client=self.client,
            logger=self.logger,
        )
        # 일반 렌더러는 공개 답변, DM 본문과 각 비공개 링크를 따로 센다.
        # 일부 DM이 실패해도 공개 답변은 남으므로 한 건 성공만으로 마감하지 않는다.
        expected_count = sum(1 + len(message.private_links) for message in result.messages)
        if not sent_count or sent_count < expected_count:
            return False
        if (
            result.route in PROGRESS_OPERATION_ROUTES
            and isinstance(operation_receipt, dict)
            and operation_receipt.get("kind")
            == DEVICE_OPERATION_DELIVERY_ACTION
            and operation_receipt.get("status") == "pending"
        ):
            # 최종 Slack 전달 뒤 같은 request ID의 activity receipt만 보낸다.
            try:
                delivery_ack = (
                    self.api
                    .acknowledge_device_operation_delivery(
                        request,
                        operation_receipt,
                    )
                )
                if (
                    delivery_ack.route
                    != DEVICE_OPERATION_DELIVERY_ACTION
                    or delivery_ack.outcome != "answered"
                ):
                    self.logger.warning(
                        "Company API device operation delivery "
                        "receipt rejected request_id=%s",
                        request.request_id,
                    )
            except Exception as exc:
                # 최종 응답은 이미 전송됐으므로 receipt 오류를 같은
                # Slack 전송의 실패 상태로 되돌리지 않는다.
                self.logger.warning(
                    "Company API device operation delivery receipt "
                    "failed request_id=%s error_type=%s",
                    request.request_id,
                    type(exc).__name__,
                )
        return True
