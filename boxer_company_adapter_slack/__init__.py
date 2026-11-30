"""Company-specific Slack adapter assembly for Boxer."""

from typing import Any

from boxer.core.module_aliases import (
    install_module_aliases,
    resolve_lazy_export as _resolve_lazy_export,
)

# 운영 설정과 외부 호출자가 사용하던 모듈 경로를 같은 구현에 연결한다.
install_module_aliases(
    __name__,
    {
        "access_routes": "dispatch.access",
        "assistant_bridge": "dispatch.assistant_bridge",
        "automation_api_client": "automation.api_client",
        "automation_reporter": "automation.delivery",
        "company": "runtime.app",
        "company_api_client": "api.client",
        "company_api_rollout": "api.routes",
        "conversation_memory": "memory.conversation",
        "daily_device_round_reporter": "automation.device_round",
        "device_alert_slack": "devices.alerts",
        "device_file_scope": "devices.file_scope",
        "device_health_alert_api": "devices.alert_api",
        "device_health_monitor_reporter": "automation.device_health",
        "device_notification_alert_reporter": "automation.device_notifications",
        "fun": "dispatch.team_chat",
        "health": "dispatch.health",
        "hpa_change_api_client": "hpa.api_client",
        "hpa_change_remote_reporter": "hpa.reporter",
        "hpa_change_renderer": "hpa.renderer",
        "hpa_change_routes": "hpa.routes",
        "memory_api_client": "memory.api_client",
        "memory_event_outbox": "memory.event_outbox",
        "memory_history": "memory.history",
        "memory_history_cli": "memory.history_cli",
        "private_live_retrieval": "memory.private_retrieval",
        "raw_memory_transport": "memory.raw_transport",
        "recording_media_context": "dispatch.recording_media_context",
        "security_review_routes": "dispatch.security_review",
        "startup_guard": "runtime.startup_guard",
        "thread_learning_routes": "dispatch.thread_learning",
        "weekly_recordings_reporter": "automation.weekly_recordings",
    },
)


# Transport DTO/client submodule을 검사할 때 production entry 전체를 조립하지
# 않도록 package facade도 실제 create_app 접근 시점까지 지연한다.
_LAZY_EXPORTS = {"create_app": "boxer_company_adapter_slack.runtime.app"}


def __getattr__(name: str) -> Any:
    return _resolve_lazy_export(name, _LAZY_EXPORTS, globals())


__all__ = list(_LAZY_EXPORTS)
