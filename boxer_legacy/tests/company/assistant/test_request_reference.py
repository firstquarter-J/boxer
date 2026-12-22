"""저장 대화의 조회 기간은 질문을 보낸 한국 시각으로 해석한다."""

import json
from datetime import UTC, datetime

from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.assistant.request_reference import build_request_reference_context


def timestamp(instant: datetime) -> str:
    elapsed = instant - datetime(1970, 1, 1, tzinfo=UTC)
    return f"{elapsed.days * 86400 + elapsed.seconds}.{elapsed.microseconds:06d}"


def request(question="디디가 오늘 한 말 요약"):
    stamp = timestamp(datetime(2026, 10, 18, 15, 2, 3, 456789, tzinfo=UTC))
    return CompanyAssistantRequest(request_id="reference-test", tenant_id="T1", actor_id="UHYUN",
        channel="slack", conversation_id=stamp, question=question, locale="ko",
        metadata={"channel_id": "C1", "route_group": "freeform"},
        memory_context={"workspaceId": "T1", "actorId": "UHYUN", "channelId": "C1",
            "threadTs": stamp, "currentMessageTs": stamp, "triggerKind": "app_mention"})


def test_question_time_retains_kst_day_after_processing_crosses_midnight():
    # UTC는 전날이어도 질문일은 KST로 19일이며, 처리하는 서버가 20일이어도 바뀌면 안 된다.
    result = build_request_reference_context(request(), now=datetime(2026, 10, 20, tzinfo=UTC))
    context = json.loads(result.splitlines()[1])
    assert context["referenceTimeKst"] == "2026-10-19T00:02:03.456789+09:00"
    assert context["referenceDateKst"] == "2026-10-19"
    assert context["timeBasis"] == "slack_question" and context["timeZone"] == "Asia/Seoul"
    assert context["requestedPeriod"] == {"kind": "today", "startAtKst": "2026-10-19T00:00:00+09:00",
        "endAtKst": "2026-10-20T00:00:00+09:00", "endExclusive": True,
        "cutoffAtKst": "2026-10-19T00:02:03.456789+09:00"}
