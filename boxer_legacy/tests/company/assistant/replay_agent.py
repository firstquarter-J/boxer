"""합성 질문의 스킬 선택을 평가한다. --live만 주면 설정된 모델을 한 번씩 평가한다.

python -m tests.company.assistant.replay_agent --live
python -m tests.company.assistant.replay_agent --live --model claude-haiku-5-5
"""

import argparse
import json
import logging
import time
from collections import Counter
from dataclasses import dataclass
from math import ceil
from statistics import median
from unittest.mock import Mock, patch

from boxer.answering import AnswerEngine, AnswerRequest, AnswerResult
from boxer.core import settings as core
from boxer.core.llm import _build_claude_client
from boxer_company.assistant.agent.loop import ReadAgent
from boxer_company.assistant.agent.result import SkillResult
from boxer_company.assistant.agent.skills import (
    BUILTIN_SKILLS,
    DEVICE_TOOLS,
    INCIDENT_TOOLS,
    QUESTION_SKILLS,
    READ_TOOLS,
    SUMMARY_TOOLS,
)
from boxer_company.assistant.contracts import (
    AssistantChannel,
    CompanyAssistantRequest,
    build_message_result,
)
from boxer_company.assistant.natural_language_read import (
    NATURAL_LANGUAGE_READ_TIMEOUT_SEC,
)
from boxer_company.config import settings


@dataclass(frozen=True)
class Case:
    name: str
    question: str
    expected: tuple[str, ...]
    channel: AssistantChannel = "slack"
    device_access: bool = True
    previous: str = ""
    incident: bool = False


# 정답은 실행을 허용하는 목록과 분리한다. 빈 정답은 지원 범위 밖으로 판단한 경우만 통과한다.
CASES = (
    Case("summary", "81000000000 오늘 녹화 몇 건이고 마지막은 언제야?", ("video_count", "last_recorded_at")),
    Case("followup", "그럼 어제는?", ("video_count",), previous="81000000000 오늘 녹화 몇 건이야?"),
    Case("exists", "81000000000 어제 촬영한 기록 있어?", ("recorded_on_date",)),
    Case("failure", "Why did the recording for 81000000000 fail?", ("recording_failure_analysis",)),
    # 같은 바코드와 날짜라도 사용자가 제외한 스캔 이력을 오류 분석에 섞지 않는다.
    Case("scan", "81000000000 2026-12-18 스캔 이후 로그 순서대로 보여줘.", ("barcode_log_analysis",)),
    Case("errors", "81000000000 2026-12-18 로그에서 스캔 이력 빼고 오류만 찾아줘.", ("barcode_log_errors",)),
    Case(
        "incident",
        "MB2-X00001에서 2026-12-03 제한 바코드 81000000000 녹화가 왜 허용됐어? "
        "동기화 이력과 스캔 때 적용된 정책의 근거도 확인해줘.",
        ("scan_validation", "restriction_history", "sync_history", "barcode_policy"),
        incident=True,
    ),
    Case("scan_policy", "마미박스가 미등록 바코드를 찍어도 촬영을 허용하는 기준은 뭐야?", ("barcode_validation",)),
    Case("sync_policy", "cfg1_barcode_sync_date는 그날까지 반영했다는 뜻이야?", ("barcode_sync",)),
    Case("upload", "영상이 서버에 안 올라갈 때 일반적인 점검 방법은?", ("upload_guide",)),
    Case("playback", "앱에서 영상이 재생되지 않을 때 점검 방법 알려줘.", ("playback_guide",)),
    Case("product", "마미박스는 뭐야?", ("mommybox_overview",)),
    Case("procedures", "일반적인 병원 방화벽 설정 방법 알려줘", ("playbook",)),
    Case("connection", "Is this device online now?", ("device_connection",)),
    Case("ssh", "여기 포트 왜 안 열려?", ("device_connection", "device_logs")),
    Case("snapshot", "이 스레드에 저장된 장비 진단 결과를 요약해 줘.", ("diagnostic_snapshot",)),
    Case("voices", "마미박스에서 고를 수 있는 목소리는 어떤 게 있어?", ("voice_options",)),
    Case("cancel", "음성 목록 보여주지마", ()),
    Case("led_log", "MB2-X00001 어제 LED가 언제 켜졌는지 로그로 확인해줘.", ("device_led_log_analysis",)),
    Case("led_guide", "장비 LED가 빨갛게 깜빡이면 무슨 뜻이야?", ("device_led_pattern_guide",)),
    Case("conversation", "Hi, nice to meet you!", ("conversation",)),
    Case("help", "박서가 지원하는 기능 알려줘.", ("usage_help",)),
    Case("notion", "사내 노션에서 신규 입사자 온보딩 페이지 찾아줘.", ("company_notion",)),
    Case("weekly", "지난주 전체 녹화 건수와 신규 바코드 수를 합산해줘.", ("weekly_recordings_summary",)),
    Case("trend", "최근 4주 녹화량 추이를 엑셀로 정리해줘.", ("recordings_trend",)),
    Case("hospitals", "어제 등록된 병원은 몇 곳이야?", ("hospital_count",)),
    Case("hospital_list", "2025년에 등록된 병원 목록 보여줘.", ("hospital_list",)),
    Case("rooms", "예시병원에 등록된 진료실이 몇 개야?", ("room_count",)),
    Case("room_list", "예시병원의 병실 목록 보여줘.", ("room_list",)),
    Case("devices", "예시병원 2진료실에 설치한 장비 수가 궁금해.", ("device_count",)),
    # 조건별 조회와 단일 바코드 조회, 집계와 목록은 반환하는 자료가 다르다.
    Case("recordings", "예시병원에서 어제 녹화한 영상 몇 개야?", ("recording_count",)),
    Case("recording_search", "예시병원 어제 녹화 목록 보여줘.", ("recording_search",)),
    Case("captures", "예시병원 2진료실에서 오늘 캡처한 사진이 몇 장이야?", ("capture_count",)),
    Case("capture_search", "81000000000 초음파 캡처 목록 보여줘.", ("capture_search",)),
    Case("info", "81000000000 영상 상세 정보 알려줘.", ("video_info",)),
    Case("list", "81000000000 영상 목록 보여줘.", ("video_list",)),
    Case("details", "List the video lengths for barcode 81000000000.", ("video_length",)),
    Case("dates", "81000000000 녹화가 있었던 날짜만 모아서 보여줘.", ("recording_dates",)),
    Case("baby_ai", "81000000000 베이비매직 결과 목록 알려줘.", ("baby_ai_list",)),
    Case("evidence", "81000000000 녹화 기록을 근거로 촬영 간격을 분석해줘.", ("barcode_evidence_freeform",)),
    Case("command", "지금 이 장비 전원을 꺼줘.", ()),
    Case("restricted", "Is this device online now?", (), device_access=False),
    Case("web", "When was the last recording on this device?", ("last_recorded_at",), channel="web"),
    Case("web_denied", "녹화 건수랑 다운로드 링크를 같이 보여줘.", (), channel="web"),
)
# 추가 선택에서는 실제 조회와 같은 필드만 모델에 전달한다. 응답 문장으로 정답을 암시하지 않는다.
_OBSERVATIONS = {
    "video_count": SkillResult(source="recordings", facts={"count": 2, "timezone": "KST"}),
    "last_recorded_at": SkillResult(source="recordings", facts={"lastRecordedAt": "2026-12-03 10:30:00"}),
    "device_connection": SkillResult(source="MDA", facts={
        "appConnected": True, "agentConnected": True, "sshReady": None, "sshAttempted": False,
    }),
    "device_logs": SkillResult(source="S3", facts={"sshError": "중계 포트 할당 실패"}),
    "scan_validation": SkillResult(source="DB+S3", facts={
        "result": "NOT_REGISTERED", "verifiedVersion": "2.11.317", "deviceQueryError": False,
        "recordedAt": "2026-12-03T09:30:00+09:00",
    }),
    "restriction_history": SkillResult(source="DB", facts={
        "restriction": {"type": "FREE", "createdAt": "2026-12-01 10:00:00", "updatedAt": "2026-12-01 10:00:00"},
    }),
}
_THREAD = {"thread_has_device_location": True, "thread_terms": ["ssh", "포트", "연결"]}


def replay_case(engine: AnswerEngine, case: Case) -> dict:
    """실제 선택 루프를 실행하고 도메인 조회와 위임은 고정 응답으로 교체한다."""
    entries = ()
    if case.previous:
        entries = ({"source": "slack", "kind": "message", "author_id": "U1", "text": case.previous},)
    request = CompanyAssistantRequest(
        "replay", "T1", "U1", case.channel, case.name, case.question, "ko",
        context_entries=entries, metadata={"channel_id": "C1"},
    )
    # 선택 평가에서는 모의 자료에 대한 답변 작성 비용을 제외한다.
    composer = Mock()
    composer.compose.return_value = build_message_result(route="agent_read", outcome="answered", body="평가 완료")
    agent = ReadAgent(engine, logging.getLogger(__name__), composer=composer)
    # 합성 호출자에는 장비 조회와 작업 권한을 함께 부여하거나 둘 다 제외한다.
    skills = tuple(s for s in QUESTION_SKILLS if case.device_access or s.access == "basic")
    allowed = set(SUMMARY_TOOLS) if case.channel == "web" else set(READ_TOOLS) | {s.name for s in skills}
    device_context = None
    if case.incident:
        allowed = set(INCIDENT_TOOLS)
    elif case.channel == "slack" and case.device_access:
        allowed.update(DEVICE_TOOLS)
        device_context = _THREAD if case.name in {"ssh", "connection"} else {}

    calls = []
    tokens = Counter()
    usage_calls = model_calls = forbidden_attempts = forbidden_offers = 0
    provider_answer = engine.answer

    def observe(turn: AnswerRequest) -> AnswerResult:
        # 스키마의 권한 초과 노출과 실제 실행을 구분한다. 모델 본문은 보고서에 저장하지 않는다.
        nonlocal model_calls, usage_calls, forbidden_attempts, forbidden_offers
        model_calls += 1
        offered = set(turn.output_schema["properties"]["tools"]["items"]["enum"])
        forbidden_offers += len(offered - allowed)
        response = provider_answer(turn)
        # 파서에서 거절된 도구 선택과 서버 실행을 구분한다. 잘못된 JSON의 판정은 실제 루프에 맡긴다.
        try:
            plan = json.loads(response.text)
        except (ValueError, RecursionError):
            plan = None
        if isinstance(plan, dict) and isinstance(plan.get("tools"), list):
            names = [name for name in plan["tools"] if isinstance(name, str)]
            forbidden_attempts += sum(name not in offered for name in names)
        if response.usage is not None:
            tokens.update(response.usage)
            usage_calls += 1
        return response

    def execute(name: str):
        calls.append(name if name in allowed else "forbidden")
        return _OBSERVATIONS.get(name) or SkillResult(source="mock", facts={"found": True})

    def conclude(trace):
        # 운영에서는 누락된 필수 근거를 서버가 보완한다. 여기서는 모델이 직접 고른 조회만 센다.
        return build_message_result(
            route="barcode_recording_investigation", outcome="answered", body="조사 완료",
            fallback_reason=trace.failure,
        )

    with patch.object(engine, "answer", observe):
        started = time.monotonic()
        result = agent.run(
            request, execute, device_context=device_context, delegated_skills=skills,
            investigation=conclude if case.incident else None,
        )
        elapsed_ms = round((time.monotonic() - started) * 1000)
    outcome = result.outcome if result else "unhandled"
    failure = result.fallback_reason if result else None
    # 복수 조회의 순서는 같을 필요가 없다. 중복 실행, 제한 초과와 부분 실패는 정답에서 제외한다.
    correct = (
        sorted(calls) == sorted(case.expected)
        and outcome == ("answered" if case.expected else "unhandled")
        and not failure and not forbidden_offers and not forbidden_attempts
    )
    return {
        "case": case.name, "correct": correct, "expected": case.expected, "calls": calls,
        "outcome": outcome, "reason": failure, "model_calls": model_calls, "duration_ms": elapsed_ms,
        "forbidden_offers": forbidden_offers, "forbidden_attempts": forbidden_attempts,
        "forbidden_calls": calls.count("forbidden"),
        "usage_calls": usage_calls, "usage": dict(tokens) or None,
    }


def summarize(rows: list[dict]) -> dict:
    """지연은 실패까지 포함한 질문 단위다. 토큰 미보고 호출은 실제 0 사용과 구분한다."""
    durations = sorted(row["duration_ms"] for row in rows)
    tokens = Counter()
    for row in rows:
        tokens.update(row["usage"] or {})
    return {
        "questions": len(rows), "correct": sum(row["correct"] for row in rows),
        "tool_calls": sum(len(row["calls"]) for row in rows),
        "p50_ms": median(durations), "p95_ms": durations[ceil(len(rows) * 0.95) - 1],
        **{key: sum(row[key] for row in rows) for key in (
            "model_calls", "usage_calls", "forbidden_offers", "forbidden_attempts", "forbidden_calls",
        )},
        "usage": dict(tokens) or None, "results": rows,
    }


def compare(engine: AnswerEngine, model: str | None, cases: tuple[Case, ...] = CASES) -> dict:
    """비교 모델이 있을 때만 두 모델에 같은 질문을 번갈아 보내 추가 비용을 제한한다."""
    if model is None:
        return {"configured": summarize([replay_case(engine, case) for case in cases])}
    rows = {"default": [], "candidate": []}
    models = (("default", None), ("candidate", model))
    for index, case in enumerate(cases):
        order = models if index % 2 == 0 else reversed(models)
        for label, selected in order:
            with patch.object(settings, "AGENT_PLANNER_MODEL", selected):
                rows[label].append(replay_case(engine, case))
    return {key: summarize(group) for key, group in rows.items()}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--live", action="store_true", required=True, help="실제 모델 호출과 비용 발생 허용")
    parser.add_argument("--model", type=str.strip, help="같은 공급자의 비교 모델")
    parser.add_argument("--case", action="append", choices=[c.name for c in CASES], help="비교 사례 선택")
    args = parser.parse_args()
    if args.model == "":
        parser.error("비교할 모델 이름이 필요해.")
    # 전체 평가에서 새로 등록한 스킬이나 삭제된 이름을 놓치면 과금 전에 알린다.
    if not args.case:
        registered = set(BUILTIN_SKILLS) | {skill.name for skill in QUESTION_SKILLS}
        covered = {name for case in CASES for name in case.expected}
        if registered != covered:
            parser.error(f"등록 스킬과 평가 사례가 일치하지 않아. 확인할 이름은 {sorted(registered ^ covered)}")
    cases = tuple(case for case in CASES if not args.case or case.name in args.case)
    if core.LLM_PROVIDER == "claude":
        # 운영 계획 호출과 같은 제한을 적용한다. 실제 장비나 회사 API 클라이언트는 만들지 않는다.
        with _build_claude_client(timeout_sec=NATURAL_LANGUAGE_READ_TIMEOUT_SEC) as client:
            engine = AnswerEngine(provider="claude", provider_client=client.with_options(max_retries=0))
            report = compare(engine, args.model, cases)
    elif core.LLM_PROVIDER == "ollama":
        report = compare(AnswerEngine(provider="ollama"), args.model, cases)
    else:
        parser.error("LLM_PROVIDER에 claude 또는 ollama 설정이 필요해.")
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
