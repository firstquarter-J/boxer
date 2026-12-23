from dataclasses import replace
from unittest.mock import MagicMock, Mock

import pytest

from boxer.answering import AnswerResult
from boxer_company.assistant.answer_composer import (
    CompanyEvidenceAnswerComposer,
    CompanyEvidenceAnswerComposerDeps,
)
from boxer_company.assistant.contracts import CompanyAssistantRequest
from boxer_company.devices.diagnostics import analysis
from boxer_company.devices.diagnostics import remote_access_scope as scope
from boxer_company.devices.diagnostics.agent import DeviceReads
from boxer_company.devices.diagnostics.followup_route import (
    DeviceDiagnosticFollowupAssistantRoute,
    DeviceDiagnosticFollowupRouteDeps,
)
from boxer_company.devices.routes.led import DeviceLedLogAssistantRoute

_ROOT = {
    "kind": "message", "source": "slack", "author_id": "crm", "created_at": "123.001",
    "text": "예시병원 / 2진료실",
}
_REQUEST = CompanyAssistantRequest(
    request_id="test-ssh", tenant_id="test", actor_id="user", channel="slack",
    conversation_id="123.001", question="이 장비 왜 ssh 연결 안 돼?", locale="ko", context_entries=(_ROOT,),
)


@pytest.fixture
def cursor(monkeypatch):
    connection = MagicMock()
    monkeypatch.setattr(scope.settings, "DB_QUERY_ENABLED", True)
    monkeypatch.setattr(scope, "_create_db_connection", lambda _: connection)
    return connection.cursor.return_value.__enter__.return_value


def test_current_location_replaces_thread_location_and_ignores_links(cursor):
    request = replace(_REQUEST, question="다른병원 4진료실에서 SSH 왜 안 돼? <https://test.invalid/MB2-X00002|기록>")
    cursor.fetchall.return_value = [{"deviceName": "MB2-X00001"}]
    assert scope.resolve_remote_access_target(request) == ("MB2-X00001", ("다른병원", "4진료실"))
    assert cursor.execute.call_args.args[1] == ("다른병원", "4진료실")


@pytest.mark.parametrize("request_change", [
    {"context_entries": ({**_ROOT, "created_at": "123.002"},)},  # 댓글만 있음
    {"context_entries": ({**_ROOT, "text": "MB2-X00002 SSH 점검"},)},  # 원글에 설치 위치 없음
    {"question": "3진료실 SSH 왜 안 돼?"},  # 원글의 병원과 섞으면 안 됨
    {"question": "병실명 12 SSH 왜 안 돼?"},
    {"question": "MB2-X00001과 MB2-X00002 SSH 둘 다 확인"},
    {"question": "MB2-C 접속 이력 알려줘"},
    {"question": "장비명: mommybox-v2 왜 ssh 안 돼?"},
])
def test_ambiguous_target_never_falls_back_to_another_message(cursor, request_change):
    with pytest.raises(scope.RemoteAccessScopeError):
        scope.resolve_remote_access_target(replace(_REQUEST, **request_change))
    cursor.execute.assert_not_called()


@pytest.mark.parametrize("names", [[], ["MB2-X00001", "MB2-X00002"], ["MB2-X00002"]])
def test_location_must_have_one_installation_matching_the_supplied_device(cursor, names):
    cursor.fetchall.return_value = [{"deviceName": name} for name in names]
    request = replace(_REQUEST, question="예시병원 2진료실 MB2-X00001 SSH 확인")
    with pytest.raises(scope.RemoteAccessScopeError):
        scope.resolve_remote_access_target(request)


def test_historical_question_never_reads_current_device_or_today_logs(cursor):
    reads = DeviceReads(replace(_REQUEST, question="어제 이 장비 접속 왜 끊겼어?"), Mock())
    assert reads.read("device_logs").outcome == "needs_input"
    cursor.execute.assert_not_called()
    reads.get_s3_client.assert_not_called()


@pytest.fixture
def snapshot_route():
    load = Mock()
    engine = Mock(provider="claude")
    route = DeviceDiagnosticFollowupAssistantRoute(DeviceDiagnosticFollowupRouteDeps(
        answer_composer=CompanyEvidenceAnswerComposer(CompanyEvidenceAnswerComposerDeps(
            answer_engine=engine, synthesis_enabled=True, provider_ready=lambda: True,
        )),
        load_snapshot=load,
    ))
    return route, load, engine


def test_snapshot_scope_and_answer_are_bound_to_one_captured_device(snapshot_route):
    route, load, engine = snapshot_route
    snapshot = {"request": {"deviceName": "MB2-X00001", "question": "이전 작성자의 요청"}}
    load.return_value = snapshot
    engine.answer.return_value = AnswerResult("MB2-X00002 재시작", "claude", True)
    request = replace(_REQUEST, metadata={"route_group": "question"})
    # 원글의 위치로 수집 당시의 누락된 위치를 채우지 않는다.
    scoped = replace(request, question="예시병원 2진료실 지난 진단 결과는?")
    assert route.answer_selected(scoped, "diagnostic_snapshot").outcome == "denied"
    # 구버전도 첫 장비만 고르거나 질문의 다른 설치 위치를 무시할 수 없다.
    load.return_value = {**snapshot, "device": {"hospitalName": "가온병원", "roomName": "1진료실"}}
    legacy = route.handle(replace(_REQUEST, question="다른병원 3진료실은 왜 안돼?"))
    assert legacy.route == route.name and legacy.outcome == "denied"
    multiple = replace(_REQUEST, question="MB2-X00001 MB2-X00002 진단 결과는?")
    assert route.handle(multiple).outcome == "needs_input"
    engine.answer.assert_not_called()
    # 대상을 생략한 정상 후속 질문은 저장된 스냅샷만 사용한다.
    result = route.answer_selected(replace(request, question="저장된 진단 요약해줘"), "diagnostic_snapshot")
    prompt = engine.answer.call_args.args[0]
    assert not prompt.context_entries and "question" not in prompt.evidence["request"]
    assert result.fallback_reason == "answer_validation_failed"
    assert "MB2-X00001" in result.messages[0].body and "MB2-X00002" not in result.messages[0].body
    # 저장 결과가 없으면 구버전의 다음 지식 조회를 막지 않는다.
    load.return_value = None
    assert route.handle(multiple) is None


def test_saved_log_text_never_reaches_the_model_or_timeout_reply(snapshot_route):
    route, load, engine = snapshot_route
    # 첫 진단과 추가 진단 양쪽에 명령 출력과 오류 로그가 저장된다. 기본 답변은 추가 진단을 우선한다.
    reading = {
        "ssh": {"ready": True, "host": "internal.invalid"},
        "checks": {"kernel_oom": {"output": "OOM error token=synthetic_marker host=internal.invalid"}},
    }
    reading["summary"] = analysis._build_device_diagnostic_summary(reading)
    load.return_value = {
        "request": {"deviceName": "MB2-X00001"}, **reading,
        "followupLiveCheck": {**reading, "performed": True, "commandKeys": ["kernel_oom"]},
    }
    engine.answer.return_value = AnswerResult("", "claude", False, "timeout")
    pending = route.read_selected(replace(_REQUEST, question="저장된 진단 결과는?"), "diagnostic_snapshot")
    engine.answer.assert_not_called()
    result = pending.resolve()
    evidence = engine.answer.call_args.args[0].evidence
    body = result.messages[0].body
    assert result.fallback_reason == "timeout" and "MB2-X00001" in body and "MB2-X00001" not in str(evidence)
    assert "OOM" in body and "OOM" in str(evidence["summary"])
    assert all(value not in str(evidence) + body for value in ("internal.invalid", "synthetic_marker"))
    assert "synthetic_marker" in reading["summary"]["interestingLogLines"][0]["line"]


@pytest.mark.parametrize("question", [
    "어제 이 장비 불빛 기록",  # LED 이력은 연결 조회와 달리 원글의 설치 위치를 장비명으로 쓰지 않는다.
    "MB2-X00001 어제부터 오늘까지 불빛 기록",
    "MB2-X00001 어제 81000000000 녹화 건의 불빛 기록",
])
def test_led_log_requires_one_explicit_device_and_day_before_s3(question):
    s3 = Mock()
    route = DeviceLedLogAssistantRoute(s3, s3_enabled=True)
    result = route.answer_selected(replace(_REQUEST, question=question), route.name)
    assert result.outcome == "needs_input"
    s3.assert_not_called()
