from __future__ import annotations

import hashlib
import io
import json
import tempfile
import threading
import unittest
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import Mock

from boxer_company.hpa.workflow import (
    GitHubArtifactArchive,
    GitHubArtifactError,
    GitHubCoordinatorClient,
    GitHubCoordinatorConfig,
    GitHubWorkflowRun,
    HpaChangeAttachment,
    HpaChangeJobStore,
    HpaChangePollState,
    HpaChangeRequest,
    HpaChangeStatus,
    HpaChangeWorkflowService,
    InvalidHpaChangeContinuation,
    StaticGitHubTokenProvider,
    generate_hpa_change_task_id,
)

_NOW = datetime(2026, 7, 10, 3, 0, 0, tzinfo=UTC)


class _TaskIdFactory:
    def __init__(self) -> None:
        self.counter = 0

    def __call__(self, event_ts: str, now: datetime) -> str:
        self.counter += 1
        return generate_hpa_change_task_id(
            event_ts,
            now=now,
            entropy=f"{self.counter:08x}",
        )


def _attachment(name: str = "request.ts", content: str = "export const ok = true;") -> HpaChangeAttachment:
    return HpaChangeAttachment(
        name=name,
        content=content,
        sha256=hashlib.sha256(content.encode("utf-8")).hexdigest(),
    )


def _register(store: HpaChangeJobStore, **overrides: Any):
    values: dict[str, Any] = {
        "workspace_id": "T_WORKSPACE",
        "event_ts": "1720580400.000100",
        "channel_id": "C_REQUESTS",
        "thread_ts": "1720580000.000001",
        "requested_by": "U_JUSTIN",
        "request_text": "CR Bonus 프롬프트를 반영해줘",
        "thread_url": "https://lifexio.slack.com/archives/C_REQUESTS/p1720580000000001",
        "attachments": (_attachment(),),
        "metadata": {"source": "slack"},
    }
    values.update(overrides)
    return store.register_job(**values)


def _workflow_run(
    *,
    run_id: int = 501,
    status: str = "in_progress",
    conclusion: str = "",
) -> GitHubWorkflowRun:
    return GitHubWorkflowRun(
        run_id=run_id,
        status=status,
        conclusion=conclusion,
        html_url=f"https://github.com/mmtalk-app/boxer-coordinator/actions/runs/{run_id}",
        created_at=_NOW,
    )


def _begin_review_dispatch(
    store: HpaChangeJobStore,
    task_id: str,
):
    """테스트 setup도 운영의 원자 claim 경로로 review dispatch를 연다."""

    claimed = store.claim_review_dispatch(task_id)
    if claimed is None:
        raise AssertionError("review dispatch claim이 생성되지 않았어")
    return claimed


def _mark_delivery_notified(
    store: HpaChangeJobStore,
    task_id: str,
    state: HpaChangePollState,
    *,
    advance_review_posted: bool = False,
):
    """전용 legacy facade 대신 실제 exact delivery ACK를 테스트한다."""

    digest = hashlib.sha256(
        f"{task_id}:{state.value}".encode()
    ).hexdigest()
    job, _created = store.mark_delivery_notified(
        task_id,
        state,
        f"hpa-delivery:{digest}",
        advance_review_posted=advance_review_posted,
    )
    return job


def _mark_store_needs_clarification(
    store: HpaChangeJobStore,
    task_id: str,
) -> None:
    """continuation 저장소 테스트가 실제 허용 전이를 따라 부모 상태를 만든다."""

    run = _workflow_run()
    _begin_review_dispatch(store, task_id)
    store.mark_dispatched(task_id)
    store.mark_running(task_id, run)
    store.mark_workflow_succeeded(
        task_id,
        _workflow_run(status="completed", conclusion="success"),
    )
    store.mark_result_ready(
        task_id,
        GitHubArtifactArchive(
            artifact_id=10,
            name=f"boxer-hpa-result-{task_id}",
            content=b"zip",
        ),
    )
    store.mark_needs_clarification(task_id, "결정이 필요해")


def _zip_result(payload: dict[str, Any]) -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as bundle:
        bundle.writestr("result.json", json.dumps(payload, ensure_ascii=False))
    return output.getvalue()


class HpaChangeJobStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = lambda: _NOW
        self.store = HpaChangeJobStore(
            ":memory:",
            clock=self.clock,
            task_id_factory=_TaskIdFactory(),
        )

    def tearDown(self) -> None:
        self.store.close()

    def test_continuation_parent_is_consumed_atomically_across_stores(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "continuation-race.db"
            first_store = HpaChangeJobStore(
                db_path,
                clock=self.clock,
                task_id_factory=_TaskIdFactory(),
            )
            second_store = HpaChangeJobStore(
                db_path,
                clock=self.clock,
                task_id_factory=_TaskIdFactory(),
            )
            try:
                parent = _register(first_store).job
                _mark_store_needs_clarification(first_store, parent.task_id)
                barrier = threading.Barrier(2)
                created: list[str] = []
                rejected: list[InvalidHpaChangeContinuation] = []

                def register_child(store: HpaChangeJobStore, event_ts: str) -> None:
                    barrier.wait()
                    try:
                        registration = store.register_continuation_job(
                            parent_task_id=parent.task_id,
                            workspace_id=parent.workspace_id,
                            event_ts=event_ts,
                            channel_id=parent.channel_id,
                            thread_ts=parent.thread_ts,
                            requested_by=parent.requested_by,
                            request_text="추가 답변",
                            thread_url=parent.thread_url,
                            metadata={
                                "source": "slack",
                                "continuation_of_request_id": parent.task_id,
                            },
                        )
                        if registration.created:
                            created.append(registration.job.task_id)
                    except InvalidHpaChangeContinuation as exc:
                        rejected.append(exc)

                threads = [
                    threading.Thread(
                        target=register_child,
                        args=(first_store, "1720580500.000200"),
                    ),
                    threading.Thread(
                        target=register_child,
                        args=(second_store, "1720580501.000201"),
                    ),
                ]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join(timeout=5)

                self.assertTrue(all(not thread.is_alive() for thread in threads))
                self.assertEqual(len(created), 1)
                self.assertEqual(len(rejected), 1)
                self.assertIsInstance(rejected[0], InvalidHpaChangeContinuation)
                self.assertEqual(len(first_store.list_reportable_jobs()), 2)
            finally:
                second_store.close()
                first_store.close()

    def test_attachment_secret_is_redacted_and_hash_is_recomputed(self) -> None:
        content = "const token = 'ghp_abcdefghijklmnopqrstuvwxyz123456';"
        job = _register(
            self.store,
            attachments=(_attachment(content=content),),
        ).job

        stored = job.attachments[0]
        self.assertNotIn("ghp_", stored.content)
        self.assertEqual(stored.sha256, hashlib.sha256(stored.content.encode()).hexdigest())
        self.assertNotIn("REDACTED GITHUB TOKEN", repr(stored))


class GitHubCoordinatorClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = HpaChangeJobStore(
            ":memory:",
            clock=lambda: _NOW,
            task_id_factory=_TaskIdFactory(),
        )
        self.job = _register(
            self.store,
            request_text="token=ghp_abcdefghijklmnopqrstuvwxyz123456 CR 변경",
        ).job
        self.config = GitHubCoordinatorConfig(
            owner="mmtalk-app",
            repository="boxer-coordinator",
            workflow_id="hpa-change.yml",
        )

    def tearDown(self) -> None:
        self.store.close()

    def test_dispatch_omits_secrets_and_slack_routing_metadata(self) -> None:
        session = Mock()
        session.request.return_value.status_code = 204
        client = GitHubCoordinatorClient(
            self.config,
            StaticGitHubTokenProvider("synthetic-token"),
            session=session,
        )
        client.dispatch_job(self.job)
        session.request.assert_called_once()
        call = session.request.call_args
        self.assertEqual(call.args[1], "https://api.github.com/repos/mmtalk-app/boxer-coordinator/dispatches")
        body = call.kwargs["json"]
        self.assertEqual(body["event_type"], "boxer-hpa-change")
        request_payload = body["client_payload"]["request"]
        self.assertNotIn("ghp_", request_payload["text"])
        self.assertEqual(request_payload["requester_slack_user_id"], "U_JUSTIN")
        self.assertNotIn("workspace_id", json.dumps(body))
        self.assertNotIn("channel_id", json.dumps(body))
        self.assertNotIn("event_ts", json.dumps(body))


class _FakeCoordinator:
    def __init__(self) -> None:
        self.dispatches: list[str] = []
        self.implementation_dispatches: list[tuple[str, int]] = []
        self.runs: list[GitHubWorkflowRun | None] = []
        self.result: dict[str, Any] = {}

    def dispatch_job(self, job) -> None:
        self.dispatches.append(job.task_id)

    def dispatch_implementation(self, job, *, review_run_id: int) -> None:
        self.implementation_dispatches.append((job.task_id, review_run_id))

    def find_workflow_run(
        self,
        _task_id: str,
        *,
        phase: str = "review",
        created_after: datetime,
    ):
        return self.runs.pop(0) if self.runs else None

    def download_result_artifact_zip(self, run_id: int, task_id: str) -> GitHubArtifactArchive:
        content = _zip_result(self.result)
        return GitHubArtifactArchive(
            artifact_id=900,
            name=f"boxer-hpa-result-{task_id}",
            content=content,
        )

    def read_result_artifact_json(self, _archive: GitHubArtifactArchive) -> dict[str, Any]:
        return self.result


class HpaChangeWorkflowServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = HpaChangeJobStore(
            ":memory:",
            clock=lambda: _NOW,
            task_id_factory=_TaskIdFactory(),
        )
        self.coordinator = _FakeCoordinator()
        self.service = HpaChangeWorkflowService(self.store, self.coordinator)  # type: ignore[arg-type]
        self.request = HpaChangeRequest(
            workspace_id="T_WORKSPACE",
            event_ts="1720580400.000100",
            channel_id="C_REQUESTS",
            thread_ts="1720580000.000001",
            requested_by="U_JUSTIN",
            request_text="HPA CR 변경 요청",
            thread_url="https://lifexio.slack.com/archives/C_REQUESTS/p1720580000000001",
            attachments=(_attachment(),),
        )

    def tearDown(self) -> None:
        self.store.close()

    def test_submit_dispatches_once_and_returns_existing_job_for_duplicate_event(self) -> None:
        first_job, first_created = self.service.submit(self.request)
        duplicate_job, duplicate_created = self.service.submit(self.request)

        self.assertTrue(first_created)
        self.assertFalse(duplicate_created)
        self.assertEqual(first_job.status, HpaChangeStatus.DISPATCHED)
        self.assertEqual(duplicate_job.task_id, first_job.task_id)
        self.assertEqual(self.coordinator.dispatches, [first_job.task_id])

    def test_dispatching_job_accepts_already_completed_workflow_after_response_loss(self) -> None:
        registration = _register(
            self.store,
            event_ts="1720580400.000202",
        )
        self.store.claim_review_dispatch(registration.job.task_id)
        self.coordinator.runs.append(
            _workflow_run(run_id=501, status="completed", conclusion="success")
        )
        self.coordinator.result = {
            "task_id": registration.job.task_id,
            "status": "review_ready",
            "review": {"summary": "응답 유실 뒤에도 검토 결과 복구"},
        }

        recovered = self.service.poll_job(registration.job.task_id)

        self.assertEqual(recovered.state, HpaChangePollState.REVIEW_READY)
        self.assertEqual(recovered.job.status, HpaChangeStatus.REVIEW_READY)
        self.assertEqual(recovered.job.workflow_run_id, 501)

    def test_poll_moves_queued_running_and_pr_opened_with_prs_contract(self) -> None:
        job, _ = self.service.submit(self.request)
        self.coordinator.runs.extend(
            [
                None,
                _workflow_run(status="in_progress"),
                _workflow_run(status="completed", conclusion="success"),
            ]
        )

        queued = self.service.poll_job(job)
        running = self.service.poll_job(job.task_id)
        self.coordinator.result = {
            "task_id": job.task_id,
            "status": "pr_opened",
            "summary": "두 PR을 열었어",
            "prs": [
                {
                    "repository": "mmb-hospital-admin-server",
                    "url": "https://github.com/mmtalk-app/mmb-hospital-admin-server/pull/700",
                    "number": 700,
                    "branch": "fix/hpa-cr-700",
                    "base": "develop",
                },
                {
                    "repository": "mmb-hospital-admin-client",
                    "url": "https://github.com/mmtalk-app/mmb-hospital-admin-client/pull/765",
                    "number": 765,
                    "branch": "feat/hpa-cr-ui",
                    "base": "develop",
                },
            ],
        }
        completed = self.service.poll_job(job.task_id)

        self.assertEqual(queued.state, HpaChangePollState.QUEUED)
        self.assertEqual(running.state, HpaChangePollState.RUNNING)
        self.assertEqual(completed.state, HpaChangePollState.PR_OPENED)
        self.assertEqual(len(completed.pr_urls), 2)
        self.assertEqual(completed.result["prs"][0]["base"], "develop")
        notified = _mark_delivery_notified(
            self.store,
            job.task_id,
            completed.state,
        )
        self.assertEqual(notified.notified_status, "pr_opened")

    def test_poll_rejects_pr_from_non_hpa_repository(self) -> None:
        job, _ = self.service.submit(self.request)
        self.store.mark_running(job.task_id, _workflow_run())
        self.store.mark_workflow_succeeded(
            job.task_id,
            _workflow_run(status="completed", conclusion="success"),
        )
        self.coordinator.result = {
            "task_id": job.task_id,
            "status": "pr_opened",
            "prs": [{"url": "https://github.com/another-org/private-repo/pull/777"}],
        }

        with self.assertRaises(GitHubArtifactError):
            self.service.poll_job(job.task_id)

        self.assertEqual(
            self.store.get_job(job.task_id).status,
            HpaChangeStatus.FAILED,
        )

    def test_stale_implementation_claim_is_redispatched_after_process_restart(self) -> None:
        now = [_NOW]
        self.store._clock = lambda: now[0]
        job, _ = self.service.submit(self.request)
        self.store.mark_running(job.task_id, _workflow_run(run_id=501))
        self.store.mark_workflow_succeeded(
            job.task_id,
            _workflow_run(run_id=501, status="completed", conclusion="success"),
        )
        self.coordinator.result = {
            "task_id": job.task_id,
            "status": "review_ready",
            "review": {"summary": "검토 완료"},
        }
        self.service.poll_job(job.task_id)
        _mark_delivery_notified(
            self.store,
            job.task_id,
            HpaChangePollState.REVIEW_READY,
            advance_review_posted=True,
        )
        # 외부 GitHub 호출 직전에 프로세스가 종료된 상태를 만든다.
        self.store.claim_implementation_dispatch(job.task_id)
        now[0] = _NOW + timedelta(seconds=61)

        recovered = self.service.poll_job(job.task_id)

        self.assertEqual(recovered.job.status, HpaChangeStatus.DISPATCHED)
        self.assertEqual(self.coordinator.implementation_dispatches, [(job.task_id, 501)])
        self.assertEqual(recovered.job.dispatch_count, 3)


if __name__ == "__main__":
    unittest.main()
