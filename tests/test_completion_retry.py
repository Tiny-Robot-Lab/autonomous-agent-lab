"""Bounded idempotent retry for completion submission (Issue #278).

Client-layer tests for the transport correction in
``OrchestratorClient.submit_completion``: when completion submission fails
ambiguously, the EXACT SAME ``CompletionCommand`` and assignment proof are
resubmitted through the existing completion endpoint, bounded by 3 total
attempts and deterministic backoff (0.2s, 0.4s).

Layers:
- Unit tests drive ``submit_completion`` through a scripted
  ``httpx`` transport: retryable exceptions/statuses, non-retryable
  statuses and protocol failures, attempt/backoff accounting, command and
  proof identity, secret safety, and cancellation during backoff.
- ASGI tests drive the real app (``create_app`` + ``CompleteTurn`` +
  ``InMemoryAuthoritativeTaskStore``) through a commit-then-timeout
  transport: the first attempt commits canonically server-side while the
  client observes a timeout, and the retry receives the canonical replay
  with zero duplicate results or parent-resumption hints.

Server authority is unchanged and is not re-tested here beyond the replay
seam; see ``tests/test_completion_boundary.py`` and
``tests/test_authoritative_task_store.py`` for the authoritative contract.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest
from agent_contracts import CompletionCommand, TaskRequested, TaskResult
from agent_infrastructure import CompletionSubmissionError, OrchestratorClient
from agent_infrastructure.orchestrator_client import (
    _COMPLETION_RETRY_BACKOFF_SECONDS,
    _MAX_COMPLETION_SUBMISSION_ATTEMPTS,
    _RETRYABLE_COMPLETION_HTTP_STATUSES,
)
from orchestrator.config import Settings
from orchestrator.domain.principal import compute_token_digest
from orchestrator.presentation.api import create_app

from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

PEPPER = "test_retry_pepper_secret_1234567890"
PROOF_PEPPER = "test_retry_proof_pepper_4567890123"
WORKER_TOKEN = "secret-token-retry-worker-1"
RESEARCH_TOKEN = "secret-token-retry-research-1"
ANALYSIS_TOKEN = "secret-token-retry-analysis-1"

UNIT_PROOF = "retry-proof-unit-abc123"

PRINCIPALS_CONFIG: dict[str, dict[str, Any]] = {
    "principal-retry-worker-1": {
        "principal_id": "principal-retry-worker-1",
        "bound_agent_id": "worker-1",
        "authorized_capabilities": ["general"],
        "token_digest": compute_token_digest(WORKER_TOKEN, PEPPER),
        "active": True,
    },
    "principal-retry-research-1": {
        "principal_id": "principal-retry-research-1",
        "bound_agent_id": "research-agent-1",
        "authorized_capabilities": ["research"],
        "token_digest": compute_token_digest(RESEARCH_TOKEN, PEPPER),
        "active": True,
    },
    "principal-retry-analysis-1": {
        "principal_id": "principal-retry-analysis-1",
        "bound_agent_id": "analysis-agent-1",
        "authorized_capabilities": ["analysis"],
        "token_digest": compute_token_digest(ANALYSIS_TOKEN, PEPPER),
        "active": True,
    },
}


@pytest.fixture
def retry_settings() -> Settings:
    return Settings(
        redis_url="redis://fake:6379/9",
        app_env="test",
        task_delivery_mode="authenticated_claim",
        claim_delivery_lease_seconds=30.0,
        child_claim_deadline_seconds=120.0,
        runtime_credential_pepper=PEPPER,
        assignment_proof_pepper=PROOF_PEPPER,
        runtime_principals=PRINCIPALS_CONFIG,
    )


def make_success_command(
    assignment_id: str = "assign-retry-1",
    task_id: str = "task-retry-1",
    command_id: str = "cmd-retry-1",
    output: str = "retryable output",
) -> CompletionCommand:
    return CompletionCommand(
        completion_command_id=command_id,
        assignment_id=assignment_id,
        execution_kind="initial",
        completed_result=TaskResult(task_id=task_id, output=output),
    )


def make_failure_command(
    assignment_id: str = "assign-retry-fail-1",
    command_id: str = "cmd-retry-fail-1",
) -> CompletionCommand:
    return CompletionCommand(
        completion_command_id=command_id,
        assignment_id=assignment_id,
        execution_kind="initial",
        failure_code="PROVIDER_UNAVAILABLE",
    )


class RecordingTransport(httpx.AsyncBaseTransport):
    """Scripted transport recording every completion attempt.

    Each step is either ("respond", status_code, json_body) or
    ("raise", exception). Request bodies and proof headers are captured for
    identity assertions.
    """

    def __init__(self, steps: list[tuple[str, Any]]) -> None:
        self._steps = list(steps)
        self.requests: list[httpx.Request] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        assert self._steps, "transport received more requests than scripted steps"
        kind, value = self._steps.pop(0)
        if kind == "raise":
            raise value
        status_code, body = value
        return httpx.Response(status_code, json=body, request=request)


class RecordingSleep:
    """Cancellable-sleep stand-in recording requested backoff delays."""

    def __init__(self, fail_with: BaseException | None = None) -> None:
        self.delays: list[float] = []
        self.fail_with = fail_with

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        if self.fail_with is not None:
            raise self.fail_with


def success_body(replayed: bool = False) -> dict[str, Any]:
    return {
        "outcome": {"outcome_id": "outcome-retry-1", "terminal_status": "completed"},
        "replayed": replayed,
        "result": {"task_id": "task-retry-1", "output": "retryable output", "status": "completed"},
    }


def request_bodies(transport: RecordingTransport) -> list[dict[str, Any]]:
    return [json.loads(request.content.decode("utf-8")) for request in transport.requests]


def request_proofs(transport: RecordingTransport) -> list[str | None]:
    return [request.headers.get("X-Assignment-Proof") for request in transport.requests]


def test_retry_policy_constants_match_approved_values() -> None:
    assert _MAX_COMPLETION_SUBMISSION_ATTEMPTS == 3
    assert _COMPLETION_RETRY_BACKOFF_SECONDS == (0.2, 0.4)
    assert set(_RETRYABLE_COMPLETION_HTTP_STATUSES) == {502, 503, 504}


@pytest.mark.anyio
async def test_success_first_attempt_without_sleep() -> None:
    transport = RecordingTransport([("respond", (200, success_body()))])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    body = await client.submit_completion("task-retry-1", make_success_command(), UNIT_PROOF)
    assert body["outcome"]["outcome_id"] == "outcome-retry-1"
    assert len(transport.requests) == 1
    assert sleep.delays == []


@pytest.mark.anyio
async def test_connect_failure_before_commit_then_success() -> None:
    transport = RecordingTransport([
        ("raise", httpx.ConnectError("simulated-connect-boom")),
        ("respond", (200, success_body())),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    command = make_success_command()
    body = await client.submit_completion("task-retry-1", command, UNIT_PROOF)
    assert body["outcome"]["outcome_id"] == "outcome-retry-1"
    assert len(transport.requests) == 2
    assert sleep.delays == [0.2]
    bodies = request_bodies(transport)
    assert bodies[0] == bodies[1] == command.to_dict()
    assert transport.requests[0].content == transport.requests[1].content
    assert request_proofs(transport) == [UNIT_PROOF, UNIT_PROOF]


@pytest.mark.anyio
@pytest.mark.parametrize("status", [502, 503, 504])
async def test_retryable_status_before_commit_then_success(status: int) -> None:
    transport = RecordingTransport([
        ("respond", (status, {"detail": "gateway unavailable"})),
        ("respond", (200, success_body())),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    command = make_success_command()
    body = await client.submit_completion("task-retry-1", command, UNIT_PROOF)
    assert body["outcome"]["outcome_id"] == "outcome-retry-1"
    assert len(transport.requests) == 2
    assert sleep.delays == [0.2]
    assert request_bodies(transport)[0] == request_bodies(transport)[1]
    assert request_proofs(transport) == [UNIT_PROOF, UNIT_PROOF]


@pytest.mark.anyio
async def test_identical_command_identity_and_proof_across_retries() -> None:
    transport = RecordingTransport([
        ("respond", (503, {"detail": "unavailable"})),
        ("respond", (504, {"detail": "timeout"})),
        ("respond", (200, success_body(replayed=True))),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    command = make_success_command()
    expected_fingerprint = command.semantic_fingerprint()
    body = await client.submit_completion("task-retry-1", command, UNIT_PROOF)
    assert body["replayed"] is True
    assert len(transport.requests) == 3
    assert sleep.delays == [0.2, 0.4]
    bodies = request_bodies(transport)
    assert bodies[0] == bodies[1] == bodies[2] == command.to_dict()
    assert (
        transport.requests[0].content
        == transport.requests[1].content
        == transport.requests[2].content
    )
    assert request_proofs(transport) == [UNIT_PROOF, UNIT_PROOF, UNIT_PROOF]
    for parsed in bodies:
        assert parsed["completion_command_id"] == "cmd-retry-1"
        assert parsed["assignment_id"] == "assign-retry-1"
    assert command.semantic_fingerprint() == expected_fingerprint


@pytest.mark.anyio
@pytest.mark.parametrize(
    "error",
    [
        httpx.TimeoutException("simulated timeout"),
        httpx.ConnectTimeout("simulated connect timeout"),
        httpx.ReadTimeout("simulated read timeout"),
        httpx.WriteTimeout("simulated write timeout"),
        httpx.PoolTimeout("simulated pool timeout"),
        httpx.ConnectError("simulated connect error"),
        httpx.ReadError("simulated read error"),
        httpx.WriteError("simulated write error"),
        httpx.CloseError("simulated close error"),
        httpx.RemoteProtocolError("simulated remote protocol error"),
    ],
    ids=[
        "TimeoutException",
        "ConnectTimeout",
        "ReadTimeout",
        "WriteTimeout",
        "PoolTimeout",
        "ConnectError",
        "ReadError",
        "WriteError",
        "CloseError",
        "RemoteProtocolError",
    ],
)
async def test_retryable_transport_exception_matrix(error: httpx.HTTPError) -> None:
    transport = RecordingTransport([
        ("raise", error),
        ("respond", (200, success_body())),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    body = await client.submit_completion(
        "task-retry-1", make_success_command(), UNIT_PROOF
    )
    assert body["outcome"]["outcome_id"] == "outcome-retry-1"
    assert len(transport.requests) == 2
    assert sleep.delays == [0.2]


@pytest.mark.anyio
@pytest.mark.parametrize("status", [400, 401, 403, 404, 409, 429, 500])
async def test_non_retryable_status_fails_immediately(status: int) -> None:
    transport = RecordingTransport([("respond", (status, {"detail": "rejected"}))])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert excinfo.value.status_code == status
    assert len(transport.requests) == 1
    assert sleep.delays == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    "error",
    [
        httpx.LocalProtocolError("local protocol misuse"),
        httpx.TooManyRedirects("too many redirects"),
    ],
    ids=["LocalProtocolError", "TooManyRedirects"],
)
async def test_non_retryable_transport_failure_fails_fast(
    error: httpx.HTTPError,
) -> None:
    transport = RecordingTransport([("raise", error)])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert excinfo.value.status_code is None
    assert len(transport.requests) == 1
    assert sleep.delays == []


@pytest.mark.anyio
async def test_invalid_url_propagates_without_retry() -> None:
    transport = RecordingTransport([("raise", httpx.InvalidURL("not a url"))])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(httpx.InvalidURL):
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert len(transport.requests) == 1
    assert sleep.delays == []


@pytest.mark.anyio
async def test_malformed_success_body_is_not_retried() -> None:
    class MalformedTransport(httpx.AsyncBaseTransport):
        def __init__(self) -> None:
            self.calls = 0

        async def handle_async_request(
            self, request: httpx.Request
        ) -> httpx.Response:
            self.calls += 1
            return httpx.Response(200, content=b"not-json{{{", request=request)

    flaky = MalformedTransport()
    sleep = RecordingSleep()
    client = OrchestratorClient("http://test", "token", transport=flaky, sleep=sleep)
    with pytest.raises(ValueError):
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert flaky.calls == 1
    assert sleep.delays == []


@pytest.mark.anyio
async def test_transport_exhaustion_raises_safe_error_without_raw_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="agent_infrastructure.orchestrator_client")
    secret_proof = f"proof-secret-{uuid4().hex}"
    transport = RecordingTransport([
        ("raise", httpx.ConnectError("simulated-connect-boom")),
        ("raise", httpx.ConnectError("simulated-connect-boom")),
        ("raise", httpx.ConnectError("simulated-connect-boom")),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), secret_proof
        )
    assert excinfo.value.status_code is None
    assert excinfo.value.task_id == "task-retry-1"
    assert len(transport.requests) == 3
    assert sleep.delays == [0.2, 0.4]
    assert "simulated-connect-boom" not in str(excinfo.value)
    assert secret_proof not in str(excinfo.value)
    assert secret_proof not in caplog.text
    assert "simulated-connect-boom" not in caplog.text


@pytest.mark.anyio
async def test_retryable_status_exhaustion_preserves_final_status() -> None:
    transport = RecordingTransport([
        ("respond", (503, {"detail": "down-1"})),
        ("respond", (503, {"detail": "down-2"})),
        ("respond", (503, {"detail": "down-3"})),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert excinfo.value.status_code == 503
    assert len(transport.requests) == 3
    assert sleep.delays == [0.2, 0.4]


@pytest.mark.anyio
async def test_retry_then_conflict_stops_immediately() -> None:
    transport = RecordingTransport([
        ("raise", httpx.ConnectError("simulated-connect-boom")),
        ("respond", (409, {"detail": "fence conflict"})),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert excinfo.value.status_code == 409
    assert len(transport.requests) == 2
    assert sleep.delays == [0.2]


@pytest.mark.anyio
async def test_provider_exhaustion_failure_command_uses_shared_retry() -> None:
    failure_body = {
        "outcome": {"outcome_id": "outcome-fail-1", "terminal_status": "failed"},
        "replayed": False,
    }
    transport = RecordingTransport([
        ("respond", (503, {"detail": "unavailable"})),
        ("respond", (200, failure_body)),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    command = make_failure_command()
    expected_fingerprint = command.semantic_fingerprint()
    body = await client.submit_completion("task-retry-1", command, UNIT_PROOF)
    assert body["outcome"]["terminal_status"] == "failed"
    assert body["outcome"]["outcome_id"] == "outcome-fail-1"
    assert len(transport.requests) == 2
    assert sleep.delays == [0.2]
    bodies = request_bodies(transport)
    assert bodies[0] == bodies[1] == command.to_dict()
    assert bodies[0]["failure_code"] == "PROVIDER_UNAVAILABLE"
    assert bodies[0]["completion_command_id"] == "cmd-retry-fail-1"
    assert request_proofs(transport) == [UNIT_PROOF, UNIT_PROOF]
    assert command.semantic_fingerprint() == expected_fingerprint


@pytest.mark.anyio
async def test_cancellation_during_backoff_propagates_without_extra_attempt() -> None:
    transport = RecordingTransport([
        ("raise", httpx.ConnectError("simulated-connect-boom")),
        ("respond", (200, success_body())),
    ])
    sleep = RecordingSleep(fail_with=asyncio.CancelledError("cancel-simulated"))
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    with pytest.raises(asyncio.CancelledError):
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert len(transport.requests) == 1
    assert sleep.delays == [0.2]


class CommitThenTimeoutTransport(httpx.AsyncBaseTransport):
    """Commits the first completion server-side, then simulates a lost response.

    The first request is forwarded to the wrapped (real ASGI) transport so the
    authoritative commit happens, but a ReadTimeout is raised instead of
    returning the success. Later attempts pass through untouched, so the retry
    observes the canonical replay.
    """

    def __init__(self, inner: httpx.AsyncBaseTransport, timeouts: int = 1) -> None:
        self._inner = inner
        self._timeouts = timeouts
        self.requests: list[httpx.Request] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if len(self.requests) <= self._timeouts:
            await self._inner.handle_async_request(request)
            raise httpx.ReadTimeout(
                "simulated read timeout after authoritative commit", request=request
            )
        return await self._inner.handle_async_request(request)


async def register_pending_root(
    store: InMemoryAuthoritativeTaskStore, task_id: str, capability: str
) -> None:
    task = TaskRequested(
        task_id=task_id,
        root_task_id=task_id,
        parent_task_id=None,
        prompt=f"Prompt for {task_id}",
        created_at=datetime.now(UTC).isoformat(),
        version=2,
    )
    await store.register_root_task(task, required_capability=capability)
    await store.update_status(task_id, "pending")


@pytest.mark.anyio
async def test_timeout_after_commit_returns_canonical_replay_without_duplicates(
    retry_settings: Settings,
) -> None:
    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=retry_settings,
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
    )
    inner = httpx.ASGITransport(app=app)
    task_id = "task-retry-commit-1"
    await register_pending_root(store, task_id, "general")

    setup_client = OrchestratorClient("http://test", WORKER_TOKEN, transport=inner)
    assignment, proof = await setup_client.claim_task(
        task_id, f"req-{task_id}", "general", "initial"
    )
    await setup_client.acknowledge_assignment(
        task_id, assignment["assignment_id"], proof
    )

    command = CompletionCommand(
        completion_command_id="cmd-retry-commit-1",
        assignment_id=assignment["assignment_id"],
        execution_kind="initial",
        completed_result=TaskResult(task_id=task_id, output="retryable output"),
    )
    expected_fingerprint = command.semantic_fingerprint()

    flaky = CommitThenTimeoutTransport(inner)
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", WORKER_TOKEN, transport=flaky, sleep=sleep
    )
    body = await client.submit_completion(task_id, command, proof)

    assert body["replayed"] is True
    assert body["outcome"]["terminal_status"] == "completed"
    assert body["result"]["task_id"] == task_id
    stored = await store.get_terminal_outcome(task_id)
    assert stored is not None
    assert body["outcome"]["outcome_id"] == stored.outcome_id
    assert len(flaky.requests) == 2
    assert sleep.delays == [0.2]
    first = json.loads(flaky.requests[0].content.decode("utf-8"))
    second = json.loads(flaky.requests[1].content.decode("utf-8"))
    assert first == second == command.to_dict()
    assert flaky.requests[0].content == flaky.requests[1].content
    assert flaky.requests[0].headers["X-Assignment-Proof"] == proof
    assert flaky.requests[1].headers["X-Assignment-Proof"] == proof
    assert command.semantic_fingerprint() == expected_fingerprint
    # Exactly one canonical result, outcome, and completion record exist.
    assert len(store.terminal_outcomes) == 1
    assert len(store.canonical_results) == 1
    assert len(store.completion_records) == 1
    assert await store.get_status(task_id) == "completed"
    # Replay is write-free: no hints emitted on either path for this turn.
    assert len(store.hints) == 0


@pytest.mark.anyio
async def test_two_timeouts_after_commit_then_success_on_final_attempt(
    retry_settings: Settings,
) -> None:
    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=retry_settings,
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
    )
    inner = httpx.ASGITransport(app=app)
    task_id = "task-retry-commit-3"
    await register_pending_root(store, task_id, "general")

    setup_client = OrchestratorClient("http://test", WORKER_TOKEN, transport=inner)
    assignment, proof = await setup_client.claim_task(
        task_id, f"req-{task_id}", "general", "initial"
    )
    await setup_client.acknowledge_assignment(
        task_id, assignment["assignment_id"], proof
    )

    command = CompletionCommand(
        completion_command_id="cmd-retry-commit-3",
        assignment_id=assignment["assignment_id"],
        execution_kind="initial",
        completed_result=TaskResult(task_id=task_id, output="retryable output"),
    )
    flaky = CommitThenTimeoutTransport(inner, timeouts=2)
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", WORKER_TOKEN, transport=flaky, sleep=sleep
    )
    body = await client.submit_completion(task_id, command, proof)

    assert body["replayed"] is True
    assert body["outcome"]["terminal_status"] == "completed"
    stored = await store.get_terminal_outcome(task_id)
    assert stored is not None
    assert body["outcome"]["outcome_id"] == stored.outcome_id
    assert len(flaky.requests) == 3
    assert sleep.delays == [0.2, 0.4]
    assert flaky.requests[0].content == flaky.requests[2].content
    assert len(store.terminal_outcomes) == 1
    assert len(store.canonical_results) == 1
    assert len(store.completion_records) == 1
    assert len(store.hints) == 0


@pytest.mark.anyio
async def test_delegated_child_timeout_after_commit_emits_single_parent_hint(
    retry_settings: Settings,
) -> None:
    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=retry_settings,
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
    )
    inner = httpx.ASGITransport(app=app)
    parent_id = "task-retry-parent-1"
    await register_pending_root(store, parent_id, "research")

    async with httpx.AsyncClient(
        transport=inner, base_url="http://test"
    ) as raw:
        research_headers = {"Authorization": f"Bearer {RESEARCH_TOKEN}"}
        claim_res = await raw.post(
            "/api/tasks/claim",
            json={
                "task_id": parent_id,
                "request_id": f"req-{parent_id}",
                "capability": "research",
                "execution_kind": "initial",
            },
            headers=research_headers,
        )
        assert claim_res.status_code == 200, claim_res.text
        parent_assignment = claim_res.json()["assignment"]
        parent_proof = claim_res.json()["assignment_proof"]
        ack_res = await raw.post(
            f"/api/assignments/{parent_assignment['assignment_id']}/acknowledge",
            json={"task_id": parent_id, "assignment_proof": parent_proof},
            headers=research_headers,
        )
        assert ack_res.status_code == 200, ack_res.text
        artifact_id = f"art-{parent_id}"
        stage_res = await raw.post(
            f"/api/tasks/{parent_id}/artifacts",
            json={
                "assignment_id": parent_assignment["assignment_id"],
                "artifact_id": artifact_id,
                "artifact_type": "research_material",
                "content": {"material": "key findings"},
                "artifact_version": 1,
                "payload_schema_version": 1,
            },
            headers={**research_headers, "X-Assignment-Proof": parent_proof},
        )
        assert stage_res.status_code == 200, stage_res.text
        delegation_res = await raw.post(
            f"/api/tasks/{parent_id}/delegations",
            json={
                "proposal_id": f"prop-{parent_id}",
                "assignment_id": parent_assignment["assignment_id"],
                "child_intent": "Analyze the staged findings",
                "artifact_reference": {
                    "producing_task_id": parent_id,
                    "artifact_id": artifact_id,
                    "artifact_version": 1,
                },
                "target_capability": "analysis",
            },
            headers={**research_headers, "X-Assignment-Proof": parent_proof},
        )
        assert delegation_res.status_code == 200, delegation_res.text
        child_id = delegation_res.json()["child_task_id"]
        analysis_headers = {"Authorization": f"Bearer {ANALYSIS_TOKEN}"}
        child_claim_res = await raw.post(
            "/api/tasks/claim",
            json={
                "task_id": child_id,
                "request_id": f"req-{child_id}",
                "capability": "analysis",
                "execution_kind": "delegated_child",
            },
            headers=analysis_headers,
        )
        assert child_claim_res.status_code == 200, child_claim_res.text
        child_assignment = child_claim_res.json()["assignment"]
        child_proof = child_claim_res.json()["assignment_proof"]
        child_ack_res = await raw.post(
            f"/api/assignments/{child_assignment['assignment_id']}/acknowledge",
            json={"task_id": child_id, "assignment_proof": child_proof},
            headers=analysis_headers,
        )
        assert child_ack_res.status_code == 200, child_ack_res.text

    hints_before = len(store.hints)
    command = CompletionCommand(
        completion_command_id="cmd-retry-child-1",
        assignment_id=child_assignment["assignment_id"],
        execution_kind="delegated_child",
        completed_result=TaskResult(task_id=child_id, output="analysis report"),
    )
    flaky = CommitThenTimeoutTransport(inner)
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", ANALYSIS_TOKEN, transport=flaky, sleep=sleep
    )
    body = await client.submit_completion(child_id, command, child_proof)

    assert body["replayed"] is True
    assert body["outcome"]["terminal_status"] == "completed"
    stored = await store.get_terminal_outcome(child_id)
    assert stored is not None
    assert body["outcome"]["outcome_id"] == stored.outcome_id
    assert len(flaky.requests) == 2
    assert sleep.delays == [0.2]
    assert flaky.requests[0].content == flaky.requests[1].content
    assert flaky.requests[0].headers["X-Assignment-Proof"] == child_proof
    assert flaky.requests[1].headers["X-Assignment-Proof"] == child_proof
    # Exactly one canonical child result and one parent-resumption hint.
    assert await store.get_status(child_id) == "completed"
    assert await store.get_status(parent_id) == "resumable"
    assert len(store.completion_records) == 1
    assert len(store.hints) == hints_before + 1
    hint = store.hints[-1]
    assert hint.task_id == parent_id
    assert hint.capability == "research"
    assert hint.execution_kind == "resumed_continuation"
    assert hint.expected_continuation_version == 1


# ---------------------------------------------------------------------------
# Issue #278 correction: strict overall completion-submission deadline.
#
# The retry loop is wrapped in asyncio.timeout with a derived budget of
# attempts * configured timeout + sum(backoff) (30.6s by default). Custom
# test transports ignore httpx per-request timeouts (httpx awaits
# handle_async_request with no timeout wrapper), so a hanging transport or
# sleep with a very small constructor timeout deterministically trips only
# the outer deadline — no 30.6s real wait, no clock abstraction.
# ---------------------------------------------------------------------------


class HangingTransport(httpx.AsyncBaseTransport):
    """Transport that never answers within the test's derived budget."""

    def __init__(self, hang_seconds: float = 30.0) -> None:
        self.calls = 0
        self.requests: list[httpx.Request] = []
        self._hang = hang_seconds

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.calls += 1
        self.requests.append(request)
        await asyncio.sleep(self._hang)
        return httpx.Response(200, json=success_body(), request=request)


class HangingSleep:
    """Backoff seam recording the delay, then hanging past the test budget."""

    def __init__(self, hang_seconds: float = 30.0) -> None:
        self.delays: list[float] = []
        self._hang = hang_seconds

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)
        await asyncio.sleep(self._hang)


def test_derived_total_budget_default_and_custom() -> None:
    default_client = OrchestratorClient("http://test", "token")
    assert default_client._completion_submission_budget() == pytest.approx(30.6)
    custom_client = OrchestratorClient("http://test", "token", timeout_seconds=2.5)
    assert custom_client._completion_submission_budget() == pytest.approx(3 * 2.5 + 0.6)


@pytest.mark.anyio
async def test_overall_deadline_expires_during_attempt() -> None:
    transport = HangingTransport()
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", timeout_seconds=0.05, transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert excinfo.value.task_id == "task-retry-1"
    assert excinfo.value.status_code is None
    assert str(excinfo.value) == "Completion submission for task 'task-retry-1' failed"
    assert UNIT_PROOF not in str(excinfo.value)
    assert len(transport.requests) == 1
    assert transport.calls == 1
    assert sleep.delays == []


@pytest.mark.anyio
async def test_overall_deadline_expires_during_backoff() -> None:
    transport = RecordingTransport([("respond", (503, {"detail": "down"}))])
    sleep = HangingSleep()
    client = OrchestratorClient(
        "http://test", "token", timeout_seconds=0.05, transport=transport, sleep=sleep
    )
    with pytest.raises(CompletionSubmissionError) as excinfo:
        await client.submit_completion(
            "task-retry-1", make_success_command(), UNIT_PROOF
        )
    assert excinfo.value.task_id == "task-retry-1"
    assert excinfo.value.status_code is None
    assert str(excinfo.value) == "Completion submission for task 'task-retry-1' failed"
    assert UNIT_PROOF not in str(excinfo.value)
    assert len(transport.requests) == 1
    assert sleep.delays == [0.2]


@pytest.mark.anyio
async def test_external_cancellation_is_not_converted_to_submission_error() -> None:
    started = asyncio.Event()

    class StartedHangingTransport(httpx.AsyncBaseTransport):
        def __init__(self) -> None:
            self.calls = 0

        async def handle_async_request(
            self, request: httpx.Request
        ) -> httpx.Response:
            self.calls += 1
            started.set()
            await asyncio.sleep(30.0)
            return httpx.Response(200, json=success_body(), request=request)

    transport = StartedHangingTransport()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=RecordingSleep()
    )
    task = asyncio.create_task(
        client.submit_completion("task-retry-1", make_success_command(), UNIT_PROOF)
    )
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert transport.calls == 1


@pytest.mark.anyio
async def test_mixed_retryable_causes_succeed_on_final_attempt() -> None:
    transport = RecordingTransport([
        ("raise", httpx.ConnectError("simulated-connect-boom")),
        ("respond", (503, {"detail": "unavailable"})),
        ("respond", (200, success_body(replayed=True))),
    ])
    sleep = RecordingSleep()
    client = OrchestratorClient(
        "http://test", "token", transport=transport, sleep=sleep
    )
    command = make_success_command()
    expected_fingerprint = command.semantic_fingerprint()
    body = await client.submit_completion("task-retry-1", command, UNIT_PROOF)
    assert body["replayed"] is True
    assert body["outcome"]["outcome_id"] == "outcome-retry-1"
    assert len(transport.requests) == 3
    assert sleep.delays == [0.2, 0.4]
    bodies = request_bodies(transport)
    assert bodies[0] == bodies[1] == bodies[2] == command.to_dict()
    assert request_proofs(transport) == [UNIT_PROOF, UNIT_PROOF, UNIT_PROOF]
    assert command.semantic_fingerprint() == expected_fingerprint
