"""Issue #280 Increment 7: outward failure safety at representative API boundaries.

Pins two v0.6.0 release semantics without refactoring exception mapping:

- Root dispatch is at-least-once, not exactly-once. When the dispatcher has already
  committed authoritative ``pending`` state and the caller then loses the response
  (or a post-commit error is raised), the request fails outwardly, but the committed
  dispatch is not relabeled ``dispatch_failed`` and remains claimable.
- Internal failures on supported routes surface as HTTP 500 without internal
  exception text, credentials, assignment proofs, Redis keys, or raw error text.
  Internal exception taxonomy differs (some routes map corruption to a fixed safe
  JSON body, others fall through to the framework's generic 500); body-shape
  uniformity is intentionally not required for v0.6.0.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest
from agent_contracts import TaskRequested
from orchestrator.application.ports import ReachabilityRecordCorruptionError
from orchestrator.application.use_cases import SubmitTask
from orchestrator.config import Settings
from orchestrator.domain.task import CorruptAuthoritativeRecordError
from orchestrator.presentation.api import create_app

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore, MockAtomicDispatcher
from tests.test_completion_boundary import (
    PEPPER,
    PRINCIPALS_CONFIG,
    PROOF_PEPPER,
    RESEARCH_TOKEN,
    claim_and_acknowledge,
    post_completion,
    register_pending_root,
    success_command,
)

LEAKY_REDIS_URL = "redis://orchestrator:leaky-redis-password@redis:6379/0"
LEAKY_KEY = "task.claimable_v1:research"
LEAKY_DETAIL = "raw-internal-detail-7f3a"


def _settings() -> Settings:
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


def _leaky_message() -> str:
    return f"{LEAKY_DETAIL} url={LEAKY_REDIS_URL} key={LEAKY_KEY} token={RESEARCH_TOKEN}"


def _client(store: InMemoryAuthoritativeTaskStore, dispatcher: Any = None) -> httpx.AsyncClient:
    app = create_app(
        settings=_settings(),
        task_store=store,
        dispatcher=dispatcher or MockAtomicDispatcher(store),
    )
    # Unhandled exceptions must be observed as the outward HTTP response, not re-raised.
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    return httpx.AsyncClient(transport=transport, base_url="http://test")


def _assert_safe_500(response: httpx.Response, *extra_secrets: str) -> None:
    assert response.status_code == 500
    body = response.text
    forbidden = (
        LEAKY_DETAIL,
        LEAKY_REDIS_URL,
        "leaky-redis-password",
        LEAKY_KEY,
        RESEARCH_TOKEN,
        PEPPER,
        PROOF_PEPPER,
        "Traceback",
        "ReachabilityRecordCorruptionError",
        "CorruptAuthoritativeRecordError",
        "ConnectionError",
        *extra_secrets,
    )
    for secret in forbidden:
        assert secret not in body, f"500 body leaked {secret!r}"


class CommitThenLoseResponseDispatcher(MockAtomicDispatcher):
    """Commits authoritative pending state, then fails as if the response was lost."""

    async def dispatch(
        self, task: TaskRequested, target: str, capability: str | None = None
    ) -> None:
        await super().dispatch(task, target, capability=capability)
        raise ConnectionError(_leaky_message())


# --- At-least-once root dispatch after commit ------------------------------------------


@pytest.mark.anyio
async def test_post_commit_dispatch_failure_does_not_relabel_committed_dispatch() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dispatcher = CommitThenLoseResponseDispatcher(store)
    submit = SubmitTask(task_store=store, dispatcher=dispatcher)

    with pytest.raises(Exception) as excinfo:
        await submit.execute("Research the post-commit dispatch boundary")

    # The caller sees a failure, chained from the post-commit transport error.
    chain: list[BaseException] = []
    current: BaseException | None = excinfo.value
    while current is not None:
        chain.append(current)
        current = current.__cause__ or current.__context__
    assert any(isinstance(exc, ConnectionError) for exc in chain)

    # The committed dispatch stays authoritative: exactly one dispatch, still pending.
    assert len(dispatcher.dispatches) == 1
    task_id = dispatcher.dispatches[0][0].task_id
    assert store.statuses[task_id] == "pending"
    assert store.statuses[task_id] != "dispatch_failed"


@pytest.mark.anyio
async def test_api_post_commit_dispatch_failure_is_safe_500_and_task_remains_claimable() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dispatcher = CommitThenLoseResponseDispatcher(store)
    async with _client(store, dispatcher) as client:
        response = await client.post(
            "/api/tasks",
            json={"prompt": "Research the post-commit dispatch boundary", "capability": "research"},
        )
        _assert_safe_500(response)

        assert len(dispatcher.dispatches) == 1
        task_id = dispatcher.dispatches[0][0].task_id
        assert store.statuses[task_id] == "pending"

        # At-least-once: the already committed dispatch remains valid work. A caller
        # retry would create a new task; this test makes no exactly-once claim.
        assignment, _ = await claim_and_acknowledge(client, RESEARCH_TOKEN, task_id, "research")
        assert assignment["task_id"] == task_id
        assert store.statuses[task_id] == "working"


# --- Representative safe 500 behavior (H5) ---------------------------------------------


@pytest.mark.anyio
async def test_create_task_internal_reachability_failure_is_safe_500() -> None:
    store = InMemoryAuthoritativeTaskStore()

    async def failing_register_root_task(*_: Any, **__: Any) -> None:
        raise ReachabilityRecordCorruptionError(_leaky_message())

    store.register_root_task = failing_register_root_task
    async with _client(store) as client:
        response = await client.post(
            "/api/tasks", json={"prompt": "Research anything", "capability": "research"}
        )
    _assert_safe_500(response)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("error_type", "fixed_body"),
    [
        # Existing fixed safe JSON mapping is preserved.
        (CorruptAuthoritativeRecordError, {"detail": "Authoritative record corruption detected"}),
        # Reachability corruption is a different internal type; it still fails closed.
        (ReachabilityRecordCorruptionError, None),
    ],
)
async def test_claim_internal_failure_is_safe_500(
    error_type: type[Exception], fixed_body: dict[str, str] | None
) -> None:
    store = InMemoryAuthoritativeTaskStore()
    await register_pending_root(store, "task-h5-claim", "research")

    async def failing_get_lineage(*_: Any, **__: Any) -> None:
        raise error_type(_leaky_message())

    store.get_lineage = failing_get_lineage
    async with _client(store) as client:
        response = await client.post(
            "/api/tasks/claim",
            json={
                "task_id": "task-h5-claim",
                "request_id": "req-h5-claim",
                "capability": "research",
                "execution_kind": "initial",
            },
            headers={"Authorization": f"Bearer {RESEARCH_TOKEN}"},
        )
    _assert_safe_500(response)
    if fixed_body is not None:
        assert response.json() == fixed_body
    assert store.statuses["task-h5-claim"] == "pending"


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("error_type", "fixed_body"),
    [
        (CorruptAuthoritativeRecordError, {"detail": "Authoritative record corruption detected"}),
        (ReachabilityRecordCorruptionError, None),
    ],
)
async def test_completion_internal_failure_is_safe_500_without_proof_leak(
    error_type: type[Exception], fixed_body: dict[str, str] | None
) -> None:
    store = InMemoryAuthoritativeTaskStore()
    await register_pending_root(store, "task-h5-complete", "research")
    async with _client(store) as client:
        assignment, proof = await claim_and_acknowledge(
            client, RESEARCH_TOKEN, "task-h5-complete", "research"
        )

        async def failing_complete_turn(*_: Any, **__: Any) -> None:
            raise error_type(f"{_leaky_message()} proof={proof}")

        store.complete_turn = failing_complete_turn
        command = success_command(assignment["assignment_id"])
        command["result"]["task_id"] = "task-h5-complete"
        response = await post_completion(client, RESEARCH_TOKEN, "task-h5-complete", command, proof)
    _assert_safe_500(response, proof)
    if fixed_body is not None:
        assert response.json() == fixed_body
    assert store.statuses["task-h5-complete"] == "working"
