"""Focused tests for Issue #36 Increment 4: authenticated operator trace endpoint.

Covers the first externally active increment only: bearer authentication,
``trace_reader`` authorization, assignment-proof boundary, root/child/
unknown mapping, fixed safe errors, privacy/leakage, composition, and
existing-endpoint invariance. Adds no Prototype Console work, no Redis
key/command/ACL/retention/writer/lifecycle change, and no Increment 5
adverse or real-infrastructure acceptance.

Requirement coverage (each number is an Increment 4 test requirement):
- auth 1-7, authorization 8-18, read order 19-22, proof boundary 23-27,
  root semantics 28-35, success response 36-42, failures 43-48,
  leakage 49-52, composition 53-61, invariance and scope 62-70.
One test may cover several requirements; every requirement is observable.
"""

from __future__ import annotations

from typing import Any

import httpx
import pytest
from agent_contracts import (
    TraceInferenceAttempt,
    TraceRootProjection,
    TraceTaskProjection,
    TraceTurnProjection,
    TraceTurnTelemetry,
    check_no_credential_bearing_keys,
    reject_forbidden_trace_fields,
)
from orchestrator.application.ports import (
    CapabilityMismatchError,
    TelemetryStorageError,
    TraceTelemetryRead,
)
from orchestrator.application.trace_assembly import TraceNotRootError
from orchestrator.application.trace_query import GetTaskTrace
from orchestrator.application.use_cases import UnauthorizedPrincipalError
from orchestrator.config import Settings
from orchestrator.domain.principal import RuntimePrincipal, compute_token_digest
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage
from orchestrator.presentation.api import create_app

from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

pytestmark = pytest.mark.anyio

PEPPER = "test_trace_endpoint_pepper_0123456789abcdef"
PROOF_PEPPER = "test_trace_endpoint_proof_pepper_01234567"

TRACE_TOKEN = "secret-token-trace-reader-1"
TRACE_PLUS_TOKEN = "secret-token-trace-plus-1"
GENERAL_TOKEN = "secret-token-general-1"
RESEARCH_TOKEN = "secret-token-research-1"
ANALYSIS_TOKEN = "secret-token-analysis-1"
RECOVERY_TOKEN = "secret-token-recovery-operator-1"
WAVE_TOKEN = "secret-token-wave-cancel-operator-1"
MIXED_TOKEN = "secret-token-mixed-no-trace-1"
INACTIVE_TOKEN = "secret-token-inactive-1"
TRACE_BOUND_AGENT = "trace-agent-1"
RESEARCH_BOUND_AGENT = "research-agent-1"

PRINCIPALS_CONFIG: dict[str, dict[str, Any]] = {
    "principal-trace-1": {
        "principal_id": "principal-trace-1",
        "bound_agent_id": TRACE_BOUND_AGENT,
        "authorized_capabilities": ["trace_reader"],
        "token_digest": compute_token_digest(TRACE_TOKEN, PEPPER),
        "active": True,
    },
    "principal-trace-plus-1": {
        "principal_id": "principal-trace-plus-1",
        "bound_agent_id": "trace-agent-plus-1",
        "authorized_capabilities": ["trace_reader", "research"],
        "token_digest": compute_token_digest(TRACE_PLUS_TOKEN, PEPPER),
        "active": True,
    },
    "principal-general-1": {
        "principal_id": "principal-general-1",
        "bound_agent_id": "worker-1",
        "authorized_capabilities": ["general"],
        "token_digest": compute_token_digest(GENERAL_TOKEN, PEPPER),
        "active": True,
    },
    "principal-research-1": {
        "principal_id": "principal-research-1",
        "bound_agent_id": RESEARCH_BOUND_AGENT,
        "authorized_capabilities": ["research"],
        "token_digest": compute_token_digest(RESEARCH_TOKEN, PEPPER),
        "active": True,
    },
    "principal-analysis-1": {
        "principal_id": "principal-analysis-1",
        "bound_agent_id": "analysis-agent-1",
        "authorized_capabilities": ["analysis"],
        "token_digest": compute_token_digest(ANALYSIS_TOKEN, PEPPER),
        "active": True,
    },
    "principal-recovery-1": {
        "principal_id": "principal-recovery-1",
        "bound_agent_id": "recovery-agent-1",
        "authorized_capabilities": ["recovery_operator"],
        "token_digest": compute_token_digest(RECOVERY_TOKEN, PEPPER),
        "active": True,
    },
    "principal-wave-1": {
        "principal_id": "principal-wave-1",
        "bound_agent_id": "wave-agent-1",
        "authorized_capabilities": ["wave_cancel_operator"],
        "token_digest": compute_token_digest(WAVE_TOKEN, PEPPER),
        "active": True,
    },
    "principal-mixed-1": {
        "principal_id": "principal-mixed-1",
        "bound_agent_id": "mixed-agent-1",
        "authorized_capabilities": ["general", "research"],
        "token_digest": compute_token_digest(MIXED_TOKEN, PEPPER),
        "active": True,
    },
    "principal-inactive-1": {
        "principal_id": "principal-inactive-1",
        "bound_agent_id": "inactive-agent-1",
        "authorized_capabilities": ["trace_reader"],
        "token_digest": compute_token_digest(INACTIVE_TOKEN, PEPPER),
        "active": False,
    },
}

BLANK_400 = "Root task identifier required"
CHILD_400 = "Trace endpoint accepts only a root task identifier"
CAPABILITY_403 = "Trace reader capability required"
CORRUPTION_500 = "Authoritative record corruption detected"
UNCONFIGURED_503 = "Task trace service is not enabled"
TELEMETRY_503 = "Task telemetry storage unavailable"


def _settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = {
        "redis_url": "redis://fake:6379/9",
        "app_env": "test",
        "task_delivery_mode": "authenticated_claim",
        "runtime_credential_pepper": PEPPER,
        "assignment_proof_pepper": PROOF_PEPPER,
        "runtime_principals": PRINCIPALS_CONFIG,
    }
    base.update(overrides)
    return Settings(**base)


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _basic_projection(root_id: str = "root-1") -> TraceRootProjection:
    turn = TraceTurnProjection(
        task_id=root_id,
        assignment_id="assign-1",
        turn_identity_status="not_retained",
    )
    task = TraceTaskProjection(
        task_id=root_id, root_task_id=root_id, turns=(turn,)
    )
    return TraceRootProjection(
        root_task_id=root_id,
        structural_status="in_progress",
        telemetry_status="not_recorded",
        tasks=(task,),
    )


def _rich_projection() -> TraceRootProjection:
    telemetry = TraceTurnTelemetry(
        attempts=(
            TraceInferenceAttempt(
                attempt_index=0,
                provider_name="cloudflare",
                status="succeeded",
                latency_ms=12.5,
            ),
        ),
        fallback_transitions=(),
        history_status="complete",
    )
    parent_turn = TraceTurnProjection(
        task_id="root-9",
        assignment_id="assign-root",
        turn_id="turn-root",
        execution_kind="initial",
        bound_agent_id="agent-9",
        terminal_status="completed",
        telemetry=telemetry,
    )
    child_turn = TraceTurnProjection(
        task_id="child-9",
        assignment_id="assign-child",
        turn_identity_status="not_retained",
        execution_kind="delegated_child",
        terminal_status="completed",
    )
    parent = TraceTaskProjection(
        task_id="root-9",
        root_task_id="root-9",
        child_task_ids=("child-9",),
        turns=(parent_turn,),
    )
    child = TraceTaskProjection(
        task_id="child-9",
        root_task_id="root-9",
        parent_task_id="root-9",
        turns=(child_turn,),
    )
    return TraceRootProjection(
        root_task_id="root-9",
        structural_status="complete",
        telemetry_status="partial",
        tasks=(parent, child),
    )


class RecordingTraceUseCase:
    """Endpoint-ordering double: records calls, returns a canned result/error."""

    def __init__(
        self,
        result: TraceRootProjection | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[Any, str]] = []

    async def execute(
        self, principal: Any, root_task_id: str
    ) -> TraceRootProjection | None:
        self.calls.append((principal, root_task_id))
        if self.error is not None:
            raise self.error
        return self.result


class RecordingWrapper:
    """Application-seam double: records wrapper calls for one-call proofs."""

    def __init__(
        self,
        result: TraceRootProjection | None = None,
        error: BaseException | None = None,
    ) -> None:
        self.result = result
        self.error = error
        self.calls: list[str] = []

    async def execute(
        self, root_task_id: str
    ) -> TraceRootProjection | None:
        self.calls.append(root_task_id)
        if self.error is not None:
            raise self.error
        return self.result


class TraceCapableStore(InMemoryAuthoritativeTaskStore):
    """Structural fake satisfying all three production trace seams."""

    def __init__(self) -> None:
        super().__init__()
        self.telemetry_reads: list[tuple[str, ...]] = []

    async def read_trace_telemetry(self, task_ids: Any) -> TraceTelemetryRead:
        self.telemetry_reads.append(tuple(task_ids))
        scope = set(task_ids)
        assert scope, "trace read must carry the traced task scope"
        return TraceTelemetryRead(observations=(), window_truncated=False)


class CountingPublisher:
    """Event-publisher double proving the trace path publishes nothing."""

    def __init__(self) -> None:
        self.events: list[Any] = []

    async def publish(self, event: Any) -> None:
        self.events.append(event)


def _seed_root(
    store: InMemoryAuthoritativeTaskStore, task_id: str, status: str = "pending"
) -> None:
    store.lineages[task_id] = TaskLineage(
        task_id=task_id, root_task_id=task_id, parent_task_id=None
    )
    store.statuses[task_id] = status


def _seed_child(
    store: InMemoryAuthoritativeTaskStore,
    parent_id: str,
    child_id: str,
    status: str = "pending",
) -> None:
    store.lineages[child_id] = TaskLineage(
        task_id=child_id, root_task_id=parent_id, parent_task_id=parent_id
    )
    store.statuses[child_id] = status
    store.children.setdefault(parent_id, set()).add(child_id)


def _make_app(
    *,
    store: InMemoryAuthoritativeTaskStore | None = None,
    trace_double: Any | None = None,
    settings: Settings | None = None,
    event_publisher: Any | None = None,
) -> tuple[Any, InMemoryAuthoritativeTaskStore]:
    resolved_store = store if store is not None else InMemoryAuthoritativeTaskStore()
    kwargs: dict[str, Any] = {
        "settings": settings if settings is not None else _settings(),
        "task_store": resolved_store,
        "dispatcher": MockAtomicDispatcher(resolved_store),
    }
    if trace_double is not None:
        kwargs["get_task_trace"] = trace_double
    if event_publisher is not None:
        kwargs["event_publisher"] = event_publisher
    return create_app(**kwargs), resolved_store


def _client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    )


def _no_raise_client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
        base_url="http://test",
    )


def _active_principal(
    capabilities: tuple[str, ...] = ("trace_reader",),
    active: bool = True,
) -> RuntimePrincipal:
    return RuntimePrincipal(
        principal_id="principal-seam-1",
        bound_agent_id="seam-agent-1",
        authorized_capabilities=capabilities,
        active=active,
    )


# ---------------------------------------------------------------------------
# Authentication (requirements 1-7, 19): bearer verified before any trace call
# ---------------------------------------------------------------------------


async def test_missing_header_returns_401_with_zero_trace_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get("/api/tasks/root-1/trace")
    assert res.status_code == 401
    assert double.calls == []


async def test_malformed_scheme_returns_401_with_zero_trace_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace",
            headers={"Authorization": f"Token {TRACE_TOKEN}"},
        )
    assert res.status_code == 401
    assert double.calls == []


async def test_lowercase_bearer_returns_401_with_zero_trace_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace",
            headers={"Authorization": f"bearer {TRACE_TOKEN}"},
        )
    assert res.status_code == 401
    assert double.calls == []


async def test_empty_bearer_token_returns_401_with_zero_trace_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers={"Authorization": "Bearer "}
        )
    assert res.status_code == 401
    assert double.calls == []


async def test_invalid_token_returns_401_with_zero_trace_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer("not-a-real-token")
        )
    assert res.status_code == 401
    assert double.calls == []


async def test_inactive_principal_returns_403_with_zero_trace_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(INACTIVE_TOKEN)
        )
    assert res.status_code == 403
    assert res.json()["detail"] == "Principal is inactive"
    assert double.calls == []


async def test_valid_active_principal_reaches_authorization() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert len(double.calls) == 1
    principal, root_id = double.calls[0]
    assert isinstance(principal, RuntimePrincipal)
    assert principal.active is True
    assert root_id == "root-1"


async def test_every_auth_failure_executes_zero_trace_use_case_calls() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        cases = [
            {},
            {"Authorization": f"Token {TRACE_TOKEN}"},
            {"Authorization": f"bearer {TRACE_TOKEN}"},
            {"Authorization": "Bearer "},
            {"Authorization": "Bearer not-a-real-token"},
        ]
        for headers in cases:
            res = await client.get("/api/tasks/root-1/trace", headers=headers)
            assert res.status_code == 401
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(INACTIVE_TOKEN)
        )
        assert res.status_code == 403
    assert double.calls == []


# ---------------------------------------------------------------------------
# Authorization (requirements 8-18, 20-22): exact trace_reader gate
# ---------------------------------------------------------------------------


async def test_trace_reader_only_is_admitted() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.json() == _basic_projection().to_dict()
    assert wrapper.calls == ["root-1"]


async def test_trace_reader_plus_other_capability_is_admitted() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_PLUS_TOKEN)
        )
    assert res.status_code == 200
    assert wrapper.calls == ["root-1"]


@pytest.mark.parametrize(
    ("token", "label"),
    [
        (GENERAL_TOKEN, "general"),
        (RESEARCH_TOKEN, "research"),
        (ANALYSIS_TOKEN, "analysis"),
        (RECOVERY_TOKEN, "recovery_operator"),
        (WAVE_TOKEN, "wave_cancel_operator"),
        (MIXED_TOKEN, "multiple without trace_reader"),
    ],
)
async def test_capability_without_trace_reader_is_rejected(
    token: str, label: str
) -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(token)
        )
    assert res.status_code == 403, label
    assert res.json() == {"detail": CAPABILITY_403}
    assert wrapper.calls == [], label


async def test_assignment_ownership_without_trace_reader_is_rejected() -> None:
    from agent_contracts import ActiveClaim

    wrapper = RecordingWrapper(result=_basic_projection())
    store = TraceCapableStore()
    _seed_root(store, "root-1", status="working")
    store.claims["root-1"] = ActiveClaim(
        task_id="root-1",
        assignment_id="assign-owned",
        claim_id="claim-owned",
        root_task_id="root-1",
        turn_id="turn-owned",
        runtime_principal_id="principal-research-1",
        bound_agent_id=RESEARCH_BOUND_AGENT,
        assigned_capability="research",
        execution_kind="initial",
        fencing_epoch=1,
        proof_digest="b" * 64,
        request_id="req-owned",
        claimed_at="2026-11-30T10:00:00Z",
        delivery_expires_at="2026-11-30T10:05:00Z",
        state="acknowledged",
        acknowledged_at="2026-11-30T10:00:00Z",
        execution_expires_at="2026-11-30T11:00:00Z",
    )
    app, _ = _make_app(store=store, trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(RESEARCH_TOKEN)
        )
    assert res.status_code == 403
    assert res.json() == {"detail": CAPABILITY_403}
    assert wrapper.calls == []


async def test_every_authorization_failure_executes_zero_wrapper_calls() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        for token in (
            GENERAL_TOKEN,
            RESEARCH_TOKEN,
            ANALYSIS_TOKEN,
            RECOVERY_TOKEN,
            WAVE_TOKEN,
            MIXED_TOKEN,
        ):
            res = await client.get(
                "/api/tasks/root-1/trace", headers=_bearer(token)
            )
            assert res.status_code == 403
            assert res.json() == {"detail": CAPABILITY_403}
    assert wrapper.calls == []


async def test_successful_request_executes_exactly_one_trace_use_case_call() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert len(double.calls) == 1


async def test_application_seam_executes_exactly_one_wrapper_call() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    seam = GetTaskTrace(wrapper)
    result = await seam.execute(
        principal=_active_principal(), root_task_id="root-1"
    )
    assert result is not None
    assert result.to_dict() == _basic_projection().to_dict()
    assert wrapper.calls == ["root-1"]


async def test_application_seam_rejects_missing_principal() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    seam = GetTaskTrace(wrapper)
    with pytest.raises(UnauthorizedPrincipalError):
        await seam.execute(principal=None, root_task_id="root-1")
    assert wrapper.calls == []


async def test_application_seam_rejects_inactive_principal() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    seam = GetTaskTrace(wrapper)
    with pytest.raises(UnauthorizedPrincipalError):
        await seam.execute(
            principal=_active_principal(active=False), root_task_id="root-1"
        )
    assert wrapper.calls == []


async def test_application_seam_rejects_missing_trace_reader() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    seam = GetTaskTrace(wrapper)
    with pytest.raises(CapabilityMismatchError):
        await seam.execute(
            principal=_active_principal(capabilities=("research",)),
            root_task_id="root-1",
        )
    assert wrapper.calls == []


async def test_application_seam_rejects_none_wrapper_dependency() -> None:
    with pytest.raises(ValueError):
        GetTaskTrace(None)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# Assignment-proof boundary (requirements 23-27): proof never consulted
# ---------------------------------------------------------------------------

_FAKE_PROOF = "f" * 64


async def test_valid_reader_succeeds_without_assignment_proof() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.json() == _basic_projection().to_dict()
    assert wrapper.calls == ["root-1"]


async def test_present_proof_does_not_alter_root_id_passed_to_use_case() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    headers = dict(_bearer(TRACE_TOKEN))
    headers["X-Assignment-Proof"] = _FAKE_PROOF
    async with _client(app) as client:
        res = await client.get("/api/tasks/root-1/trace", headers=headers)
    assert res.status_code == 200
    assert wrapper.calls == ["root-1"]


async def test_proof_does_not_grant_access() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    headers = dict(_bearer(RESEARCH_TOKEN))
    headers["X-Assignment-Proof"] = _FAKE_PROOF
    async with _client(app) as client:
        res = await client.get("/api/tasks/root-1/trace", headers=headers)
    assert res.status_code == 403
    assert res.json() == {"detail": CAPABILITY_403}
    assert wrapper.calls == []


async def test_proof_absent_from_success_and_error_bodies() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    headers = dict(_bearer(TRACE_TOKEN))
    headers["X-Assignment-Proof"] = _FAKE_PROOF
    async with _client(app) as client:
        ok_res = await client.get("/api/tasks/root-1/trace", headers=headers)
        bad_headers = dict(_bearer(RESEARCH_TOKEN))
        bad_headers["X-Assignment-Proof"] = _FAKE_PROOF
        denied_res = await client.get(
            "/api/tasks/root-1/trace", headers=bad_headers
        )
    assert ok_res.status_code == 200
    assert _FAKE_PROOF not in ok_res.text
    assert "proof" not in ok_res.text.lower()
    assert denied_res.status_code == 403
    assert _FAKE_PROOF not in denied_res.text
    assert "proof" not in denied_res.text.lower()


async def test_no_body_or_query_proof_mechanism_exists() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        ok_res = await client.get(
            "/api/tasks/root-1/trace?assignment_proof=abc&proof=def",
            headers=_bearer(TRACE_TOKEN),
        )
        denied_res = await client.get(
            "/api/tasks/root-1/trace?assignment_proof=abc&proof=def",
            headers=_bearer(RESEARCH_TOKEN),
        )
    assert ok_res.status_code == 200
    assert ok_res.json() == _basic_projection().to_dict()
    assert wrapper.calls == ["root-1"]
    assert denied_res.status_code == 403
    assert denied_res.json() == {"detail": CAPABILITY_403}


# ---------------------------------------------------------------------------
# Root semantics (requirements 28-35): root-only, never redirect or climb
# ---------------------------------------------------------------------------


async def test_arbitrary_non_uuid_root_is_accepted() -> None:
    store = TraceCapableStore()
    _seed_root(store, "not-a-uuid-root-task-alpha")
    app, _ = _make_app(store=store)
    assert app.state.get_task_trace is not None
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/not-a-uuid-root-task-alpha/trace",
            headers=_bearer(TRACE_TOKEN),
        )
    assert res.status_code == 200
    body = res.json()
    assert body["root_task_id"] == "not-a-uuid-root-task-alpha"
    assert body["structural_status"] == "in_progress"
    assert store.telemetry_reads == [("not-a-uuid-root-task-alpha",)]


async def test_unicode_root_is_accepted() -> None:
    store = TraceCapableStore()
    _seed_root(store, "root-tâche-日本語-1")
    app, _ = _make_app(store=store)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-tâche-日本語-1/trace",
            headers=_bearer(TRACE_TOKEN),
        )
    assert res.status_code == 200
    assert res.json()["root_task_id"] == "root-tâche-日本語-1"


async def test_surrounding_whitespace_is_stripped_consistently() -> None:
    double = RecordingTraceUseCase(result=_basic_projection("root-1"))
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/%20%20root-1%20%20/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert len(double.calls) == 1
    _, root_id = double.calls[0]
    assert root_id == "root-1"


async def test_whitespace_only_root_returns_fixed_400() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/%20%20%20/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 400
    assert res.json() == {"detail": BLANK_400}
    assert double.calls == []


async def test_unknown_root_returns_fixed_404_echo() -> None:
    double = RecordingTraceUseCase(result=None)
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/no-such-root/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 404
    assert res.json() == {"detail": "Task 'no-such-root' not found"}


async def test_unknown_root_echoes_only_the_cleaned_requested_id() -> None:
    store = TraceCapableStore()
    _seed_root(store, "real-root-1")
    app, _ = _make_app(store=store)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/%20%20ghost-root%20%20/trace",
            headers=_bearer(TRACE_TOKEN),
        )
    assert res.status_code == 404
    assert res.json() == {"detail": "Task 'ghost-root' not found"}
    assert "real-root-1" not in res.text


async def test_existing_child_returns_fixed_400() -> None:
    double = RecordingTraceUseCase(error=TraceNotRootError("child exists"))
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/child-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 400
    assert res.json() == {"detail": CHILD_400}


async def test_existing_child_is_not_redirected_or_climbed() -> None:
    store = TraceCapableStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    app, _ = _make_app(store=store)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/child-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 400
    assert res.json() == {"detail": CHILD_400}
    assert set(res.json().keys()) == {"detail"}
    assert "root-1" not in res.text


async def test_trace_not_root_is_caught_before_value_error() -> None:
    double = RecordingTraceUseCase(
        error=TraceNotRootError("Task 'child-1' exists but is not a root")
    )
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/child-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 400
    assert res.json() == {"detail": CHILD_400}
    assert res.json()["detail"] != BLANK_400


# ---------------------------------------------------------------------------
# Success response (requirements 36-42): exact contract serialization
# ---------------------------------------------------------------------------


async def test_success_returns_exact_trace_to_dict() -> None:
    expected = _rich_projection()
    double = RecordingTraceUseCase(result=expected)
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-9/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.json() == expected.to_dict()


async def test_success_response_has_no_wrapper_or_presentation_metadata() -> None:
    expected = _rich_projection()
    double = RecordingTraceUseCase(result=expected)
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-9/trace", headers=_bearer(TRACE_TOKEN)
        )
    body = res.json()
    assert set(body.keys()) == set(expected.to_dict().keys())
    assert set(body.keys()) == {
        "version",
        "root_task_id",
        "structural_status",
        "telemetry_status",
        "tasks",
    }
    for forbidden in (
        "trace",
        "caller",
        "principal",
        "request_id",
        "duration",
        "timestamp",
        "redis",
        "stream_length",
        "window_truncated",
        "debug",
        "exception",
    ):
        assert forbidden not in body, forbidden


async def test_structural_status_is_preserved() -> None:
    for status in ("complete", "in_progress"):
        projection = TraceRootProjection(
            root_task_id="root-1",
            structural_status=status,
            telemetry_status="not_recorded",
            tasks=(
                TraceTaskProjection(
                    task_id="root-1",
                    root_task_id="root-1",
                    turns=(
                        TraceTurnProjection(
                            task_id="root-1",
                            assignment_id="assign-1",
                            turn_identity_status="not_retained",
                        ),
                    ),
                ),
            ),
        )
        double = RecordingTraceUseCase(result=projection)
        app, _ = _make_app(trace_double=double)
        async with _client(app) as client:
            res = await client.get(
                "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
            )
        assert res.status_code == 200
        assert res.json()["structural_status"] == status


async def test_telemetry_status_tasks_and_turns_are_preserved() -> None:
    expected = _rich_projection()
    double = RecordingTraceUseCase(result=expected)
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-9/trace", headers=_bearer(TRACE_TOKEN)
        )
    body = res.json()
    assert body["telemetry_status"] == "partial"
    assert len(body["tasks"]) == 2
    parent, child = body["tasks"]
    assert parent["task_id"] == "root-9"
    assert child["task_id"] == "child-9"
    assert parent["turns"][0]["telemetry"]["history_status"] == "complete"
    assert parent["turns"][0]["telemetry"]["attempts"] == [
        {
            "attempt_index": 0,
            "provider_name": "cloudflare",
            "status": "succeeded",
            "latency_ms": 12.5,
        }
    ]
    assert child["turns"][0]["turn_identity_status"] == "not_retained"
    assert "turn_id" not in child["turns"][0]


async def test_internal_truncation_flag_is_absent() -> None:
    double = RecordingTraceUseCase(result=_rich_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-9/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert "window_truncated" not in res.text
    assert "truncated" not in res.text


# ---------------------------------------------------------------------------
# Failures (requirements 43-48): fixed safe errors, no partial bodies
# ---------------------------------------------------------------------------


async def test_missing_service_slot_returns_fixed_503() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    app, _ = _make_app(store=store)
    assert app.state.get_task_trace is None
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 503
    assert res.json() == {"detail": UNCONFIGURED_503}


async def test_missing_service_slot_still_enforces_authentication_first() -> None:
    store = InMemoryAuthoritativeTaskStore()
    app, _ = _make_app(store=store)
    assert app.state.get_task_trace is None
    async with _client(app) as client:
        res = await client.get("/api/tasks/root-1/trace")
    assert res.status_code == 401


async def test_telemetry_storage_error_returns_fixed_503_without_partial() -> None:
    double = RecordingTraceUseCase(
        error=TelemetryStorageError("event stream unavailable")
    )
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 503
    assert res.json() == {"detail": TELEMETRY_503}
    assert "tasks" not in res.json()


async def test_corrupt_record_returns_fixed_500_without_trace_body() -> None:
    double = RecordingTraceUseCase(
        error=CorruptAuthoritativeRecordError("lineage mismatch for root-1")
    )
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 500
    assert res.json() == {"detail": CORRUPTION_500}
    assert "tasks" not in res.json()


async def test_mixed_read_corruption_returns_fixed_500() -> None:
    store = TraceCapableStore()
    _seed_root(store, "root-1")
    real_status = store.get_stored_status

    async def flapping_status(task_id: str) -> str | None:
        if task_id == "root-1":
            flapping_status.calls += 1  # type: ignore[attr-defined]
            if flapping_status.calls > 1:  # type: ignore[attr-defined]
                return "completed"
        return await real_status(task_id)

    flapping_status.calls = 0  # type: ignore[attr-defined]
    store.get_stored_status = flapping_status  # type: ignore[method-assign]
    app, _ = _make_app(store=store)
    assert app.state.get_task_trace is not None
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 500
    assert res.json() == {"detail": CORRUPTION_500}
    assert "tasks" not in res.json()


async def test_generic_value_and_type_errors_return_fixed_400() -> None:
    for error in (
        ValueError("root_task_id must be a non-empty string"),
        TypeError("task id has wrong type"),
    ):
        double = RecordingTraceUseCase(error=error)
        app, _ = _make_app(trace_double=double)
        async with _client(app) as client:
            res = await client.get(
                "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
            )
        assert res.status_code == 400
        assert res.json() == {"detail": BLANK_400}
        assert "non-empty" not in res.text
        assert "wrong type" not in res.text


async def test_unexpected_exception_is_not_returned_as_raw_detail() -> None:
    double = RecordingTraceUseCase(error=RuntimeError("boom-secret-marker"))
    app, _ = _make_app(trace_double=double)
    async with _no_raise_client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 500
    assert "boom-secret-marker" not in res.text
    assert "RuntimeError" not in res.text


# ---------------------------------------------------------------------------
# Leakage (requirements 49-52): contract scans and fixed safe errors
# ---------------------------------------------------------------------------


_PRINCIPAL_ALIAS_KEYS = (
    "runtime_principal_id",
    "operator_principal_id",
    "principal_id",
    "issued_to_principal_id",
    "principal",
    "principals",
    "operator_principal",
    "credential_subject",
    "authentication_subject",
    "subject",
    "subjects",
    "actor",
    "actors",
    "principal_digest",
    "digest",
    "semantic_fingerprint",
)


def _iter_keys(value: Any) -> Any:
    if isinstance(value, dict):
        for key, item in value.items():
            yield key
            yield from _iter_keys(item)
    elif isinstance(value, (list, tuple)):
        for item in value:
            yield from _iter_keys(item)


async def test_success_response_passes_contract_scans() -> None:
    double = RecordingTraceUseCase(result=_rich_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-9/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    body = res.json()
    from agent_contracts import TRACE_MAX_NESTING_DEPTH

    check_no_credential_bearing_keys(
        body, "trace endpoint response", max_depth=TRACE_MAX_NESTING_DEPTH
    )
    reject_forbidden_trace_fields(body, "trace endpoint response")


async def test_success_body_excludes_all_principal_aliases() -> None:
    double = RecordingTraceUseCase(result=_rich_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-9/trace", headers=_bearer(TRACE_TOKEN)
        )
    body = res.json()
    seen = {key for key in _iter_keys(body) if isinstance(key, str)}
    for alias in _PRINCIPAL_ALIAS_KEYS:
        assert alias not in seen, alias
    text = res.text
    for secret in (
        "principal-trace-1",
        TRACE_TOKEN,
        PEPPER,
        PROOF_PEPPER,
        _FAKE_PROOF,
    ):
        assert secret not in text, secret


async def test_every_error_body_uses_exact_safe_details() -> None:
    cases: list[tuple[Any, int, dict[str, str]]] = [
        (RecordingTraceUseCase(result=None), 404, {"detail": "Task 'root-1' not found"}),
        (
            RecordingTraceUseCase(error=TraceNotRootError("child")),
            400,
            {"detail": CHILD_400},
        ),
        (
            RecordingTraceUseCase(error=ValueError("bad")),
            400,
            {"detail": BLANK_400},
        ),
        (
            RecordingTraceUseCase(error=TypeError("bad")),
            400,
            {"detail": BLANK_400},
        ),
        (
            RecordingTraceUseCase(
                error=CorruptAuthoritativeRecordError("corrupt")
            ),
            500,
            {"detail": CORRUPTION_500},
        ),
        (
            RecordingTraceUseCase(error=TelemetryStorageError("down")),
            503,
            {"detail": TELEMETRY_503},
        ),
    ]
    for double, status, detail in cases:
        app, _ = _make_app(trace_double=double)
        async with _client(app) as client:
            res = await client.get(
                "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
            )
        assert res.status_code == status
        assert res.json() == detail


async def test_capability_and_unconfigured_bodies_use_exact_safe_details() -> None:
    wrapper = RecordingWrapper(result=_basic_projection())
    app, _ = _make_app(trace_double=GetTaskTrace(wrapper))
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(RESEARCH_TOKEN)
        )
    assert res.status_code == 403
    assert res.json() == {"detail": CAPABILITY_403}

    store = InMemoryAuthoritativeTaskStore()
    plain_app, _ = _make_app(store=store)
    async with _client(plain_app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 503
    assert res.json() == {"detail": UNCONFIGURED_503}


async def test_error_bodies_contain_no_secret_or_trace_material() -> None:
    doubles = [
        RecordingTraceUseCase(result=None),
        RecordingTraceUseCase(error=TraceNotRootError("child-1")),
        RecordingTraceUseCase(error=ValueError("raw-id-error")),
        RecordingTraceUseCase(
            error=CorruptAuthoritativeRecordError("raw-corruption")
        ),
        RecordingTraceUseCase(error=TelemetryStorageError("raw-telemetry")),
    ]
    forbidden = [
        TRACE_TOKEN,
        GENERAL_TOKEN,
        RESEARCH_TOKEN,
        PEPPER,
        PROOF_PEPPER,
        _FAKE_PROOF,
        "principal-trace-1",
        "trace-agent-1",
        "redis://",
        "token_digest",
        "proof_digest",
        "assignment_proof",
        "Authorization",
        "Bearer",
        "prompt",
        "output",
        "evidence",
        "source",
        "artifact",
        "event_id",
        "traceback",
        "Traceback",
        "provider_body",
        "AgentEvent",
        "raw-id-error",
        "raw-corruption",
        "raw-telemetry",
    ]
    for double in doubles:
        app, _ = _make_app(trace_double=double)
        async with _client(app) as client:
            res = await client.get(
                "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
            )
        for marker in forbidden:
            assert marker not in res.text, (marker, res.text)
    assert set(res.json().keys()) == {"detail"}


# ---------------------------------------------------------------------------
# Composition (requirements 53-61): explicit injection and auto-composition
# ---------------------------------------------------------------------------


async def test_explicit_injected_use_case_wins_over_auto_compose() -> None:
    store = TraceCapableStore()
    wrapper = RecordingWrapper(result=_basic_projection("explicit-root"))
    injected = GetTaskTrace(wrapper)
    app, _ = _make_app(store=store, trace_double=injected)
    assert app.state.get_task_trace is injected
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/explicit-root/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.json()["root_task_id"] == "explicit-root"
    assert wrapper.calls == ["explicit-root"]
    assert store.telemetry_reads == []


async def test_explicit_injection_works_with_non_trace_backend() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(store=store, trace_double=double)
    assert isinstance(store, InMemoryAuthoritativeTaskStore)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.json() == _basic_projection().to_dict()


async def test_redis_gateway_satisfies_all_production_trace_seams() -> None:
    from orchestrator.application.ports import (
        AuthoritativeTraceReader,
        TraceTelemetryReader,
        TurnCompletionStore,
    )
    from orchestrator.infrastructure.redis_adapter import RedisGateway

    gateway = RedisGateway.__new__(RedisGateway)
    assert isinstance(gateway, AuthoritativeTraceReader)
    assert isinstance(gateway, TurnCompletionStore)
    assert isinstance(gateway, TraceTelemetryReader)


async def test_compatible_structural_fake_auto_composes() -> None:
    store = TraceCapableStore()
    _seed_root(store, "root-1")
    app, _ = _make_app(store=store)
    assert app.state.get_task_trace is not None
    assert isinstance(app.state.get_task_trace, GetTaskTrace)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.json()["root_task_id"] == "root-1"
    assert store.telemetry_reads == [("root-1",)]


async def test_incomplete_fake_leaves_slot_none_but_starts() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    app, _ = _make_app(store=store)
    assert app.state.get_task_trace is None
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 503
    assert res.json() == {"detail": UNCONFIGURED_503}


async def test_auto_compose_creates_no_second_gateway() -> None:
    store = TraceCapableStore()
    app, _ = _make_app(store=store)
    assert app.state.gateway is None
    assert app.state.get_task_trace is not None


async def test_legacy_push_without_principals_starts_with_empty_slot() -> None:
    store = InMemoryAuthoritativeTaskStore()
    settings = Settings(
        redis_url="redis://fake:6379/9",
        app_env="test",
        task_delivery_mode="legacy_push",
    )
    app, _ = _make_app(store=store, settings=settings)
    assert app.state.get_task_trace is None


async def test_legacy_push_trace_request_fails_authentication_before_reads() -> None:
    store = TraceCapableStore()
    _seed_root(store, "root-1")
    settings = Settings(
        redis_url="redis://fake:6379/9",
        app_env="test",
        task_delivery_mode="legacy_push",
    )
    app, _ = _make_app(store=store, settings=settings)
    async with _client(app) as client:
        missing = await client.get("/api/tasks/root-1/trace")
        assert missing.status_code == 401
        bogus = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer("any-token")
        )
        assert bogus.status_code == 401
    assert store.telemetry_reads == []


async def test_authenticated_claim_startup_behavior_is_unchanged() -> None:
    store = InMemoryAuthoritativeTaskStore()
    app, _ = _make_app(store=store, settings=_settings())
    assert app.state.claim_task is not None
    assert app.state.get_task_trace is None
    assert app.state.executable_delegation_enabled is True


# ---------------------------------------------------------------------------
# Invariance and scope (requirements 62-70): nothing else moves
# ---------------------------------------------------------------------------


async def test_existing_anonymous_endpoints_are_unchanged() -> None:
    from tests.test_application import FakeResultReader, FakeStateReader

    store = TraceCapableStore()
    _seed_root(store, "root-1")
    reader = FakeStateReader(
        agents_data=[{"agent_id": "worker-1", "state": "idle"}],
        events_data=[{"event_id": "1", "state": "idle"}],
        routing_decisions={"root-1": {"task_id": "root-1"}},
    )
    results = FakeResultReader(
        results={"root-1": {"task_id": "root-1", "status": "completed"}}
    )
    app = create_app(
        settings=_settings(),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=reader,
        result_reader=results,
    )
    async with _client(app) as client:
        assert (await client.get("/health")).json() == {"status": "ok"}
        assert (await client.get("/")).status_code == 200
        created = await client.post(
            "/api/tasks", json={"prompt": "Research consensus algorithms"}
        )
        assert created.status_code == 202
        assert (await client.get("/api/agents")).status_code == 200
        assert (await client.get("/api/events")).status_code == 200
        assert (
            await client.get("/api/tasks/root-1/result")
        ).status_code == 200
        assert (
            await client.get("/api/tasks/root-1/routing")
        ).status_code == 200
        assert (
            await client.get("/api/tasks/root-1/children")
        ).status_code == 200
        assert (
            await client.get("/api/tasks/root-1/collaboration")
        ).status_code == 200
        assert (await client.get("/api/candidates?capability=general")).status_code in (
            200,
            400,
        )
        trace_res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert trace_res.status_code == 200
    assert trace_res.json()["root_task_id"] == "root-1"


async def test_console_and_static_files_do_not_reference_trace() -> None:
    from orchestrator.presentation.api import dashboard

    html = await dashboard()
    assert "/trace" not in html
    assert "get_task_trace" not in html

    store = TraceCapableStore()
    app, _ = _make_app(store=store)
    async with _client(app) as client:
        res = await client.get("/static/logo.png")
        assert res.status_code == 200
        assert len(res.content) > 0


async def test_trace_route_supports_get_only() -> None:
    double = RecordingTraceUseCase(result=_basic_projection())
    app, _ = _make_app(trace_double=double)
    async with _client(app) as client:
        assert (
            await client.get("/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN))
        ).status_code == 200
        for method in ("post", "put", "patch", "delete"):
            res = await client.request(
                method, "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
            )
            assert res.status_code == 405, method
    assert len(double.calls) == 1


async def test_trace_request_performs_no_lifecycle_mutation() -> None:
    import copy

    store = TraceCapableStore()
    _seed_root(store, "root-1", status="working")
    snapshot = {
        key: copy.deepcopy(value)
        for key, value in store.__dict__.items()
        if key != "telemetry_reads"
    }
    app, _ = _make_app(store=store)
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    current = {
        key: value
        for key, value in store.__dict__.items()
        if key != "telemetry_reads"
    }
    assert current == snapshot


async def test_trace_request_publishes_no_events_and_writes_no_redis_state() -> None:
    store = TraceCapableStore()
    _seed_root(store, "root-1")
    publisher = CountingPublisher()
    app, _ = _make_app(store=store, event_publisher=publisher)
    assert app.state.gateway is None
    async with _client(app) as client:
        res = await client.get(
            "/api/tasks/root-1/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert publisher.events == []
    assert store.telemetry_reads == [("root-1",)]
    assert store.recovery_index == {}
    assert store.cancellation_refs == {}
    assert store.children.get("root-1", set()) == set()


async def test_trace_reader_surface_adds_no_writer_or_replay_keys() -> None:
    import inspect
    import re

    from orchestrator.infrastructure.redis_adapter import RedisGateway

    trace_methods = [
        name for name in dir(RedisGateway) if "trace" in name.lower()
    ]
    assert trace_methods == ["read_trace_telemetry"]

    source = inspect.getsource(RedisGateway.read_trace_telemetry)
    assert "xrevrange" in source
    assert "agent.events" in source
    client_calls = set(re.findall(r"self\._client\.(\w+)", source))
    assert client_calls == {"xrevrange"}
