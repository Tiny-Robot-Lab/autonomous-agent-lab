"""Issue #36 Increment 5: adverse and real-infrastructure trace acceptance.

Test-only final gate for the complete Issue #36 capability. Every test runs
against the repository disposable Redis 7.4.12 ACL cluster through the
existing ``redis_test_environment`` / ``clean_gateway`` fixtures and drives
the complete production path::

    RedisGateway -> AssembleAuthoritativeTrace
    -> AssembleTraceWithTelemetry -> GetTaskTrace -> FastAPI endpoint

No production file, ACL template, Compose file, harness, marker, or
documentation is changed here. Raw Redis writes are confined to the
disposable test database and are clearly named ``adverse_*``; valid state
uses public gateway seams (``register_*``, ``atomic_claim_task``,
``acknowledge_claim``, ``transition/resolve_expired_claim``,
``complete_turn``, ``save_continuation``, ``record_routing_decision``).

Finding-register disposition (no finding remains merely "non-blocking"):

- F-01 DOCUMENT AS ACCEPTED: provider vocabulary is open but constrained.
- F-02 DOCUMENT/PIN: negative zero is numerical zero.
- F-03 VALIDATE: maximum-depth poison.
- F-04/F-10 VALIDATE: authoritative-field preservation.
- F-05 VALIDATE: hermetic ABA plus one bounded real-Redis mixed-read case.
- F-06 VALIDATE: no empty telemetry.  F-07 VALIDATE: transition topology.
- F-08 CLOSED + LIVE VALIDATION: 501-entry lookahead correction.
- F-09 VALIDATE/DOCUMENT: real ordering plus canonical-fake-input comment.
- F-11 DEFER: nominal direct-call enforcement if a non-HTTP caller appears.
- F-12 DOCUMENT: whitespace-normalized, case-sensitive capability.
- F-13 VALIDATE: service-unavailable precedence.  F-14 VALIDATE: routes.
- F-15 DOCUMENT: structural substitutability (identical allowlisted key
  sets across fixtures, asserted by the field-preservation helper).
- F-16 VALIDATE: endpoint-level privacy.  F-17 NO ISSUE UNLESS EVIDENCE.
- F-18 CLOSED: this register practice adopted here.
"""

from __future__ import annotations

import inspect
import json
import secrets
from typing import Any

import httpx
import pytest
from agent_contracts import (
    ActiveClaim,
    AssignmentYieldRecord,
    CompletionCommand,
    CompletionRecord,
    DelegationGrant,
    DelegationProposalRecord,
    FallbackTransition,
    InferenceExecutionTelemetry,
    RecoveryDecisionCommand,
    RoutingDecision,
    TaskContinuation,
    TaskRequested,
    build_claim_timed_out_terminal_outcome,
    build_completion_audit,
    build_terminal_outcome,
    check_no_credential_bearing_keys,
    reject_forbidden_trace_fields,
)
from agent_contracts.trace_projection import TRACE_MAX_NESTING_DEPTH
from orchestrator.application.ports import TelemetryStorageError
from orchestrator.application.trace_assembly import AssembleAuthoritativeTrace
from orchestrator.application.trace_query import GetTaskTrace
from orchestrator.application.trace_telemetry import TRACE_TELEMETRY_READ_LIMIT
from orchestrator.application.trace_with_telemetry import (
    AssembleTraceWithTelemetry,
)
from orchestrator.config import Settings
from orchestrator.domain.principal import RuntimePrincipal, compute_token_digest
from orchestrator.infrastructure.redis_adapter import RedisGateway
from orchestrator.presentation.api import create_app

from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

pytestmark = [pytest.mark.redis, pytest.mark.anyio]

T0 = "2026-11-30T10:00:00Z"
T_ACK = "2026-11-30T10:00:30Z"
T_LEASE = "2026-11-30T10:05:00Z"
T_EXEC_EXP = "2026-11-30T10:15:00Z"
T_FUTURE = "2026-11-30T10:20:00Z"
T_RESOLVE = "2026-11-30T10:21:00Z"
T2 = "2026-11-30T10:30:00Z"
T2_ACK = "2026-11-30T10:30:30Z"
T2_LEASE = "2026-11-30T10:35:00Z"
T2_EXEC_EXP = "2026-11-30T10:45:00Z"

EXPECTED_503 = "Task trace service is not enabled"
EXPECTED_TELEMETRY_503 = "Task telemetry storage unavailable"
EXPECTED_403 = "Trace reader capability required"
EXPECTED_CORRUPT_500 = "Authoritative record corruption detected"
EXPECTED_INACTIVE_403 = "Principal is inactive"


# ---------------------------------------------------------------------------
# Test-only credentials (F-16: generated per run, never printed, never
# committed; digests only — no usable production token can leak from here).
# ---------------------------------------------------------------------------


def _test_credentials() -> dict[str, str]:
    return {
        "pepper": secrets.token_hex(32),
        "proof_pepper": secrets.token_hex(32),
        "trace": secrets.token_hex(16),
        "general": secrets.token_hex(16),
        "research": secrets.token_hex(16),
        "analysis": secrets.token_hex(16),
        "recovery": secrets.token_hex(16),
        "wave": secrets.token_hex(16),
        "inactive": secrets.token_hex(16),
        "spaced": secrets.token_hex(16),
    }


def _principals_config(creds: dict[str, str]) -> dict[str, dict[str, Any]]:
    pepper = creds["pepper"]

    def entry(pid: str, agent: str, caps: list[str], token: str, active: bool = True) -> dict[str, Any]:
        return {
            "principal_id": pid,
            "bound_agent_id": agent,
            "authorized_capabilities": caps,
            "token_digest": compute_token_digest(token, pepper),
            "active": active,
        }

    return {
        "principal-trace-1": entry("principal-trace-1", "trace-agent-1", ["trace_reader"], creds["trace"]),
        "principal-general-1": entry("principal-general-1", "worker-1", ["general"], creds["general"]),
        "principal-research-1": entry("principal-research-1", "research-agent-1", ["research"], creds["research"]),
        "principal-analysis-1": entry("principal-analysis-1", "analysis-agent-1", ["analysis"], creds["analysis"]),
        "principal-recovery-1": entry(
            "principal-recovery-1", "recovery-agent-1", ["recovery_operator"], creds["recovery"]
        ),
        "principal-wave-1": entry(
            "principal-wave-1", "wave-agent-1", ["wave_cancel_operator"], creds["wave"]
        ),
        "principal-inactive-1": entry(
            "principal-inactive-1", "inactive-agent-1", ["trace_reader"], creds["inactive"], active=False
        ),
        # F-12: trailing whitespace is normalized on load, so this stays admitted.
        "principal-spaced-1": entry(
            "principal-spaced-1", "spaced-agent-1", ["trace_reader "], creds["spaced"]
        ),
    }


def _live_settings(redis_url: str, creds: dict[str, str]) -> Settings:
    return Settings(
        redis_url=redis_url,
        app_env="test",
        task_delivery_mode="authenticated_claim",
        runtime_credential_pepper=creds["pepper"],
        assignment_proof_pepper=creds["proof_pepper"],
        runtime_principals=_principals_config(creds),
    )


def _live_app(gateway: Any, settings: Settings) -> Any:
    return create_app(settings=settings, gateway=gateway, task_store=gateway)


def _client(app: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def _bearer(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


# ---------------------------------------------------------------------------
# Authoritative seeding via public gateway seams.
# ---------------------------------------------------------------------------


async def _register_root(gw: Any, task_id: str, *, capability: str = "general", status: str = "pending") -> None:
    await gw.register_root_task(
        TaskRequested(
            task_id=task_id, root_task_id=task_id, parent_task_id=None,
            prompt=f"Increment 5 live probe {task_id}", created_at=T0, version=2,
        ),
        required_capability=capability,
    )
    await gw.update_status(task_id, status)


async def _register_child(
    gw: Any, child_id: str, parent_id: str, *, capability: str = "analysis", status: str = "pending"
) -> None:
    await gw.register_child_task(
        TaskRequested(
            task_id=child_id, root_task_id=parent_id, parent_task_id=parent_id,
            prompt=f"Increment 5 live probe {child_id}", created_at=T0, version=2,
        ),
        initial_status="pending_dispatch", required_capability=capability,
    )
    await gw.update_status(child_id, status)


async def _claim_and_ack(
    gw: Any, task_id: str, assignment_id: str, claim_id: str, turn_id: str, *, fence: int = 1,
    claimed_at: str = T0, lease: str = T_LEASE, ack_at: str = T_ACK, exec_exp: str = T_EXEC_EXP,
) -> None:
    await gw.atomic_claim_task(
        task_id,
        ActiveClaim(
            task_id=task_id, assignment_id=assignment_id, claim_id=claim_id, root_task_id=task_id,
            turn_id=turn_id, runtime_principal_id="principal-worker-1", bound_agent_id="worker-1",
            assigned_capability="general", execution_kind="initial", fencing_epoch=fence,
            proof_digest="f" * 64, request_id=f"req-{assignment_id}",
            claimed_at=claimed_at, delivery_expires_at=lease, prior_claimable_status="pending",
        ),
        grant=None, now=claimed_at,
    )
    await gw.acknowledge_claim(task_id, assignment_id, "principal-worker-1", ack_at, execution_expires_at=exec_exp)


async def _adverse_seed_v1_chain(gw: Any, parent_id: str, child_id: str) -> None:
    """Isolated adverse setup: the accepted v1 grant/yield/proposal chain.

    Mirrors the hermetic delegation shapes through real Redis keys so the
    production reader exercises real command behavior. Only for fixtures
    that genuinely require delegation evidence (timeout child, degraded
    child); never for corruption the writer could not produce.
    """
    admin = gw._client
    grant_id, assignment_id, proposal_id, decision_id = (
        "grant-live-1", "assign-delegate-live", "prop-live-1", "dec-live-1",
    )
    await admin.sadd(f"task.consumed_grants:{parent_id}", grant_id)
    await admin.sadd(f"task.delegation_decisions:{parent_id}", decision_id)
    await admin.sadd(f"task.consumed_waves:{parent_id}", "1")
    await admin.set(
        f"task.authority_grant:{parent_id}:{grant_id}",
        DelegationGrant(
            grant_id=grant_id, root_task_id=parent_id, issued_to_assignment_id=assignment_id,
            issued_to_principal_id="principal-1", fencing_epoch=1,
            turn_id="turn-delegate-live", issued_at=T0,
        ).to_json(),
    )
    await admin.set(
        f"task.assignment_yield:{parent_id}:{assignment_id}",
        AssignmentYieldRecord(
            assignment_id=assignment_id, parent_task_id=parent_id, principal_id="principal-1",
            proposal_id=proposal_id, child_task_id=child_id,
            delegation_decision_id=decision_id, yielded_at=T0,
        ).to_json(),
    )
    await admin.set(
        f"task.delegation_proposal:{parent_id}:{proposal_id}",
        DelegationProposalRecord(
            parent_task_id=parent_id, proposal_id=proposal_id, child_task_id=child_id,
            delegation_decision_id=decision_id, assignment_id=assignment_id,
            runtime_principal_id="principal-1", bound_agent_id="research-1",
            proof_digest="c" * 64, proposal_fingerprint="d" * 64,
            delegation_grant_id=grant_id, child_claim_deadline=T_LEASE, accepted_at=T0,
        ).to_json(),
    )
    await gw.save_continuation(
        TaskContinuation(
            parent_task_id=parent_id, child_task_id=child_id,
            created_at=T0, updated_at=T0, continuation_version=1,
        )
    )
    await gw.update_status(parent_id, "waiting_for_children")


# ---------------------------------------------------------------------------
# Operational telemetry seeding (raw stream writes are the adverse surface).
# ---------------------------------------------------------------------------


def _attempt_payload(
    task_id: str, assignment_id: str, turn_id: str, index: int, *, provider: str = "stub-provider",
) -> dict[str, Any]:
    return InferenceExecutionTelemetry(
        provider_name=provider, attempt_index=index, latency_ms=12.5 + index, status="succeeded",
        input_tokens=10, output_tokens=5, total_tokens=15, finish_reason="stop",
        model_name="stub-model-1", turn_id=turn_id, assignment_id=assignment_id, execution_kind="initial",
    ).to_dict()


async def _adverse_xadd(gw: Any, fields: dict[str, Any]) -> None:
    flat = {k: json.dumps(v) if isinstance(v, dict) else str(v) for k, v in fields.items()}
    await gw._client.xadd("agent.events", flat)


def _telemetry_fields(task_id: str, assignment_id: str, turn_id: str, index: int, **overrides: Any) -> dict[str, Any]:
    return {
        "task_id": task_id, "assignment_id": assignment_id, "turn_id": turn_id,
        "execution_kind": "initial",
        "inference_telemetry": _attempt_payload(task_id, assignment_id, turn_id, index, **overrides),
    }


# ---------------------------------------------------------------------------
# Assertion helpers (local to this authorized file).
# ---------------------------------------------------------------------------


def _leak_probe(creds: dict[str, str]) -> list[str]:
    return [creds["trace"], creds["pepper"], creds["proof_pepper"]]


def _assert_no_leak(body: Any, secrets_probe: list[str]) -> None:
    """Success-response contract: full trace scanners plus secret checks.

    Uses the accepted trace max depth: a valid response reaches
    tasks -> turns -> telemetry -> attempts, which the generic default
    depth cannot accommodate. Never applied to error bodies (the trace
    denylist correctly forbids ``detail`` while error responses use it).
    """
    text = json.dumps(body, sort_keys=True, default=str)
    check_no_credential_bearing_keys(
        body, "Increment5LiveTraceBody", max_depth=TRACE_MAX_NESTING_DEPTH
    )
    reject_forbidden_trace_fields(body, "Increment5LiveTraceBody")
    assert "window_truncated" not in text, "internal truncation evidence leaked"
    assert "agent.events" not in text, "internal stream identity leaked"
    for secret in secrets_probe:
        assert secret not in text, "secret-bearing value leaked into trace response"


def _assert_no_error_leak(body: Any, expected_detail: str, secrets_probe: list[str]) -> None:
    """Error-response contract: exact fixed body plus leakage checks.

    Error bodies are NOT passed through the trace-projection denylist:
    ``detail`` is forbidden there but is the correct error envelope key.
    """
    assert set(body.keys()) == {"detail"}, "error body must be exactly {detail: ...}"
    assert body["detail"] == expected_detail, "error detail must be the approved fixed message"
    text = json.dumps(body, sort_keys=True, default=str)
    for secret in secrets_probe:
        assert secret not in text, "secret-bearing value leaked into error response"
    for marker in (
        "agent.events", "xrevrange", "traceback", "principal", "assignment_proof",
        "proof_digest", "pepper", "token_digest", "password", "secret",
    ):
        assert marker not in text, f"leakage marker {marker!r} in error response"


def _turns_by_assignment(body: dict[str, Any], task_id: str) -> dict[str, dict[str, Any]]:
    for task in body["tasks"]:
        if task["task_id"] == task_id:
            return {turn["assignment_id"]: turn for turn in task["turns"]}
    raise AssertionError(f"task {task_id!r} missing from trace response")


async def _snapshot_application_state(gw: Any) -> dict[str, Any]:
    admin = gw._client
    state: dict[str, Any] = {}
    keys: list[str] = []
    for pattern in ("task.*", "agent.*"):
        keys.extend(k if isinstance(k, str) else k.decode("utf-8") for k in await admin.keys(pattern))
    for key in sorted(set(keys)):
        raw_type = await admin.type(key)
        kind = raw_type.decode("utf-8") if isinstance(raw_type, bytes) else str(raw_type)
        if kind == "string":
            value = await admin.get(key)
        elif kind == "set":
            value = sorted(m.decode("utf-8") if isinstance(m, bytes) else str(m) for m in await admin.smembers(key))
        elif kind == "hash":
            value = {str(k): str(v) for k, v in (await admin.hgetall(key)).items()}
        elif kind == "stream":
            value = {"length": await admin.xlen(key), "entries": await admin.xrange(key)}
        elif kind == "zset":
            value = await admin.zrange(key, 0, -1, withscores=True)
        elif kind == "list":
            value = await admin.lrange(key, 0, -1)
        else:
            value = f"<{kind}>"
        state[key] = (kind, json.dumps(value, sort_keys=True, default=str))
    return state


def _collect_telemetry_turn_ids(value: Any) -> list[str]:
    """Collect every non-empty ``turn_id`` string nested inside attached telemetry."""
    found: list[str] = []
    if isinstance(value, dict):
        for dict_key, dict_value in value.items():
            if dict_key == "turn_id":
                if isinstance(dict_value, str) and dict_value.strip():
                    found.append(dict_value.strip())
            else:
                found.extend(_collect_telemetry_turn_ids(dict_value))
    elif isinstance(value, (list, tuple)):
        for item in value:
            found.extend(_collect_telemetry_turn_ids(item))
    return found


def _assert_field_preservation(baseline: dict[str, Any], response: dict[str, Any], *, context: str) -> None:
    """Structural substitutability (F-15): only accepted enrichment deltas.

    Permitted: root ``telemetry_status`` value change; ADDED per-turn
    ``telemetry``; ADDED task-level ``unattached_telemetry``; one genuinely
    corroborated historical ``turn_id`` ADDED only when the attached
    ``telemetry`` carries exactly one unambiguous ``turn_id`` equal to the
    added value; ``turn_identity_status`` REMOVED only when that corroborated
    ``turn_id`` is populated. Task and turn order are authoritative and must
    match exactly. Every other authoritative key and value must remain exactly
    equal; no other added, removed, or changed key is ignored.
    """
    assert set(baseline.keys()) == set(response.keys()), f"{context}: root key sets differ"
    for key, value in baseline.items():
        if key in ("telemetry_status", "tasks"):
            continue  # accepted enrichment value; tasks compared per-task below
        assert response[key] == value, f"{context}: root field {key!r} changed"
    assert [t["task_id"] for t in baseline["tasks"]] == [t["task_id"] for t in response["tasks"]], (
        f"{context}: task order changed"
    )
    base_tasks = {t["task_id"]: t for t in baseline["tasks"]}
    resp_tasks = {t["task_id"]: t for t in response["tasks"]}
    assert set(base_tasks) == set(resp_tasks), f"{context}: task set changed"
    for task_id, base_task in base_tasks.items():
        resp_task = resp_tasks[task_id]
        base_keys, resp_keys = set(base_task.keys()), set(resp_task.keys())
        added, removed = resp_keys - base_keys, base_keys - resp_keys
        assert added <= {"unattached_telemetry"}, f"{context}: unexpected added task keys {sorted(added)}"
        assert not removed, f"{context}: removed task keys {sorted(removed)}"
        for key in base_keys:
            if key == "turns":
                continue
            assert resp_task[key] == base_task[key], f"{context}: task field {key!r} changed for {task_id}"
        assert [t["assignment_id"] for t in base_task["turns"]] == [
            t["assignment_id"] for t in resp_task["turns"]
        ], f"{context}: turn order changed for {task_id}"
        base_turns = {t["assignment_id"]: t for t in base_task["turns"]}
        resp_turns = {t["assignment_id"]: t for t in resp_task["turns"]}
        assert set(base_turns) == set(resp_turns), f"{context}: turn set changed for {task_id}"
        for assignment_id, base_turn in base_turns.items():
            resp_turn = resp_turns[assignment_id]
            bt_keys, rt_keys = set(base_turn.keys()), set(resp_turn.keys())
            t_added, t_removed = rt_keys - bt_keys, bt_keys - rt_keys
            assert t_added <= {"telemetry", "turn_id"}, (
                f"{context}: unexpected added turn keys {sorted(t_added)} for {assignment_id}"
            )
            if "turn_id" in t_added:
                added_turn_id = resp_turn.get("turn_id")
                assert isinstance(added_turn_id, str) and added_turn_id.strip(), (
                    f"{context}: added turn_id must be a non-empty string for {assignment_id}"
                )
                assert base_turn.get("turn_id") is None, (
                    f"{context}: turn_id changed rather than added for {assignment_id}"
                )
                telemetry = resp_turn.get("telemetry")
                assert isinstance(telemetry, dict), (
                    f"{context}: added turn_id requires attached telemetry dict for {assignment_id}"
                )
                corroborating = set(_collect_telemetry_turn_ids(telemetry))
                assert len(corroborating) == 1 and added_turn_id.strip() in corroborating, (
                    f"{context}: added turn_id lacks one unambiguous corroborating turn_id "
                    f"in telemetry for {assignment_id}"
                )
            if "turn_identity_status" in t_removed:
                assert t_removed == {"turn_identity_status"}, (
                    f"{context}: unexpected removed turn keys {sorted(t_removed)} for {assignment_id}"
                )
                removed_turn_id = resp_turn.get("turn_id")
                assert isinstance(removed_turn_id, str) and removed_turn_id.strip(), (
                    f"{context}: turn_identity_status removed without corroborated turn_id"
                )
                telemetry = resp_turn.get("telemetry")
                assert isinstance(telemetry, dict), (
                    f"{context}: turn_identity_status removal requires attached telemetry "
                    f"for {assignment_id}"
                )
                corroborating = set(_collect_telemetry_turn_ids(telemetry))
                assert len(corroborating) == 1 and removed_turn_id.strip() in corroborating, (
                    f"{context}: turn_identity_status removed without one unambiguous "
                    f"corroborating turn_id in telemetry for {assignment_id}"
                )
            if "turn_identity_status" not in t_removed:
                assert not t_removed, f"{context}: removed turn keys {sorted(t_removed)} for {assignment_id}"
            for key in bt_keys & rt_keys:
                if key in ("telemetry", "turn_id", "turn_identity_status"):
                    continue
                assert resp_turn[key] == base_turn[key], (
                    f"{context}: authoritative turn field {key!r} changed for {assignment_id}"
                )
            for key in ("turn_id", "turn_identity_status"):
                if key in base_turn and key in resp_turn:
                    assert resp_turn[key] == base_turn[key], (
                        f"{context}: turn identity field {key!r} changed for {assignment_id}"
                    )


# ---------------------------------------------------------------------------
# Group 1: live ACL and endpoint composition.
# ---------------------------------------------------------------------------


async def test_live_orchestrator_can_xrevrange_agent_events(clean_gateway: Any) -> None:
    gw = clean_gateway
    await gw._client.xadd("agent.events", {"task_id": "acl-probe", "note": "orchestrator-read"})
    rows = await gw.production_client.xrevrange("agent.events", count=5)
    assert rows, "orchestrator ACL user must read agent.events for the trace path"


async def test_live_agent_user_cannot_read_agent_events(clean_gateway: Any, redis_url: str) -> None:
    from scripts.redis_test_support import make_test_bus

    class _RawClientBus:
        def __init__(self, url: str, *, username: str | None = None, password: str | None = None, **_: Any) -> None:
            import redis.asyncio as redis

            self.client = redis.from_url(url, username=username, password=password, decode_responses=True)

    bus = make_test_bus(_RawClientBus, redis_url, "worker-1")
    try:
        # Real Redis denial wording: "User worker-1 has no permissions to
        # run the 'xrevrange' command". Accept only the repository/Redis
        # denial vocabulary, never an arbitrary exception.
        from redis.exceptions import ResponseError

        with pytest.raises(ResponseError, match="(?i)NOPERM|no permissions|denied|not allowed"):
            await bus.client.xrevrange("agent.events", count=1)
    finally:
        await bus.client.aclose()


async def test_live_trace_surface_uses_only_bounded_xrevrange() -> None:
    assert [n for n in dir(RedisGateway) if "trace" in n.lower()] == ["read_trace_telemetry"]
    source = inspect.getsource(RedisGateway.read_trace_telemetry)
    assert "xrevrange" in source and "agent.events" in source
    assert "TRACE_TELEMETRY_READ_LIMIT + 1" in source
    assert "xlen" not in source.lower().replace("xrevrange", "")


# ---------------------------------------------------------------------------
# Group 2: live root endpoint.
# ---------------------------------------------------------------------------


async def test_live_root_trace_endpoint(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id = "live-root-basic"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-live-basic", "claim-live-basic", "turn-live-basic")
    await gw.record_routing_decision(
        RoutingDecision(
            task_id=root_id, prompt_classification="research", required_capabilities=["general"],
            candidates_evaluated=[], selected_agent_id=None, dispatch_target=None,
            rationale="increment 5 live probe", decision_timestamp=T0,
        )
    )
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-live-basic", "turn-live-basic", 0))
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["root_task_id"] == root_id
    assert body["structural_status"] == "in_progress"
    assert body["telemetry_status"] == "complete"
    assert body["version"] == 1
    turns = _turns_by_assignment(body, root_id)
    assert set(turns) == {"assign-live-basic"}
    assert turns["assign-live-basic"]["telemetry"]["history_status"] == "complete"
    _assert_no_leak(body, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group 3: pre-assignment claim_timed_out through the endpoint.
# ---------------------------------------------------------------------------


async def test_live_pre_assignment_timeout_endpoint(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id, child_id = "live-root-timeout", "live-root-timeout-c1"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-root-t", "claim-root-t", "turn-root-t")
    await gw.update_status(root_id, "working")
    await _register_child(gw, child_id, root_id)
    await _adverse_seed_v1_chain(gw, root_id, child_id)
    outcome = build_claim_timed_out_terminal_outcome(
        task_id=child_id, claim_deadline=T_LEASE, completed_at=T_FUTURE
    )
    await gw._client.set(f"task.outcome:{child_id}", outcome.to_json())
    await gw.update_status(child_id, "claim_timed_out")
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["telemetry_status"] == "not_recorded"
    (child_task,) = [t for t in body["tasks"] if t["task_id"] == child_id]
    (turn,) = child_task["turns"]
    assert turn["assignment_id"] == f"timeout-unassigned-{child_id}"
    assert turn["terminal_status"] == "claim_timed_out"
    assert turn.get("claim_id") is None, "no claim ID may be fabricated"
    assert turn.get("fencing_epoch") is None, "no fence may be fabricated"
    assert turn.get("turn_id") is None and turn.get("turn_identity_status") == "not_retained"
    _assert_no_leak(body, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group 4: recovery and reassignment.
# ---------------------------------------------------------------------------


async def test_live_recovery_reassignment_telemetry_isolation(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id = "live-root-recovery"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-live-A", "claim-live-A", "turn-live-A")
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-live-A", "turn-live-A", 0, provider="stub-a"))
    await gw.transition_expired_claim(root_id, now=T_FUTURE)
    await gw.resolve_expired_claim(
        RecoveryDecisionCommand(
            recovery_decision_id="rec-live-1", task_id=root_id,
            expired_claim_id="claim-live-A", expired_assignment_id="assign-live-A", expired_fencing_epoch=1,
        ),
        "operator-live-1", T_RESOLVE,
    )
    await _claim_and_ack(
        gw, root_id, "assign-live-B", "claim-live-B", "turn-live-B", fence=2,
        claimed_at=T2, lease=T2_LEASE, ack_at=T2_ACK, exec_exp=T2_EXEC_EXP,
    )
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-live-B", "turn-live-B", 0, provider="stub-b"))
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-live-A", "turn-live-A", 0, provider="stub-a"))
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-unknown-live", "turn-unknown-live", 0))
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["structural_status"] == "in_progress"
    assert body["telemetry_status"] == "partial"
    turns = _turns_by_assignment(body, root_id)
    assert set(turns) == {"assign-live-A", "assign-live-B"}, "unknown telemetry must stay marker-only"
    providers_a = {a["provider_name"] for a in turns["assign-live-A"]["telemetry"]["attempts"]}
    providers_b = {a["provider_name"] for a in turns["assign-live-B"]["telemetry"]["attempts"]}
    assert providers_a == {"stub-a"}, f"stale telemetry leaked across turns: {providers_a}"
    assert providers_b == {"stub-b"}, f"telemetry leaked across turns: {providers_b}"
    assert any(
        m.get("assignment_id") == "assign-unknown-live"
        for t in body["tasks"] for m in t.get("unattached_telemetry", [])
    )
    _assert_no_leak(body, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group E: one bounded real-Redis mixed-read case (F-05; the hermetic suite
# stays the authority for exact interleavings).
# ---------------------------------------------------------------------------


async def test_live_mixed_read_reread_fail_closed(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id = "live-root-mixed"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-live-mixed", "claim-live-mixed", "turn-live-mixed")
    # The exact authoritative reader object create_app would hand to
    # AssembleAuthoritativeTrace is the real Redis-backed gateway; the
    # test double only delegates to it. The deterministic wrapper below
    # patches that same inner reader, and the full production chain is
    # explicitly injected (never auto-wired) through get_task_trace.
    inner: Any = gw._gateway
    real_status = inner.get_stored_status
    calls = {"n": 0}
    seen: dict[str, Any] = {}

    async def _flap(task_id: str) -> Any:
        calls["n"] += 1
        if calls["n"] == 1:
            first = await real_status(task_id)
            # Repository-expected post-claim status: atomic_claim_task
            # atomically transitions the task to "working".
            assert first == "working", f"expected post-claim status 'working', got {first!r}"
            seen["initial"] = first
            return first
        # Deliberate test-setup mutation through a public seam between the
        # first read and the final reread: no sleep, ordered by the
        # production call sequence itself. "pending" is a repository-valid
        # stored status that genuinely differs from the initial value.
        # Not caused by the trace route.
        await gw.update_status(task_id, "pending")
        reread = await real_status(task_id)
        assert reread == "pending", f"mutated status was not persisted, got {reread!r}"
        assert reread != seen["initial"], "before and after values must differ"
        seen["final"] = reread
        return reread

    inner.get_stored_status = _flap  # type: ignore[method-assign]
    try:
        tracer = GetTaskTrace(
            AssembleTraceWithTelemetry(
                AssembleAuthoritativeTrace(inner, inner), inner
            )
        )
        app = create_app(
            settings=_live_settings(redis_url, creds), gateway=gw, task_store=gw, get_task_trace=tracer
        )
        async with _client(app) as client:
            res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    finally:
        del inner.get_stored_status  # type: ignore[attr-defined]
    assert calls["n"] >= 2, "final reread never happened"
    assert seen["initial"] != seen["final"], "first and final stored values must differ"
    assert res.status_code == 500, res.text
    _assert_no_error_leak(res.json(), EXPECTED_CORRUPT_500, _leak_probe(creds))
    assert "tasks" not in res.json(), "no partial trace body on corruption"


# ---------------------------------------------------------------------------
# Group 5: residual / degraded collaboration stays structural.
# ---------------------------------------------------------------------------


async def test_live_degraded_delegation_child_remains_structural(clean_gateway: Any, redis_url: str) -> None:
    # A dispatch_failed child is wave-derived evidence: production rejects it
    # without a resolved wave, so a lone dispatch_failed child under a v1
    # chain is not a valid degraded fixture. The valid degraded shape used
    # here is a canonically failed child (terminal outcome + completion +
    # assignment audit + fence) under the accepted v1 chain. The outcome
    # builders are backend-shared by contract design, so byte-identical
    # records are written with direct SETs; no public write seam exists for
    # these canonical records outside the writer's own completion path.
    gw, creds = clean_gateway, _test_credentials()
    root_id, child_id = "live-root-degraded", "live-root-degraded-c1"
    await _register_root(gw, root_id, status="waiting_for_children")
    await _register_child(gw, child_id, root_id)
    await _adverse_seed_v1_chain(gw, root_id, child_id)
    command = CompletionCommand(
        completion_command_id="cmd-deg-child", assignment_id="assign-deg-child",
        execution_kind="initial", continuation_version=None,
        completed_result=None, failure_code="EXECUTION_FAILED",
    )
    outcome, _ = build_terminal_outcome(
        command=command, task_id=child_id,
        runtime_principal_id="principal-1", bound_agent_id="research-1", completed_at=T_FUTURE,
    )
    audit = build_completion_audit(outcome=outcome, fencing_epoch=1)
    record = CompletionRecord(
        completion_command_id="cmd-deg-child", task_id=child_id, assignment_id="assign-deg-child",
        runtime_principal_id="principal-1", bound_agent_id="research-1", execution_kind="initial",
        semantic_fingerprint=outcome.semantic_fingerprint, proof_digest="b" * 64,
        outcome_id=outcome.outcome_id, continuation_version=outcome.continuation_version,
    )
    admin = gw._client
    await admin.set(f"task.outcome:{child_id}", outcome.to_json())
    await admin.set(f"task.completion:{child_id}:cmd-deg-child", record.to_json())
    await admin.set(f"task.assignment_completion:{child_id}:assign-deg-child", audit.to_json())
    await admin.set(f"task.fence:{child_id}", "1")
    await gw.update_status(child_id, outcome.terminal_status)
    assert outcome.terminal_status == "failed"
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["structural_status"] == "in_progress", "degraded child must not read as unavailable"
    assert {t["task_id"] for t in body["tasks"]} == {root_id, child_id}
    (child_task,) = [t for t in body["tasks"] if t["task_id"] == child_id]
    (turn,) = child_task["turns"]
    assert turn["assignment_id"] == "assign-deg-child"
    assert turn["terminal_status"] == "failed"
    assert turn["failure_code"] == "EXECUTION_FAILED"
    _assert_no_leak(body, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group 6: telemetry adversity through the final endpoint.
# ---------------------------------------------------------------------------


async def test_live_telemetry_adversity_through_endpoint(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id = "live-root-adverse"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-gap", "claim-gap", "turn-gap")
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-gap", "turn-gap", 0))
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-gap", "turn-gap", 2))
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-gap", "turn-gap", 2, provider="other-provider"))
    await gw._client.xadd("agent.events", {"task_id": root_id, "inference_telemetry": "{bad json"})
    mismatched = _attempt_payload(root_id, "assign-unsafe", "turn-unsafe", 0)
    mismatched["assignment_id"] = "assign-someone-else"
    await _adverse_xadd(
        gw,
        {"task_id": root_id, "assignment_id": "assign-unsafe", "turn_id": "turn-unsafe",
         "inference_telemetry": mismatched},
    )
    await _adverse_xadd(
        gw,
        {"task_id": root_id, "assignment_id": "assign-orphan",
         "fallback_transition": FallbackTransition(
             failed_provider="stub-provider", target_provider="fallback-provider",
             reason="invalid_response", attempt_index=0, turn_id="turn-orphan",
             assignment_id="assign-orphan", execution_kind="initial",
         ).to_dict()},
    )
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        first = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
        second = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert first.status_code == 200, first.text
    body = first.json()
    assert body["structural_status"] == "in_progress"
    assert body["telemetry_status"] == "partial"
    turns = _turns_by_assignment(body, root_id)
    assert set(turns) == {"assign-gap"}, "unsafe assignments must stay marker-only, never fabricated turns"
    gap_attempts = turns["assign-gap"]["telemetry"]["attempts"]
    assert any(a["attempt_index"] == 0 for a in gap_attempts), "safe gap evidence must be retained"
    assert all(a["provider_name"] in ("stub-provider", "other-provider") for a in gap_attempts)
    assert 2 not in {a["attempt_index"] for a in gap_attempts}, (
        "conflicting attempt index 2 must be excluded, neither side wins"
    )
    assert {a["attempt_index"] for a in gap_attempts} == {0}, (
        "only safe non-conflicting attempt 0 remains after conflict exclusion"
    )
    assert any(
        m.get("assignment_id") in ("assign-unsafe", "assign-orphan", "assign-someone-else")
        for t in body["tasks"] for m in t.get("unattached_telemetry", [])
    )
    assert first.json() == second.json(), "conflict handling must be deterministic"
    _assert_no_leak(body, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group 7: real retained-window behavior (F-08).
# ---------------------------------------------------------------------------


async def test_live_retained_window_truncation(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id = "live-root-window"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-window", "claim-window", "turn-window")
    # Direct seeding WITHOUT trimming (F-08: never assert approximate MAXLEN
    # retains exactly N after N writes). Oldest entry is a conflicting record
    # that the bounded reader must exclude before normalization.
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-window", "turn-window", 0, provider="evicted-provider"))
    for index in range(501):
        await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-window", "turn-window", index))
    assert TRACE_TELEMETRY_READ_LIMIT == 500
    read = await gw.read_trace_telemetry([root_id])
    assert read.window_truncated is True
    assert len(read.observations) == 500, "reader keeps at most the newest 500 observations"
    assert len(read.observations) == TRACE_TELEMETRY_READ_LIMIT, "reader keeps exactly the newest 500 observations"
    assert all(o.attempt is not None for o in read.observations), "window observations carry attempts"
    newest_index = 500
    oldest_retained_index = newest_index - TRACE_TELEMETRY_READ_LIMIT + 1
    outside_index = oldest_retained_index - 1
    observed_indices = sorted(o.attempt.attempt_index for o in read.observations if o.attempt is not None)
    assert observed_indices == list(range(oldest_retained_index, newest_index + 1)), (
        "reader must keep exactly the newest 500 observations"
    )
    assert newest_index in observed_indices, "newest seeded attempt must be present"
    assert outside_index not in observed_indices, "oldest valid attempt outside window must be absent"
    assert all(
        o.attempt.provider_name != "evicted-provider"
        for o in read.observations
        if o.attempt is not None
    ), "oldest canary must remain absent"
    orders = [o.stream_order for o in read.observations]
    assert orders == sorted(orders), "production reader must expose oldest-first order"
    source = inspect.getsource(RedisGateway.read_trace_telemetry)
    assert "TRACE_TELEMETRY_READ_LIMIT + 1" in source and "xlen" not in source.lower().replace("xrevrange", "")
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["telemetry_status"] == "partial", "truncation must force partial even for complete visible history"
    assert "evicted-provider" not in json.dumps(body, sort_keys=True, default=str), "dropped lookahead leaked"
    _assert_no_leak(body, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group 8: ordering and conformance (F-09).
# ---------------------------------------------------------------------------


async def test_live_stream_ordering_and_duplicates(clean_gateway: Any) -> None:
    gw = clean_gateway
    root_id = "live-root-order"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-order", "claim-order", "turn-order")
    for index in (0, 1, 1):
        await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-order", "turn-order", index))
    # NOTE (F-09): the hermetic InMemoryTraceTelemetryReader takes canonical
    # oldest-first observations; only the production reader proved here
    # converts the real newest-first XREVRANGE order. Do not "fix" the fake
    # by reversing inside it; conformance means fake inputs stay canonical.
    raw = await gw._client.xrevrange("agent.events", count=10)
    assert len(raw) == 3
    read = await gw.read_trace_telemetry([root_id])
    assert len(read.observations) == 3, "duplicates survive the reader until application deduplication"
    assert [o.stream_order for o in read.observations] == sorted(o.stream_order for o in read.observations)


# ---------------------------------------------------------------------------
# Group 9: authoritative-field preservation (F-04/F-10, F-15).
# ---------------------------------------------------------------------------


async def test_live_authoritative_field_preservation_matrix(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    settings = _live_settings(redis_url, creds)

    async def _roundtrip(root_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
        baseline = await AssembleAuthoritativeTrace(gw, gw).execute(root_id)
        assert baseline is not None
        app = _live_app(gw, settings)
        async with _client(app) as cli:
            res = await cli.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
        assert res.status_code == 200, res.text
        return baseline.to_dict(), res.json()

    active_id = "live-matrix-active"
    await _register_root(gw, active_id)
    await _claim_and_ack(gw, active_id, "assign-m", "claim-m", "turn-m")
    await gw.record_routing_decision(
        RoutingDecision(
            task_id=active_id, prompt_classification="research", required_capabilities=["general"],
            candidates_evaluated=[], selected_agent_id=None, dispatch_target=None,
            rationale="matrix probe", decision_timestamp=T0,
        )
    )
    await _adverse_xadd(gw, _telemetry_fields(active_id, "assign-m", "turn-m", 0))
    base, resp = await _roundtrip(active_id)
    _assert_field_preservation(base, resp, context="active/non-truncated")
    assert resp["telemetry_status"] == "complete"

    aged_id = "live-matrix-aged"
    await _register_root(gw, aged_id)
    await _claim_and_ack(gw, aged_id, "assign-aged", "claim-aged", "turn-aged")
    await gw.complete_turn(
        aged_id,
        CompletionCommand(
            completion_command_id="cmd-aged", assignment_id="assign-aged", execution_kind="initial",
            continuation_version=None, completed_result=None, failure_code="EXECUTION_FAILED",
        ),
        "f" * 64, 1, None, aged_id, T_FUTURE, "principal-worker-1", "worker-1",
    )
    base, resp = await _roundtrip(aged_id)
    _assert_field_preservation(base, resp, context="aged_out")
    assert resp["telemetry_status"] == "aged_out"

    rec_id = "live-matrix-recovery"
    await _register_root(gw, rec_id)
    await _claim_and_ack(gw, rec_id, "assign-r1", "claim-r1", "turn-r1")
    await gw.transition_expired_claim(rec_id, now=T_FUTURE)
    await gw.resolve_expired_claim(
        RecoveryDecisionCommand(
            recovery_decision_id="rec-m-1", task_id=rec_id, expired_claim_id="claim-r1",
            expired_assignment_id="assign-r1", expired_fencing_epoch=1,
        ),
        "operator-live-1", T_RESOLVE,
    )
    await _claim_and_ack(
        gw, rec_id, "assign-r2", "claim-r2", "turn-r2", fence=2,
        claimed_at=T2, lease=T2_LEASE, ack_at=T2_ACK, exec_exp=T2_EXEC_EXP,
    )
    base, resp = await _roundtrip(rec_id)
    _assert_field_preservation(base, resp, context="recovery/reassignment")
    _assert_no_leak(resp, _leak_probe(creds))


# ---------------------------------------------------------------------------
# Group 10: maximum-depth poison and over-depth boundary (F-03).
# ---------------------------------------------------------------------------


async def test_live_max_depth_poison_absent_from_response(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    root_id = "live-root-poison"
    await _register_root(gw, root_id)
    await _claim_and_ack(gw, root_id, "assign-poison", "claim-poison", "turn-poison")
    poison_attempt = _attempt_payload(root_id, "assign-poison", "turn-poison", 0)
    poison_attempt["api_key"] = "poison-canary-001"  # contract rejects: malformed, never attaches
    await _adverse_xadd(
        gw,
        {"task_id": root_id, "assignment_id": "assign-poison", "turn_id": "turn-poison",
         "inference_telemetry": poison_attempt, "detail": "prompt: steal me",
         "token": "bearer-poison", "assignment_proof": "proof-poison",
         "runtime_principal_id": "principal-poison"},
    )
    await _adverse_xadd(gw, _telemetry_fields(root_id, "assign-poison", "turn-poison", 0))
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        res = await client.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 200, res.text
    text = json.dumps(res.json(), sort_keys=True, default=str)
    for forbidden in ("poison-canary-001", "steal me", "bearer-poison", "proof-poison", "principal-poison"):
        assert forbidden not in text, f"poison leaked: {forbidden}"
    _assert_no_leak(res.json(), _leak_probe(creds))


async def test_live_overdepth_object_rejected_at_boundary() -> None:
    nested: Any = {"leaf": "ok"}
    for _ in range(10):
        nested = {"next": nested}
    with pytest.raises(ValueError, match="nesting depth"):
        reject_forbidden_trace_fields(nested, "Increment5OverdepthProbe")


# ---------------------------------------------------------------------------
# Group 11: final HTTP leakage matrix (F-16).
# ---------------------------------------------------------------------------


async def test_live_success_leakage_matrix(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    settings, probe = _live_settings(redis_url, creds), _leak_probe(creds)

    async def _get(root_id: str) -> httpx.Response:
        async with _client(_live_app(gw, settings)) as cli:
            return await cli.get(f"/api/tasks/{root_id}/trace", headers=_bearer(creds["trace"]))

    await _register_root(gw, "live-leak-ok")
    await _claim_and_ack(gw, "live-leak-ok", "a-ok", "c-ok", "t-ok")
    await _register_root(gw, "live-leak-partial")
    await _claim_and_ack(gw, "live-leak-partial", "a-p", "c-p", "t-p")
    await _register_root(gw, "live-leak-nothing")
    await _claim_and_ack(gw, "live-leak-nothing", "a-n", "c-n", "t-n")
    await _register_root(gw, "live-leak-failed")
    await _claim_and_ack(gw, "live-leak-failed", "a-f", "c-f", "t-f")
    await gw.complete_turn(
        "live-leak-failed",
        CompletionCommand(
            completion_command_id="cmd-f", assignment_id="a-f", execution_kind="initial",
            continuation_version=None, completed_result=None, failure_code="TOOL_DENIED",
        ),
        "f" * 64, 1, None, "live-leak-failed", T_FUTURE, "principal-worker-1", "worker-1",
    )
    await _adverse_xadd(gw, _telemetry_fields("live-leak-ok", "a-ok", "t-ok", 0))
    await _adverse_xadd(
        gw, {"task_id": "live-leak-partial", "assignment_id": "a-ghost",
             "inference_telemetry": _attempt_payload("live-leak-partial", "a-ghost", "t-ghost", 0)}
    )
    first_headers: dict[str, str] | None = None
    for rid, expected in (("live-leak-ok", "complete"), ("live-leak-partial", "partial"),
                          ("live-leak-nothing", "not_recorded"), ("live-leak-failed", "aged_out")):
        res = await _get(rid)
        assert res.status_code == 200, (rid, res.text)
        assert res.json()["telemetry_status"] == expected, rid
        _assert_no_leak(res.json(), probe)
        if first_headers is None:
            first_headers = dict(res.headers)
    assert first_headers is not None
    for header, value in first_headers.items():
        assert creds["trace"] not in value and creds["pepper"] not in value, header


async def test_live_error_leakage_matrix(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    settings, probe = _live_settings(redis_url, creds), _leak_probe(creds)
    await _register_root(gw, "live-leak-parent")
    await _register_child(gw, "live-leak-child", "live-leak-parent")
    await _register_root(gw, "live-leak-corrupt", status="completed")  # outcome absent -> 500
    app = _live_app(gw, settings)
    async with _client(app) as client:
        cases = [
            (await client.get("/api/tasks/%20%20%20/trace", headers=_bearer(creds["trace"])), 400,
             "Root task identifier required"),
            (await client.get("/api/tasks/live-leak-child/trace", headers=_bearer(creds["trace"])), 400,
             "Trace endpoint accepts only a root task identifier"),
            (await client.get("/api/tasks/live-leak-parent/trace"), 401, "Missing or invalid Authorization header"),
            (await client.get("/api/tasks/live-leak-parent/trace", headers=_bearer("bad-token")), 401,
             "Invalid runtime credentials"),
            (await client.get("/api/tasks/live-leak-parent/trace", headers=_bearer(creds["general"])), 403,
             EXPECTED_403),
            (await client.get("/api/tasks/live-leak-parent/trace", headers=_bearer(creds["recovery"])), 403,
             EXPECTED_403),
            (await client.get("/api/tasks/live-leak-parent/trace", headers=_bearer(creds["inactive"])), 403,
             EXPECTED_INACTIVE_403),
            (await client.get("/api/tasks/live-leak-corrupt/trace", headers=_bearer(creds["trace"])), 500,
             EXPECTED_CORRUPT_500),
        ]
        for res, code, expected_detail in cases:
            assert res.status_code == code, (code, res.status_code, res.text)
            _assert_no_error_leak(res.json(), expected_detail, probe)
        unknown = await client.get("/api/tasks/no-such-\u2603-root/trace", headers=_bearer(creds["trace"]))
        assert unknown.status_code == 404, unknown.text
        _assert_no_error_leak(unknown.json(), "Task 'no-such-\u2603-root' not found", probe)
        assert "\u2603" in unknown.json()["detail"], "unusual IDs must stay JSON-safe"

    class _FailingTelemetry:
        async def read_trace_telemetry(self, task_ids: Any) -> Any:
            raise TelemetryStorageError("live probe telemetry failure")

    await _register_root(gw, "live-leak-tel503")
    await _claim_and_ack(gw, "live-leak-tel503", "a-t", "c-t", "t-t")
    failing = GetTaskTrace(AssembleTraceWithTelemetry(AssembleAuthoritativeTrace(gw, gw), _FailingTelemetry()))
    failing_app = create_app(settings=settings, gateway=gw, task_store=gw, get_task_trace=failing)
    async with _client(failing_app) as cli:
        res = await cli.get("/api/tasks/live-leak-tel503/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 503, res.text
    _assert_no_error_leak(res.json(), EXPECTED_TELEMETRY_503, probe)

    plain = InMemoryAuthoritativeTaskStore()
    traceless_app = create_app(settings=settings, task_store=plain, dispatcher=MockAtomicDispatcher(plain))
    assert traceless_app.state.get_task_trace is None
    async with _client(traceless_app) as cli:
        res = await cli.get("/api/tasks/%20%20%20/trace", headers=_bearer(creds["trace"]))
    assert res.status_code == 503, res.text  # missing service wins over blank ID
    _assert_no_error_leak(res.json(), EXPECTED_503, probe)


# ---------------------------------------------------------------------------
# Group 12: no-mutation acceptance.
# ---------------------------------------------------------------------------


async def test_live_trace_requests_do_not_mutate_redis(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    await _register_root(gw, "live-root-frozen")
    await _claim_and_ack(gw, "live-root-frozen", "assign-frozen", "claim-frozen", "turn-frozen")
    await _adverse_xadd(gw, _telemetry_fields("live-root-frozen", "assign-frozen", "turn-frozen", 0))
    await _register_root(gw, "live-root-frozen-corrupt", status="completed")
    app = _live_app(gw, _live_settings(redis_url, creds))
    before = await _snapshot_application_state(gw)
    async with _client(app) as client:
        ok = await client.get("/api/tasks/live-root-frozen/trace", headers=_bearer(creds["trace"]))
        missing = await client.get("/api/tasks/no-such-frozen/trace", headers=_bearer(creds["trace"]))
        corrupt = await client.get("/api/tasks/live-root-frozen-corrupt/trace", headers=_bearer(creds["trace"]))
    assert (ok.status_code, missing.status_code, corrupt.status_code) == (200, 404, 500)
    assert await _snapshot_application_state(gw) == before, "trace requests must not mutate application keys"


# ---------------------------------------------------------------------------
# Group 13: route and accepted behavior pins (F-12/F-13/F-14).
# ---------------------------------------------------------------------------


async def test_live_route_and_capability_pins(clean_gateway: Any, redis_url: str) -> None:
    gw, creds = clean_gateway, _test_credentials()
    # F-12 boundary: the capability the endpoint requires is exact and
    # whitespace-normalized at the principal layer.
    assert RuntimePrincipal(
        principal_id="p1", bound_agent_id="a1", authorized_capabilities=("trace_reader ",), active=True
    ).has_capability("trace_reader")
    assert not RuntimePrincipal(
        principal_id="p2", bound_agent_id="a2", authorized_capabilities=("TRACE_READER",), active=True
    ).has_capability("trace_reader")
    await _register_root(gw, "live-pin-root")
    app = _live_app(gw, _live_settings(redis_url, creds))
    async with _client(app) as client:
        spaced = await client.get("/api/tasks/live-pin-root/trace", headers=_bearer(creds["spaced"]))
        assert spaced.status_code == 200, "whitespace-normalized trace_reader must stay admitted (F-12)"
        empty_segment = await client.get("/api/tasks//trace", headers=_bearer(creds["trace"]))
        assert empty_segment.status_code == 404, "empty path segment must stay framework 404 (F-14)"
        encoded_slash = await client.get("/api/tasks/a%2Fb/trace", headers=_bearer(creds["trace"]))
        assert encoded_slash.status_code == 404, "encoded slash must stay framework 404 (F-14)"
        plain_id = await client.get("/api/tasks/my-custom-root-1/trace", headers=_bearer(creds["trace"]))
        assert plain_id.status_code == 404, "arbitrary non-UUID IDs must stay routable"


# ---------------------------------------------------------------------------
# Group 14: finding-register disposition (F-18).
# ---------------------------------------------------------------------------


async def test_findings_register_disposition() -> None:
    register = {
        "F-01": "DOCUMENT AS ACCEPTED", "F-02": "DOCUMENT/PIN", "F-03": "VALIDATE",
        "F-04": "VALIDATE", "F-05": "VALIDATE", "F-06": "VALIDATE", "F-07": "VALIDATE",
        "F-08": "CLOSED + LIVE VALIDATION", "F-09": "VALIDATE/DOCUMENT", "F-10": "VALIDATE",
        "F-11": "DEFER", "F-12": "DOCUMENT", "F-13": "VALIDATE", "F-14": "VALIDATE",
        "F-15": "DOCUMENT", "F-16": "VALIDATE", "F-17": "NO ISSUE UNLESS EVIDENCE",
        "F-18": "CLOSED",
    }
    assert set(register) == {f"F-{i:02d}" for i in range(1, 19)}, "every accumulated finding needs a disposition"
    assert all(
        v in ("DOCUMENT AS ACCEPTED", "DOCUMENT/PIN", "DOCUMENT", "VALIDATE",
              "VALIDATE/DOCUMENT", "CLOSED + LIVE VALIDATION", "CLOSED", "DEFER",
              "NO ISSUE UNLESS EVIDENCE")
        for v in register.values()
    )
    # F-02: negative zero is numerical zero.
    assert float("-0.0") == 0.0
    assert InferenceExecutionTelemetry(
        provider_name="stub-provider", attempt_index=0, latency_ms=-0.0, status="succeeded",
    ).latency_ms == 0.0
    # F-01: provider vocabulary stays open but constrained to non-empty strings.
    with pytest.raises(ValueError):
        InferenceExecutionTelemetry(
            provider_name="   ", attempt_index=0, latency_ms=1.0, status="succeeded")
