"""Focused tests for Issue #36 Increment 2: authoritative trace assembler.

Covers the inert application-layer assembler only: bounded root
traversal, result/failure boundary, first-read evidence discipline,
recovery count/byte enforcement, delegation/yield/cancellation
validation, turn reconstruction, structural/telemetry status, final
reread with ABA detection, and the privacy boundary. Adds no route,
authorization wiring, UI, telemetry, writer, store, index, or
Increment 3 behavior.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
from agent_contracts import (
    MAX_RECOVERY_DECISION_RECORD_BYTES,
    MAX_RECOVERY_TRACE_BYTES,
    MAX_RECOVERY_TRACE_DECISIONS,
    RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
    TRACE_RESPONSE_ALLOWLIST,
    AcceptedDelegationWave,
    ActiveClaim,
    AssignmentCompletionRecord,
    AssignmentYieldRecord,
    ClaimExpiryRecord,
    CompletionCommand,
    CompletionRecord,
    DelegationGrant,
    DelegationGrantV2,
    DelegationProposalRecord,
    DelegationWaveProposalRecord,
    RecoveryDecisionRecord,
    ResolvedDelegationWave,
    RoutingDecision,
    TaskContinuation,
    TaskContinuationV2,
    TaskResult,
    TerminalOutcome,
    WaveCancellationRecord,
    WaveDeadlineDerivation,
    WaveYieldRecord,
    build_claim_timed_out_terminal_outcome,
    build_completion_audit,
    build_terminal_outcome,
    check_no_credential_bearing_keys,
    compute_recovery_decision_fingerprint,
    compute_wave_cancellation_fingerprint,
    normalize_canonical_utc_timestamp,
    reject_forbidden_trace_fields,
)
from orchestrator.application.trace_assembly import (
    AssembleAuthoritativeTrace,
    TraceNotRootError,
)
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

pytestmark = pytest.mark.anyio

TS = "2026-11-30T10:00:00Z"
TS_LATER = "2026-11-30T10:05:00Z"


def _shift(offset_seconds: int) -> str:
    base = datetime(2026, 11, 30, 10, 5, 0, tzinfo=UTC)
    return normalize_canonical_utc_timestamp(
        (base + timedelta(seconds=offset_seconds)).isoformat()
    )


def _seed_task(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    *,
    root_id: str | None = None,
    parent_id: str | None = None,
    status: str = "pending",
) -> None:
    root = root_id if root_id is not None else task_id
    store.lineages[task_id] = TaskLineage(
        task_id=task_id, root_task_id=root, parent_task_id=parent_id
    )
    store.statuses[task_id] = status


def _seed_root(store: InMemoryAuthoritativeTaskStore, task_id: str, status: str = "pending") -> None:
    _seed_task(store, task_id, status=status)


def _seed_child(
    store: InMemoryAuthoritativeTaskStore,
    parent_id: str,
    child_id: str,
    status: str = "pending",
) -> None:
    _seed_task(store, child_id, root_id=parent_id, parent_id=parent_id, status=status)
    store.children.setdefault(parent_id, set()).add(child_id)


def _seed_claim(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    *,
    assignment_id: str = "assign-1",
    claim_id: str = "claim-1",
    fencing_epoch: int = 1,
    turn_id: str = "turn-1",
    execution_kind: str = "initial",
    bound_agent_id: str = "research-1",
    continuation_version: int | None = None,
    status: str = "working",
) -> ActiveClaim:
    claim = ActiveClaim(
        task_id=task_id,
        assignment_id=assignment_id,
        claim_id=claim_id,
        root_task_id=store.lineages[task_id].root_task_id,
        turn_id=turn_id,
        runtime_principal_id="principal-1",
        bound_agent_id=bound_agent_id,
        assigned_capability="research",
        execution_kind=execution_kind,
        fencing_epoch=fencing_epoch,
        proof_digest="a" * 64,
        request_id="req-1",
        claimed_at=TS,
        delivery_expires_at=TS_LATER,
        state="acknowledged",
        acknowledged_at=TS,
        execution_expires_at=TS_LATER,
        continuation_version=continuation_version,
    )
    store.claims[task_id] = claim
    store.fences[task_id] = fencing_epoch
    store.statuses[task_id] = status
    return claim


def _seed_completion(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    *,
    assignment_id: str = "assign-1",
    command_id: str = "cmd-1",
    execution_kind: str = "initial",
    fencing_epoch: int = 1,
    terminal: str = "completed",
    failure_code: str | None = None,
) -> TerminalOutcome:
    if terminal == "completed":
        result = TaskResult(task_id=task_id, output="done")
        command = CompletionCommand(
            completion_command_id=command_id,
            assignment_id=assignment_id,
            execution_kind=execution_kind,
            completed_result=result,
        )
    else:
        command = CompletionCommand(
            completion_command_id=command_id,
            assignment_id=assignment_id,
            execution_kind=execution_kind,
            failure_code=failure_code or "EXECUTION_FAILED",
        )
    outcome, _ = build_terminal_outcome(
        command=command,
        task_id=task_id,
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        completed_at=TS_LATER,
    )
    audit = build_completion_audit(outcome=outcome, fencing_epoch=fencing_epoch)
    record = CompletionRecord(
        completion_command_id=command_id,
        task_id=task_id,
        assignment_id=assignment_id,
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        execution_kind=execution_kind,
        semantic_fingerprint=outcome.semantic_fingerprint,
        proof_digest="b" * 64,
        outcome_id=outcome.outcome_id,
        continuation_version=outcome.continuation_version,
    )
    store.terminal_outcomes[task_id] = outcome
    store.completion_records[(task_id, command_id)] = record
    store.assignment_completions[(task_id, assignment_id)] = audit
    store.statuses[task_id] = outcome.terminal_status
    store.fences[task_id] = fencing_epoch
    store.claims.pop(task_id, None)
    return outcome


def _seed_routing(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    *,
    selected: str | None = "research-1",
    target: str | None = "agent.hints.research",
) -> RoutingDecision:
    routing = RoutingDecision(
        task_id=task_id,
        prompt_classification="research",
        required_capabilities=["research"],
        candidates_evaluated=[],
        selected_agent_id=selected,
        dispatch_target=target,
        rationale="selected executor",
        decision_timestamp=TS,
    )
    store.routing_decisions[task_id] = routing
    return routing


def _deadline_derivation(child_count: int = 2) -> WaveDeadlineDerivation:
    from agent_contracts.delegation_wave import (
        compute_expected_wave_duration_seconds,
    )

    duration = compute_expected_wave_duration_seconds(
        work_complexity="low",
        uncertainty_level="low",
        required_child_count=child_count,
        planned_parallelism=1,
        min_duration_seconds=60,
        max_duration_seconds=3600,
    )
    accepted = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    deadline = normalize_canonical_utc_timestamp(
        (accepted + timedelta(seconds=duration)).isoformat()
    )
    return WaveDeadlineDerivation(
        policy_id="deterministic_bounded_baseline_v1",
        policy_version=1,
        work_complexity="low",
        uncertainty_level="low",
        required_child_count=child_count,
        planned_parallelism=1,
        min_duration_seconds=60,
        max_duration_seconds=3600,
        accepted_at=TS,
        derived_duration_seconds=duration,
        wave_deadline=deadline,
    )


def _seed_v1_delegation(
    store: InMemoryAuthoritativeTaskStore,
    parent_id: str,
    child_id: str,
    *,
    grant_id: str = "grant-1",
    assignment_id: str = "assign-delegate",
    proposal_id: str = "prop-1",
    decision_id: str = "dec-1",
) -> None:
    store.consumed_grants.setdefault(parent_id, set()).add(grant_id)
    store.delegation_decisions.setdefault(parent_id, set()).add(decision_id)
    store.consumed_waves.setdefault(parent_id, set()).add("1")
    store.authority_grants[(parent_id, grant_id)] = DelegationGrant(
        grant_id=grant_id,
        root_task_id=parent_id,
        issued_to_assignment_id=assignment_id,
        issued_to_principal_id="principal-1",
        fencing_epoch=1,
        turn_id="turn-delegate",
        issued_at=TS,
    )
    store.yield_records[(parent_id, assignment_id)] = AssignmentYieldRecord(
        assignment_id=assignment_id,
        parent_task_id=parent_id,
        principal_id="principal-1",
        proposal_id=proposal_id,
        child_task_id=child_id,
        delegation_decision_id=decision_id,
        yielded_at=TS,
    )
    store.proposals[(parent_id, proposal_id)] = DelegationProposalRecord(
        parent_task_id=parent_id,
        proposal_id=proposal_id,
        child_task_id=child_id,
        delegation_decision_id=decision_id,
        assignment_id=assignment_id,
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        proof_digest="c" * 64,
        proposal_fingerprint="d" * 64,
        delegation_grant_id=grant_id,
        child_claim_deadline=TS_LATER,
        accepted_at=TS,
    )
    store.continuations[(parent_id, 1)] = TaskContinuation(
        parent_task_id=parent_id,
        child_task_id=child_id,
        created_at=TS,
        updated_at=TS,
        continuation_version=1,
    )
    store.latest_continuation[parent_id] = 1
    store.claims.pop(parent_id, None)
    store.statuses[parent_id] = "waiting_for_children"


def _seed_v2_delegation(
    store: InMemoryAuthoritativeTaskStore,
    parent_id: str,
    child_ids: tuple[str, ...],
    *,
    grant_id: str = "grant-w1",
    assignment_id: str = "assign-wave",
    proposal_id: str = "prop-w1",
    decision_id: str = "dec-w1",
    wave_id: str = "wave-1",
) -> None:
    store.consumed_grants.setdefault(parent_id, set()).add(grant_id)
    store.delegation_decisions.setdefault(parent_id, set()).add(decision_id)
    store.consumed_waves.setdefault(parent_id, set()).add("1")
    store.authority_grants[(parent_id, grant_id)] = DelegationGrantV2(
        grant_id=grant_id,
        root_task_id=parent_id,
        issued_to_assignment_id=assignment_id,
        issued_to_principal_id="principal-1",
        fencing_epoch=1,
        turn_id="turn-wave",
        issued_at=TS,
        max_children=len(child_ids),
    )
    store.yield_records[(parent_id, assignment_id)] = WaveYieldRecord(
        assignment_id=assignment_id,
        parent_task_id=parent_id,
        principal_id="principal-1",
        proposal_id=proposal_id,
        wave_id=wave_id,
        required_child_task_ids=child_ids,
        delegation_decision_id=decision_id,
        yielded_at=TS,
    )
    store.wave_proposals[(parent_id, proposal_id)] = DelegationWaveProposalRecord(
        parent_task_id=parent_id,
        proposal_id=proposal_id,
        wave_id=wave_id,
        delegation_decision_id=decision_id,
        assignment_id=assignment_id,
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        fencing_epoch=1,
        proof_digest="e" * 64,
        proposal_fingerprint="f" * 64,
        delegation_grant_id=grant_id,
        required_child_task_ids=child_ids,
        barrier_policy="WAIT_ALL",
        accepted_at=TS,
        wave_deadline=TS_LATER,
        child_claim_deadline=TS_LATER,
    )
    store.continuations[(parent_id, 2)] = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=child_ids,
        created_at=TS,
        updated_at=TS,
        continuation_version=2,
    )
    store.latest_continuation[parent_id] = 2
    store.accepted_waves[(parent_id, wave_id)] = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=child_ids,
        barrier_policy="WAIT_ALL",
        deadline_derivation=_deadline_derivation(len(child_ids)),
        accepted_at=TS,
    )
    store.claims.pop(parent_id, None)
    store.statuses[parent_id] = "waiting_for_children"


def _resolve_wave(
    store: InMemoryAuthoritativeTaskStore,
    parent_id: str,
    wave_id: str,
    resolution: str,
    child_statuses: dict[str, str | None],
) -> ResolvedDelegationWave:
    accepted = store.accepted_waves[(parent_id, wave_id)]
    entries: dict[str, dict[str, Any]] = {}
    residual_ids: list[str] = []
    completed_count = 0
    terminal_count = 0
    for child_id, status in child_statuses.items():
        if status in ("completed", "failed", "claim_timed_out"):
            outcome = store.terminal_outcomes[child_id]
            assert outcome.terminal_status == status
            entries[child_id] = {
                "outcome_id": outcome.outcome_id,
                "status": status,
            }
            terminal_count += 1
            if status == "completed":
                completed_count += 1
        else:
            assert status == "ended / barrier_resolved"
            entries[child_id] = {"outcome_id": None, "status": status}
            residual_ids.append(child_id)
    derivation = accepted.deadline_derivation
    triggering_child: str | None = None
    if resolution in ("SATISFIED", "UNSATISFIABLE"):
        for child_id, status in child_statuses.items():
            if status in ("completed", "failed", "claim_timed_out"):
                triggering_child = child_id
                break
        assert triggering_child is not None
    resolved = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=tuple(sorted(child_statuses)),
        accepted_at=accepted.accepted_at,
        accepted_wave_fingerprint=accepted.semantic_fingerprint(),
        resolution=resolution,
        resolved_at=TS_LATER,
        barrier_policy="WAIT_ALL",
        completed_count=completed_count,
        terminal_count=terminal_count,
        unresolved_count=len(residual_ids),
        child_outcomes=entries,
        residual_child_task_ids=tuple(sorted(residual_ids)),
        triggering_child_task_id=triggering_child,
        triggering_assignment_id=None,
        triggering_fencing_epoch=None,
        wave_deadline=derivation.wave_deadline,
        deadline_policy_id=derivation.policy_id,
        deadline_policy_version=derivation.policy_version,
    )
    store.resolved_waves[(parent_id, wave_id)] = resolved
    continuation = store.continuations.get((parent_id, 2))
    assert isinstance(continuation, TaskContinuationV2)
    if resolution == "CANCELLED":
        store.continuations[(parent_id, 2)] = TaskContinuationV2(
            parent_task_id=parent_id,
            wave_id=wave_id,
            required_child_task_ids=tuple(sorted(child_statuses)),
            created_at=TS,
            updated_at=TS_LATER,
            continuation_version=2,
            state="closed",
            wave_resolution=None,
        )
        store.statuses[parent_id] = "cancelled"
    else:
        store.continuations[(parent_id, 2)] = TaskContinuationV2(
            parent_task_id=parent_id,
            wave_id=wave_id,
            required_child_task_ids=tuple(sorted(child_statuses)),
            created_at=TS,
            updated_at=TS_LATER,
            continuation_version=2,
            state="released",
            wave_resolution=resolution,
        )
        store.statuses[parent_id] = "resumable"
    return resolved


def _seed_expiry(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    *,
    claim_id: str = "claim-exp",
    assignment_id: str = "assign-exp",
    epoch: int = 1,
    execution_kind: str = "initial",
    prior: str = "pending",
) -> ClaimExpiryRecord:
    record = ClaimExpiryRecord(
        task_id=task_id,
        claim_id=claim_id,
        assignment_id=assignment_id,
        principal_id="principal-1",
        bound_agent_id="research-1",
        execution_kind=execution_kind,
        expired_fencing_epoch=epoch,
        acknowledged_at=TS,
        execution_expires_at=TS,
        expired_at=TS_LATER,
        prior_claimable_status=prior,
    )
    store.claim_expiries[task_id] = record
    store.claims.pop(task_id, None)
    return record


def _seed_recovery(
    store: InMemoryAuthoritativeTaskStore,
    task_id: str,
    decision_id: str,
    *,
    claim_id: str = "claim-exp",
    assignment_id: str = "assign-exp",
    epoch: int = 1,
    restored: str = "pending",
) -> RecoveryDecisionRecord:
    fingerprint = compute_recovery_decision_fingerprint(
        task_id=task_id,
        expired_claim_id=claim_id,
        expired_assignment_id=assignment_id,
        expired_fencing_epoch=epoch,
        disposition="restore_claimable",
    )
    record = RecoveryDecisionRecord(
        recovery_decision_id=decision_id,
        task_id=task_id,
        expired_claim_id=claim_id,
        expired_assignment_id=assignment_id,
        expired_fencing_epoch=epoch,
        disposition="restore_claimable",
        semantic_fingerprint=fingerprint,
        prior_status="recovery_required",
        restored_status=restored,
        operator_principal_id="operator-1",
        resolved_at=TS_LATER,
    )
    store.recovery_decisions[(task_id, decision_id)] = record
    store.recovery_index.setdefault(task_id, set()).add(decision_id)
    return record


def _assemble(store: InMemoryAuthoritativeTaskStore, root_id: str):
    return AssembleAuthoritativeTrace(store, store).execute(root_id)


# --- Traversal and root identity (requirements 1-12) ---


async def test_unknown_root_returns_none() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await _assemble(store, "no-such-task") is None


async def test_supplied_child_rejected_as_non_root() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    with pytest.raises(TraceNotRootError):
        await _assemble(store, "child-1")


async def test_empty_root_id_rejected() -> None:
    store = InMemoryAuthoritativeTaskStore()
    with pytest.raises(ValueError):
        await _assemble(store, "   ")


async def test_root_lineage_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    # A lineage record stored under one key but bound to another task is
    # corrupt authoritative state (not a non-root task).
    store.lineages["root-1"] = TaskLineage(
        task_id="ghost", root_task_id="ghost", parent_task_id=None
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_valid_root_with_no_children_is_in_progress() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    assert projection.telemetry_status == "not_recorded"
    assert projection.root_task_id == "root-1"
    assert len(projection.tasks) == 1
    assert projection.tasks[0].turns == ()


async def test_valid_root_with_one_completed_child_v1() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_complete_v1(store)
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"
    assert [task.task_id for task in projection.tasks] == ["root-1", "child-1"]
    assert projection.tasks[0].child_task_ids == ("child-1",)
    assert projection.tasks[1].child_task_ids == ()


async def test_valid_bounded_multi_child_single_wave() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    assert [task.task_id for task in projection.tasks] == [
        "root-1",
        "child-1",
        "child-2",
    ]


async def test_traversal_stops_at_depth_1() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    # A grandchild membership list under a traced child violates the
    # accepted one-wave depth-1 policy, and only the membership list is
    # ever read to detect it.
    store.children.setdefault("child-1", set()).add("grandchild-1")
    with pytest.raises(CorruptAuthoritativeRecordError, match="depth 1"):
        await _assemble(store, "root-1")


async def test_child_root_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    store.lineages["child-1"] = TaskLineage(
        task_id="child-1", root_task_id="other-root", parent_task_id="root-1"
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_child_parent_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    store.lineages["child-1"] = TaskLineage(
        task_id="child-1", root_task_id="root-1", parent_task_id="other-parent"
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_missing_child_lineage_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    store.children.setdefault("root-1", set()).add("ghost-1")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


def _seed_complete_v1(store: InMemoryAuthoritativeTaskStore) -> None:
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    store.statuses["root-1"] = "completed"
    _seed_completion(store, "root-1", assignment_id="assign-root")


async def test_changed_membership_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_complete_v1(store)
    calls = {"count": 0}
    real_children = store.get_children

    async def flapping_children(parent_task_id: str):
        if parent_task_id == "root-1":
            calls["count"] += 1
            if calls["count"] > 1:
                return ["child-1", "child-2"]
        return await real_children(parent_task_id)

    store.get_children = flapping_children  # type: ignore[method-assign]
    # Membership changes between first read and final reread within one
    # execute(): the reread observes the new member and fails closed with
    # no projection. The call count proves the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")
    assert calls["count"] >= 2


async def test_changed_lineage_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_complete_v1(store)
    calls: dict[str, int] = {}
    real_lineage = store.get_lineage

    async def flapping_lineage(task_id: str):
        calls[task_id] = calls.get(task_id, 0) + 1
        found = await real_lineage(task_id)
        if task_id == "child-1" and calls[task_id] > 1:
            return TaskLineage(
                task_id="child-1",
                root_task_id="root-1",
                parent_task_id="intruder",
            )
        return found

    store.get_lineage = flapping_lineage  # type: ignore[method-assign]
    # Lineage changes between first read and final reread within one
    # execute(): the reread observes the tampered parent and fails closed
    # with no projection. Per-task counts prove the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")
    assert calls.get("child-1", 0) >= 2


# --- Status and active execution (requirements 13-20) ---


async def test_valid_in_progress_root_with_active_claim() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    _seed_routing(store, "root-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (task,) = projection.tasks
    (turn,) = task.turns
    assert turn.assignment_id == "assign-1"
    assert turn.turn_id == "turn-1"
    assert turn.claim_id == "claim-1"
    assert turn.fencing_epoch == 1
    assert turn.execution_kind == "initial"
    assert turn.bound_agent_id == "research-1"
    assert task.routing is not None
    assert task.routing.prompt_classification == "research"


async def test_active_claim_fence_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    store.fences["root-1"] = 2
    with pytest.raises(CorruptAuthoritativeRecordError, match="fencing"):
        await _assemble(store, "root-1")


async def test_active_claim_with_terminal_outcome_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    outcome = _seed_completion(store, "root-1")
    assert outcome is not None
    # Reintroduce a claim alongside the canonical outcome: the completion
    # path retires the claim atomically, so coexistence is corruption.
    _seed_claim(store, "root-1", assignment_id="assign-2", claim_id="claim-2")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_status_change_during_assembly_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    calls = {"count": 0}
    real_status = store.get_stored_status

    async def flapping_status(task_id: str):
        if task_id == "root-1":
            calls["count"] += 1
            if calls["count"] > 1:
                return "completed"
        return await real_status(task_id)

    store.get_stored_status = flapping_status  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


async def test_claim_appears_during_assembly_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    calls = {"count": 0}
    real_claim = store.get_active_claim

    async def appearing_claim(task_id: str):
        calls["count"] += 1
        if calls["count"] > 1:
            return await real_claim(task_id) or _phantom_claim(task_id)
        return await real_claim(task_id)

    store.get_active_claim = appearing_claim  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


def _phantom_claim(task_id: str) -> ActiveClaim:
    return ActiveClaim(
        task_id=task_id,
        assignment_id="assign-late",
        claim_id="claim-late",
        root_task_id=task_id,
        turn_id="turn-late",
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        assigned_capability="research",
        execution_kind="initial",
        fencing_epoch=1,
        proof_digest="a" * 64,
        request_id="req-late",
        claimed_at=TS,
        delivery_expires_at=TS_LATER,
        state="acknowledged",
        acknowledged_at=TS,
        execution_expires_at=TS_LATER,
    )


async def test_claim_disappears_during_assembly_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    calls = {"count": 0}
    real_claim = store.get_active_claim

    async def vanishing_claim(task_id: str):
        calls["count"] += 1
        if calls["count"] > 1:
            return None
        return await real_claim(task_id)

    store.get_active_claim = vanishing_claim  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


async def test_fence_change_during_assembly_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    calls = {"count": 0}
    real_fence = store.get_optional_fence

    async def flapping_fence(task_id: str):
        calls["count"] += 1
        if calls["count"] > 1:
            return 9
        return await real_fence(task_id)

    store.get_optional_fence = flapping_fence  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


# --- Delegation and waves (requirements 21-33) ---


async def test_valid_v1_delegation_chain_projects_turn() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (turn,) = projection.tasks[0].turns
    assert turn.assignment_id == "assign-delegate"
    assert turn.proposal_id == "prop-1"
    assert turn.delegation_decision_id == "dec-1"
    assert turn.continuation_version == 1
    assert turn.turn_identity_status == "not_retained"
    assert turn.turn_id is None
    assert turn.wave_id is None


async def test_valid_v2_wave_chain_projects_wave_turn() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (turn,) = projection.tasks[0].turns
    assert turn.assignment_id == "assign-wave"
    assert turn.proposal_id == "prop-w1"
    assert turn.delegation_decision_id == "dec-w1"
    assert turn.wave_id == "wave-1"
    assert turn.continuation_version == 2
    assert turn.turn_identity_status == "not_retained"


async def test_consumed_grant_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    store.consumed_grants["root-1"].add("grant-stray")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_missing_grant_record_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    del store.authority_grants[("root-1", "grant-1")]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_yield_type_against_grant_version_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    store.authority_grants[("root-1", "grant-1")] = DelegationGrantV2(
        grant_id="grant-1",
        root_task_id="root-1",
        issued_to_assignment_id="assign-delegate",
        issued_to_principal_id="principal-1",
        fencing_epoch=1,
        turn_id="turn-delegate",
        issued_at=TS,
        max_children=2,
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_yield_proposal_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    record = store.proposals[("root-1", "prop-1")]
    store.proposals[("root-1", "prop-1")] = DelegationProposalRecord(
        parent_task_id="root-1",
        proposal_id="prop-1",
        child_task_id="child-1",
        delegation_decision_id="dec-other",
        assignment_id="assign-delegate",
        runtime_principal_id="principal-1",
        bound_agent_id="research-1",
        proof_digest="c" * 64,
        proposal_fingerprint="d" * 64,
        delegation_grant_id="grant-1",
        child_claim_deadline=TS_LATER,
        accepted_at=TS,
    )
    assert record.delegation_decision_id == "dec-1"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_delegation_decision_set_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    store.delegation_decisions["root-1"].add("dec-stray")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_consumed_wave_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    store.consumed_waves["root-1"].add("2")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_accepted_wave_member_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    accepted = store.accepted_waves[("root-1", "wave-1")]
    store.accepted_waves[("root-1", "wave-1")] = AcceptedDelegationWave(
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=("child-1",),
        barrier_policy=accepted.barrier_policy,
        deadline_derivation=_deadline_derivation(1),
        accepted_at=accepted.accepted_at,
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_resolved_wave_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2")
    resolved = _resolve_wave(
        store,
        "root-1",
        "wave-1",
        "SATISFIED",
        {"child-1": "completed", "child-2": "completed"},
    )
    assert resolved is not None
    from dataclasses import replace as _replace

    tampered = _replace(
        resolved,
        child_outcomes={
            "child-1": {
                "outcome_id": store.terminal_outcomes["child-1"].outcome_id,
                "status": "completed",
            },
            "child-2": {"outcome_id": "wrong-outcome", "status": "completed"},
        },
    )
    store.resolved_waves[("root-1", "wave-1")] = tampered
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_valid_quorum_resolution_is_complete() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2", terminal="failed")
    _resolve_wave(
        store,
        "root-1",
        "wave-1",
        "SATISFIED",
        {"child-1": "completed", "child-2": "failed"},
    )
    store.statuses["root-1"] = "completed"
    _seed_completion(store, "root-1", assignment_id="assign-root")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"


async def test_valid_timeout_residual_state_is_complete() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    store.statuses["child-2"] = "ended / barrier_resolved"
    _resolve_wave(
        store,
        "root-1",
        "wave-1",
        "TIMED_OUT",
        {"child-1": "completed", "child-2": "ended / barrier_resolved"},
    )
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"


def _seed_cancelled_wave(store: InMemoryAuthoritativeTaskStore) -> None:
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    store.statuses["child-1"] = "ended / barrier_resolved"
    store.statuses["child-2"] = "ended / barrier_resolved"
    _resolve_wave(
        store,
        "root-1",
        "wave-1",
        "CANCELLED",
        {
            "child-1": "ended / barrier_resolved",
            "child-2": "ended / barrier_resolved",
        },
    )
    fingerprint = compute_wave_cancellation_fingerprint(
        parent_task_id="root-1", wave_id="wave-1"
    )
    record = WaveCancellationRecord(
        cancellation_decision_id="cancel-1",
        parent_task_id="root-1",
        wave_id="wave-1",
        operator_principal_id="operator-1",
        semantic_fingerprint=fingerprint,
        cancelled_at=TS_LATER,
    )
    store.wave_cancellations[("root-1", "cancel-1")] = record
    store.cancellation_refs[("root-1", "wave-1")] = "cancel-1"


async def test_valid_cancellation_contributionless_state_is_complete() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"
    assert [task.task_id for task in projection.tasks] == [
        "root-1",
        "child-1",
        "child-2",
    ]


# --- Cancellation reference (requirements 49-57) ---


async def test_unresolved_wave_without_reference_is_valid() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"


async def test_unresolved_wave_with_stray_reference_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    store.cancellation_refs[("root-1", "wave-1")] = "cancel-stray"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_non_cancelled_resolution_without_reference_is_valid() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2", terminal="failed")
    _resolve_wave(
        store, "root-1", "wave-1", "SATISFIED",
        {"child-1": "completed", "child-2": "failed"},
    )
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"


async def test_non_cancelled_resolution_with_reference_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2", terminal="failed")
    _resolve_wave(
        store, "root-1", "wave-1", "SATISFIED",
        {"child-1": "completed", "child-2": "failed"},
    )
    store.cancellation_refs[("root-1", "wave-1")] = "cancel-stray"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_cancelled_wave_missing_reference_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    del store.cancellation_refs[("root-1", "wave-1")]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_mismatched_reference_record_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    store.cancellation_refs[("root-1", "wave-1")] = "cancel-other"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_cancellation_reference_change_during_reread_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    calls = {"count": 0}
    real_ref = store.get_cancellation_reference

    async def flapping_reference(parent_id: str, wave_id: str):
        calls["count"] += 1
        if calls["count"] > 1:
            return "cancel-other"
        return await real_ref(parent_id, wave_id)

    store.get_cancellation_reference = flapping_reference  # type: ignore[method-assign]
    # The reread observes a changed reference with no matching record and
    # fails closed; the call count proves the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")
    assert calls["count"] >= 2


async def test_cancellation_record_change_during_reread_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    calls = {"count": 0}
    real_record = store.get_wave_cancellation_record

    async def flapping_record(parent_id: str, decision_id: str):
        calls["count"] += 1
        first = await real_record(parent_id, decision_id)
        if calls["count"] > 1 and first is not None:
            return WaveCancellationRecord(
                cancellation_decision_id="cancel-1",
                parent_task_id="root-1",
                wave_id="wave-1",
                operator_principal_id="operator-2",
                semantic_fingerprint=first.semantic_fingerprint,
                cancelled_at=TS_LATER,
            )
        return first

    store.get_wave_cancellation_record = flapping_record  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


# --- Recovery (requirements 34-48) ---


async def test_no_recovery_is_valid() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (turn,) = projection.tasks[0].turns
    assert turn.recovery_decision_id is None
    assert turn.expired_fencing_epoch is None


async def test_unresolved_first_cycle_recovery_required_is_in_progress() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="recovery_required")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    store.statuses["root-1"] = "recovery_required"
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (turn,) = projection.tasks[0].turns
    assert turn.assignment_id == "assign-exp"
    assert turn.claim_id == "claim-exp"
    assert turn.expired_fencing_epoch == 1
    assert turn.recovery_decision_id is None


async def test_valid_single_cycle_recovery_orders_turn() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(store, "root-1", "rec-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (turn,) = projection.tasks[0].turns
    assert turn.recovery_decision_id == "rec-1"
    assert turn.disposition == "restore_claimable"
    assert turn.restored_status == "pending"
    assert turn.expired_assignment_id == "assign-exp"
    assert turn.expired_claim_id == "claim-exp"
    assert turn.expired_fencing_epoch == 1
    assert turn.turn_identity_status == "not_retained"


async def test_valid_multi_cycle_recovery_ordered_by_epoch() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 2
    _seed_expiry(
        store, "root-1", claim_id="claim-2", assignment_id="assign-2", epoch=2
    )
    _seed_recovery(
        store,
        "root-1",
        "rec-2",
        claim_id="claim-2",
        assignment_id="assign-2",
        epoch=2,
    )
    first = RecoveryDecisionRecord(
        recovery_decision_id="rec-1",
        task_id="root-1",
        expired_claim_id="claim-1",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=1,
        disposition="restore_claimable",
        semantic_fingerprint=compute_recovery_decision_fingerprint(
            task_id="root-1",
            expired_claim_id="claim-1",
            expired_assignment_id="assign-1",
            expired_fencing_epoch=1,
            disposition="restore_claimable",
        ),
        prior_status="recovery_required",
        restored_status="pending",
        operator_principal_id="operator-1",
        resolved_at=TS,
    )
    store.recovery_decisions[("root-1", "rec-1")] = first
    store.recovery_index.setdefault("root-1", set()).add("rec-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    turns = projection.tasks[0].turns
    assert [t.assignment_id for t in turns] == ["assign-1", "assign-2"]
    assert turns[0].recovery_decision_id == "rec-1"
    assert turns[1].recovery_decision_id == "rec-2"


async def test_duplicate_expired_fencing_epoch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(store, "root-1", "rec-1")
    _seed_recovery(store, "root-1", "rec-2")
    with pytest.raises(CorruptAuthoritativeRecordError, match="Duplicate"):
        await _assemble(store, "root-1")


async def test_index_member_without_record_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    store.recovery_index.setdefault("root-1", set()).add("rec-ghost")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_record_fingerprint_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    record = _seed_recovery(store, "root-1", "rec-1")
    store.recovery_decisions[("root-1", "rec-1")] = RecoveryDecisionRecord(
        recovery_decision_id="rec-1",
        task_id="root-1",
        expired_claim_id="claim-exp",
        expired_assignment_id="assign-exp",
        expired_fencing_epoch=1,
        disposition="restore_claimable",
        semantic_fingerprint="0" * 64,
        prior_status=record.prior_status,
        restored_status=record.restored_status,
        operator_principal_id=record.operator_principal_id,
        resolved_at=record.resolved_at,
    )
    with pytest.raises(CorruptAuthoritativeRecordError, match="fingerprint"):
        await _assemble(store, "root-1")


async def test_current_expiry_resolution_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="working")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(
        store, "root-1", "rec-1", claim_id="claim-other", assignment_id="assign-other"
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_residual_closed_child_with_expiry_and_no_decision_is_valid() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    store.statuses["child-2"] = "ended / barrier_resolved"
    store.fences["child-2"] = 1
    _seed_expiry(store, "child-2", execution_kind="delegated_child")
    _resolve_wave(
        store,
        "root-1",
        "wave-1",
        "TIMED_OUT",
        {"child-1": "completed", "child-2": "ended / barrier_resolved"},
    )
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"


async def test_scard_over_bound_fails_before_smembers() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    seen = {"smembers": False}
    real_count = store.get_recovery_decision_count
    real_ids = store.get_recovery_decision_ids

    async def counting_count(task_id: str) -> int:
        assert await real_count(task_id) == 0
        return MAX_RECOVERY_TRACE_DECISIONS + 1

    async def forbidden_ids(task_id: str):
        seen["smembers"] = True
        return await real_ids(task_id)

    store.get_recovery_decision_count = counting_count  # type: ignore[method-assign]
    store.get_recovery_decision_ids = forbidden_ids  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="bound"):
        await _assemble(store, "root-1")
    assert seen["smembers"] is False


async def test_post_smembers_count_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(store, "root-1", "rec-1")
    real_ids = store.get_recovery_decision_ids

    async def grown_ids(task_id: str):
        ids = await real_ids(task_id)
        return [*ids, "rec-phantom"]

    store.get_recovery_decision_ids = grown_ids  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_per_record_byte_bound_exceeded_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    record = _seed_recovery(store, "root-1", "rec-1")
    raw_size = len(record.to_json().encode("utf-8"))
    assert raw_size <= MAX_RECOVERY_DECISION_RECORD_BYTES
    real_decision = store.get_recovery_decision

    async def oversized_decision(task_id: str, decision_id: str):
        found = await real_decision(task_id, decision_id)
        assert found is not None

        class Oversized(RecoveryDecisionRecord):
            def to_json(self) -> str:  # type: ignore[override]
                return "x" * (MAX_RECOVERY_DECISION_RECORD_BYTES + 1)

        return Oversized(
            recovery_decision_id=found.recovery_decision_id,
            task_id=found.task_id,
            expired_claim_id=found.expired_claim_id,
            expired_assignment_id=found.expired_assignment_id,
            expired_fencing_epoch=found.expired_fencing_epoch,
            disposition=found.disposition,
            semantic_fingerprint=found.semantic_fingerprint,
            prior_status=found.prior_status,
            restored_status=found.restored_status,
            operator_principal_id=found.operator_principal_id,
            resolved_at=found.resolved_at,
        )

    store.get_recovery_decision = oversized_decision  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="byte"):
        await _assemble(store, "root-1")


async def test_aggregate_byte_bound_enforced() -> None:
    assert MAX_RECOVERY_TRACE_BYTES == (
        MAX_RECOVERY_TRACE_DECISIONS * MAX_RECOVERY_DECISION_RECORD_BYTES
    )


async def test_recovery_index_change_during_reread_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(store, "root-1", "rec-1")
    calls = {"count": 0}
    real_ids = store.get_recovery_decision_ids

    async def flapping_ids(task_id: str):
        calls["count"] += 1
        ids = await real_ids(task_id)
        if calls["count"] > 1:
            return [*ids, "rec-late"]
        return ids

    store.get_recovery_decision_ids = flapping_ids  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


async def test_recovery_record_change_during_reread_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(store, "root-1", "rec-1")
    calls = {"count": 0}
    real_decision = store.get_recovery_decision

    async def flapping_decision(task_id: str, decision_id: str):
        calls["count"] += 1
        found = await real_decision(task_id, decision_id)
        assert found is not None
        if calls["count"] > 1:
            return RecoveryDecisionRecord(
                recovery_decision_id=found.recovery_decision_id,
                task_id=found.task_id,
                expired_claim_id=found.expired_claim_id,
                expired_assignment_id=found.expired_assignment_id,
                expired_fencing_epoch=found.expired_fencing_epoch + 100,
                disposition=found.disposition,
                semantic_fingerprint=compute_recovery_decision_fingerprint(
                    task_id=found.task_id,
                    expired_claim_id=found.expired_claim_id,
                    expired_assignment_id=found.expired_assignment_id,
                    expired_fencing_epoch=found.expired_fencing_epoch + 100,
                    disposition=found.disposition,
                ),
                prior_status=found.prior_status,
                restored_status=found.restored_status,
                operator_principal_id=found.operator_principal_id,
                resolved_at=found.resolved_at,
            )
        return found

    store.get_recovery_decision = flapping_decision  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


# --- Completion and audit consistency (requirements 58-67) ---


async def test_valid_completed_root_projects_outcome_turn() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    outcome = _seed_completion(store, "root-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"
    (turn,) = projection.tasks[0].turns
    assert turn.assignment_id == "assign-1"
    assert turn.outcome_id == outcome.outcome_id
    assert turn.terminal_status == "completed"
    assert turn.completion_command_id == "cmd-1"
    assert turn.turn_identity_status == "not_retained"
    assert turn.turn_id is None


async def test_completion_outcome_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_completion(store, "root-1")
    store.statuses["root-1"] = "failed"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_completion_without_outcome_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="completed")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_assignment_completion_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_completion(store, "root-1")
    audit = store.assignment_completions[("root-1", "assign-1")]
    store.assignment_completions[("root-1", "assign-1")] = AssignmentCompletionRecord(
        assignment_id="assign-1",
        task_id="root-1",
        runtime_principal_id=audit.runtime_principal_id,
        bound_agent_id=audit.bound_agent_id,
        outcome_id="other-outcome",
        completion_command_id=audit.completion_command_id,
        fencing_epoch=audit.fencing_epoch,
        execution_kind=audit.execution_kind,
        completed_at=audit.completed_at,
        continuation_version=audit.continuation_version,
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_pre_assignment_claim_timed_out_without_fabricated_ids() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    # The timed-out child was created by the accepted v1 delegation, so
    # the parent chain exists even though the child was never claimed.
    _seed_v1_delegation(store, "root-1", "child-1")
    outcome = build_claim_timed_out_terminal_outcome(
        task_id="child-1",
        claim_deadline=TS,
        completed_at=TS_LATER,
    )
    # The platform-minted timeout identifiers are genuine authoritative
    # record content, not assembler inventions: the assembler projects
    # exactly what the canonical outcome retains and leaves every other
    # optional identifier absent.
    store.terminal_outcomes["child-1"] = outcome
    store.statuses["child-1"] = "claim_timed_out"
    _seed_completion(store, "root-1", assignment_id="assign-root")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"
    child_tasks = [t for t in projection.tasks if t.task_id == "child-1"]
    assert len(child_tasks) == 1
    (turn,) = child_tasks[0].turns
    assert turn.assignment_id == "timeout-unassigned-child-1"
    assert turn.terminal_status == "claim_timed_out"
    assert turn.claim_id is None
    assert turn.fencing_epoch is None
    assert turn.expired_fencing_epoch is None
    assert turn.turn_identity_status == "not_retained"
    assert turn.proposal_id is None
    assert turn.delegation_decision_id is None


async def test_continuation_latest_change_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    calls = {"count": 0}
    real_latest = store.get_latest_continuation_version

    async def flapping_latest(parent_id: str):
        calls["count"] += 1
        if calls["count"] > 1:
            return None
        return await real_latest(parent_id)

    store.get_latest_continuation_version = flapping_latest  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")


async def test_continuation_content_change_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    seen_counts: dict[tuple[str, int], int] = {}
    real_cont = store.get_continuation

    async def flapping_cont(parent_id: str, version: int = 1):
        key = (parent_id, version)
        seen_counts[key] = seen_counts.get(key, 0) + 1
        found = await real_cont(parent_id, version)
        if seen_counts[key] > 1 and isinstance(found, TaskContinuationV2):
            return TaskContinuationV2(
                parent_task_id=found.parent_task_id,
                wave_id="wave-other",
                required_child_task_ids=found.required_child_task_ids,
                created_at=found.created_at,
                updated_at=found.updated_at,
                continuation_version=found.continuation_version,
                state=found.state,
                wave_resolution=found.wave_resolution,
            )
        return found

    store.get_continuation = flapping_cont  # type: ignore[method-assign]
    # The reread observes a different wave identity and fails closed; the
    # per-key call counts prove the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")
    assert seen_counts.get(("root-1", 2), 0) >= 2


async def test_accepted_wave_change_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    calls = {"count": 0}
    real_accepted = store.get_accepted_delegation_wave

    async def flapping_accepted(parent_id: str, wave_id: str):
        calls["count"] += 1
        found = await real_accepted(parent_id, wave_id)
        if calls["count"] > 1:
            return None
        return found

    store.get_accepted_delegation_wave = flapping_accepted  # type: ignore[method-assign]
    # The reread finds the accepted wave gone and fails closed; the call
    # count proves the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")
    assert calls["count"] >= 2


async def test_resolved_wave_change_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2", terminal="failed")
    _resolve_wave(
        store, "root-1", "wave-1", "SATISFIED",
        {"child-1": "completed", "child-2": "failed"},
    )
    calls = {"count": 0}
    real_resolved = store.get_resolved_delegation_wave

    async def flapping_resolved(parent_id: str, wave_id: str):
        calls["count"] += 1
        if calls["count"] > 1:
            return None
        return await real_resolved(parent_id, wave_id)

    store.get_resolved_delegation_wave = flapping_resolved  # type: ignore[method-assign]
    # The reread finds the resolved wave gone and fails closed; the call
    # count proves the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")
    assert calls["count"] >= 2


async def test_barrier_evidence_change_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    store.statuses["child-2"] = "ended / barrier_resolved"
    _resolve_wave(
        store, "root-1", "wave-1", "TIMED_OUT",
        {"child-1": "completed", "child-2": "ended / barrier_resolved"},
    )
    calls = {"count": 0}
    real_status = store.get_stored_status

    async def flapping_status(task_id: str):
        calls[task_id] = calls.get(task_id, 0) + 1
        if calls.get("child-2", 0) > 1 and task_id == "child-2":
            return "completed"
        return await real_status(task_id)

    store.get_stored_status = flapping_status  # type: ignore[method-assign]
    # The reread observes changed barrier evidence and fails closed; the
    # per-task call counts prove the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")
    assert calls.get("child-2", 0) >= 2


# --- Projection and privacy (requirements 68-78) ---


async def test_retired_turn_identity_and_absent_optionals() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    outcome = _seed_completion(store, "root-1")
    assert outcome.continuation_version is None
    projection = await _assemble(store, "root-1")
    assert projection is not None
    (turn,) = projection.tasks[0].turns
    assert turn.turn_id is None
    assert turn.turn_identity_status == "not_retained"
    assert turn.claim_id is None
    assert turn.fencing_epoch is None
    assert turn.expired_assignment_id is None
    assert turn.proposal_id is None
    assert turn.wave_id is None


async def test_routing_projects_identifiers_only() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    _seed_routing(store, "root-1")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    routing = projection.tasks[0].routing
    assert routing is not None
    assert routing.prompt_classification == "research"
    assert routing.required_capabilities == ("research",)
    assert routing.selected_agent_id == "research-1"
    assert routing.dispatch_target == "agent.hints.research"
    payload = routing.to_dict()
    assert "rationale" not in payload
    assert "candidates_evaluated" not in payload
    assert "provenance" not in payload


async def test_successful_response_passes_credential_and_denylist_scans() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_complete_v1(store)
    projection = await _assemble(store, "root-1")
    assert projection is not None
    payload = projection.to_dict()
    check_no_credential_bearing_keys(payload, "TraceRootProjection")
    reject_forbidden_trace_fields(payload, "TraceRootProjection")
    allowed = set(TRACE_RESPONSE_ALLOWLIST)

    def check_keys(value: object) -> None:
        if isinstance(value, dict):
            for key, item in value.items():
                assert key in allowed, f"response key '{key}' is not allowlisted"
                check_keys(item)
        elif isinstance(value, (list, tuple)):
            for item in value:
                check_keys(item)

    check_keys(payload)


async def test_structural_inconsistency_returns_no_trace_body() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_completion(store, "root-1")
    # Reintroduce a claim after canonical completion: the completion path
    # retires the claim atomically, so coexistence is corruption and the
    # assembler raises with no partial trace body.
    _seed_claim(store, "root-1", assignment_id="assign-2", status="completed")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


def _assembler_code_references() -> tuple[set[str], set[str], set[str]]:
    """Collect code-level names, attributes, and call targets from the assembler.

    Docstrings, comments, and string literals are excluded: only real
    identifier references count, so documentation wording can never
    trip the inertness checks.
    """
    import ast
    from pathlib import Path

    import orchestrator.application.trace_assembly as assembler_module

    tree = ast.parse(Path(assembler_module.__file__).read_text(encoding="utf-8"))
    names: set[str] = set()
    attrs: set[str] = set()
    calls: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            attrs.add(node.attr)
        elif isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name):
                calls.add(func.id)
            elif isinstance(func, ast.Attribute):
                calls.add(func.attr)
    return names, attrs, calls


def test_assembler_reads_no_events_or_telemetry() -> None:
    names, attrs, _ = _assembler_code_references()
    for forbidden in (
        "events",
        "telemetry",
        "StateReader",
        "EventPublisher",
        "agents",
        "routing_decision",
        "task_inference_telemetry",
        "agent_events",
    ):
        assert forbidden not in names, f"assembler references {forbidden!r}"
        assert forbidden not in attrs, f"assembler references {forbidden!r}"


def test_assembler_exposes_no_mutation_capability() -> None:
    import orchestrator.application.trace_assembly as assembler_module

    for name in dir(assembler_module):
        lowered = name.lower()
        assert "writer" not in lowered or name.startswith("_")
        assert "trace_store" not in lowered
    _, _, calls = _assembler_code_references()
    for called in calls:
        lowered = called.lower()
        assert not lowered.startswith(
            (
                "save_",
                "register_",
                "update_",
                "complete_",
                "resolve_",
                "transition_",
                "cancel_",
                "evaluate_",
                "accept_",
                "materialize_",
                "record_",
                "dispatch",
                "enqueue",
                "publish",
            )
        ), f"assembler calls {called!r}"


async def test_no_grandchildren_are_read() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_complete_v1(store)
    touched: set[str] = set()
    for method in (
        "get_lineage",
        "get_stored_status",
        "get_active_claim",
        "get_optional_fence",
        "get_typed_routing",
        "get_claim_expiry",
        "get_terminal_outcome",
    ):
        real = getattr(store, method)

        async def tracking(task_id: str, _real=real, _method=method):
            touched.add(f"{_method}:{task_id}")
            return await _real(task_id)

        setattr(store, method, tracking)
    projection = await _assemble(store, "root-1")
    assert projection is not None
    touched_ids = {entry.split(":", 1)[1] for entry in touched}
    assert touched_ids <= {"root-1", "child-1"}
    assert "get_lineage:root-1" in touched
    assert "get_lineage:child-1" in touched


def test_no_route_or_presentation_wiring_exists() -> None:
    from pathlib import Path

    import orchestrator.application.trace_assembly as assembler_module

    names, attrs, _ = _assembler_code_references()
    for forbidden in (
        "presentation",
        "FastAPI",
        "APIRouter",
        "get_current_runtime_principal",
        "trace_reader",
        "console",
    ):
        assert forbidden not in names, f"assembler references {forbidden!r}"
        assert forbidden not in attrs, f"assembler references {forbidden!r}"
    source = Path(assembler_module.__file__).read_text(encoding="utf-8")
    assert "/trace" not in source


# --- ABA detection (requirements 79-86) ---


class _ScriptedReader:
    """Mutation-capable scripted double proving final rereads happen.

    Each method serves scripted values in call order and logs every
    call. Tests fail if the assembler does not reread (the scripted
    sequence advances only on a second read).
    """

    def __init__(self, store: InMemoryAuthoritativeTaskStore) -> None:
        self._store = store
        self.calls: list[str] = []
        self._scripts: dict[str, list[Any]] = {}

    def script(self, method: str, values: list[Any]) -> None:
        self._scripts[method] = list(values)

    async def _call(self, method: str, *args: Any):
        self.calls.append(f"{method}:{','.join(str(a) for a in args)}")
        scripted = self._scripts.get(method)
        if scripted:
            return scripted.pop(0)
        return await getattr(self._store, method)(*args)

    async def get_lineage(self, task_id: str):
        return await self._call("get_lineage", task_id)

    async def get_children(self, parent_task_id: str):
        return await self._call("get_children", parent_task_id)

    async def get_stored_status(self, task_id: str):
        return await self._call("get_stored_status", task_id)

    async def get_active_claim(self, task_id: str):
        return await self._call("get_active_claim", task_id)

    async def get_optional_fence(self, task_id: str):
        return await self._call("get_optional_fence", task_id)

    async def get_typed_routing(self, task_id: str):
        return await self._call("get_typed_routing", task_id)

    async def get_latest_continuation_version(self, parent_task_id: str):
        return await self._call("get_latest_continuation_version", parent_task_id)

    async def get_continuation(self, parent_task_id: str, version: int = 1):
        return await self._call("get_continuation", parent_task_id, version)

    async def get_consumed_grants(self, parent_task_id: str):
        return await self._call("get_consumed_grants", parent_task_id)

    async def get_delegation_decisions(self, parent_task_id: str):
        return await self._call("get_delegation_decisions", parent_task_id)

    async def get_consumed_waves(self, parent_task_id: str):
        return await self._call("get_consumed_waves", parent_task_id)

    async def get_authority_grant(self, root_task_id: str, grant_id: str):
        return await self._call("get_authority_grant", root_task_id, grant_id)

    async def get_assignment_yield(
        self,
        parent_task_id: str,
        assignment_id: str,
        expected_grant_version: int | None = None,
    ):
        return await self._call(
            "get_assignment_yield",
            parent_task_id,
            assignment_id,
            expected_grant_version,
        )

    async def get_delegation_proposal(self, parent_task_id: str, proposal_id: str):
        return await self._call("get_delegation_proposal", parent_task_id, proposal_id)

    async def get_delegation_wave_proposal(self, parent_task_id: str, proposal_id: str):
        return await self._call(
            "get_delegation_wave_proposal", parent_task_id, proposal_id
        )

    async def get_claim_expiry(self, task_id: str):
        return await self._call("get_claim_expiry", task_id)

    async def get_recovery_decision_count(self, task_id: str):
        return await self._call("get_recovery_decision_count", task_id)

    async def get_recovery_decision_ids(self, task_id: str):
        return await self._call("get_recovery_decision_ids", task_id)

    async def get_recovery_decision(self, task_id: str, decision_id: str):
        return await self._call("get_recovery_decision", task_id, decision_id)

    async def get_cancellation_reference(self, parent_task_id: str, wave_id: str):
        return await self._call("get_cancellation_reference", parent_task_id, wave_id)

    async def get_wave_cancellation_record(
        self, parent_task_id: str, decision_id: str
    ):
        return await self._call(
            "get_wave_cancellation_record", parent_task_id, decision_id
        )

    async def get_accepted_delegation_wave(self, parent_task_id: str, wave_id: str):
        return await self._call(
            "get_accepted_delegation_wave", parent_task_id, wave_id
        )

    async def get_resolved_delegation_wave(self, parent_task_id: str, wave_id: str):
        return await self._call(
            "get_resolved_delegation_wave", parent_task_id, wave_id
        )

    async def get_child_completion_marker(self, child_task_id: str):
        return await self._call("get_child_completion_marker", child_task_id)

    async def get_child_claim_deadline(self, child_task_id: str):
        return await self._call("get_child_claim_deadline", child_task_id)

    async def get_terminal_outcome(self, task_id: str):
        return await self._call("get_terminal_outcome", task_id)

    async def get_completion_record(self, task_id: str, command_id: str):
        return await self._call("get_completion_record", task_id, command_id)

    async def get_assignment_completion(self, task_id: str, assignment_id: str):
        return await self._call("get_assignment_completion", task_id, assignment_id)


async def test_aba_completion_cycle_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_claim(store, "root-1")
    reader = _ScriptedReader(store)
    # First pass sees the live claim; the reread sees retirement with a
    # terminal status but no durable completion evidence, which must fail
    # closed rather than alias the two absences.
    claim = await store.get_active_claim("root-1")
    reader.script("get_active_claim", [claim, None])
    status = await store.get_stored_status("root-1")
    reader.script("get_stored_status", [status, "completed"])
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [c for c in reader.calls if c.startswith("get_stored_status")]
    assert len(rereads) >= 2


async def test_aba_expiry_recovery_cycle_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="recovery_required")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    store.statuses["root-1"] = "recovery_required"
    reader = _ScriptedReader(store)
    expiry = await store.get_claim_expiry("root-1")
    reader.script("get_claim_expiry", [expiry, None])
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [c for c in reader.calls if c.startswith("get_claim_expiry")]
    assert len(rereads) >= 2


async def test_aba_yield_delegation_appearance_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="pending")
    reader = _ScriptedReader(store)
    reader.script("get_consumed_grants", [[], ["grant-1"]])
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [c for c in reader.calls if c.startswith("get_consumed_grants")]
    assert len(rereads) >= 2


async def test_aba_pre_assignment_timeout_appearance_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    late_outcome = build_claim_timed_out_terminal_outcome(
        task_id="root-1",
        claim_deadline=TS,
        completed_at=TS_LATER,
    )
    reader = _ScriptedReader(store)
    reader.script("get_terminal_outcome", [None, late_outcome])
    # The terminal outcome lives behind the completion/outcome boundary,
    # so the scripted double serves both roles here.
    assembler = AssembleAuthoritativeTrace(reader, reader)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [c for c in reader.calls if c.startswith("get_terminal_outcome")]
    assert len(rereads) >= 2


async def test_aba_fence_only_change_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    reader = _ScriptedReader(store)
    reader.script("get_optional_fence", [None, 1])
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [c for c in reader.calls if c.startswith("get_optional_fence")]
    assert len(rereads) >= 2


async def test_aba_recovery_index_appearance_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1", status="recovery_required")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    store.statuses["root-1"] = "recovery_required"
    reader = _ScriptedReader(store)
    reader.script("get_recovery_decision_count", [0, 1])
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [
        c for c in reader.calls if c.startswith("get_recovery_decision_count")
    ]
    assert len(rereads) >= 2


async def test_aba_cancellation_reference_appearance_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    record = await store.get_wave_cancellation_record("root-1", "cancel-1")
    reader = _ScriptedReader(store)
    reader.script(
        "get_cancellation_reference", ["cancel-1", "cancel-1-changed"]
    )
    reader.script(
        "get_wave_cancellation_record", [record, record, record, record]
    )
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [
        c for c in reader.calls if c.startswith("get_cancellation_reference")
    ]
    assert len(rereads) >= 2


async def test_aba_continuation_evidence_change_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    seen_counts: dict[tuple[str, int], int] = {}
    real_cont = store.get_continuation

    async def flapping_continuation(parent_id: str, version: int = 1):
        key = (parent_id, version)
        seen_counts[key] = seen_counts.get(key, 0) + 1
        found = await real_cont(parent_id, version)
        if key == ("root-1", 1) and seen_counts[key] > 1:
            return None
        return found

    store.get_continuation = flapping_continuation  # type: ignore[method-assign]
    # The reread observes a different wave identity and fails closed; the
    # per-key call counts prove the final reread happened.
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")
    assert seen_counts.get(("root-1", 1), 0) >= 2
    assert seen_counts.get(("root-1", 2), 0) >= 2


async def test_aba_absent_yield_becomes_present_proves_reread() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    # First pass reads the yield; the reread observes absence, which must
    # fail closed exactly like changed content.
    record = await store.get_assignment_yield("root-1", "assign-delegate")
    reader = _ScriptedReader(store)
    reader.script("get_assignment_yield", [record, None])
    assembler = AssembleAuthoritativeTrace(reader, store)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await assembler.execute("root-1")
    rereads = [c for c in reader.calls if c.startswith("get_assignment_yield")]
    assert len(rereads) >= 2


# --- Correction pass B1: valid v1 resumption lifecycle window ---


async def test_v1_resumable_with_completed_child_is_in_progress() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    # Writer shape: terminal child projection makes the v1 parent
    # resumable with the immutable v1 chain retained and no live claim.
    store.statuses["root-1"] = "resumable"
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    assert [t.task_id for t in projection.tasks] == ["root-1", "child-1"]


async def test_v1_resumed_working_preserves_both_turns() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    store.fences["root-1"] = 1
    # Writer shape: resumable parent claimed for its resumed continuation.
    # The active claim carries continuation_version 1 with a matching
    # durable fence and resumed_continuation execution kind.
    _seed_claim(
        store,
        "root-1",
        assignment_id="assign-resumed",
        claim_id="claim-resumed",
        fencing_epoch=2,
        turn_id="turn-resumed",
        execution_kind="resumed_continuation",
        bound_agent_id="research-1",
        continuation_version=1,
        status="working",
    )
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"
    (root_task,) = [t for t in projection.tasks if t.task_id == "root-1"]
    by_assignment = {t.assignment_id: t for t in root_task.turns}
    assert set(by_assignment) == {"assign-delegate", "assign-resumed"}
    assert by_assignment["assign-delegate"].turn_identity_status == (
        "not_retained"
    )
    active = by_assignment["assign-resumed"]
    assert active.claim_id == "claim-resumed"
    assert active.turn_id == "turn-resumed"
    assert active.fencing_epoch == 2
    assert active.continuation_version == 1


async def test_v1_recovery_required_after_resumed_expiry() -> None:
    from agent_contracts import ClaimExpiryRecord

    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    # Writer shape: the resumed claim expired; the platform retired the
    # claim, preserved the fence, and recorded the current expiry with no
    # recovery decision yet for this unresolved cycle.
    store.fences["root-1"] = 2
    store.claim_expiries["root-1"] = ClaimExpiryRecord(
        task_id="root-1",
        claim_id="claim-resumed",
        assignment_id="assign-resumed",
        principal_id="principal-1",
        bound_agent_id="research-1",
        execution_kind="resumed_continuation",
        expired_fencing_epoch=2,
        acknowledged_at=TS,
        execution_expires_at=TS,
        expired_at=TS_LATER,
        prior_claimable_status="resumable",
        continuation_version=1,
    )
    store.claims.pop("root-1", None)
    store.statuses["root-1"] = "recovery_required"
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "in_progress"


async def test_v1_chain_with_pending_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    # Tamper: a complete v1 chain cannot exist while the parent is still
    # pending. The writer only writes the chain at acceptance, which moves
    # the parent to waiting_for_children.
    store.statuses["root-1"] = "pending"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_v1_chain_with_claim_timed_out_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    # Tamper: pre-assignment timeout is child-only and never carries a
    # delegation chain on the same task.
    store.statuses["root-1"] = "claim_timed_out"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_v1_chain_with_dispatch_failed_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    # Tamper: registration-time dispatch failure precedes any delegation.
    store.statuses["root-1"] = "dispatch_failed"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_v1_chain_with_cancelled_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    _seed_completion(store, "child-1")
    # Tamper: cancellation is wave-only; a v1 parent has no resolved
    # CANCELLED wave, so a cancelled status cannot carry the v1 chain.
    store.statuses["root-1"] = "cancelled"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


# --- Correction pass B2: cancelled requires CANCELLED resolution ---


async def test_cancelled_without_resolved_wave_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    # Tamper: the writer only writes cancelled through the wave
    # cancellation path, which always leaves a resolved CANCELLED wave.
    store.statuses["root-1"] = "cancelled"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_cancelled_with_satisfied_resolution_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2", terminal="failed")
    _resolve_wave(
        store, "root-1", "wave-1", "SATISFIED",
        {"child-1": "completed", "child-2": "failed"},
    )
    # Tamper: stored cancelled status contradicts the SATISFIED wave.
    store.statuses["root-1"] = "cancelled"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_cancelled_with_timed_out_resolution_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    store.statuses["child-2"] = "ended / barrier_resolved"
    _resolve_wave(
        store, "root-1", "wave-1", "TIMED_OUT",
        {"child-1": "completed", "child-2": "ended / barrier_resolved"},
    )
    # Tamper: stored cancelled status contradicts the TIMED_OUT wave.
    store.statuses["root-1"] = "cancelled"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_cancelled_with_unsatisfiable_resolution_fails() -> None:
    from agent_contracts import RequiredSuccessFraction

    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_child(store, "root-1", "child-3")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2", "child-3"))
    # Writer shape: PARTIAL 2-of-3 barrier. Reissue the accepted wave
    # and proposal under PARTIAL so UNSATISFIABLE is contract-valid.
    old_accepted = store.accepted_waves[("root-1", "wave-1")]
    store.accepted_waves[("root-1", "wave-1")] = AcceptedDelegationWave(
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=("child-1", "child-2", "child-3"),
        barrier_policy="PARTIAL",
        required_success_fraction=RequiredSuccessFraction(2, 3),
        deadline_derivation=_deadline_derivation(3),
        accepted_at=old_accepted.accepted_at,
    )
    old_proposal = store.wave_proposals[("root-1", "prop-w1")]
    store.wave_proposals[("root-1", "prop-w1")] = (
        DelegationWaveProposalRecord(
            parent_task_id="root-1",
            proposal_id=old_proposal.proposal_id,
            wave_id="wave-1",
            delegation_decision_id=old_proposal.delegation_decision_id,
            assignment_id=old_proposal.assignment_id,
            runtime_principal_id=old_proposal.runtime_principal_id,
            bound_agent_id=old_proposal.bound_agent_id,
            fencing_epoch=old_proposal.fencing_epoch,
            proof_digest=old_proposal.proof_digest,
            proposal_fingerprint=old_proposal.proposal_fingerprint,
            delegation_grant_id=old_proposal.delegation_grant_id,
            required_child_task_ids=("child-1", "child-2", "child-3"),
            barrier_policy="PARTIAL",
            required_success_fraction=RequiredSuccessFraction(2, 3),
            accepted_at=old_proposal.accepted_at,
            wave_deadline=old_proposal.wave_deadline,
            child_claim_deadline=old_proposal.child_claim_deadline,
        )
    )
    _seed_completion(store, "child-1", terminal="failed")
    _seed_completion(store, "child-2", terminal="failed")
    store.statuses["child-3"] = "ended / barrier_resolved"
    accepted_new = store.accepted_waves[("root-1", "wave-1")]
    store.resolved_waves[("root-1", "wave-1")] = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=("child-1", "child-2", "child-3"),
        accepted_at=accepted_new.accepted_at,
        accepted_wave_fingerprint=accepted_new.semantic_fingerprint(),
        resolution="UNSATISFIABLE",
        resolved_at=TS_LATER,
        barrier_policy="PARTIAL",
        required_success_fraction=RequiredSuccessFraction(2, 3),
        completed_count=0,
        terminal_count=2,
        unresolved_count=1,
        child_outcomes={
            "child-1": {
                "outcome_id": (
                    store.terminal_outcomes["child-1"].outcome_id
                ),
                "status": "failed",
            },
            "child-2": {
                "outcome_id": (
                    store.terminal_outcomes["child-2"].outcome_id
                ),
                "status": "failed",
            },
            "child-3": {
                "outcome_id": None,
                "status": "ended / barrier_resolved",
            },
        },
        residual_child_task_ids=("child-3",),
        triggering_child_task_id="child-1",
        triggering_assignment_id=None,
        triggering_fencing_epoch=None,
        wave_deadline=accepted_new.deadline_derivation.wave_deadline,
        deadline_policy_id=accepted_new.deadline_derivation.policy_id,
        deadline_policy_version=(
            accepted_new.deadline_derivation.policy_version
        ),
    )
    store.continuations[("root-1", 2)] = TaskContinuationV2(
        parent_task_id="root-1",
        wave_id="wave-1",
        required_child_task_ids=("child-1", "child-2", "child-3"),
        created_at=TS,
        updated_at=TS_LATER,
        continuation_version=2,
        state="released",
        wave_resolution="UNSATISFIABLE",
    )
    store.statuses["root-1"] = "resumable"
    # Tamper: stored cancelled status contradicts UNSATISFIABLE.
    store.statuses["root-1"] = "cancelled"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_valid_cancelled_wave_still_complete() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_cancelled_wave(store)
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"
    assert [t.task_id for t in projection.tasks] == [
        "root-1", "child-1", "child-2",
    ]


# --- Correction pass B3: dispatch_failed root cannot carry a wave ---


async def test_root_dispatch_failed_with_timed_out_wave_fails() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    store.statuses["child-2"] = "ended / barrier_resolved"
    _resolve_wave(
        store, "root-1", "wave-1", "TIMED_OUT",
        {"child-1": "completed", "child-2": "ended / barrier_resolved"},
    )
    # Tamper: registration-time dispatch failure precedes any wave.
    store.statuses["root-1"] = "dispatch_failed"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_root_dispatch_failed_with_satisfied_wave_fails() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2", terminal="failed")
    _resolve_wave(
        store, "root-1", "wave-1", "SATISFIED",
        {"child-1": "completed", "child-2": "failed"},
    )
    # Tamper: a dispatch_failed root cannot retain an accepted wave.
    store.statuses["root-1"] = "dispatch_failed"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_valid_dispatch_failed_child_entries_assemble() -> None:
    import hashlib

    from agent_contracts import derive_terminal_outcome_id

    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    # Writer shape: child-2 dispatch failed before claiming, so it has
    # no TerminalOutcome and no claim. The resolved wave carries the
    # authoritative dispatch reference as accepted barrier evidence.
    store.statuses["child-2"] = "dispatch_failed"
    fingerprint = hashlib.sha256(b"child-2:dispatch_failed").hexdigest()
    dispatch_ref = derive_terminal_outcome_id(fingerprint)
    accepted = store.accepted_waves[("root-1", "wave-1")]
    store.resolved_waves[("root-1", "wave-1")] = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=("child-1", "child-2"),
        accepted_at=accepted.accepted_at,
        accepted_wave_fingerprint=accepted.semantic_fingerprint(),
        resolution="SATISFIED",
        resolved_at=TS_LATER,
        barrier_policy="WAIT_ALL",
        completed_count=1,
        terminal_count=2,
        unresolved_count=0,
        child_outcomes={
            "child-1": {
                "outcome_id": (
                    store.terminal_outcomes["child-1"].outcome_id
                ),
                "status": "completed",
            },
            "child-2": {
                "outcome_id": dispatch_ref,
                "status": "dispatch_failed",
            },
        },
        residual_child_task_ids=(),
        triggering_child_task_id="child-1",
        triggering_assignment_id=None,
        triggering_fencing_epoch=None,
        wave_deadline=accepted.deadline_derivation.wave_deadline,
        deadline_policy_id=accepted.deadline_derivation.policy_id,
        deadline_policy_version=(
            accepted.deadline_derivation.policy_version
        ),
    )
    store.continuations[("root-1", 2)] = TaskContinuationV2(
        parent_task_id="root-1",
        wave_id="wave-1",
        required_child_task_ids=("child-1", "child-2"),
        created_at=TS,
        updated_at=TS_LATER,
        continuation_version=2,
        state="released",
        wave_resolution="SATISFIED",
    )
    store.statuses["root-1"] = "resumable"
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"


# --- Correction pass B4: pre-assignment timeout is child-only ---


async def test_root_claim_timed_out_with_matching_outcome_fails() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    # Tamper/fabrication: the writer refuses timeout materialization for
    # a task with no parent, so a root timeout outcome is corrupt even
    # when status and outcome agree.
    outcome = build_claim_timed_out_terminal_outcome(
        task_id="root-1",
        claim_deadline=TS,
        completed_at=TS_LATER,
    )
    store.terminal_outcomes["root-1"] = outcome
    store.statuses["root-1"] = "claim_timed_out"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_root_timeout_outcome_with_wrong_status_fails() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    outcome = build_claim_timed_out_terminal_outcome(
        task_id="root-1",
        claim_deadline=TS,
        completed_at=TS_LATER,
    )
    store.terminal_outcomes["root-1"] = outcome
    # Incompatible status also violates the completion-consistency
    # boundary; the root-role invariant fails closed independently.
    store.statuses["root-1"] = "completed"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, "root-1")


async def test_legitimate_delegated_child_timeout_still_complete() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    outcome = build_claim_timed_out_terminal_outcome(
        task_id="child-1",
        claim_deadline=TS,
        completed_at=TS_LATER,
    )
    store.terminal_outcomes["child-1"] = outcome
    store.statuses["child-1"] = "claim_timed_out"
    _seed_completion(store, "root-1", assignment_id="assign-root")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    assert projection.structural_status == "complete"


async def test_child_timeout_has_only_authoritative_identifiers() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_v1_delegation(store, "root-1", "child-1")
    outcome = build_claim_timed_out_terminal_outcome(
        task_id="child-1",
        claim_deadline=TS,
        completed_at=TS_LATER,
    )
    store.terminal_outcomes["child-1"] = outcome
    store.statuses["child-1"] = "claim_timed_out"
    _seed_completion(store, "root-1", assignment_id="assign-root")
    projection = await _assemble(store, "root-1")
    assert projection is not None
    (child_task,) = [t for t in projection.tasks if t.task_id == "child-1"]
    (turn,) = child_task.turns
    assert turn.assignment_id == "timeout-unassigned-child-1"
    assert turn.terminal_status == "claim_timed_out"
    assert turn.turn_identity_status == "not_retained"
    assert turn.turn_id is None
    assert turn.claim_id is None
    assert turn.fencing_epoch is None
    assert turn.expired_fencing_epoch is None
    assert turn.proposal_id is None
    assert turn.delegation_decision_id is None


# --- Correction pass F: routing-presence ABA ---


async def test_routing_appears_during_reread_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    _seed_complete_v1(store)
    _seed_routing(store, "root-1")
    calls: dict[str, int] = {}
    real_routing = store.get_typed_routing

    async def flapping_routing(task_id: str):
        calls[task_id] = calls.get(task_id, 0) + 1
        if task_id == "root-1" and calls[task_id] == 1:
            return None
        return await real_routing(task_id)

    store.get_typed_routing = flapping_routing  # type: ignore[method-assign]
    # Routing is absent on first read and present before the final
    # reread. The routing seam is called during both passes, the
    # whole-snapshot mismatch is detected, and assembly fails closed
    # with no trace body.
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed"):
        await _assemble(store, "root-1")
    assert calls.get("root-1", 0) >= 2
