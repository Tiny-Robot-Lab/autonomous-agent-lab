"""Focused foundation tests for Issue #36 ADR-0014 audit discovery.

Covers the separately gated prerequisite foundation only: recovery-decision
index writes, wave-cancellation reference writes, the narrow read-only
``AuthoritativeTraceReader`` surface, Lua ``KEYS[]`` declarations, ACL and
replay posture, and legacy/mixed-version behavior. This file exercises
genuinely cross-cutting foundation behavior; it adds no assembler, route,
telemetry, UI, trace writer, or Increment 2 behavior.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from agent_contracts import (
    MAX_CLAIMABLE_SEQUENCE,
    MAX_RECOVERY_DECISION_ID_BYTES,
    MAX_RECOVERY_DECISION_RECORD_BYTES,
    MAX_RECOVERY_TRACE_BYTES,
    MAX_RECOVERY_TRACE_DECISIONS,
    MAX_WAVE_DURATION_SECONDS,
    MAX_WAVE_IDENTIFIER_BYTES,
    MIN_WAVE_DURATION_SECONDS,
    AcceptedDelegationWave,
    ActiveClaim,
    ArtifactReference,
    AssignmentYieldRecord,
    ClaimExpiryRecord,
    CompletionCommand,
    DelegationGrantV2,
    DelegationWaveProposalItem,
    DelegationWaveProposalRecord,
    DelegationWaveProposalRequest,
    RecoveryDecisionCommand,
    RootAuthorityRecord,
    RoutingDecision,
    StageArtifact,
    TaskContinuationV2,
    TaskInput,
    TaskRequested,
    TaskResult,
    WakeUpHint,
    WaveCancellationCommand,
    WaveTimeoutEvaluationCommand,
    WaveYieldRecord,
    canonical_json_dumps,
    compute_recovery_decision_fingerprint,
    compute_wave_proposal_fingerprint,
    derive_wave_deadline,
)
from orchestrator.application.ports import (
    AuthoritativeTraceReader,
    discriminate_assignment_yield,
)
from orchestrator.domain.task import (
    CorruptAuthoritativeRecordError,
    TaskLineage,
)
from orchestrator.infrastructure.redis_adapter import (
    CANCEL_DELEGATION_WAVE_LUA,
    COMPLETE_TURN_LUA,
    COMPLETE_WAVE_CHILD_TURN_LUA,
    EVALUATE_WAVE_TIMEOUT_LUA,
    MATERIALIZE_CLAIM_TIMEOUT_LUA,
    MATERIALIZE_WAVE_CHILD_CLAIM_TIMEOUT_LUA,
    RESOLVE_EXPIRED_CLAIM_LUA,
    RESOLVE_WAVE_CHILD_EXPIRED_CLAIM_LUA,
    RedisGateway,
)
from redis.exceptions import ResponseError

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

pytestmark = pytest.mark.anyio


def _timestamps() -> tuple[str, str, str, str]:
    now_dt = datetime(2026, 11, 30, 10, 0, 0, tzinfo=UTC)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    t0 = now_dt.strftime(fmt)
    future_lease = (now_dt + timedelta(seconds=300)).strftime(fmt)
    future_now = (now_dt + timedelta(seconds=600)).strftime(fmt)
    future_resolve = (now_dt + timedelta(seconds=610)).strftime(fmt)
    return t0, future_lease, future_now, future_resolve


def _expiry_record(
    task_id: str,
    *,
    claim_id: str = "claim-1",
    assignment_id: str = "assign-1",
    epoch: int = 1,
    execution_kind: str = "initial",
    prior_status: str = "pending",
    now: str = "2026-11-30T10:10:00Z",
) -> ClaimExpiryRecord:
    return ClaimExpiryRecord(
        task_id=task_id,
        claim_id=claim_id,
        assignment_id=assignment_id,
        principal_id="principal-1",
        bound_agent_id="agent-1",
        execution_kind=execution_kind,
        expired_fencing_epoch=epoch,
        acknowledged_at="2026-11-30T10:00:00Z",
        execution_expires_at="2026-11-30T10:09:00Z",
        expired_at=now,
        prior_claimable_status=prior_status,
    )


def _recovery_ready_store(
    task_id: str = "task-rec-1",
    *,
    decision_suffix: str = "1",
) -> tuple[InMemoryAuthoritativeTaskStore, RecoveryDecisionCommand]:
    """Seed a fake store with one task awaiting recovery resolution."""
    store = InMemoryAuthoritativeTaskStore()
    store.statuses[task_id] = "recovery_required"
    store.fences[task_id] = 1
    store.claim_expiries[task_id] = _expiry_record(task_id)
    command = RecoveryDecisionCommand(
        recovery_decision_id=f"rec-{decision_suffix}",
        task_id=task_id,
        expired_claim_id="claim-1",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=1,
    )
    return store, command


def _wave_child_recovery_ready_store(
    parent_id: str = "parent-wc-1",
    child_id: str = "child-wc-1",
    wave_id: str = "wave-wc-1",
) -> tuple[InMemoryAuthoritativeTaskStore, RecoveryDecisionCommand, str]:
    """Seed a fake store with a wave child awaiting recovery resolution."""
    t0, _, _, _ = _timestamps()
    store = InMemoryAuthoritativeTaskStore()
    store.lineages[parent_id] = TaskLineage(
        task_id=parent_id, root_task_id=parent_id, parent_task_id=None
    )
    store.lineages[child_id] = TaskLineage(
        task_id=child_id, root_task_id=parent_id, parent_task_id=parent_id
    )
    store.children.setdefault(parent_id, set()).add(child_id)
    store.statuses[parent_id] = "waiting_for_children"
    store.statuses[child_id] = "recovery_required"
    store.fences[child_id] = 1
    store.continuations[(parent_id, 2)] = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=(child_id, "child-wc-2"),
        created_at=t0,
        updated_at=t0,
        continuation_version=2,
        state="active",
        wave_resolution=None,
        version=2,
    )
    store.latest_continuation[parent_id] = 2
    store.claim_expiries[child_id] = _expiry_record(
        child_id,
        execution_kind="delegated_child",
    )
    command = RecoveryDecisionCommand(
        recovery_decision_id="rec-wc-1",
        task_id=child_id,
        expired_claim_id="claim-1",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=1,
    )
    return store, command, wave_id


def _cancel_ready_store(
    parent_id: str = "parent-can-1",
    wave_id: str = "wave-can-1",
) -> tuple[InMemoryAuthoritativeTaskStore, WaveCancellationCommand, tuple[str, str]]:
    """Seed a fake store with an active unresolved wave awaiting cancellation."""
    t0, _, _, _ = _timestamps()
    store = InMemoryAuthoritativeTaskStore()
    c1, c2 = f"{parent_id}-c1", f"{parent_id}-c2"
    store.lineages[parent_id] = TaskLineage(
        task_id=parent_id, root_task_id=parent_id, parent_task_id=None
    )
    for cid in (c1, c2):
        store.lineages[cid] = TaskLineage(
            task_id=cid, root_task_id=parent_id, parent_task_id=parent_id
        )
        store.statuses[cid] = "pending"
        store.fences[cid] = 0
    store.children[parent_id] = {c1, c2}
    store.statuses[parent_id] = "waiting_for_children"
    store.continuations[(parent_id, 2)] = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=(c1, c2),
        created_at=t0,
        updated_at=t0,
        continuation_version=2,
        state="active",
        wave_resolution=None,
        version=2,
    )
    store.latest_continuation[parent_id] = 2
    deadline = derive_wave_deadline(
        work_complexity="medium",
        uncertainty_level="medium",
        required_child_count=2,
        planned_parallelism=2,
        min_duration_seconds=MIN_WAVE_DURATION_SECONDS,
        max_duration_seconds=MAX_WAVE_DURATION_SECONDS,
        accepted_at=t0,
    )
    store.accepted_waves[(parent_id, wave_id)] = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=(c1, c2),
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline,
        accepted_at=t0,
    )
    command = WaveCancellationCommand(
        cancellation_decision_id="can-1",
        parent_task_id=parent_id,
        wave_id=wave_id,
    )
    return store, command, (c1, c2)


def _mock_gateway() -> tuple[RedisGateway, AsyncMock]:
    gateway = RedisGateway(
        "redis://localhost:6379/15", allow_unauthenticated_local_test=True
    )
    mock_client = AsyncMock()
    gateway._client = mock_client
    return gateway, mock_client


def _valid_v1_yield_dict(
    parent_id: str = "p-yield-1", assignment_id: str = "assign-y1"
) -> dict[str, Any]:
    return {
        "assignment_id": assignment_id,
        "parent_task_id": parent_id,
        "principal_id": "principal-1",
        "proposal_id": "prop-y1",
        "child_task_id": "child-y1",
        "delegation_decision_id": "dec-y1",
        "yielded_at": "2026-11-30T10:00:00Z",
        "yield_reason": "delegation_proposal",
        "continuation_version": 1,
        "version": 1,
    }


def _valid_v2_yield_dict(
    parent_id: str = "p-yield-1", assignment_id: str = "assign-y2"
) -> dict[str, Any]:
    return {
        "assignment_id": assignment_id,
        "parent_task_id": parent_id,
        "principal_id": "principal-1",
        "proposal_id": "prop-y2",
        "wave_id": "wave-y2",
        "required_child_task_ids": ["c1", "c2"],
        "delegation_decision_id": "dec-y2",
        "yielded_at": "2026-11-30T10:00:00Z",
        "yield_reason": "delegation_wave",
        "continuation_version": 2,
        "version": 2,
    }


def _valid_routing_dict(task_id: str = "task-route-1") -> dict[str, Any]:
    return {
        "task_id": task_id,
        "prompt_classification": "research",
        "required_capabilities": ["research"],
        "candidates_evaluated": [],
        "selected_agent_id": "research-agent-1",
        "dispatch_target": "agent.tasks.research",
        "rationale": "test routing",
        "decision_timestamp": "2026-11-30T10:00:00Z",
        "version": 1,
        "provenance": None,
    }


def _valid_yield_v1_record() -> AssignmentYieldRecord:
    return AssignmentYieldRecord(
        assignment_id="assign-y1",
        parent_task_id="p-yield-1",
        principal_id="principal-1",
        proposal_id="prop-y1",
        child_task_id="child-y1",
        delegation_decision_id="dec-y1",
        yielded_at="2026-11-30T10:00:00Z",
    )


def _valid_yield_v2_record() -> WaveYieldRecord:
    return WaveYieldRecord(
        assignment_id="assign-y2",
        parent_task_id="p-yield-1",
        principal_id="principal-1",
        proposal_id="prop-y2",
        wave_id="wave-y2",
        required_child_task_ids=("c1", "c2"),
        delegation_decision_id="dec-y2",
        yielded_at="2026-11-30T10:00:00Z",
    )


async def test_ordinary_fresh_recovery_writes_decision_and_index_member() -> None:
    store, command = _recovery_ready_store()
    assert await store.get_recovery_decision_count("task-rec-1") == 0
    assert await store.get_recovery_decision_ids("task-rec-1") == []

    record, _ = await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")

    assert record.recovery_decision_id == "rec-1"
    assert await store.get_recovery_decision("task-rec-1", "rec-1") == record
    assert await store.get_recovery_decision_count("task-rec-1") == 1
    assert await store.get_recovery_decision_ids("task-rec-1") == ["rec-1"]
    assert store.statuses["task-rec-1"] == "pending"


async def test_wave_child_fresh_recovery_writes_decision_and_index_member() -> None:
    store, command, _ = _wave_child_recovery_ready_store()
    record, _ = await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")

    assert record.recovery_decision_id == "rec-wc-1"
    assert await store.get_recovery_decision("child-wc-1", "rec-wc-1") == record
    assert await store.get_recovery_decision_count("child-wc-1") == 1
    assert await store.get_recovery_decision_ids("child-wc-1") == ["rec-wc-1"]


async def test_same_id_same_fingerprint_replay_adds_no_index_member_and_writes_nothing() -> None:
    store, command = _recovery_ready_store()
    first, _ = await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")
    snapshot = (
        dict(store.recovery_decisions),
        {task: set(members) for task, members in store.recovery_index.items()},
        dict(store.statuses),
    )

    store.statuses["task-rec-1"] = "recovery_required"
    store.fences["task-rec-1"] = 1
    store.claim_expiries["task-rec-1"] = _expiry_record("task-rec-1")
    replayed, _ = await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:12:00Z")

    assert replayed == first
    assert await store.get_recovery_decision_ids("task-rec-1") == ["rec-1"]
    assert await store.get_recovery_decision_count("task-rec-1") == 1
    assert dict(store.recovery_decisions) == snapshot[0]
    assert {task: set(m) for task, m in store.recovery_index.items()} == snapshot[1]


async def test_same_id_different_fingerprint_conflict_writes_nothing() -> None:
    from orchestrator.application.ports import RecoveryConflictError

    store, command = _recovery_ready_store()
    await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")
    snapshot = (
        dict(store.recovery_decisions),
        {task: set(members) for task, members in store.recovery_index.items()},
        dict(store.statuses),
    )

    conflicting = RecoveryDecisionCommand(
        recovery_decision_id="rec-1",
        task_id="task-rec-1",
        expired_claim_id="claim-OTHER",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=1,
    )
    with pytest.raises(RecoveryConflictError):
        await store.resolve_expired_claim(conflicting, "operator-1", "2026-11-30T10:12:00Z")

    assert dict(store.recovery_decisions) == snapshot[0]
    assert {task: set(m) for task, m in store.recovery_index.items()} == snapshot[1]
    assert await store.get_recovery_decision_ids("task-rec-1") == ["rec-1"]


async def test_multiple_successful_cycles_produce_distinct_index_members() -> None:
    store, command = _recovery_ready_store()
    await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")

    store.statuses["task-rec-1"] = "recovery_required"
    store.fences["task-rec-1"] = 2
    store.claim_expiries["task-rec-1"] = _expiry_record("task-rec-1", epoch=2)
    second_command = RecoveryDecisionCommand(
        recovery_decision_id="rec-2",
        task_id="task-rec-1",
        expired_claim_id="claim-1",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=2,
    )
    await store.resolve_expired_claim(second_command, "operator-1", "2026-11-30T10:21:00Z")

    assert await store.get_recovery_decision_count("task-rec-1") == 2
    assert await store.get_recovery_decision_ids("task-rec-1") == ["rec-1", "rec-2"]


async def test_wrong_type_index_fails_before_lifecycle_writes() -> None:
    store, command = _recovery_ready_store()
    store.recovery_index["task-rec-1"] = "poisoned"  # type: ignore[assignment]

    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")

    assert ("task-rec-1", "rec-1") not in store.recovery_decisions
    assert store.statuses["task-rec-1"] == "recovery_required"


async def test_preexisting_index_member_without_record_fails_closed() -> None:
    from orchestrator.application.ports import RecoveryConflictError

    store, command = _recovery_ready_store()
    store.recovery_index["task-rec-1"] = {"rec-1"}

    with pytest.raises(RecoveryConflictError):
        await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")

    assert ("task-rec-1", "rec-1") not in store.recovery_decisions
    assert store.statuses["task-rec-1"] == "recovery_required"


async def test_legacy_decision_without_index_membership_is_not_repaired_on_replay() -> None:
    store, command = _recovery_ready_store()
    first, _ = await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")
    store.recovery_index["task-rec-1"].discard("rec-1")
    assert await store.get_recovery_decision_ids("task-rec-1") == []

    store.statuses["task-rec-1"] = "recovery_required"
    store.fences["task-rec-1"] = 1
    store.claim_expiries["task-rec-1"] = _expiry_record("task-rec-1")
    replayed, _ = await store.resolve_expired_claim(command, "operator-1", "2026-11-30T10:12:00Z")

    assert replayed == first
    assert await store.get_recovery_decision_ids("task-rec-1") == []
    assert await store.get_recovery_decision_count("task-rec-1") == 0


async def test_gateway_resolve_passes_index_key_and_maps_index_conflict() -> None:
    from orchestrator.application.ports import RecoveryConflictError

    gateway, mock_client = _mock_gateway()
    expiry = _expiry_record("task-rec-1")
    mock_client.get = AsyncMock(return_value=expiry.to_json())
    decision = {
        "disposition": "restore_claimable",
        "expired_assignment_id": "assign-1",
        "expired_claim_id": "claim-1",
        "expired_fencing_epoch": 1,
        "operator_principal_id": "operator-1",
        "prior_status": "recovery_required",
        "recovery_decision_id": "rec-1",
        "resolved_at": "2026-11-30T10:11:00Z",
        "restored_status": "pending",
        "semantic_fingerprint": "fp",
        "task_id": "task-rec-1",
        "version": 1,
    }
    mock_client.eval = AsyncMock(return_value=["OK", json.dumps(decision), "pending"])
    command = RecoveryDecisionCommand(
        recovery_decision_id="rec-1",
        task_id="task-rec-1",
        expired_claim_id="claim-1",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=1,
    )
    await gateway.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")

    assert mock_client.eval.await_count == 1
    _, key_count, *rest = mock_client.eval.await_args.args
    assert key_count == 14
    assert rest[6] == "task.recovery_decisions:task-rec-1"

    mock_client.eval = AsyncMock(return_value=["RECOVERY_INDEX_CONFLICT"])
    with pytest.raises(RecoveryConflictError):
        await gateway.resolve_expired_claim(command, "operator-1", "2026-11-30T10:11:00Z")


def test_resolve_lua_scripts_bind_index_through_keys_only() -> None:
    for lua, position in (
        (RESOLVE_EXPIRED_CLAIM_LUA, "KEYS[7]"),
        (RESOLVE_WAVE_CHILD_EXPIRED_CLAIM_LUA, "KEYS[15]"),
    ):
        assert f"local index_key = {position}" in lua
        assert "redis.call('SADD', index_key, recovery_decision_id)" in lua
        assert "task.recovery_decisions:" not in lua
        phase2 = lua.index("PHASE 2")
        assert "WRONG_KEY_TYPE_' .. index_key" in lua[:phase2]
        assert "RECOVERY_INDEX_CONFLICT" in lua[:phase2]
        assert "SISMEMBER" in lua[:phase2]


async def test_fresh_cancellation_writes_record_reference_and_cancelled_resolution() -> None:
    store, command, _ = _cancel_ready_store()
    assert await store.get_cancellation_reference("parent-can-1", "wave-can-1") is None

    dec_rec, resolved, replayed = await store.cancel_delegation_wave(
        command, "cancel-op-1", "2026-11-30T10:11:00Z"
    )

    assert replayed is False
    assert resolved.resolution == "CANCELLED"
    assert dec_rec.cancellation_decision_id == "can-1"
    assert await store.get_wave_cancellation_record("parent-can-1", "can-1") == dec_rec
    assert await store.get_cancellation_reference("parent-can-1", "wave-can-1") == "can-1"
    assert store.statuses["parent-can-1"] == "cancelled"


async def test_same_id_cancellation_replay_validates_and_writes_nothing() -> None:
    store, command, _ = _cancel_ready_store()
    first_dec, first_rw, _ = await store.cancel_delegation_wave(
        command, "cancel-op-1", "2026-11-30T10:11:00Z"
    )
    snapshot = (
        dict(store.wave_cancellations),
        dict(store.cancellation_refs),
        dict(store.resolved_waves),
        dict(store.statuses),
    )

    replayed_dec, replayed_rw, is_replay = await store.cancel_delegation_wave(
        command, "cancel-op-1", "2026-11-30T10:12:00Z"
    )

    assert is_replay is True
    assert replayed_dec == first_dec
    assert replayed_rw == first_rw
    assert await store.get_cancellation_reference("parent-can-1", "wave-can-1") == "can-1"
    assert dict(store.wave_cancellations) == snapshot[0]
    assert dict(store.cancellation_refs) == snapshot[1]
    assert dict(store.resolved_waves) == snapshot[2]
    assert dict(store.statuses) == snapshot[3]


async def test_alternate_id_cancellation_replay_conflicts() -> None:
    from orchestrator.application.ports import (
        WaveAlreadyResolvedError,
        WaveCancellationConflictError,
    )

    store, command, _ = _cancel_ready_store()
    await store.cancel_delegation_wave(command, "cancel-op-1", "2026-11-30T10:11:00Z")

    alternate = WaveCancellationCommand(
        cancellation_decision_id="can-2",
        parent_task_id="parent-can-1",
        wave_id="wave-can-1",
    )
    with pytest.raises(WaveAlreadyResolvedError):
        await store.cancel_delegation_wave(alternate, "cancel-op-1", "2026-11-30T10:12:00Z")

    assert await store.get_cancellation_reference("parent-can-1", "wave-can-1") == "can-1"
    assert ("parent-can-1", "can-2") not in store.wave_cancellations

    store.cancellation_refs[("parent-can-1", "wave-can-1")] = "can-other"
    with pytest.raises(WaveCancellationConflictError):
        await store.cancel_delegation_wave(command, "cancel-op-1", "2026-11-30T10:13:00Z")


async def test_wrong_type_reference_fails_before_writes() -> None:
    store, command, _ = _cancel_ready_store()
    store.cancellation_refs[("parent-can-1", "wave-can-1")] = 42  # type: ignore[assignment]

    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.cancel_delegation_wave(command, "cancel-op-1", "2026-11-30T10:11:00Z")

    assert ("parent-can-1", "can-1") not in store.wave_cancellations
    assert ("parent-can-1", "wave-can-1") not in store.resolved_waves
    assert store.statuses["parent-can-1"] == "waiting_for_children"


async def test_mismatched_preexisting_reference_fails_before_writes() -> None:
    from orchestrator.application.ports import WaveCancellationConflictError

    store, command, _ = _cancel_ready_store()
    store.cancellation_refs[("parent-can-1", "wave-can-1")] = "can-other"

    with pytest.raises(WaveCancellationConflictError):
        await store.cancel_delegation_wave(command, "cancel-op-1", "2026-11-30T10:11:00Z")

    assert ("parent-can-1", "can-1") not in store.wave_cancellations
    assert ("parent-can-1", "wave-can-1") not in store.resolved_waves
    assert store.statuses["parent-can-1"] == "waiting_for_children"


async def test_legacy_cancelled_without_reference_is_not_backfilled_on_replay() -> None:
    store, command, _ = _cancel_ready_store()
    first_dec, first_rw, _ = await store.cancel_delegation_wave(
        command, "cancel-op-1", "2026-11-30T10:11:00Z"
    )
    del store.cancellation_refs[("parent-can-1", "wave-can-1")]
    assert await store.get_cancellation_reference("parent-can-1", "wave-can-1") is None

    replayed_dec, replayed_rw, is_replay = await store.cancel_delegation_wave(
        command, "cancel-op-1", "2026-11-30T10:12:00Z"
    )

    assert is_replay is True
    assert replayed_dec == first_dec
    assert replayed_rw == first_rw
    assert await store.get_cancellation_reference("parent-can-1", "wave-can-1") is None


async def test_reference_absent_for_non_cancelled_resolution() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await store.get_cancellation_reference("parent-never", "wave-never") is None


async def test_gateway_cancel_passes_reference_key_and_maps_reference_conflict() -> None:
    from orchestrator.application.ports import WaveCancellationConflictError

    t0, _, _, _ = _timestamps()
    gateway, mock_client = _mock_gateway()
    parent_id, wave_id = "parent-can-gw", "wave-can-gw"
    cont = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=("c1", "c2"),
        created_at=t0,
        updated_at=t0,
        continuation_version=2,
        state="active",
        wave_resolution=None,
        version=2,
    )
    deadline = derive_wave_deadline(
        work_complexity="medium",
        uncertainty_level="medium",
        required_child_count=2,
        planned_parallelism=2,
        min_duration_seconds=MIN_WAVE_DURATION_SECONDS,
        max_duration_seconds=MAX_WAVE_DURATION_SECONDS,
        accepted_at=t0,
    )
    wave = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=("c1", "c2"),
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline,
        accepted_at=t0,
    )

    async def _route_get(key: str) -> str | None:
        if key == f"task.lineage:{parent_id}":
            return canonical_json_dumps(
                TaskLineage(
                    task_id=parent_id, root_task_id=parent_id, parent_task_id=None
                ).to_dict()
            )
        if key == f"task.continuation:{parent_id}:2":
            return cont.to_json()
        if key == f"task.delegation_wave:{parent_id}:{wave_id}":
            return wave.to_json()
        raise AssertionError(f"unexpected GET {key}")

    mock_client.get = AsyncMock(side_effect=_route_get)
    command = WaveCancellationCommand(
        cancellation_decision_id="can-gw",
        parent_task_id=parent_id,
        wave_id=wave_id,
    )
    # The reference key array position is fixed before the script runs, so a
    # single conflict response proves both the KEYS[49] wiring and the mapping.
    mock_client.eval = AsyncMock(return_value=["CANCELLATION_REFERENCE_EXISTS"])
    with pytest.raises(WaveCancellationConflictError):
        await gateway.cancel_delegation_wave(command, "cancel-op-1", t0)

    assert mock_client.eval.await_count == 1
    _, key_count, *rest = mock_client.eval.await_args.args
    assert key_count == 53
    assert rest[48] == f"task.delegation_wave_cancellation_ref:{parent_id}:{wave_id}"


async def test_increment_4_lifecycle_eval_layouts() -> None:
    class EvalCaptured(Exception):
        pass

    parent, wave_id = "parent-layout", "wave-layout"
    now = "2026-11-30T10:00:00Z"
    store, cancel_command, (child, other) = _cancel_ready_store(parent, wave_id)
    cont = store.continuations[(parent, 2)]
    wave = store.accepted_waves[(parent, wave_id)]

    gateway, client = _mock_gateway()
    gateway.get_lineage = AsyncMock(side_effect=lambda task: TaskLineage(
        task_id=task, root_task_id=parent, parent_task_id=parent if task == child else None
    ))
    gateway.get_continuation = AsyncMock(return_value=cont)
    gateway.get_accepted_delegation_wave = AsyncMock(return_value=wave)
    latest = "1"

    async def get(key: str) -> str | None:
        if key == f"task.claim_deadline:{child}":
            return now
        if key == f"task.continuation_latest:{parent}":
            return latest
        raise AssertionError(f"Unexpected GET: {key}")

    client.get = AsyncMock(side_effect=get)
    client.eval = AsyncMock(side_effect=EvalCaptured)
    command = CompletionCommand(
        completion_command_id="completion-layout",
        assignment_id="assignment-layout",
        execution_kind="delegated_child",
        completed_result=TaskResult(task_id=child, output="result"),
    )
    index_keys = [
        "task.claimable_v1:general",
        "task.claimable_v1:research",
        "task.claimable_v1:analysis",
    ]
    appended = [
        f"task.required_capability:{parent}",
        *index_keys,
        "task.claimable_sequence_v1:research",
    ]
    child_fields = [
        "status", "claim", "fence", "outcome", "result", "lineage",
        "required_capability", "input", "child_completion",
    ]

    def slots(include_expiry: bool) -> list[str]:
        fields = child_fields + (["claim_expiry"] if include_expiry else [])
        return [
            f"task.{field}:{task}" + (":1" if field == "input" else "")
            for task in (child, other, child, child)
            for field in fields
        ]

    completion_prefix = [
        f"task.completion:{child}:completion-layout",
        f"task.status:{child}", f"task.claim:{child}", f"task.fence:{child}",
        f"task.outcome:{child}", f"task.result:{child}",
        f"task.assignment_completion:{child}:assignment-layout", f"task.lineage:{child}",
    ]
    timeout_prefix = [
        f"task.status:{child}", f"task.claim:{child}", f"task.claim_deadline:{child}",
        f"task.outcome:{child}", f"task.result:{child}", f"task.lineage:{child}",
    ]
    wave_prefix = [
        f"task.status:{parent}", f"task.children:{parent}", f"task.lineage:{parent}",
        f"task.continuation:{parent}:2", f"task.continuation_latest:{parent}",
        f"task.delegation_wave:{parent}:{wave_id}",
        f"task.delegation_wave_resolution:{parent}:{wave_id}",
    ]
    cases = (
        ("complete", COMPLETE_TURN_LUA, completion_prefix + [
            f"task.status:{parent}", f"task.children:{parent}", f"task.continuation:{parent}:1",
            f"task.continuation_latest:{parent}", f"task.child_completion:{child}",
            "agent.hints.research",
        ] + appended, 23),
        ("wave-complete", COMPLETE_WAVE_CHILD_TURN_LUA, completion_prefix + [
            f"task.child_completion:{child}", *wave_prefix, "agent.hints.research",
        ] + slots(False) + appended + ["task.delivery_expiry_v1:analysis"], 33),
        ("timeout", MATERIALIZE_CLAIM_TIMEOUT_LUA, timeout_prefix + [
            f"task.status:{parent}", f"task.children:{parent}", f"task.continuation:{parent}:1",
            f"task.continuation_latest:{parent}", f"task.child_completion:{child}",
            "agent.hints.research",
        ] + appended, 9),
        ("wave-timeout", MATERIALIZE_WAVE_CHILD_CLAIM_TIMEOUT_LUA, timeout_prefix + [
            f"task.child_completion:{child}", f"task.claim_expiry:{child}",
            *wave_prefix, "agent.hints.research",
        ] + slots(True) + appended + ["task.delivery_expiry_v1:analysis"], 18),
        ("evaluate", EVALUATE_WAVE_TIMEOUT_LUA, wave_prefix + [
            "agent.hints.research",
        ] + slots(True) + appended + ["task.delivery_expiry_v1:analysis"], 13),
        ("cancel", CANCEL_DELEGATION_WAVE_LUA, [
            f"task.delegation_wave_cancellation:{parent}:can-1", *wave_prefix,
        ] + slots(True) + [
            f"task.delegation_wave_cancellation_ref:{parent}:{wave_id}", *index_keys,
            "task.delivery_expiry_v1:analysis",
        ], 15),
    )
    for kind, script, expected_keys, argc in cases:
        latest = "2" if kind.startswith("wave-") else "1"
        client.eval.reset_mock()
        with pytest.raises(EvalCaptured):
            if kind in ("complete", "wave-complete"):
                await gateway.complete_turn(
                    child, command, "digest", 1, parent, parent, now, "principal", "agent"
                )
            elif kind in ("timeout", "wave-timeout"):
                await gateway.materialize_claim_timeout(child, now)
            elif kind == "evaluate":
                await gateway.evaluate_wave_timeout(WaveTimeoutEvaluationCommand(
                    parent_task_id=parent, wave_id=wave_id
                ), now)
            else:
                await gateway.cancel_delegation_wave(cancel_command, "operator", now)
        client.eval.assert_awaited_once()
        actual_script, key_count, *arguments = client.eval.await_args.args
        assert actual_script == script
        assert key_count == len(expected_keys)
        assert arguments[:key_count] == expected_keys
        argv = arguments[key_count:]
        assert len(argv) == argc
        if kind == "cancel":
            assert argv[:4] == [parent, wave_id, "can-1", "operator"]
            assert argv[-4:] == [child, other, child, child]
            assert str(MAX_CLAIMABLE_SEQUENCE) not in argv
            assert appended[0] not in expected_keys
            assert appended[-1] not in expected_keys
        else:
            assert argv[-1] == str(MAX_CLAIMABLE_SEQUENCE)
            if kind in ("wave-complete", "wave-timeout", "evaluate"):
                assert argv[-5:-1] == [child, other, child, child]
        if kind in ("complete", "wave-complete"):
            assert argv[:8] == [
                child, "assignment-layout", "principal", "agent", "delegated_child",
                "", "1", "completion-layout",
            ]
        elif kind in ("timeout", "wave-timeout"):
            assert argv[:3] == (
                [child, parent, "2026-11-30T10:00:00.000000Z"]
                if kind == "timeout" else [child, parent, wave_id]
            )
        elif kind == "evaluate":
            assert argv[:3] == [parent, wave_id, "2026-11-30T10:00:00.000000Z"]
        json_fields = {
            "complete": {12: "terminal_status", 13: "output", 14: "fencing_epoch",
                         17: "completion_command_id", 18: "hint_id", 19: "child_task_id",
                         20: "task_id", 21: "task_id"},
            "wave-complete": {12: "terminal_status", 13: "output", 14: "fencing_epoch",
                              17: "completion_command_id", 18: "hint_id", 19: "child_task_id",
                              20: "task_id", 21: "task_id", 26: "wave_resolution",
                              27: "wave_resolution"},
            "timeout": {3: "terminal_status", 4: "task_id", 5: "task_id",
                        6: "child_task_id", 7: "hint_id"},
            "wave-timeout": {4: "terminal_status", 5: "task_id", 6: "task_id",
                             7: "child_task_id", 8: "hint_id", 11: "wave_resolution",
                             12: "wave_resolution"},
            "evaluate": {5: "wave_resolution", 6: "task_id", 7: "hint_id"},
            "cancel": {8: "cancellation_decision_id", 9: "wave_id", 10: "task_id"},
        }
        for position, field in json_fields[kind].items():
            assert field in json.loads(argv[position])

    client.eval.reset_mock()
    root_command = CompletionCommand(
        completion_command_id="root-completion",
        assignment_id="root-assignment",
        execution_kind="initial",
        completed_result=TaskResult(task_id="root-layout", output="result"),
    )
    with pytest.raises(EvalCaptured):
        await gateway.complete_turn(
            "root-layout", root_command, "digest", 1, None, "root-layout",
            now, "principal", "agent",
        )
    client.eval.assert_awaited_once()
    root_args = client.eval.await_args.args
    assert root_args[0] == COMPLETE_TURN_LUA
    assert root_args[1] == 19
    assert root_args[2 + 14:2 + 19] == (
        "task.required_capability:root-layout", *index_keys,
        "task.claimable_sequence_v1:research",
    )


def test_cancel_lua_binds_reference_through_keys_only() -> None:
    assert "local cancellation_ref_key = KEYS[49]" in CANCEL_DELEGATION_WAVE_LUA
    assert "local claimable_general_key = KEYS[50]" in CANCEL_DELEGATION_WAVE_LUA
    assert "local claimable_research_key = KEYS[51]" in CANCEL_DELEGATION_WAVE_LUA
    assert "local claimable_analysis_key = KEYS[52]" in CANCEL_DELEGATION_WAVE_LUA
    assert "redis.call('SET', cancellation_ref_key, cancellation_decision_id)" in (
        CANCEL_DELEGATION_WAVE_LUA
    )
    assert "task.delegation_wave_cancellation_ref:" not in CANCEL_DELEGATION_WAVE_LUA
    phase2 = CANCEL_DELEGATION_WAVE_LUA.index("PHASE 2")
    head = CANCEL_DELEGATION_WAVE_LUA[:phase2]
    assert "cancellation_ref_key" in head
    assert "CANCELLATION_REFERENCE_EXISTS" in head


async def test_stored_status_read_is_side_effect_free() -> None:
    store = InMemoryAuthoritativeTaskStore()
    store.statuses["t-pending"] = "pending"
    store.claim_deadlines["t-pending"] = "2020-01-01T00:00:00Z"
    before = dict(store.statuses)

    assert await store.get_stored_status("t-pending") == "pending"
    assert await store.get_stored_status("t-missing") is None
    assert dict(store.statuses) == before
    assert "t-pending" not in store.terminal_outcomes

    gateway, mock_client = _mock_gateway()
    status_doc = {"status": "pending", "task_id": "t-pending", "updated_at": "2026-11-30T10:00:00Z"}
    mock_client.get = AsyncMock(return_value=json.dumps(status_doc))
    assert await gateway.get_stored_status("t-pending") == "pending"
    mock_client.get.assert_awaited_once_with("task.status:t-pending")
    assert mock_client.eval.await_count == 0

    mock_client.get = AsyncMock(return_value=None)
    assert await gateway.get_stored_status("t-missing") is None

    mock_client.get = AsyncMock(return_value="not-json")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_stored_status("t-pending")

    mock_client.get = AsyncMock(return_value=json.dumps({"task_id": "t-pending"}))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_stored_status("t-pending")

    mock_client.get = AsyncMock(side_effect=ResponseError("WRONGTYPE flow"))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_stored_status("t-pending")


async def test_optional_fence_preserves_none_versus_zero() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await store.get_optional_fence("t-missing") is None
    store.fences["t-zero"] = 0
    store.fences["t-pos"] = 3
    assert await store.get_optional_fence("t-zero") == 0
    assert await store.get_optional_fence("t-pos") == 3
    store.fences["t-neg"] = -1
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_optional_fence("t-neg")

    gateway, mock_client = _mock_gateway()
    mock_client.get = AsyncMock(return_value=None)
    assert await gateway.get_optional_fence("t-missing") is None
    mock_client.get = AsyncMock(return_value="0")
    assert await gateway.get_optional_fence("t-zero") == 0
    mock_client.get = AsyncMock(return_value=b"3")
    assert await gateway.get_optional_fence("t-pos") == 3
    for bad in ("-1", "abc", "1.5", "", " 1"):
        mock_client.get = AsyncMock(return_value=bad)
        with pytest.raises(CorruptAuthoritativeRecordError):
            await gateway.get_optional_fence("t-bad")
    mock_client.get = AsyncMock(side_effect=ResponseError("WRONGTYPE flow"))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_optional_fence("t-bad")


async def test_typed_routing_never_consults_events_and_distinguishes_absence_from_corruption() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await store.get_typed_routing("t-missing") is None
    routing = RoutingDecision.from_dict(_valid_routing_dict("t-route"))
    store.routing_decisions["t-route"] = routing
    assert await store.get_typed_routing("t-route") == routing
    store.routing_decisions["t-bad"] = "not-a-record"  # type: ignore[assignment]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_typed_routing("t-bad")

    gateway, mock_client = _mock_gateway()

    async def _no_events(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("agent.events must never be consulted")

    gateway.events = _no_events  # type: ignore[method-assign]
    mock_client.get = AsyncMock(return_value=json.dumps(_valid_routing_dict("t-route")))
    assert (await gateway.get_typed_routing("t-route")).task_id == "t-route"
    mock_client.get.assert_awaited_once_with("task.routing:t-route")

    mock_client.get = AsyncMock(return_value=None)
    assert await gateway.get_typed_routing("t-missing") is None

    mock_client.get = AsyncMock(return_value="not-json")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_typed_routing("t-route")

    mock_client.get = AsyncMock(return_value=json.dumps({"task_id": "t-route"}))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_typed_routing("t-route")

    mock_client.get = AsyncMock(side_effect=ResponseError("WRONGTYPE flow"))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_typed_routing("t-route")


async def test_complete_set_reads_return_exact_membership() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await store.get_consumed_grants("p-missing") == []
    assert await store.get_delegation_decisions("p-missing") == []
    assert await store.get_consumed_waves("p-missing") == []
    store.consumed_grants["p-1"] = {"g2", "g1"}
    store.delegation_decisions["p-1"] = {"d1"}
    store.consumed_waves["p-1"] = {"1"}
    assert await store.get_consumed_grants("p-1") == ["g1", "g2"]
    assert await store.get_delegation_decisions("p-1") == ["d1"]
    assert await store.get_consumed_waves("p-1") == ["1"]
    store.consumed_grants["p-bad"] = "poisoned"  # type: ignore[assignment]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_consumed_grants("p-bad")

    gateway, mock_client = _mock_gateway()
    mock_client.type = AsyncMock(return_value="set")
    mock_client.smembers = AsyncMock(return_value={"g2", "g1"})
    first = await gateway.get_consumed_grants("p-1")
    assert first == ["g1", "g2"]
    assert await gateway.get_consumed_grants("p-1") == first

    mock_client.type = AsyncMock(return_value="none")
    assert await gateway.get_delegation_decisions("p-missing") == []

    mock_client.type = AsyncMock(return_value="string")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_consumed_waves("p-1")

    mock_client.type = AsyncMock(side_effect=ResponseError("WRONGTYPE flow"))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_consumed_grants("p-1")


async def test_scard_and_smembers_reads_are_separately_testable() -> None:
    gateway, mock_client = _mock_gateway()
    mock_client.scard = AsyncMock(return_value=2)
    mock_client.smembers = AsyncMock(side_effect=AssertionError("SMEMBERS must not run"))
    mock_client.type = AsyncMock(side_effect=AssertionError("TYPE must not run"))
    assert await gateway.get_recovery_decision_count("t-1") == 2
    mock_client.scard.assert_awaited_once_with("task.recovery_decisions:t-1")

    mock_client.scard = AsyncMock(side_effect=AssertionError("SCARD must not run"))
    mock_client.type = AsyncMock(return_value="set")
    mock_client.smembers = AsyncMock(return_value={"rec-2", "rec-1"})
    assert await gateway.get_recovery_decision_ids("t-1") == ["rec-1", "rec-2"]
    mock_client.smembers.assert_awaited_once_with("task.recovery_decisions:t-1")

    mock_client.type = AsyncMock(return_value="none")
    assert await gateway.get_recovery_decision_ids("t-missing") == []
    mock_client.scard = AsyncMock(return_value=0)
    assert await gateway.get_recovery_decision_count("t-missing") == 0

    mock_client.type = AsyncMock(return_value="string")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_recovery_decision_ids("t-1")
    mock_client.scard = AsyncMock(side_effect=ResponseError("WRONGTYPE flow"))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_recovery_decision_count("t-1")


async def test_raw_recovery_member_validation_rejects_invalid_ids() -> None:
    store = InMemoryAuthoritativeTaskStore()
    store.recovery_index["t-1"] = {"rec-1"}
    assert await store.get_recovery_decision_ids("t-1") == ["rec-1"]
    for bad_member in ("", " rec-1", "rec-1 ", "   ", "r" * (MAX_RECOVERY_DECISION_ID_BYTES + 1)):
        store.recovery_index["t-bad"] = {bad_member}
        with pytest.raises(CorruptAuthoritativeRecordError):
            await store.get_recovery_decision_ids("t-bad")
    store.recovery_index["t-bytes"] = {b"\xff\xfe"}
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_recovery_decision_ids("t-bytes")

    gateway, mock_client = _mock_gateway()
    mock_client.type = AsyncMock(return_value="set")
    mock_client.smembers = AsyncMock(return_value=["rec-1"])
    assert await gateway.get_recovery_decision_ids("t-1") == ["rec-1"]
    for bad_member in ("", " rec-1", "r" * (MAX_RECOVERY_DECISION_ID_BYTES + 1), b"\xff\xfe"):
        mock_client.smembers = AsyncMock(return_value=[bad_member])
        with pytest.raises(CorruptAuthoritativeRecordError):
            await gateway.get_recovery_decision_ids("t-bad")


async def test_cancellation_reference_validation_rejects_invalid_values() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await store.get_cancellation_reference("p-missing", "w-missing") is None
    store.cancellation_refs[("p-1", "w-1")] = "can-1"
    assert await store.get_cancellation_reference("p-1", "w-1") == "can-1"
    for bad in ("", " can-1", "can-1 ", "c" * (MAX_WAVE_IDENTIFIER_BYTES + 1), b"\xff\xfe"):
        store.cancellation_refs[("p-bad", "w-bad")] = bad  # type: ignore[assignment]
        with pytest.raises(CorruptAuthoritativeRecordError):
            await store.get_cancellation_reference("p-bad", "w-bad")

    gateway, mock_client = _mock_gateway()
    mock_client.get = AsyncMock(return_value=None)
    assert await gateway.get_cancellation_reference("p-missing", "w-missing") is None
    mock_client.get = AsyncMock(return_value="can-1")
    assert await gateway.get_cancellation_reference("p-1", "w-1") == "can-1"
    for bad in ("", " can-1", "c" * (MAX_WAVE_IDENTIFIER_BYTES + 1), b"\xff\xfe"):
        mock_client.get = AsyncMock(return_value=bad)
        with pytest.raises(CorruptAuthoritativeRecordError):
            await gateway.get_cancellation_reference("p-bad", "w-bad")
    mock_client.get = AsyncMock(side_effect=ResponseError("WRONGTYPE flow"))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_cancellation_reference("p-1", "w-1")


async def test_assignment_yield_union_read_v1_v2_absent_and_corrupt() -> None:
    store = InMemoryAuthoritativeTaskStore()
    assert await store.get_assignment_yield("p-yield-1", "assign-missing") is None
    store.yield_records[("p-yield-1", "assign-y1")] = _valid_yield_v1_record()
    store.yield_records[("p-yield-1", "assign-y2")] = _valid_yield_v2_record()
    v1 = await store.get_assignment_yield("p-yield-1", "assign-y1")
    v2 = await store.get_assignment_yield("p-yield-1", "assign-y2")
    assert isinstance(v1, AssignmentYieldRecord)
    assert v1.continuation_version == 1
    assert isinstance(v2, WaveYieldRecord)
    assert v2.continuation_version == 2

    contradictory = AssignmentYieldRecord(
        assignment_id="assign-y1",
        parent_task_id="p-yield-1",
        principal_id="principal-1",
        proposal_id="prop-y1",
        child_task_id="child-y1",
        delegation_decision_id="dec-y1",
        yielded_at="2026-11-30T10:00:00Z",
        continuation_version=2,
    )
    store.yield_records[("p-yield-1", "assign-bad")] = contradictory
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_assignment_yield("p-yield-1", "assign-bad")
    store.yield_records[("p-yield-1", "assign-raw")] = {"not": "a record"}  # type: ignore[assignment]
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_assignment_yield("p-yield-1", "assign-raw")

    gateway, mock_client = _mock_gateway()
    mock_client.get = AsyncMock(return_value=None)
    assert await gateway.get_assignment_yield("p-yield-1", "assign-missing") is None
    mock_client.get = AsyncMock(return_value=json.dumps(_valid_v1_yield_dict()))
    gw_v1 = await gateway.get_assignment_yield("p-yield-1", "assign-y1")
    assert isinstance(gw_v1, AssignmentYieldRecord)
    mock_client.get = AsyncMock(return_value=json.dumps(_valid_v2_yield_dict()))
    gw_v2 = await gateway.get_assignment_yield("p-yield-1", "assign-y2")
    assert isinstance(gw_v2, WaveYieldRecord)

    assert gw_v1 == v1
    assert gw_v2 == v2

    mock_client.get = AsyncMock(return_value="not-json")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_assignment_yield("p-yield-1", "assign-y1")

    ambiguous = _valid_v1_yield_dict()
    ambiguous["continuation_version"] = 2
    mock_client.get = AsyncMock(return_value=json.dumps(ambiguous))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_assignment_yield("p-yield-1", "assign-y1")

    crossed = _valid_v1_yield_dict()
    crossed["yield_reason"] = "delegation_wave"
    mock_client.get = AsyncMock(return_value=json.dumps(crossed))
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_assignment_yield("p-yield-1", "assign-y1")


async def test_assignment_yield_grant_version_cross_check() -> None:
    store = InMemoryAuthoritativeTaskStore()
    store.yield_records[("p-yield-1", "assign-y1")] = _valid_yield_v1_record()
    store.yield_records[("p-yield-1", "assign-y2")] = _valid_yield_v2_record()

    assert await store.get_assignment_yield("p-yield-1", "assign-y1", expected_grant_version=1)
    assert await store.get_assignment_yield("p-yield-1", "assign-y2", expected_grant_version=2)
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_assignment_yield("p-yield-1", "assign-y1", expected_grant_version=2)
    with pytest.raises(CorruptAuthoritativeRecordError):
        await store.get_assignment_yield("p-yield-1", "assign-y2", expected_grant_version=1)

    gateway, mock_client = _mock_gateway()
    mock_client.get = AsyncMock(return_value=json.dumps(_valid_v2_yield_dict()))
    assert await gateway.get_assignment_yield(
        "p-yield-1", "assign-y2", expected_grant_version=2
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await gateway.get_assignment_yield(
            "p-yield-1", "assign-y2", expected_grant_version=1
        )


def test_discriminator_never_falls_back_between_yield_types() -> None:
    v2_as_v1 = _valid_v2_yield_dict()
    v2_as_v1["version"] = 1
    with pytest.raises(ValueError):
        discriminate_assignment_yield(v2_as_v1)
    v1_as_v2 = _valid_v1_yield_dict()
    v1_as_v2["version"] = 2
    with pytest.raises(ValueError):
        discriminate_assignment_yield(v1_as_v2)
    with pytest.raises((TypeError, ValueError)):
        discriminate_assignment_yield("not-a-dict")  # type: ignore[arg-type]


def test_recovery_trace_bounds_are_configured_and_mutually_consistent() -> None:
    assert MAX_RECOVERY_DECISION_ID_BYTES == 256
    assert MAX_RECOVERY_DECISION_ID_BYTES == MAX_WAVE_IDENTIFIER_BYTES
    assert MAX_RECOVERY_DECISION_RECORD_BYTES == 16 * 1024
    assert MAX_RECOVERY_TRACE_DECISIONS == 64
    assert MAX_RECOVERY_TRACE_BYTES == (
        MAX_RECOVERY_TRACE_DECISIONS * MAX_RECOVERY_DECISION_RECORD_BYTES
    )


async def test_scard_before_smembers_discipline_is_explicit() -> None:
    store = InMemoryAuthoritativeTaskStore()
    store.recovery_index["t-big"] = {f"rec-{i:03d}" for i in range(MAX_RECOVERY_TRACE_DECISIONS + 1)}

    async def _no_smembers(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("SMEMBERS must not run once the bound is exceeded")

    count = await store.get_recovery_decision_count("t-big")
    assert count == MAX_RECOVERY_TRACE_DECISIONS + 1
    if count > MAX_RECOVERY_TRACE_DECISIONS:
        bound_exceeded = True
    else:  # pragma: no cover - documents the only path that reaches SMEMBERS
        bound_exceeded = False
        await store.get_recovery_decision_ids("t-big")
    assert bound_exceeded is True
    store.get_recovery_decision_ids = _no_smembers  # type: ignore[method-assign]
    if count > MAX_RECOVERY_TRACE_DECISIONS:
        pass
    else:  # pragma: no cover
        await store.get_recovery_decision_ids("t-big")
    del store.get_recovery_decision_ids

    store.recovery_index["t-small"] = {"rec-2", "rec-1"}
    small_count = await store.get_recovery_decision_count("t-small")
    assert small_count <= MAX_RECOVERY_TRACE_DECISIONS
    members = await store.get_recovery_decision_ids("t-small")
    assert await store.get_recovery_decision_count("t-small") == small_count
    assert members == ["rec-1", "rec-2"]
    total_bytes = 0
    for member in members:
        record = await store.get_recovery_decision("t-small", member)
        if record is not None:
            total_bytes += len(record.to_json().encode("utf-8"))
    assert total_bytes <= MAX_RECOVERY_TRACE_BYTES


async def test_index_members_cross_validate_against_decision_records() -> None:
    store, first_command = _recovery_ready_store()
    await store.resolve_expired_claim(first_command, "operator-1", "2026-11-30T10:11:00Z")
    store.statuses["task-rec-1"] = "recovery_required"
    store.fences["task-rec-1"] = 2
    store.claim_expiries["task-rec-1"] = _expiry_record("task-rec-1", epoch=2)
    second_command = RecoveryDecisionCommand(
        recovery_decision_id="rec-2",
        task_id="task-rec-1",
        expired_claim_id="claim-1",
        expired_assignment_id="assign-1",
        expired_fencing_epoch=2,
    )
    await store.resolve_expired_claim(second_command, "operator-1", "2026-11-30T10:21:00Z")

    members = await store.get_recovery_decision_ids("task-rec-1")
    assert members == ["rec-1", "rec-2"]
    epochs: list[int] = []
    for member in members:
        record = await store.get_recovery_decision("task-rec-1", member)
        assert record is not None
        assert member == record.recovery_decision_id
        assert record.task_id == "task-rec-1"
        assert record.semantic_fingerprint == compute_recovery_decision_fingerprint(
            task_id=record.task_id,
            expired_claim_id=record.expired_claim_id,
            expired_assignment_id=record.expired_assignment_id,
            expired_fencing_epoch=record.expired_fencing_epoch,
            disposition=record.disposition,
        )
        epochs.append(record.expired_fencing_epoch)
        assert record.resolved_at == record.resolved_at.strip()
    assert epochs == [1, 2]
    assert len(set(epochs)) == len(epochs)


def test_authoritative_trace_reader_surface_is_narrow_and_structural() -> None:
    methods = {name for name in dir(AuthoritativeTraceReader) if not name.startswith("_")}
    assert "get_status" not in methods
    assert "events" not in methods
    assert "agent.events" not in str(methods)
    assert methods
    assert all(name.startswith("get_") for name in methods)
    for required in (
        "get_lineage",
        "get_children",
        "get_stored_status",
        "get_active_claim",
        "get_optional_fence",
        "get_typed_routing",
        "get_latest_continuation_version",
        "get_continuation",
        "get_consumed_grants",
        "get_delegation_decisions",
        "get_consumed_waves",
        "get_authority_grant",
        "get_assignment_yield",
        "get_delegation_proposal",
        "get_delegation_wave_proposal",
        "get_claim_expiry",
        "get_recovery_decision_count",
        "get_recovery_decision_ids",
        "get_recovery_decision",
        "get_cancellation_reference",
        "get_wave_cancellation_record",
        "get_accepted_delegation_wave",
        "get_resolved_delegation_wave",
        "get_child_completion_marker",
        "get_child_claim_deadline",
    ):
        assert required in methods, required

    store = InMemoryAuthoritativeTaskStore()
    assert isinstance(store, AuthoritativeTraceReader)
    gateway = RedisGateway(
        "redis://localhost:6379/15", allow_unauthenticated_local_test=True
    )
    assert isinstance(gateway, AuthoritativeTraceReader)


def test_no_trace_store_route_or_assembler_surface_is_added() -> None:
    import orchestrator.infrastructure.redis_adapter as adapter_module

    source_names = set(dir(adapter_module))
    for forbidden in ("TraceAssembler", "assemble_trace", "trace_store", "TraceStore"):
        assert forbidden not in source_names


def _acl_user_lines() -> dict[str, str]:
    from pathlib import Path

    template = Path(__file__).resolve().parents[1] / "infrastructure" / "redis" / "users.acl.template"
    lines = template.read_text().splitlines()
    return {
        match.group(1): line
        for line in lines
        if (match := re.match(r"user ([^ ]+) ", line)) is not None
    }


def test_orchestrator_acl_covers_both_discovery_families() -> None:
    users = _acl_user_lines()
    orchestrator = users["orchestrator"]
    assert "~task.recovery_decisions:*" in orchestrator
    assert "~task.delegation_wave_cancellation_ref:*" in orchestrator


def test_disabled_default_user_gains_only_write_only_discovery_selectors() -> None:
    users = _acl_user_lines()
    default = users["default"]
    assert default.startswith("user default off resetpass resetkeys resetchannels -@all")
    assert ">" not in default
    assert "%W~task.recovery_decisions:*" in default
    assert "%W~task.delegation_wave_cancellation_ref:*" in default
    assert "(+sadd" in default and "%W~task.recovery_decisions:*" in default.split("(+sadd")[1].split(")")[0]
    assert "(+set" in default and "%W~task.delegation_wave_cancellation_ref:*" in (
        default.split("(+set")[1].split(")")[0]
    )
    assert "%R~" not in default
    for read_group in ("(+get", "(+smembers", "(+scard", "(+sismember", "(+exists", "(+type"):
        assert read_group not in default


def test_runtime_and_healthcheck_authority_unchanged() -> None:
    users = _acl_user_lines()
    for identity in ("worker-1", "research-agent-1", "research-agent-2", "analysis-agent-1"):
        assert "~task." not in users[identity]
    assert users["healthcheck"].strip() == (
        "user healthcheck on #@@HEALTHCHECK_SHA256@@ resetkeys resetchannels -@all +ping"
    )


def test_replay_projection_inventory_includes_both_families() -> None:
    from pathlib import Path

    projection_path = (
        Path(__file__).resolve().parents[1]
        / "infrastructure"
        / "redis"
        / "replay_projection.json"
    )
    projection = json.loads(projection_path.read_text())
    qualifying = set(projection["qualifying_pairs"])
    assert "SADD:task.recovery_decisions:*" in qualifying
    assert "SET:task.delegation_wave_cancellation_ref:*" in qualifying
    assert not {
        "GET:task.recovery_decisions:*",
        "SMEMBERS:task.recovery_decisions:*",
        "SCARD:task.recovery_decisions:*",
        "SISMEMBER:task.recovery_decisions:*",
        "GET:task.delegation_wave_cancellation_ref:*",
        "SET:task.recovery_decisions:*",
        "SADD:task.delegation_wave_cancellation_ref:*",
    } & qualifying
    default_rule = projection["default_rule"]
    assert "%W~task.recovery_decisions:*" in default_rule
    assert "%W~task.delegation_wave_cancellation_ref:*" in default_rule
    resolve = projection["lua_scripts"]["RESOLVE_EXPIRED_CLAIM_LUA"]
    assert resolve["invocation_families"]["7"] == ["task.recovery_decisions:*"]
    assert any(
        mutation["keys_index"] == 7 and mutation["command"] == "SADD"
        for mutation in resolve["mutations"]
    )
    wave_child = projection["lua_scripts"]["RESOLVE_WAVE_CHILD_EXPIRED_CLAIM_LUA"]
    assert wave_child["invocation_families"]["15"] == ["task.recovery_decisions:*"]
    assert any(
        mutation["keys_index"] == 15 and mutation["command"] == "SADD"
        for mutation in wave_child["mutations"]
    )
    cancel = projection["lua_scripts"]["CANCEL_DELEGATION_WAVE_LUA"]
    assert cancel["invocation_families"]["49"] == ["task.delegation_wave_cancellation_ref:*"]
    assert any(
        mutation["keys_index"] == 49 and mutation["command"] == "SET"
        for mutation in cancel["mutations"]
    )


@pytest.mark.redis
async def test_live_recovery_index_atomic_write_replay_and_conflict(clean_gateway) -> None:
    from orchestrator.application.ports import RecoveryConflictError

    gw = clean_gateway
    t0, future_lease, future_now, future_resolve = _timestamps()
    task_id = "task-live-rec-1"
    await gw.register_root_task(
        TaskRequested(
            task_id=task_id,
            root_task_id=task_id,
            parent_task_id=None,
            prompt="Live recovery index",
            created_at=t0,
            version=2,
        ),
        required_capability="general",
    )
    await gw.update_status(task_id, "pending")
    claim_one = ActiveClaim(
        task_id=task_id,
        assignment_id="assign-live-1",
        claim_id="claim-live-1",
        root_task_id=task_id,
        turn_id="turn-live-1",
        runtime_principal_id="principal-worker-1",
        bound_agent_id="worker-1",
        assigned_capability="general",
        execution_kind="initial",
        fencing_epoch=1,
        proof_digest="f" * 64,
        request_id="req-live-1",
        claimed_at=t0,
        delivery_expires_at=future_lease,
        prior_claimable_status="pending",
    )
    await gw.atomic_claim_task(task_id, claim_one, grant=None, now=t0)
    await gw.acknowledge_claim(task_id, "assign-live-1", "principal-worker-1", t0, execution_expires_at=t0)
    await gw.transition_expired_claim(task_id, now=future_now)
    first_cmd = RecoveryDecisionCommand(
        recovery_decision_id="rec-live-1",
        task_id=task_id,
        expired_claim_id="claim-live-1",
        expired_assignment_id="assign-live-1",
        expired_fencing_epoch=1,
    )
    first_rec, first_replay = await gw.resolve_expired_claim(first_cmd, "operator-live-1", future_resolve)
    assert first_replay is False
    assert await gw.get_recovery_decision_ids(task_id) == ["rec-live-1"]
    assert await gw.get_recovery_decision_count(task_id) == 1
    assert await gw.get_recovery_decision(task_id, "rec-live-1") == first_rec

    second_rec, second_replay = await gw.resolve_expired_claim(first_cmd, "operator-live-1", future_resolve)
    assert second_replay is True
    assert second_rec == first_rec
    assert await gw.get_recovery_decision_ids(task_id) == ["rec-live-1"]

    conflicting = RecoveryDecisionCommand(
        recovery_decision_id="rec-live-1",
        task_id=task_id,
        expired_claim_id="claim-OTHER",
        expired_assignment_id="assign-live-1",
        expired_fencing_epoch=1,
    )
    with pytest.raises(RecoveryConflictError):
        await gw.resolve_expired_claim(conflicting, "operator-live-1", future_resolve)
    assert await gw.get_recovery_decision_ids(task_id) == ["rec-live-1"]

    resolve_dt = datetime.strptime(future_resolve, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)
    ack2_at = (resolve_dt + timedelta(seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
    lease2_at = (resolve_dt + timedelta(seconds=310)).strftime("%Y-%m-%dT%H:%M:%SZ")
    trans2_at = (resolve_dt + timedelta(seconds=610)).strftime("%Y-%m-%dT%H:%M:%SZ")
    resolve2_at = (resolve_dt + timedelta(seconds=620)).strftime("%Y-%m-%dT%H:%M:%SZ")
    claim_two = ActiveClaim(
        task_id=task_id,
        assignment_id="assign-live-2",
        claim_id="claim-live-2",
        root_task_id=task_id,
        turn_id="turn-live-2",
        runtime_principal_id="principal-worker-1",
        bound_agent_id="worker-1",
        assigned_capability="general",
        execution_kind="initial",
        fencing_epoch=2,
        proof_digest="f" * 64,
        request_id="req-live-2",
        claimed_at=ack2_at,
        delivery_expires_at=lease2_at,
        prior_claimable_status="pending",
    )
    await gw.atomic_claim_task(task_id, claim_two, grant=None, now=ack2_at)
    await gw.acknowledge_claim(task_id, "assign-live-2", "principal-worker-1", ack2_at, execution_expires_at=ack2_at)
    await gw.transition_expired_claim(task_id, now=trans2_at)
    second_cmd = RecoveryDecisionCommand(
        recovery_decision_id="rec-live-2",
        task_id=task_id,
        expired_claim_id="claim-live-2",
        expired_assignment_id="assign-live-2",
        expired_fencing_epoch=2,
    )
    await gw.resolve_expired_claim(second_cmd, "operator-live-1", resolve2_at)
    assert await gw.get_recovery_decision_ids(task_id) == ["rec-live-1", "rec-live-2"]
    assert await gw.get_recovery_decision_count(task_id) == 2


@pytest.mark.redis
async def test_live_cancellation_reference_atomic_write_replay_and_conflict(clean_gateway) -> None:
    from orchestrator.application.ports import WaveCancellationConflictError

    gw = clean_gateway
    t0, future_lease, _, _ = _timestamps()
    parent_id = "task-live-wave-cancel"
    wave_id = "wave-live-1"
    c1, c2 = f"{parent_id}-c1", f"{parent_id}-c2"
    await gw.register_root_task(
        TaskRequested(
            task_id=parent_id,
            root_task_id=parent_id,
            parent_task_id=None,
            prompt="Live cancel reference",
            created_at=t0,
            version=2,
        ),
        initial_status="pending",
        required_capability="research",
    )
    await gw._client.set(
        f"task.authority:{parent_id}",
        RootAuthorityRecord.create_wave_baseline(
            parent_id, max_children_per_wave=2, created_at=t0
        ).to_json(),
    )
    grant = DelegationGrantV2(
        grant_id="grant-live-wk",
        root_task_id=parent_id,
        issued_to_assignment_id="assign-live-wk",
        issued_to_principal_id="principal-research-1",
        fencing_epoch=1,
        turn_id="turn-live-wk",
        issued_at=t0,
        max_children=2,
    )
    claim = ActiveClaim(
        task_id=parent_id,
        assignment_id="assign-live-wk",
        claim_id="claim-live-wk",
        root_task_id=parent_id,
        turn_id="turn-live-wk",
        runtime_principal_id="principal-research-1",
        bound_agent_id="research-agent-1",
        assigned_capability="research",
        execution_kind="initial",
        fencing_epoch=1,
        proof_digest="6" * 64,
        request_id="req-live-wk",
        claimed_at=t0,
        delivery_expires_at=future_lease,
        delegation_grant_id="grant-live-wk",
        prior_claimable_status="pending",
    )
    await gw.atomic_claim_task(parent_id, claim, grant=grant, now=t0)
    await gw.acknowledge_claim(parent_id, "assign-live-wk", "principal-research-1", t0)
    artifact = StageArtifact(
        artifact_id="art-live-wk",
        producing_task_id=parent_id,
        artifact_type="research_material",
        content={"material": "live wk"},
        created_at=t0,
        producing_turn_id="turn-live-wk",
        artifact_version=1,
        payload_schema_version=1,
        sealed=True,
    )
    await gw.save_stage_artifact(artifact, "assign-live-wk", "principal-research-1", 1)
    ref = ArtifactReference(artifact_id="art-live-wk", producing_task_id=parent_id, artifact_version=1)
    request = DelegationWaveProposalRequest(
        proposal_id="prop-live-wk",
        items=(
            DelegationWaveProposalItem(item_id="i1", child_intent="WK 1", artifact_reference=ref),
            DelegationWaveProposalItem(item_id="i2", child_intent="WK 2", artifact_reference=ref),
        ),
        barrier_policy="WAIT_ALL",
    )
    deadline = derive_wave_deadline(
        work_complexity=request.work_complexity,
        uncertainty_level=request.uncertainty_level,
        required_child_count=2,
        planned_parallelism=2,
        min_duration_seconds=MIN_WAVE_DURATION_SECONDS,
        max_duration_seconds=MAX_WAVE_DURATION_SECONDS,
        accepted_at=t0,
    )
    accepted = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=(c1, c2),
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline,
        accepted_at=t0,
    )
    proposal = DelegationWaveProposalRecord(
        parent_task_id=parent_id,
        proposal_id="prop-live-wk",
        wave_id=wave_id,
        delegation_decision_id="dec-live-wk",
        assignment_id="assign-live-wk",
        runtime_principal_id="principal-research-1",
        bound_agent_id="research-agent-1",
        fencing_epoch=1,
        proof_digest="6" * 64,
        proposal_fingerprint=compute_wave_proposal_fingerprint(
            parent_task_id=parent_id,
            assignment_id="assign-live-wk",
            request=request,
        ),
        delegation_grant_id="grant-live-wk",
        required_child_task_ids=(c1, c2),
        barrier_policy="WAIT_ALL",
        accepted_at=t0,
        wave_deadline=deadline.wave_deadline,
        child_claim_deadline=future_lease,
    )
    continuation = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=(c1, c2),
        created_at=t0,
        updated_at=t0,
        input_version=1,
        continuation_capability="research",
        stage="incorporate_analysis_child",
        control_fields={},
        artifact_references=(ref,),
        continuation_version=2,
        state="active",
        wave_resolution=None,
    )
    inputs = [
        TaskInput(task_id=cid, prompt=intent, created_at=t0, input_version=1, artifact_references=(ref,))
        for cid, intent in ((c1, "WK 1"), (c2, "WK 2"))
    ]
    hints = [
        WakeUpHint(hint_id=f"hint-{cid}", capability="analysis", created_at=t0, execution_kind="delegated_child", task_id=cid)
        for cid in (c1, c2)
    ]
    yield_record = WaveYieldRecord(
        assignment_id="assign-live-wk",
        parent_task_id=parent_id,
        principal_id="principal-research-1",
        proposal_id="prop-live-wk",
        wave_id=wave_id,
        required_child_task_ids=(c1, c2),
        delegation_decision_id="dec-live-wk",
        yielded_at=t0,
    )
    await gw.accept_delegation_wave(
        parent_id, proposal, accepted, inputs, continuation, yield_record, hints,
        expected_fencing_epoch=1, now=t0,
    )

    command = WaveCancellationCommand(
        cancellation_decision_id="can-live-1",
        parent_task_id=parent_id,
        wave_id=wave_id,
    )
    cancel_rec, resolved, replayed = await gw.cancel_delegation_wave(command, "cancel-op-live", t0)
    assert replayed is False
    assert resolved.resolution == "CANCELLED"
    assert cancel_rec.cancellation_decision_id == "can-live-1"
    assert await gw.get_cancellation_reference(parent_id, wave_id) == "can-live-1"
    assert await gw.get_wave_cancellation_record(parent_id, "can-live-1") == cancel_rec

    replay_rec, _, is_replay = await gw.cancel_delegation_wave(command, "cancel-op-live", t0)
    assert is_replay is True
    assert replay_rec == cancel_rec
    assert await gw.get_cancellation_reference(parent_id, wave_id) == "can-live-1"

    alternate = WaveCancellationCommand(
        cancellation_decision_id="can-live-2",
        parent_task_id=parent_id,
        wave_id=wave_id,
    )
    with pytest.raises(WaveCancellationConflictError):
        await gw.cancel_delegation_wave(alternate, "cancel-op-live", t0)
    assert await gw.get_cancellation_reference(parent_id, wave_id) == "can-live-1"


@pytest.mark.live_redis_rotation
async def test_live_aof_restart_replay_covers_lifecycle_and_discovery_metadata() -> None:
    import redis.asyncio as aioredis
    from orchestrator.application.use_cases import CancelDelegationWave, EvaluateWaveTimeout
    from orchestrator.infrastructure.redis_adapter import RedisGateway

    from scripts.redis_acl_live_harness import LiveRedisAclCluster
    from tests.test_issue_34_increment_4_timeout_cancellation_recovery import (
        _accept_wave,
        _principal,
    )

    cluster = LiveRedisAclCluster.start(
        build_service_images=False,
        appendonly=True,
        persistent_data=True,
        publish_host_port=True,
    )
    gateway = RedisGateway(
        cluster.redis_url,
        username="orchestrator",
        password=cluster.secrets_map["orchestrator"],
    )
    admin = aioredis.from_url(
        cluster.redis_url,
        username="fixture-admin",
        password=cluster.admin_secret,
        decode_responses=True,
    )
    try:
        task_id = f"task-aof-discovery-{cluster.token}"
        wave_id = "wave-aof-1"
        sadd = cluster.redis_cli(
            "orchestrator", "SADD", f"task.recovery_decisions:{task_id}", "rec-aof-1",
            use_mounted_secret=True,
        )
        assert sadd.returncode == 0, sadd.combined
        assert sadd.stdout.strip() == "1"
        set_ref = cluster.redis_cli(
            "orchestrator", "SET", f"task.delegation_wave_cancellation_ref:{task_id}:{wave_id}", "can-aof-1",
            use_mounted_secret=True,
        )
        assert set_ref.returncode == 0, set_ref.combined

        async def set_authority(parent_id: str, record: RootAuthorityRecord) -> None:
            await admin.set(f"task.authority:{parent_id}", record.to_json())

        index_keys = (
            "task.claimable_v1:general",
            "task.claimable_v1:research",
            "task.claimable_v1:analysis",
        )
        now = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
        timeout_ctx = await _accept_wave(
            gateway,
            parent_id=f"task-aof-timeout-{cluster.token}",
            max_children=2,
            proposal_id="prop-aof-timeout",
            now_dt=now,
            set_authority_fn=set_authority,
        )
        timeout_parent = timeout_ctx["parent_id"]
        timeout_wave = timeout_ctx["wave_id"]
        timeout_children = timeout_ctx["children"]
        for child_id in timeout_children:
            for key in index_keys:
                await admin.zadd(key, {child_id: 1})
        timeout_record, replayed = await EvaluateWaveTimeout(gateway).execute(
            _principal("principal-aof-recovery", "agent-aof-recovery", ("recovery_operator",)),
            timeout_parent,
            timeout_wave,
            now=timeout_ctx["response"].wave_deadline,
        )
        assert replayed is False
        assert timeout_record.resolution == "TIMED_OUT"
        timeout_sequence = await admin.get("task.claimable_sequence_v1:research")
        assert timeout_sequence is not None
        assert await admin.zscore("task.claimable_v1:research", timeout_parent) == int(timeout_sequence)
        for child_id in timeout_children:
            for key in index_keys:
                assert await admin.zscore(key, child_id) is None

        cancel_ctx = await _accept_wave(
            gateway,
            parent_id=f"task-aof-cancel-{cluster.token}",
            max_children=2,
            proposal_id="prop-aof-cancel",
            now_dt=now,
            set_authority_fn=set_authority,
        )
        cancel_parent = cancel_ctx["parent_id"]
        cancel_wave = cancel_ctx["wave_id"]
        cancel_children = cancel_ctx["children"]
        for task in (cancel_parent, *cancel_children):
            for key in index_keys:
                await admin.zadd(key, {task: 1})
        cancellation_command = WaveCancellationCommand(
            cancellation_decision_id="can-aof-lifecycle",
            parent_task_id=cancel_parent,
            wave_id=cancel_wave,
        )
        cancellation_record, cancellation_resolution, cancel_replayed = await CancelDelegationWave(
            gateway,
            clock=lambda: "2026-11-27T10:00:20Z",
        ).execute(
            _principal("principal-aof-cancel", "agent-aof-cancel", ("wave_cancel_operator",)),
            cancellation_command,
        )
        assert cancel_replayed is False
        assert cancellation_record.resolution == "CANCELLED"
        assert cancellation_resolution.resolution == "CANCELLED"
        for task in (cancel_parent, *cancel_children):
            for key in index_keys:
                assert await admin.zscore(key, task) is None

        aof_sync = cluster.admin_cli("WAITAOF", "1", "0", "5000")
        assert aof_sync.returncode == 0, aof_sync.combined

        await gateway.aclose()
        await admin.aclose()
        cluster.restart_redis()
        assert cluster.run_healthcheck().returncode == 0

        persisted_timeout = cluster.admin_cli(
            "GET", f"task.delegation_wave_resolution:{timeout_parent}:{timeout_wave}"
        )
        assert persisted_timeout.returncode == 0, persisted_timeout.combined
        assert json.loads(persisted_timeout.stdout)["resolution"] == "TIMED_OUT"
        persisted_cancellation = cluster.admin_cli(
            "GET",
            f"task.delegation_wave_cancellation:{cancel_parent}:"
            f"{cancellation_command.cancellation_decision_id}",
        )
        assert persisted_cancellation.returncode == 0, persisted_cancellation.combined
        assert json.loads(persisted_cancellation.stdout) == json.loads(cancellation_record.to_json())
        cancellation_reference = cluster.admin_cli(
            "GET", f"task.delegation_wave_cancellation_ref:{cancel_parent}:{cancel_wave}"
        )
        assert cancellation_reference.stdout.strip() == cancellation_command.cancellation_decision_id
        persisted_sequence = cluster.admin_cli("GET", "task.claimable_sequence_v1:research")
        assert persisted_sequence.stdout.strip() == timeout_sequence
        timeout_parent_score = cluster.admin_cli(
            "ZSCORE", "task.claimable_v1:research", timeout_parent
        )
        assert timeout_parent_score.stdout.strip() == timeout_sequence
        for task in (cancel_parent, *cancel_children, *timeout_children):
            for key in index_keys:
                membership = cluster.admin_cli("ZSCORE", key, task)
                assert membership.stdout.strip() == ""

        members = cluster.admin_cli("SMEMBERS", f"task.recovery_decisions:{task_id}")
        assert members.stdout.strip() == "rec-aof-1", members.combined
        reference = cluster.admin_cli(
            "GET", f"task.delegation_wave_cancellation_ref:{task_id}:{wave_id}"
        )
        assert reference.stdout.strip() == "can-aof-1", reference.combined
    finally:
        await gateway.aclose()
        await admin.aclose()
        cluster.cleanup()
