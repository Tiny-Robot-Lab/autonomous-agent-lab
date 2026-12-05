"""Composed Issue #280 Increment 6 closure suite across real Redis and live AOF restart."""

from __future__ import annotations

import asyncio
import time
from dataclasses import replace
from typing import Any
from uuid import uuid4

import pytest
from agent_contracts import (
    MAX_CLAIMABLE_SEQUENCE,
    MAX_WAVE_DURATION_SECONDS,
    MIN_WAVE_DURATION_SECONDS,
    AcceptedDelegationWave,
    ActiveClaim,
    ArtifactReference,
    AssignmentYieldRecord,
    CompletionCommand,
    DelegationGrant,
    DelegationGrantV2,
    DelegationProposalRecord,
    DelegationWaveProposalItem,
    DelegationWaveProposalRecord,
    DelegationWaveProposalRequest,
    RecoveryDecisionCommand,
    StageArtifact,
    TaskContinuation,
    TaskContinuationV2,
    TaskInput,
    TaskRequested,
    TaskResult,
    WakeUpHint,
    WaveCancellationCommand,
    WaveTimeoutEvaluationCommand,
    WaveYieldRecord,
    compute_proposal_fingerprint,
    compute_wave_proposal_fingerprint,
    derive_wave_deadline,
)
from orchestrator.application.ports import (
    ClaimableWorkIndexCorruptionError,
    ClaimableWorkIndexWriteError,
    ClaimDeliveryLeaseExpiredError,
    ClaimNotFoundError,
    ClaimTimeoutConflictError,
    CompletionConflictError,
    RecoveryPreconditionFailedError,
    TaskNotClaimableError,
    WaveAlreadyResolvedError,
)
from orchestrator.domain.task import CorruptAuthoritativeRecordError
from orchestrator.infrastructure.redis_keys import (
    claimable_work_index_key,
    claimable_work_sequence_key,
    delivery_expiry_index_key,
    delivery_expiry_member,
    delivery_expiry_record_key,
    pending_dispatch_index_key,
    pending_dispatch_record_key,
)

from scripts.redis_acl_live_harness import LiveRedisAclCluster, _run_docker
from scripts.redis_test_support import (
    fixture_admin_client,
    make_test_gateway,
    register_cluster,
    unregister_cluster,
)

ALL_CAPABILITIES = ("general", "research", "analysis")


@pytest.fixture
async def clean_redis(redis_url: str):
    client = fixture_admin_client(redis_url)
    await client.flushdb()
    try:
        yield redis_url
    finally:
        try:
            await client.flushdb()
        finally:
            await client.aclose()


async def _snapshot_redis(client: Any) -> dict[str, bytes]:
    keys = sorted([key async for key in client.scan_iter()])
    return {
        key: await client.execute_command("DUMP", key, NEVER_DECODE=True)
        for key in keys
    }


def _make_claim(
    task_id: str,
    *,
    root_task_id: str | None = None,
    capability: str = "research",
    execution_kind: str = "initial",
    prior_status: str = "pending",
    fencing_epoch: int = 1,
    assignment_id: str | None = None,
    claim_id: str | None = None,
    turn_id: str | None = None,
    request_id: str | None = None,
    principal_id: str = "principal-research-1",
    agent_id: str = "research-agent-1",
    claimed_at: str = "2026-12-01T00:00:00Z",
    delivery_expires_at: str = "2026-12-01T00:00:30Z",
    continuation_version: int | None = None,
    delegation_grant_id: str | None = None,
    proof_digest: str = "digest-proof",
) -> ActiveClaim:
    suffix = f"{task_id}-{fencing_epoch}"
    return ActiveClaim(
        task_id=task_id,
        root_task_id=root_task_id or task_id,
        assignment_id=assignment_id or f"asg-{suffix}",
        claim_id=claim_id or f"claim-{suffix}",
        turn_id=turn_id or f"turn-{suffix}",
        request_id=request_id or f"req-{suffix}",
        runtime_principal_id=principal_id,
        bound_agent_id=agent_id,
        assigned_capability=capability,
        execution_kind=execution_kind,
        proof_digest=proof_digest,
        fencing_epoch=fencing_epoch,
        prior_claimable_status=prior_status,
        continuation_version=continuation_version,
        delegation_grant_id=delegation_grant_id,
        claimed_at=claimed_at,
        delivery_expires_at=delivery_expires_at,
    )


async def _register_and_dispatch_root(
    gateway: Any,
    task_id: str,
    *,
    capability: str = "research",
    created_at: str = "2026-12-01T00:00:00Z",
) -> TaskRequested:
    task = TaskRequested(
        task_id=task_id,
        root_task_id=task_id,
        parent_task_id=None,
        prompt=f"Root task {task_id}",
        created_at=created_at,
        version=2,
    )
    await gateway.register_root_task(task, required_capability=capability)
    await gateway.dispatch(task, f"agent.tasks.{capability}", capability=capability)
    return task


async def _setup_parent_for_wave(
    gateway: Any,
    parent_id: str,
    *,
    wave_id: str,
    child_ids: tuple[str, ...],
    barrier_policy: str = "WAIT_ALL",
    required_success_fraction: dict[str, int] | None = None,
    required_success_count: int | None = None,
    now_iso: str = "2026-12-01T00:00:00Z",
    child_claim_deadline: str = "2026-12-01T00:05:00Z",
    wave_deadline_override: str | None = None,
) -> tuple[dict[str, Any], AcceptedDelegationWave]:
    await _register_and_dispatch_root(gateway, parent_id, capability="research", created_at=now_iso)
    grant = DelegationGrantV2(
        grant_id=f"grant-{parent_id}",
        root_task_id=parent_id,
        issued_to_assignment_id=f"asg-{parent_id}-1",
        issued_to_principal_id="principal-research-1",
        fencing_epoch=1,
        turn_id=f"turn-{parent_id}-1",
        issued_at=now_iso,
        max_children=len(child_ids),
    )
    p_claim = _make_claim(
        parent_id,
        capability="research",
        execution_kind="initial",
        prior_status="pending",
        fencing_epoch=1,
        claimed_at=now_iso,
        delivery_expires_at="2026-12-01T00:01:00Z",
        delegation_grant_id=grant.grant_id,
    )
    await gateway.atomic_claim_task(parent_id, p_claim, grant=grant, now=now_iso)
    await gateway.acknowledge_claim(
        parent_id,
        p_claim.assignment_id,
        p_claim.runtime_principal_id,
        now_iso,
        execution_expires_at="2026-12-01T00:10:00Z",
    )
    art = StageArtifact(
        artifact_id=f"art-{parent_id}",
        producing_task_id=parent_id,
        artifact_type="research_material",
        content={"material": parent_id},
        created_at=now_iso,
        producing_turn_id=p_claim.turn_id,
        artifact_version=1,
        payload_schema_version=1,
        sealed=True,
        metadata={"turn_id": p_claim.turn_id},
    )
    await gateway.save_stage_artifact(
        art, p_claim.assignment_id, p_claim.runtime_principal_id, 1
    )
    ref = ArtifactReference(
        artifact_id=art.artifact_id,
        producing_task_id=parent_id,
        artifact_version=1,
    )
    items = tuple(
        DelegationWaveProposalItem(
            item_id=f"item-{idx}",
            child_intent=f"Analyze {cid}",
            artifact_reference=ref,
        )
        for idx, cid in enumerate(child_ids, start=1)
    )
    req = DelegationWaveProposalRequest(
        proposal_id=f"prop-{parent_id}",
        items=items,
        barrier_policy=barrier_policy,
        required_success_fraction=required_success_fraction,
    )
    dd = derive_wave_deadline(
        work_complexity=req.work_complexity,
        uncertainty_level=req.uncertainty_level,
        required_child_count=len(child_ids),
        planned_parallelism=len(child_ids),
        min_duration_seconds=MIN_WAVE_DURATION_SECONDS,
        max_duration_seconds=MAX_WAVE_DURATION_SECONDS,
        accepted_at=now_iso,
    )
    wave_deadline = wave_deadline_override or dd.wave_deadline
    if wave_deadline != dd.wave_deadline:
        dd = replace(dd, wave_deadline=wave_deadline)
    accepted_wave = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=child_ids,
        barrier_policy=barrier_policy,
        required_success_fraction=required_success_fraction,
        required_success_count=required_success_count,
        deadline_derivation=dd,
        accepted_at=now_iso,
    )
    wave_prop = DelegationWaveProposalRecord(
        parent_task_id=parent_id,
        proposal_id=req.proposal_id,
        wave_id=wave_id,
        delegation_decision_id=f"dec-{parent_id}",
        assignment_id=p_claim.assignment_id,
        runtime_principal_id=p_claim.runtime_principal_id,
        bound_agent_id=p_claim.bound_agent_id,
        fencing_epoch=1,
        proof_digest=p_claim.proof_digest,
        proposal_fingerprint=compute_wave_proposal_fingerprint(
            parent_task_id=parent_id,
            assignment_id=p_claim.assignment_id,
            request=req,
        ),
        delegation_grant_id=grant.grant_id,
        required_child_task_ids=child_ids,
        barrier_policy=barrier_policy,
        required_success_fraction=required_success_fraction,
        required_success_count=required_success_count,
        accepted_at=now_iso,
        wave_deadline=wave_deadline,
        child_claim_deadline=child_claim_deadline,
    )
    cont = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=child_ids,
        created_at=now_iso,
        updated_at=now_iso,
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
        TaskInput(
            task_id=cid,
            prompt=f"Analyze {cid}",
            created_at=now_iso,
            input_version=1,
            artifact_references=(ref,),
        )
        for cid in child_ids
    ]
    hints = [
        WakeUpHint(
            hint_id=f"hint-{cid}",
            capability="analysis",
            created_at=now_iso,
            execution_kind="delegated_child",
            task_id=cid,
        )
        for cid in child_ids
    ]
    yield_rec = WaveYieldRecord(
        assignment_id=p_claim.assignment_id,
        parent_task_id=parent_id,
        principal_id=p_claim.runtime_principal_id,
        proposal_id=req.proposal_id,
        wave_id=wave_id,
        required_child_task_ids=child_ids,
        delegation_decision_id=wave_prop.delegation_decision_id,
        yielded_at=now_iso,
    )
    accept_kwargs: dict[str, Any] = {
        "parent_task_id": parent_id,
        "proposal": wave_prop,
        "accepted_wave": accepted_wave,
        "child_task_inputs": inputs,
        "parent_continuation": cont,
        "yield_record": yield_rec,
        "wake_up_hints": hints,
        "expected_fencing_epoch": 1,
        "now": now_iso,
    }
    await gateway.accept_delegation_wave(**accept_kwargs)
    return accept_kwargs, accepted_wave


# =============================================================================
# A. Composed root reachability chain
# =============================================================================


@pytest.mark.anyio
@pytest.mark.redis
async def test_root_reachability_lifecycle_chain_with_recovery_and_replays(
    clean_redis: str,
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    task_id = f"root-chain-{uuid4().hex[:8]}"
    t0 = "2026-12-01T00:00:00Z"
    t_ack1 = "2026-12-01T00:00:05Z"
    t_exec_exp1 = "2026-12-01T00:00:20Z"
    t_exp_check = "2026-12-01T00:00:30Z"
    t_rec = "2026-12-01T00:00:35Z"
    t_claim2 = "2026-12-01T00:00:40Z"
    t_ack2 = "2026-12-01T00:00:45Z"
    t_done = "2026-12-01T00:00:50Z"

    try:
        task = TaskRequested(
            task_id=task_id,
            root_task_id=task_id,
            parent_task_id=None,
            prompt="Root composed chain",
            created_at=t0,
            version=2,
        )
        # 1. Register root through pending_dispatch
        await gateway.register_root_task(task, required_capability="research")
        assert await gateway.get_status(task_id) == "pending_dispatch"
        assert await client.zscore(pending_dispatch_index_key("research"), task_id) == 0.0
        intent_raw = await client.get(pending_dispatch_record_key(task_id))
        assert intent_raw is not None
        for cap in ALL_CAPABILITIES:
            assert await client.zscore(claimable_work_index_key(cap), task_id) is None
            assert await client.get(claimable_work_sequence_key(cap)) is None

        # 2. Successful dispatch + dispatch retry while pending (at-least-once signal, 1 seq)
        await gateway.dispatch(task, "agent.tasks.research", capability="research")
        assert await gateway.get_status(task_id) == "pending"
        assert await client.zscore(pending_dispatch_index_key("research"), task_id) is None
        assert await client.get(pending_dispatch_record_key(task_id)) == intent_raw
        assert await client.zscore(claimable_work_index_key("research"), task_id) == 1.0
        assert await client.get(claimable_work_sequence_key("research")) == "1"
        assert await client.llen("agent.tasks.research") == 1

        await gateway.dispatch(task, "agent.tasks.research", capability="research")
        assert await client.llen("agent.tasks.research") == 2
        assert await client.get(claimable_work_sequence_key("research")) == "1"
        assert await client.zscore(claimable_work_index_key("research"), task_id) == 1.0

        # Guarded dispatch-failure attempt after successful dispatch fails without relabeling
        with pytest.raises(RuntimeError, match="INVALID_STATUS"):
            await gateway.mark_root_dispatch_failed(task_id)
        assert await gateway.get_status(task_id) == "pending"
        assert await client.zscore(claimable_work_index_key("research"), task_id) == 1.0

        # 3. Claim epoch 1
        claim1 = _make_claim(
            task_id,
            capability="research",
            execution_kind="initial",
            prior_status="pending",
            fencing_epoch=1,
            claimed_at=t0,
            delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gateway.atomic_claim_task(task_id, claim1, now=t0)
        assert await gateway.get_status(task_id) == "working"
        assert await gateway.get_fencing_epoch(task_id) == 1
        assert await client.zscore(claimable_work_index_key("research"), task_id) is None
        m1 = delivery_expiry_member(task_id, claim1.assignment_id, 1)
        r1 = delivery_expiry_record_key(task_id, claim1.assignment_id, 1)
        assert await client.zscore(delivery_expiry_index_key("research"), m1) is not None
        r1_val = await client.get(r1)
        assert r1_val is not None

        # 4. Acknowledge epoch 1
        await gateway.acknowledge_claim(
            task_id,
            claim1.assignment_id,
            claim1.runtime_principal_id,
            t_ack1,
            execution_expires_at=t_exec_exp1,
        )
        assert await client.zscore(delivery_expiry_index_key("research"), m1) is None
        assert await client.get(r1) == r1_val

        # 5. Execution expiry -> recovery_required
        expiry, exp_replayed = await gateway.transition_expired_claim(task_id, t_exp_check)
        assert not exp_replayed
        assert await gateway.get_status(task_id) == "recovery_required"
        assert await gateway.get_active_claim(task_id) is None
        assert await gateway.get_fencing_epoch(task_id) == 1
        assert await gateway.get_claim_expiry(task_id) == expiry

        # 6. Recovery resolution -> pending
        rec_cmd = RecoveryDecisionCommand(
            recovery_decision_id="rec-root-1",
            task_id=task_id,
            expired_claim_id=expiry.claim_id,
            expired_assignment_id=expiry.assignment_id,
            expired_fencing_epoch=1,
            disposition="restore_claimable",
        )
        rec_dec, rec_replayed = await gateway.resolve_expired_claim(
            rec_cmd, "operator-1", t_rec
        )
        assert not rec_replayed
        assert rec_dec.restored_status == "pending"
        assert await gateway.get_status(task_id) == "pending"
        assert await gateway.get_fencing_epoch(task_id) == 1
        assert await client.zscore(claimable_work_index_key("research"), task_id) == 2.0
        assert await client.get(claimable_work_sequence_key("research")) == "2"
        assert await gateway.get_recovery_decision(task_id, "rec-root-1") == rec_dec
        assert await gateway.get_recovery_decision_ids(task_id) == ["rec-root-1"]

        # 7. Reclaim epoch 2 & acknowledge
        claim2 = _make_claim(
            task_id,
            capability="research",
            execution_kind="initial",
            prior_status="pending",
            fencing_epoch=2,
            claimed_at=t_claim2,
            delivery_expires_at="2026-12-01T00:01:20Z",
        )
        await gateway.atomic_claim_task(task_id, claim2, now=t_claim2)
        m2 = delivery_expiry_member(task_id, claim2.assignment_id, 2)
        r2 = delivery_expiry_record_key(task_id, claim2.assignment_id, 2)
        assert await gateway.get_fencing_epoch(task_id) == 2
        assert await client.zscore(claimable_work_index_key("research"), task_id) is None
        assert await client.zscore(delivery_expiry_index_key("research"), m2) is not None
        r2_val = await client.get(r2)
        assert r2_val is not None

        # 8. Acknowledge & complete
        await gateway.acknowledge_claim(
            task_id,
            claim2.assignment_id,
            claim2.runtime_principal_id,
            t_ack2,
            execution_expires_at="2026-12-01T00:02:00Z",
        )
        assert await client.zscore(delivery_expiry_index_key("research"), m2) is None
        comp_cmd = CompletionCommand(
            completion_command_id="comp-root-2",
            assignment_id=claim2.assignment_id,
            execution_kind="initial",
            completed_result=TaskResult(task_id=task_id, output="root-final"),
        )
        outcome, result, comp_replayed = await gateway.complete_turn(
            task_id=task_id,
            command=comp_cmd,
            proof_digest=claim2.proof_digest,
            fencing_epoch=2,
            parent_task_id=None,
            root_task_id=task_id,
            completed_at=t_done,
            runtime_principal_id=claim2.runtime_principal_id,
            bound_agent_id=claim2.bound_agent_id,
        )
        assert not comp_replayed

        # Final state verification
        assert await gateway.get_status(task_id) == "completed"
        assert await gateway.get_active_claim(task_id) is None
        assert await gateway.get_fencing_epoch(task_id) == 2
        assert await gateway.get_terminal_outcome(task_id) == outcome
        assert await gateway.get_canonical_result(task_id) == result
        for cap in ALL_CAPABILITIES:
            assert await client.zscore(claimable_work_index_key(cap), task_id) is None
            assert await client.zscore(pending_dispatch_index_key(cap), task_id) is None
            assert await client.zscore(delivery_expiry_index_key(cap), m1) is None
            assert await client.zscore(delivery_expiry_index_key(cap), m2) is None
        assert await client.get(pending_dispatch_record_key(task_id)) == intent_raw
        assert await client.get(r1) == r1_val
        assert await client.get(r2) == r2_val
        assert await gateway.get_claim_expiry(task_id) == expiry
        assert await gateway.get_recovery_decision(task_id, "rec-root-1") == rec_dec

        # 9. Replays after completion remain zero-mutation
        before_replay = await _snapshot_redis(client)
        rec_rep, rec_flag = await gateway.resolve_expired_claim(rec_cmd, "operator-1", t_done)
        assert rec_flag and rec_rep == rec_dec
        comp_rep_out, comp_rep_res, comp_flag = await gateway.complete_turn(
            task_id=task_id,
            command=comp_cmd,
            proof_digest=claim2.proof_digest,
            fencing_epoch=2,
            parent_task_id=None,
            root_task_id=task_id,
            completed_at=t_done,
            runtime_principal_id=claim2.runtime_principal_id,
            bound_agent_id=claim2.bound_agent_id,
        )
        assert comp_flag and comp_rep_out == outcome and comp_rep_res == result
        assert await _snapshot_redis(client) == before_replay
    finally:
        await gateway.aclose()


# =============================================================================
# B. Delivery-incarnation and stale-replay chain
# =============================================================================


@pytest.mark.anyio
@pytest.mark.redis
async def test_delivery_incarnation_replacement_and_stale_replay_chain(
    clean_redis: str,
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    task_id = f"incarnation-chain-{uuid4().hex[:8]}"
    t0 = "2026-12-01T00:00:00Z"
    try:
        await _register_and_dispatch_root(gateway, task_id, capability="general", created_at=t0)

        # 1. Epoch-1 claimed_unacknowledged incarnation
        claim1 = _make_claim(
            task_id,
            capability="general",
            fencing_epoch=1,
            principal_id="principal-worker-1",
            agent_id="worker-1",
            claimed_at=t0,
            delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gateway.atomic_claim_task(task_id, claim1, now=t0)
        m1 = delivery_expiry_member(task_id, claim1.assignment_id, 1)
        r1 = delivery_expiry_record_key(task_id, claim1.assignment_id, 1)
        r1_val = await client.get(r1)
        assert await client.zscore(delivery_expiry_index_key("general"), m1) is not None
        assert r1_val is not None

        # Unexpired replay does not mutate
        before_unexp = await _snapshot_redis(client)
        replayed_claim, is_rep = await gateway.atomic_claim_task(
            task_id, claim1, now="2026-12-01T00:00:10Z"
        )
        assert is_rep and replayed_claim == claim1
        assert await _snapshot_redis(client) == before_unexp

        # 2. Epoch-2 expired-claim supersession
        claim2 = _make_claim(
            task_id,
            capability="general",
            fencing_epoch=2,
            principal_id="principal-worker-2",
            agent_id="worker-2",
            claimed_at="2026-12-01T00:00:40Z",
            delivery_expires_at="2026-12-01T00:01:30Z",
        )
        won2, rep2 = await gateway.atomic_claim_task(
            task_id, claim2, now="2026-12-01T00:00:40Z"
        )
        assert not rep2 and won2.fencing_epoch == 2
        assert await gateway.get_fencing_epoch(task_id) == 2
        m2 = delivery_expiry_member(task_id, claim2.assignment_id, 2)
        r2 = delivery_expiry_record_key(task_id, claim2.assignment_id, 2)
        r2_val = await client.get(r2)
        assert await client.zscore(delivery_expiry_index_key("general"), m1) is None
        assert await client.get(r1) == r1_val
        assert await client.zscore(delivery_expiry_index_key("general"), m2) is not None
        assert r2_val is not None

        # 3. Stale epoch-1 acknowledgement & stale expiry attempt cannot alter epoch-2
        before_stale = await _snapshot_redis(client)
        with pytest.raises(ClaimNotFoundError):
            await gateway.acknowledge_claim(
                task_id, claim1.assignment_id, claim1.runtime_principal_id, "2026-12-01T00:00:45Z"
            )
        assert not await gateway.expire_delivery_lease(task_id, now="2026-12-01T00:00:50Z")
        assert await _snapshot_redis(client) == before_stale

        # 4. Epoch-2 lease expiry restores pending (fence stays 2), then epoch-3 claim & ack
        assert await gateway.expire_delivery_lease(task_id, now="2026-12-01T00:01:40Z")
        assert await gateway.get_status(task_id) == "pending"
        assert await gateway.get_fencing_epoch(task_id) == 2
        assert await client.zscore(delivery_expiry_index_key("general"), m2) is None
        assert await client.get(r2) == r2_val
        assert await client.get(claimable_work_sequence_key("general")) == "2"

        claim3 = _make_claim(
            task_id,
            capability="general",
            fencing_epoch=3,
            principal_id="principal-worker-1",
            agent_id="worker-1",
            claimed_at="2026-12-01T00:01:50Z",
            delivery_expires_at="2026-12-01T00:02:30Z",
        )
        await gateway.atomic_claim_task(task_id, claim3, now="2026-12-01T00:01:50Z")
        m3 = delivery_expiry_member(task_id, claim3.assignment_id, 3)
        r3 = delivery_expiry_record_key(task_id, claim3.assignment_id, 3)
        assert await gateway.get_fencing_epoch(task_id) == 3
        assert await client.zscore(delivery_expiry_index_key("general"), m3) is not None
        await gateway.acknowledge_claim(
            task_id, claim3.assignment_id, claim3.runtime_principal_id, "2026-12-01T00:01:55Z"
        )
        assert await client.zscore(delivery_expiry_index_key("general"), m3) is None
        assert await client.get(r3) is not None

        # Acknowledged NOOP leaves epoch-3 state unchanged
        before_ack_noop = await _snapshot_redis(client)
        assert not await gateway.expire_delivery_lease(task_id, now="2026-12-01T00:03:00Z")
        assert await _snapshot_redis(client) == before_ack_noop
    finally:
        await gateway.aclose()


# =============================================================================
# C. Single-child continuation chain
# =============================================================================


@pytest.mark.anyio
@pytest.mark.redis
async def test_single_child_continuation_chain_and_v1_timeout_replay_contract(
    clean_redis: str,
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    parent_id = f"sc-parent-{uuid4().hex[:8]}"
    child_id = f"sc-child-{uuid4().hex[:8]}"
    t0 = "2026-12-01T00:00:00Z"
    try:
        await _register_and_dispatch_root(gateway, parent_id, capability="research", created_at=t0)
        grant = DelegationGrant(
            grant_id="grant-sc-1",
            root_task_id=parent_id,
            issued_to_assignment_id="asg-sc-p1",
            issued_to_principal_id="principal-research-1",
            fencing_epoch=1,
            turn_id="turn-sc-p1",
            issued_at=t0,
        )
        p_claim1 = _make_claim(
            parent_id,
            capability="research",
            fencing_epoch=1,
            assignment_id="asg-sc-p1",
            turn_id="turn-sc-p1",
            delegation_grant_id=grant.grant_id,
            claimed_at=t0,
            delivery_expires_at="2026-12-01T00:01:00Z",
        )
        await gateway.atomic_claim_task(parent_id, p_claim1, grant=grant, now=t0)
        await gateway.acknowledge_claim(
            parent_id, p_claim1.assignment_id, p_claim1.runtime_principal_id, t0
        )
        art = StageArtifact(
            artifact_id="art-sc-1",
            producing_task_id=parent_id,
            artifact_type="research_material",
            content={"material": "single child"},
            created_at=t0,
            producing_turn_id=p_claim1.turn_id,
            artifact_version=1,
            payload_schema_version=1,
            sealed=True,
            metadata={"turn_id": p_claim1.turn_id},
        )
        await gateway.save_stage_artifact(art, p_claim1.assignment_id, p_claim1.runtime_principal_id, 1)
        ref = ArtifactReference(artifact_id=art.artifact_id, producing_task_id=parent_id, artifact_version=1)

        # 1. Accept single-child delegation
        fp = compute_proposal_fingerprint(
            parent_task_id=parent_id,
            proposal_id="prop-sc-1",
            assignment_id=p_claim1.assignment_id,
            target_capability="analysis",
            child_intent="Analyze single-child artifact",
            artifact_reference=ref,
            parent_input_version=1,
        )
        proposal = DelegationProposalRecord(
            parent_task_id=parent_id,
            proposal_id="prop-sc-1",
            child_task_id=child_id,
            delegation_decision_id="dec-sc-1",
            assignment_id=p_claim1.assignment_id,
            runtime_principal_id=p_claim1.runtime_principal_id,
            bound_agent_id=p_claim1.bound_agent_id,
            proof_digest=p_claim1.proof_digest,
            proposal_fingerprint=fp,
            delegation_grant_id=grant.grant_id,
            child_claim_deadline="2099-01-01T00:05:00Z",
            accepted_at=t0,
            target_capability="analysis",
            continuation_version=1,
        )
        child_input = TaskInput(
            task_id=child_id,
            prompt="Analyze single-child artifact",
            created_at=t0,
            input_version=1,
            artifact_references=(ref,),
        )
        cont = TaskContinuation(
            parent_task_id=parent_id,
            child_task_id=child_id,
            created_at=t0,
            updated_at=t0,
            input_version=1,
            continuation_capability="research",
            stage="incorporate_analysis_child",
            artifact_references=(ref,),
            continuation_version=1,
        )
        yield_rec = AssignmentYieldRecord(
            assignment_id=p_claim1.assignment_id,
            parent_task_id=parent_id,
            principal_id=p_claim1.runtime_principal_id,
            proposal_id="prop-sc-1",
            child_task_id=child_id,
            delegation_decision_id="dec-sc-1",
            continuation_version=1,
            yielded_at=t0,
        )
        child_hint = WakeUpHint(
            hint_id="hint-sc-child",
            capability="analysis",
            created_at=t0,
            execution_kind="delegated_child",
            task_id=child_id,
        )
        await gateway.accept_delegation_proposal(
            parent_task_id=parent_id,
            proposal=proposal,
            child_task_input=child_input,
            parent_continuation=cont,
            yield_record=yield_rec,
            wake_up_hint=child_hint,
            expected_fencing_epoch=1,
            now=t0,
        )
        assert await gateway.get_status(parent_id) == "waiting_for_children"
        assert await gateway.get_status(child_id) == "pending"
        assert await client.get(claimable_work_sequence_key("analysis")) == "1"
        assert await client.zscore(claimable_work_index_key("analysis"), child_id) == 1.0

        # 2. Child claim & acknowledge & complete -> parent becomes resumable once
        c_claim = _make_claim(
            child_id,
            root_task_id=parent_id,
            capability="analysis",
            execution_kind="delegated_child",
            principal_id="principal-analysis-1",
            agent_id="analysis-agent-1",
            fencing_epoch=1,
            claimed_at="2026-12-01T00:00:10Z",
            delivery_expires_at="2026-12-01T00:01:00Z",
        )
        await gateway.atomic_claim_task(child_id, c_claim, now="2026-12-01T00:00:10Z", is_root=False)
        c_member = delivery_expiry_member(child_id, c_claim.assignment_id, 1)
        await gateway.acknowledge_claim(
            child_id, c_claim.assignment_id, c_claim.runtime_principal_id, "2026-12-01T00:00:12Z"
        )
        assert await client.zscore(delivery_expiry_index_key("analysis"), c_member) is None
        child_comp_cmd = CompletionCommand(
            completion_command_id="comp-sc-child",
            assignment_id=c_claim.assignment_id,
            execution_kind="delegated_child",
            completed_result=TaskResult(task_id=child_id, output="analysis done"),
        )
        c_out, c_res, c_rep = await gateway.complete_turn(
            task_id=child_id,
            command=child_comp_cmd,
            proof_digest=c_claim.proof_digest,
            fencing_epoch=1,
            parent_task_id=parent_id,
            root_task_id=parent_id,
            completed_at="2026-12-01T00:00:20Z",
            runtime_principal_id=c_claim.runtime_principal_id,
            bound_agent_id=c_claim.bound_agent_id,
        )
        assert not c_rep
        assert await gateway.get_status(child_id) == "completed"
        assert await gateway.get_status(parent_id) == "resumable"
        assert await client.get(claimable_work_sequence_key("research")) == "2"
        assert await client.zscore(claimable_work_index_key("research"), parent_id) == 2.0
        assert await client.llen("agent.hints.research") == 1

        # 3. Parent resumed claim & completion
        p_claim2 = _make_claim(
            parent_id,
            capability="research",
            execution_kind="resumed_continuation",
            prior_status="resumable",
            continuation_version=1,
            fencing_epoch=2,
            claimed_at="2026-12-01T00:00:25Z",
            delivery_expires_at="2026-12-01T00:01:25Z",
        )
        await gateway.atomic_claim_task(
            parent_id, p_claim2, now="2026-12-01T00:00:25Z", expected_continuation_version=1
        )
        assert await client.zscore(claimable_work_index_key("research"), parent_id) is None
        p_member2 = delivery_expiry_member(parent_id, p_claim2.assignment_id, 2)
        assert await client.zscore(delivery_expiry_index_key("research"), p_member2) is not None
        await gateway.acknowledge_claim(
            parent_id, p_claim2.assignment_id, p_claim2.runtime_principal_id, "2026-12-01T00:00:27Z"
        )
        assert await client.zscore(delivery_expiry_index_key("research"), p_member2) is None
        await gateway.complete_turn(
            task_id=parent_id,
            command=CompletionCommand(
                completion_command_id="comp-sc-p2",
                assignment_id=p_claim2.assignment_id,
                execution_kind="resumed_continuation",
                continuation_version=1,
                completed_result=TaskResult(task_id=parent_id, output="parent synthesized"),
            ),
            proof_digest=p_claim2.proof_digest,
            fencing_epoch=2,
            parent_task_id=None,
            root_task_id=parent_id,
            completed_at="2026-12-01T00:00:35Z",
            runtime_principal_id=p_claim2.runtime_principal_id,
            bound_agent_id=p_claim2.bound_agent_id,
        )
        assert await gateway.get_status(parent_id) == "completed"
        assert await gateway.get_fencing_epoch(parent_id) == 2

        # 4. Replay child acceptance & child completion after parent progress -> zero mutation
        before_replay = await _snapshot_redis(client)
        rep_prop, prop_flag = await gateway.accept_delegation_proposal(
            parent_task_id=parent_id,
            proposal=proposal,
            child_task_input=child_input,
            parent_continuation=cont,
            yield_record=yield_rec,
            wake_up_hint=child_hint,
            expected_fencing_epoch=1,
            now=t0,
        )
        assert prop_flag and rep_prop == proposal
        c_out2, c_res2, c_flag2 = await gateway.complete_turn(
            task_id=child_id,
            command=child_comp_cmd,
            proof_digest=c_claim.proof_digest,
            fencing_epoch=1,
            parent_task_id=parent_id,
            root_task_id=parent_id,
            completed_at="2026-12-01T00:00:20Z",
            runtime_principal_id=c_claim.runtime_principal_id,
            bound_agent_id=c_claim.bound_agent_id,
        )
        assert c_flag2 and c_out2 == c_out and c_res2 == c_res
        assert await client.llen("agent.hints.research") == 1
        assert await client.get(claimable_work_sequence_key("research")) == "2"
        assert await _snapshot_redis(client) == before_replay

        # 5. Explicitly verify v1 materialize_claim_timeout replay contract after parent progress
        to_parent = f"sc-to-parent-{uuid4().hex[:8]}"
        to_child = f"sc-to-child-{uuid4().hex[:8]}"
        await _register_and_dispatch_root(gateway, to_parent, capability="research", created_at=t0)
        to_grant = replace(
            grant, grant_id="grant-sc-to", root_task_id=to_parent, issued_to_assignment_id="asg-to-p1", turn_id="turn-to-p1"
        )
        to_p1 = _make_claim(
            to_parent, capability="research", fencing_epoch=1, assignment_id="asg-to-p1", turn_id="turn-to-p1",
            delegation_grant_id=to_grant.grant_id, claimed_at=t0, delivery_expires_at="2026-12-01T00:01:00Z"
        )
        await gateway.atomic_claim_task(to_parent, to_p1, grant=to_grant, now=t0)
        await gateway.acknowledge_claim(to_parent, to_p1.assignment_id, to_p1.runtime_principal_id, t0)
        to_art = replace(art, artifact_id="art-to-1", producing_task_id=to_parent, producing_turn_id=to_p1.turn_id)
        await gateway.save_stage_artifact(to_art, to_p1.assignment_id, to_p1.runtime_principal_id, 1)
        to_ref = ArtifactReference(artifact_id=to_art.artifact_id, producing_task_id=to_parent, artifact_version=1)
        to_prop = DelegationProposalRecord(
            parent_task_id=to_parent,
            proposal_id="prop-to-1",
            child_task_id=to_child,
            delegation_decision_id="dec-to-1",
            assignment_id=to_p1.assignment_id,
            runtime_principal_id=to_p1.runtime_principal_id,
            bound_agent_id=to_p1.bound_agent_id,
            proof_digest=to_p1.proof_digest,
            proposal_fingerprint=compute_proposal_fingerprint(
                parent_task_id=to_parent,
                proposal_id="prop-to-1",
                assignment_id=to_p1.assignment_id,
                target_capability="analysis",
                child_intent="Timeout child",
                artifact_reference=to_ref,
                parent_input_version=1,
            ),
            delegation_grant_id=to_grant.grant_id,
            child_claim_deadline="2026-12-01T00:00:05Z",
            accepted_at=t0,
            target_capability="analysis",
            continuation_version=1,
        )
        await gateway.accept_delegation_proposal(
            parent_task_id=to_parent,
            proposal=to_prop,
            child_task_input=TaskInput(
                task_id=to_child, prompt="Timeout child", created_at=t0, input_version=1, artifact_references=(to_ref,)
            ),
            parent_continuation=replace(cont, parent_task_id=to_parent, child_task_id=to_child, artifact_references=(to_ref,)),
            yield_record=replace(yield_rec, assignment_id=to_p1.assignment_id, parent_task_id=to_parent, proposal_id="prop-to-1", child_task_id=to_child, delegation_decision_id="dec-to-1"),
            wake_up_hint=replace(child_hint, hint_id="hint-to-child", task_id=to_child),
            expected_fencing_epoch=1,
            now=t0,
        )
        await gateway.materialize_claim_timeout(to_child, "2026-12-01T00:00:10Z")
        to_p2 = _make_claim(
            to_parent, capability="research", execution_kind="resumed_continuation", prior_status="resumable",
            continuation_version=1, fencing_epoch=2, claimed_at="2026-12-01T00:00:15Z",
            delivery_expires_at="2026-12-01T00:01:15Z",
        )
        await gateway.atomic_claim_task(
            to_parent, to_p2, now="2026-12-01T00:00:15Z", expected_continuation_version=1
        )
        before_to_replay = await _snapshot_redis(client)
        with pytest.raises(ClaimTimeoutConflictError):
            await gateway.materialize_claim_timeout(to_child, "2026-12-01T00:00:10Z")
        assert await _snapshot_redis(client) == before_to_replay
    finally:
        await gateway.aclose()


# =============================================================================
# D. Wave policy closure matrix (SATISFIED, UNSATISFIABLE, TIMED_OUT, CANCELLED)
# =============================================================================


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize("policy_mode", ["SATISFIED", "UNSATISFIABLE", "TIMED_OUT", "CANCELLED"])
async def test_wave_policy_closure_matrix(clean_redis: str, policy_mode: str) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    parent_id = f"wave-matrix-{policy_mode.lower()}-{uuid4().hex[:6]}"
    wave_id = f"wave-{policy_mode.lower()}"
    c1, c2, c3, c4 = (f"{parent_id}-c{i}" for i in range(1, 5))
    t0 = "2026-12-01T00:00:00Z"
    try:
        if policy_mode == "SATISFIED":
            barrier_policy, frac, count = "PARTIAL", {"numerator": 1, "denominator": 4}, 1
        elif policy_mode == "UNSATISFIABLE":
            barrier_policy, frac, count = "PARTIAL", {"numerator": 3, "denominator": 4}, 3
        else:
            barrier_policy, frac, count = "WAIT_ALL", None, None

        wave_accept_kwargs, accepted_wave = await _setup_parent_for_wave(
            gateway,
            parent_id,
            wave_id=wave_id,
            child_ids=(c1, c2, c3, c4),
            barrier_policy=barrier_policy,
            required_success_fraction=frac,
            required_success_count=count,
            now_iso=t0,
        )
        research_seq_before = int(await client.get(claimable_work_sequence_key("research")) or 0)
        hints_before = await client.llen("agent.hints.research")

        # Put c2=working acknowledged, c3=working claimed_unacknowledged, c1=pending,
        # c4=recovery_required (for TIMED_OUT/CANCELLED) or pending (for SATISFIED/UNSATISFIABLE).
        c2_claim = _make_claim(
            c2, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-1", agent_id="analysis-agent-1",
            claimed_at="2026-12-01T00:00:05Z", delivery_expires_at="2026-12-01T00:01:05Z",
        )
        await gateway.atomic_claim_task(c2, c2_claim, now="2026-12-01T00:00:05Z", is_root=False)
        await gateway.acknowledge_claim(
            c2, c2_claim.assignment_id, c2_claim.runtime_principal_id, "2026-12-01T00:00:06Z",
            execution_expires_at="2026-12-01T00:10:00Z",
        )
        c2_member = delivery_expiry_member(c2, c2_claim.assignment_id, 1)

        c3_claim = _make_claim(
            c3, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-2", agent_id="analysis-agent-2",
            claimed_at="2026-12-01T00:00:07Z", delivery_expires_at="2026-12-01T00:01:07Z",
        )
        await gateway.atomic_claim_task(c3, c3_claim, now="2026-12-01T00:00:07Z", is_root=False)
        c3_member = delivery_expiry_member(c3, c3_claim.assignment_id, 1)
        c3_record = delivery_expiry_record_key(c3, c3_claim.assignment_id, 1)
        c3_record_val = await client.get(c3_record)
        assert await client.zscore(delivery_expiry_index_key("analysis"), c3_member) is not None

        if policy_mode == "UNSATISFIABLE":
            c4_fail_claim = _make_claim(
                c4, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
                principal_id="principal-analysis-3", agent_id="analysis-agent-3",
                claimed_at="2026-12-01T00:00:08Z", delivery_expires_at="2026-12-01T00:01:08Z",
            )
            await gateway.atomic_claim_task(
                c4, c4_fail_claim, now="2026-12-01T00:00:08Z", is_root=False
            )
            await gateway.acknowledge_claim(
                c4, c4_fail_claim.assignment_id, c4_fail_claim.runtime_principal_id,
                "2026-12-01T00:00:09Z", execution_expires_at="2026-12-01T00:10:00Z",
            )
            await gateway.complete_turn(
                task_id=c4,
                command=CompletionCommand(
                    completion_command_id=f"comp-{c4}",
                    assignment_id=c4_fail_claim.assignment_id,
                    execution_kind="delegated_child",
                    failure_code="EXECUTION_FAILED",
                ),
                proof_digest=c4_fail_claim.proof_digest,
                fencing_epoch=1,
                parent_task_id=parent_id,
                root_task_id=parent_id,
                completed_at="2026-12-01T00:00:12Z",
                runtime_principal_id=c4_fail_claim.runtime_principal_id,
                bound_agent_id=c4_fail_claim.bound_agent_id,
            )

        c4_expiry = None
        if policy_mode in ("TIMED_OUT", "CANCELLED"):
            c4_claim = _make_claim(
                c4, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
                principal_id="principal-analysis-3", agent_id="analysis-agent-3",
                claimed_at="2026-12-01T00:00:08Z", delivery_expires_at="2026-12-01T00:01:08Z",
            )
            await gateway.atomic_claim_task(c4, c4_claim, now="2026-12-01T00:00:08Z", is_root=False)
            await gateway.acknowledge_claim(
                c4, c4_claim.assignment_id, c4_claim.runtime_principal_id, "2026-12-01T00:00:09Z",
                execution_expires_at="2026-12-01T00:00:12Z",
            )
            c4_expiry, _ = await gateway.transition_expired_claim(c4, "2026-12-01T00:00:15Z")
            assert await gateway.get_status(c4) == "recovery_required"

        # Resolve the wave via policy path
        decisive_cmd = None
        decisive_claim = None
        cancel_cmd = None
        timeout_cmd = WaveTimeoutEvaluationCommand(parent_task_id=parent_id, wave_id=wave_id)
        if policy_mode in ("SATISFIED", "UNSATISFIABLE"):
            decisive_claim = _make_claim(
                c1, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
                principal_id="principal-analysis-4", agent_id="analysis-agent-4",
                claimed_at="2026-12-01T00:00:10Z", delivery_expires_at="2026-12-01T00:01:10Z",
            )
            await gateway.atomic_claim_task(
                c1, decisive_claim, now="2026-12-01T00:00:10Z", is_root=False
            )
            await gateway.acknowledge_claim(
                c1, decisive_claim.assignment_id, decisive_claim.runtime_principal_id,
                "2026-12-01T00:00:11Z", execution_expires_at="2026-12-01T00:10:00Z",
            )
            decisive_cmd = CompletionCommand(
                completion_command_id=f"comp-{c1}",
                assignment_id=decisive_claim.assignment_id,
                execution_kind="delegated_child",
                completed_result=(
                    TaskResult(task_id=c1, output="c1 ok") if policy_mode == "SATISFIED" else None
                ),
                failure_code="EXECUTION_FAILED" if policy_mode == "UNSATISFIABLE" else None,
            )
            await gateway.complete_turn(
                task_id=c1,
                command=decisive_cmd,
                proof_digest=decisive_claim.proof_digest,
                fencing_epoch=1,
                parent_task_id=parent_id,
                root_task_id=parent_id,
                completed_at="2026-12-01T00:00:20Z",
                runtime_principal_id=decisive_claim.runtime_principal_id,
                bound_agent_id=decisive_claim.bound_agent_id,
            )
        elif policy_mode == "TIMED_OUT":
            rw_to, rep_to = await gateway.evaluate_wave_timeout(
                timeout_cmd, now=accepted_wave.deadline_derivation.wave_deadline
            )
            assert not rep_to and rw_to.resolution == "TIMED_OUT"
        else:
            cancel_cmd = WaveCancellationCommand(
                cancellation_decision_id=f"cancel-dec-{parent_id}",
                parent_task_id=parent_id,
                wave_id=wave_id,
            )
            c_rec, rw_can, rep_can = await gateway.cancel_delegation_wave(
                cancel_cmd, operator_principal_id="op-cancel-1", now="2026-12-01T00:00:20Z"
            )
            assert not rep_can and rw_can.resolution == "CANCELLED"
            assert c_rec.terminal_parent_status == "cancelled"

        rw = await gateway.get_resolved_delegation_wave(parent_id, wave_id)
        assert rw is not None and rw.resolution == policy_mode
        # Residual siblings: c2/c3 (SATISFIED/UNSATISFIABLE) plus c4 (SATISFIED), or all 4 (TIMED_OUT/CANCELLED)
        if policy_mode == "SATISFIED":
            closing_siblings: tuple[str, ...] = (c2, c3, c4)
        elif policy_mode == "UNSATISFIABLE":
            closing_siblings = (c2, c3)
        else:
            closing_siblings = (c1, c2, c3, c4)
        for sid in closing_siblings:
            assert await gateway.get_status(sid) == "ended / barrier_resolved"
            assert await gateway.get_active_claim(sid) is None
            for cap in ALL_CAPABILITIES:
                assert await client.zscore(claimable_work_index_key(cap), sid) is None
        assert await client.zscore(delivery_expiry_index_key("analysis"), c2_member) is None
        assert await client.zscore(delivery_expiry_index_key("analysis"), c3_member) is None
        assert await client.get(c3_record) == c3_record_val
        assert await gateway.get_fencing_epoch(c2) == 2
        assert await gateway.get_fencing_epoch(c3) == 2
        if policy_mode in ("TIMED_OUT", "CANCELLED"):
            assert await gateway.get_fencing_epoch(c1) == 0
            assert await gateway.get_fencing_epoch(c4) == 2
            assert await gateway.get_claim_expiry(c4) == c4_expiry
        elif policy_mode == "UNSATISFIABLE":
            assert await gateway.get_status(c1) == "failed"
            assert await gateway.get_status(c4) == "failed"
            assert await gateway.get_fencing_epoch(c4) == 1
        else:
            assert await gateway.get_fencing_epoch(c4) == 0

        if policy_mode == "CANCELLED":
            assert await gateway.get_status(parent_id) == "cancelled"
            assert await client.zscore(claimable_work_index_key("research"), parent_id) is None
            assert int(await client.get(claimable_work_sequence_key("research")) or 0) == research_seq_before
            assert await client.llen("agent.hints.research") == hints_before
            assert await gateway.get_wave_cancellation_record(parent_id, f"cancel-dec-{parent_id}") is not None
            assert await gateway.get_cancellation_reference(parent_id, wave_id) == f"cancel-dec-{parent_id}"
        else:
            assert await gateway.get_status(parent_id) == "resumable"
            assert int(await client.get(claimable_work_sequence_key("research"))) == research_seq_before + 1
            assert await client.zscore(claimable_work_index_key("research"), parent_id) == float(
                research_seq_before + 1
            )
            assert await client.llen("agent.hints.research") == hints_before + 1
            # Parent claims and completes continuation v2
            p2 = _make_claim(
                parent_id,
                capability="research",
                execution_kind="resumed_continuation",
                prior_status="resumable",
                continuation_version=2,
                fencing_epoch=2,
                claimed_at="2026-12-01T00:00:30Z",
                delivery_expires_at="2026-12-01T00:01:30Z",
            )
            await gateway.atomic_claim_task(
                parent_id, p2, now="2026-12-01T00:00:30Z", expected_continuation_version=2
            )
            await gateway.acknowledge_claim(
                parent_id, p2.assignment_id, p2.runtime_principal_id, "2026-12-01T00:00:31Z"
            )
            await gateway.complete_turn(
                task_id=parent_id,
                command=CompletionCommand(
                    completion_command_id=f"comp-{parent_id}-p2",
                    assignment_id=p2.assignment_id,
                    execution_kind="resumed_continuation",
                    continuation_version=2,
                    completed_result=TaskResult(task_id=parent_id, output=f"done {policy_mode}"),
                ),
                proof_digest=p2.proof_digest,
                fencing_epoch=2,
                parent_task_id=None,
                root_task_id=parent_id,
                completed_at="2026-12-01T00:00:35Z",
                runtime_principal_id=p2.runtime_principal_id,
                bound_agent_id=p2.bound_agent_id,
            )
            assert await gateway.get_status(parent_id) == "completed"

        # Post-resolution/progress replays must not mutate state, emit hints, or advance sequences
        before_replays = await _snapshot_redis(client)
        rep_wave_prop, wave_accept_replayed = await gateway.accept_delegation_wave(
            **wave_accept_kwargs
        )
        assert wave_accept_replayed
        assert rep_wave_prop == wave_accept_kwargs["proposal"]
        if policy_mode in ("SATISFIED", "UNSATISFIABLE"):
            assert decisive_cmd is not None and decisive_claim is not None
            _, _, rep_c = await gateway.complete_turn(
                task_id=c1,
                command=decisive_cmd,
                proof_digest=decisive_claim.proof_digest,
                fencing_epoch=1,
                parent_task_id=parent_id,
                root_task_id=parent_id,
                completed_at="2026-12-01T00:00:20Z",
                runtime_principal_id=decisive_claim.runtime_principal_id,
                bound_agent_id=decisive_claim.bound_agent_id,
            )
            assert rep_c
        elif policy_mode == "TIMED_OUT":
            rw_rep, rep_to2 = await gateway.evaluate_wave_timeout(
                timeout_cmd, now=accepted_wave.deadline_derivation.wave_deadline
            )
            assert rep_to2 and rw_rep == rw
        else:
            assert cancel_cmd is not None
            _, rw_rep, rep_can2 = await gateway.cancel_delegation_wave(
                cancel_cmd, operator_principal_id="op-cancel-1", now="2026-12-01T00:00:20Z"
            )
            assert rep_can2 and rw_rep == rw

        if policy_mode in ("TIMED_OUT", "CANCELLED") and c4_expiry is not None:
            with pytest.raises(RecoveryPreconditionFailedError):
                await gateway.resolve_expired_claim(
                    RecoveryDecisionCommand(
                        recovery_decision_id=f"rec-late-{c4}",
                        task_id=c4,
                        expired_claim_id=c4_expiry.claim_id,
                        expired_assignment_id=c4_expiry.assignment_id,
                        expired_fencing_epoch=1,
                        disposition="restore_claimable",
                    ),
                    "operator-1",
                    "2026-12-01T00:00:40Z",
                )
        assert await _snapshot_redis(client) == before_replays
    finally:
        await gateway.aclose()


# =============================================================================
# E. Adverse corruption and sequence-overflow matrix
# =============================================================================


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize(
    ("fault_mode", "expected_exc"),
    [
        ("sequence_overflow", OverflowError),
        ("noncanonical_sequence", ClaimableWorkIndexCorruptionError),
        ("wrong_claimable_index_type", ClaimableWorkIndexCorruptionError),
        ("wrong_partition_membership", ClaimableWorkIndexCorruptionError),
    ],
)
async def test_adverse_root_dispatch_corruption_and_sequence_overflow(
    clean_redis: str, fault_mode: str, expected_exc: type[Exception]
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    task_id = f"adv-disp-{fault_mode}-{uuid4().hex[:6]}"
    try:
        task = TaskRequested(
            task_id=task_id, root_task_id=task_id, parent_task_id=None,
            prompt="Adverse dispatch", created_at="2026-12-01T00:00:00Z", version=2,
        )
        await gateway.register_root_task(task, required_capability="general")
        if fault_mode == "sequence_overflow":
            await client.set(claimable_work_sequence_key("general"), str(MAX_CLAIMABLE_SEQUENCE))
        elif fault_mode == "noncanonical_sequence":
            await client.set(claimable_work_sequence_key("general"), "01")
        elif fault_mode == "wrong_claimable_index_type":
            await client.set(claimable_work_index_key("general"), "not-a-zset")
        else:
            await client.zadd(claimable_work_index_key("research"), {task_id: 1})

        before = await _snapshot_redis(client)
        with pytest.raises(expected_exc):
            await gateway.dispatch(task, "agent.tasks.general", capability="general")
        assert await _snapshot_redis(client) == before
    finally:
        await gateway.aclose()


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize(
    ("fault_mode", "expected_exc"),
    [
        ("sequence_overflow", ClaimableWorkIndexWriteError),
        ("noncanonical_sequence", CorruptAuthoritativeRecordError),
        ("wrong_delivery_index_type", CorruptAuthoritativeRecordError),
        ("wrong_claimable_index_type", CorruptAuthoritativeRecordError),
        ("preexisting_membership", CorruptAuthoritativeRecordError),
    ],
)
async def test_adverse_expire_delivery_lease_corruption_and_sequence_overflow(
    clean_redis: str, fault_mode: str, expected_exc: type[Exception]
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    task_id = f"adv-exp-{fault_mode}-{uuid4().hex[:6]}"
    try:
        await gateway.register_root_task(
            TaskRequested(
                task_id=task_id, root_task_id=task_id, parent_task_id=None,
                prompt="Adverse expiry", created_at="2026-12-01T00:00:00Z", version=2,
            ),
            required_capability="general",
        )
        claim = _make_claim(
            task_id, capability="general", claimed_at="2026-12-01T00:00:00Z",
            delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gateway.save_active_claim(claim)
        await gateway.update_status(task_id, "working")

        if fault_mode == "sequence_overflow":
            await client.set(claimable_work_sequence_key("general"), str(MAX_CLAIMABLE_SEQUENCE))
        elif fault_mode == "noncanonical_sequence":
            await client.set(claimable_work_sequence_key("general"), "01")
        elif fault_mode == "wrong_delivery_index_type":
            await client.set(delivery_expiry_index_key("general"), "bad-type")
        elif fault_mode == "wrong_claimable_index_type":
            await client.set(claimable_work_index_key("general"), "bad-type")
        else:
            await client.zadd(claimable_work_index_key("general"), {task_id: 1})

        before = await _snapshot_redis(client)
        with pytest.raises(expected_exc):
            await gateway.expire_delivery_lease(task_id, now="2026-12-01T00:01:00Z")
        assert await _snapshot_redis(client) == before
    finally:
        await gateway.aclose()


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize(
    ("fault_mode", "expected_exc"),
    [
        ("sequence_overflow", ClaimableWorkIndexWriteError),
        ("noncanonical_sequence", CorruptAuthoritativeRecordError),
        ("wrong_claimable_index_type", CorruptAuthoritativeRecordError),
        ("preexisting_membership", CorruptAuthoritativeRecordError),
    ],
)
async def test_adverse_resolve_expired_claim_corruption_and_sequence_overflow(
    clean_redis: str, fault_mode: str, expected_exc: type[Exception]
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    task_id = f"adv-rec-{fault_mode}-{uuid4().hex[:6]}"
    now_iso = "2026-12-01T00:00:40Z"
    try:
        await gateway.register_root_task(
            TaskRequested(
                task_id=task_id, root_task_id=task_id, parent_task_id=None,
                prompt="Adverse recovery", created_at="2026-12-01T00:00:00Z", version=2,
            ),
            required_capability="general",
        )
        claim = replace(
            _make_claim(
                task_id, capability="general", claimed_at="2026-12-01T00:00:00Z",
                delivery_expires_at="2026-12-01T00:00:10Z",
            ),
            state="acknowledged",
            acknowledged_at="2026-12-01T00:00:05Z",
            execution_expires_at="2026-12-01T00:00:20Z",
        )
        await gateway.save_active_claim(claim)
        await gateway.update_status(task_id, "working")
        await client.set(f"task.fence:{task_id}", 1)
        expiry, _ = await gateway.transition_expired_claim(task_id, now_iso)

        if fault_mode == "sequence_overflow":
            await client.set(claimable_work_sequence_key("general"), str(MAX_CLAIMABLE_SEQUENCE))
        elif fault_mode == "noncanonical_sequence":
            await client.set(claimable_work_sequence_key("general"), "01")
        elif fault_mode == "wrong_claimable_index_type":
            await client.set(claimable_work_index_key("general"), "bad-type")
        else:
            await client.zadd(claimable_work_index_key("general"), {task_id: 1})

        cmd = RecoveryDecisionCommand(
            recovery_decision_id="rec-adv-1",
            task_id=task_id,
            expired_claim_id=expiry.claim_id,
            expired_assignment_id=expiry.assignment_id,
            expired_fencing_epoch=1,
            disposition="restore_claimable",
        )
        before = await _snapshot_redis(client)
        with pytest.raises(expected_exc):
            await gateway.resolve_expired_claim(cmd, "operator-1", now_iso)
        assert await _snapshot_redis(client) == before
    finally:
        await gateway.aclose()


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize(
    ("fault_mode", "expected_exc"),
    [
        ("sequence_overflow", ClaimableWorkIndexWriteError),
        ("wrong_claimable_index_type", CorruptAuthoritativeRecordError),
        ("preexisting_membership", CorruptAuthoritativeRecordError),
    ],
)
async def test_adverse_resolve_wave_child_expired_claim_corruption_and_overflow(
    clean_redis: str, fault_mode: str, expected_exc: type[Exception]
) -> None:
    gateway = make_test_gateway(clean_redis)
    client = gateway._client
    parent_id = f"adv-wc-p-{fault_mode}-{uuid4().hex[:6]}"
    c1, c2 = f"{parent_id}-c1", f"{parent_id}-c2"
    try:
        await _setup_parent_for_wave(gateway, parent_id, wave_id="wave-adv", child_ids=(c1, c2))
        c1_claim = _make_claim(
            c1, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-1", agent_id="analysis-agent-1",
            claimed_at="2026-12-01T00:00:05Z", delivery_expires_at="2026-12-01T00:01:05Z",
        )
        await gateway.atomic_claim_task(c1, c1_claim, now="2026-12-01T00:00:05Z", is_root=False)
        await gateway.acknowledge_claim(
            c1, c1_claim.assignment_id, c1_claim.runtime_principal_id, "2026-12-01T00:00:06Z",
            execution_expires_at="2026-12-01T00:00:10Z",
        )
        expiry, _ = await gateway.transition_expired_claim(c1, "2026-12-01T00:00:15Z")

        if fault_mode == "sequence_overflow":
            await client.set(claimable_work_sequence_key("analysis"), str(MAX_CLAIMABLE_SEQUENCE))
        elif fault_mode == "wrong_claimable_index_type":
            await client.set(claimable_work_index_key("analysis"), "bad-type")
        else:
            await client.zadd(claimable_work_index_key("analysis"), {c1: 1})

        cmd = RecoveryDecisionCommand(
            recovery_decision_id="rec-wc-adv",
            task_id=c1,
            expired_claim_id=expiry.claim_id,
            expired_assignment_id=expiry.assignment_id,
            expired_fencing_epoch=1,
            disposition="restore_claimable",
        )
        before = await _snapshot_redis(client)
        with pytest.raises(expected_exc):
            await gateway.resolve_expired_claim(cmd, "operator-1", "2026-12-01T00:00:20Z")
        assert await _snapshot_redis(client) == before
    finally:
        await gateway.aclose()


# =============================================================================
# F. High-value cross-path concurrency matrix (8 races)
# =============================================================================


@pytest.mark.anyio
@pytest.mark.redis
async def test_concurrency_race_1_dispatch_success_vs_failure(clean_redis: str) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    task_id = f"race1-{uuid4().hex[:8]}"
    try:
        task = TaskRequested(
            task_id=task_id, root_task_id=task_id, parent_task_id=None,
            prompt="Race 1", created_at="2026-12-01T00:00:00Z", version=2,
        )
        await gw1.register_root_task(task, required_capability="general")
        res_disp, res_fail = await asyncio.gather(
            gw1.dispatch(task, "agent.tasks.general", capability="general"),
            gw2.mark_root_dispatch_failed(task_id),
            return_exceptions=True,
        )
        assert await client.zscore(pending_dispatch_index_key("general"), task_id) is None
        status = await gw1.get_status(task_id)
        assert status in ("pending", "dispatch_failed")
        if status == "pending":
            assert res_disp is None and isinstance(res_fail, RuntimeError)
            assert await client.zscore(claimable_work_index_key("general"), task_id) == 1.0
            assert await client.get(claimable_work_sequence_key("general")) == "1"
            assert await client.llen("agent.tasks.general") == 1
        else:
            assert isinstance(res_disp, RuntimeError) and res_fail is None
            assert await client.zscore(claimable_work_index_key("general"), task_id) is None
            assert await client.get(claimable_work_sequence_key("general")) is None
            assert await client.llen("agent.tasks.general") == 0
    finally:
        await gw1.aclose()
        await gw2.aclose()


@pytest.mark.anyio
@pytest.mark.redis
async def test_concurrency_race_2_duplicate_dispatch_success(clean_redis: str) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    task_id = f"race2-{uuid4().hex[:8]}"
    try:
        task = TaskRequested(
            task_id=task_id, root_task_id=task_id, parent_task_id=None,
            prompt="Race 2", created_at="2026-12-01T00:00:00Z", version=2,
        )
        await gw1.register_root_task(task, required_capability="general")
        r1, r2 = await asyncio.gather(
            gw1.dispatch(task, "agent.tasks.general", capability="general"),
            gw2.dispatch(task, "agent.tasks.general", capability="general"),
            return_exceptions=True,
        )
        assert r1 is None and r2 is None
        assert await gw1.get_status(task_id) == "pending"
        assert await client.get(claimable_work_sequence_key("general")) == "1"
        assert await client.zscore(claimable_work_index_key("general"), task_id) == 1.0
        assert await client.zscore(pending_dispatch_index_key("general"), task_id) is None
        assert await client.llen("agent.tasks.general") == 2
    finally:
        await gw1.aclose()
        await gw2.aclose()


@pytest.mark.anyio
@pytest.mark.redis
async def test_concurrency_race_3_acknowledge_vs_delivery_expiry(clean_redis: str) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    task_id = f"race3-{uuid4().hex[:8]}"
    try:
        await _register_and_dispatch_root(gw1, task_id, capability="general")
        claim = _make_claim(
            task_id, capability="general", claimed_at="2026-12-01T00:00:00Z",
            delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gw1.atomic_claim_task(task_id, claim, now="2026-12-01T00:00:00Z")
        member = delivery_expiry_member(task_id, claim.assignment_id, 1)
        rec_key = delivery_expiry_record_key(task_id, claim.assignment_id, 1)

        res_ack, res_exp = await asyncio.gather(
            gw1.acknowledge_claim(
                task_id, claim.assignment_id, claim.runtime_principal_id, "2026-12-01T00:00:20Z"
            ),
            gw2.expire_delivery_lease(task_id, now="2026-12-01T00:00:40Z"),
            return_exceptions=True,
        )
        assert await client.zscore(delivery_expiry_index_key("general"), member) is None
        assert await client.get(rec_key) is not None
        assert await gw1.get_fencing_epoch(task_id) == 1
        if isinstance(res_ack, ActiveClaim):
            assert res_exp is False
            assert await gw1.get_status(task_id) == "working"
            assert await client.get(claimable_work_sequence_key("general")) == "1"
            assert await client.zscore(claimable_work_index_key("general"), task_id) is None
        else:
            assert isinstance(res_ack, ClaimNotFoundError) and res_exp is True
            assert await gw1.get_status(task_id) == "pending"
            assert await gw1.get_active_claim(task_id) is None
            assert await client.get(claimable_work_sequence_key("general")) == "2"
            assert await client.zscore(claimable_work_index_key("general"), task_id) == 2.0
    finally:
        await gw1.aclose()
        await gw2.aclose()


@pytest.mark.anyio
@pytest.mark.redis
async def test_concurrency_race_4_delivery_expiry_vs_expired_claim_supersession(
    clean_redis: str,
) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    task_id = f"race4-{uuid4().hex[:8]}"
    try:
        await _register_and_dispatch_root(gw1, task_id, capability="general")
        c1 = _make_claim(
            task_id, capability="general", fencing_epoch=1, claimed_at="2026-12-01T00:00:00Z",
            delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gw1.atomic_claim_task(task_id, c1, now="2026-12-01T00:00:00Z")
        m1 = delivery_expiry_member(task_id, c1.assignment_id, 1)
        c2 = _make_claim(
            task_id, capability="general", fencing_epoch=2, principal_id="principal-worker-2",
            agent_id="worker-2", claimed_at="2026-12-01T00:00:40Z",
            delivery_expires_at="2026-12-01T00:01:40Z",
        )
        m2 = delivery_expiry_member(task_id, c2.assignment_id, 2)

        res_exp, res_sup = await asyncio.gather(
            gw1.expire_delivery_lease(task_id, now="2026-12-01T00:00:40Z"),
            gw2.atomic_claim_task(task_id, c2, now="2026-12-01T00:00:40Z"),
            return_exceptions=True,
        )
        assert await client.zscore(delivery_expiry_index_key("general"), m1) is None
        assert isinstance(res_sup, tuple) and res_sup[0].fencing_epoch == 2
        assert await gw1.get_status(task_id) == "working"
        assert await gw1.get_fencing_epoch(task_id) == 2
        assert await client.zscore(delivery_expiry_index_key("general"), m2) is not None
        assert await client.zscore(claimable_work_index_key("general"), task_id) is None
        if res_exp is True:
            assert await client.get(claimable_work_sequence_key("general")) == "2"
        else:
            assert res_exp is False
            assert await client.get(claimable_work_sequence_key("general")) == "1"
    finally:
        await gw1.aclose()
        await gw2.aclose()


@pytest.mark.anyio
@pytest.mark.redis
async def test_concurrency_race_5_completion_vs_execution_expiry(clean_redis: str) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    task_id = f"race5-{uuid4().hex[:8]}"
    try:
        await _register_and_dispatch_root(gw1, task_id, capability="general")
        c1 = _make_claim(
            task_id, capability="general", fencing_epoch=1, claimed_at="2026-12-01T00:00:00Z",
            delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gw1.atomic_claim_task(task_id, c1, now="2026-12-01T00:00:00Z")
        await gw1.acknowledge_claim(
            task_id, c1.assignment_id, c1.runtime_principal_id, "2026-12-01T00:00:05Z",
            execution_expires_at="2026-12-01T00:00:20Z",
        )
        comp_cmd = CompletionCommand(
            completion_command_id="comp-race5",
            assignment_id=c1.assignment_id,
            execution_kind="initial",
            completed_result=TaskResult(task_id=task_id, output="race5 output"),
        )
        res_comp, res_exp = await asyncio.gather(
            gw1.complete_turn(
                task_id, comp_cmd, c1.proof_digest, 1, None, task_id,
                "2026-12-01T00:00:25Z", c1.runtime_principal_id, c1.bound_agent_id,
            ),
            gw2.transition_expired_claim(task_id, "2026-12-01T00:00:25Z"),
            return_exceptions=True,
        )
        assert await gw1.get_fencing_epoch(task_id) == 1
        assert await client.zscore(claimable_work_index_key("general"), task_id) is None
        assert await client.get(claimable_work_sequence_key("general")) == "1"
        if isinstance(res_comp, tuple):
            assert isinstance(res_exp, (CompletionConflictError, ClaimNotFoundError))
            assert await gw1.get_status(task_id) == "completed"
            assert await gw1.get_claim_expiry(task_id) is None
        else:
            assert isinstance(res_comp, (TaskNotClaimableError, ClaimNotFoundError))
            assert isinstance(res_exp, tuple)
            assert await gw1.get_status(task_id) == "recovery_required"
            assert await gw1.get_terminal_outcome(task_id) is None
    finally:
        await gw1.aclose()
        await gw2.aclose()


@pytest.mark.anyio
@pytest.mark.redis
async def test_concurrency_race_6_wave_child_completion_vs_timeout_vs_cancellation(
    clean_redis: str,
) -> None:
    gw1, gw2, gw3 = (
        make_test_gateway(clean_redis),
        make_test_gateway(clean_redis),
        make_test_gateway(clean_redis),
    )
    client = gw1._client
    parent_id = f"race6-{uuid4().hex[:8]}"
    c1, c2 = f"{parent_id}-c1", f"{parent_id}-c2"
    try:
        _, acc = await _setup_parent_for_wave(
            gw1, parent_id, wave_id="wave-race6", child_ids=(c1, c2), barrier_policy="WAIT_ALL"
        )
        # Complete c2 first so c1 is final WAIT_ALL child
        c2_claim = _make_claim(
            c2, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-1", agent_id="analysis-agent-1",
            claimed_at="2026-12-01T00:00:05Z", delivery_expires_at="2026-12-01T00:01:05Z",
        )
        await gw1.atomic_claim_task(c2, c2_claim, now="2026-12-01T00:00:05Z", is_root=False)
        await gw1.acknowledge_claim(c2, c2_claim.assignment_id, c2_claim.runtime_principal_id, "2026-12-01T00:00:06Z")
        await gw1.complete_turn(
            c2,
            CompletionCommand(
                completion_command_id="comp-r6-c2",
                assignment_id=c2_claim.assignment_id,
                execution_kind="delegated_child",
                completed_result=TaskResult(task_id=c2, output="c2 done"),
            ),
            c2_claim.proof_digest, 1, parent_id, parent_id, "2026-12-01T00:00:08Z",
            c2_claim.runtime_principal_id, c2_claim.bound_agent_id,
        )
        c1_claim = _make_claim(
            c1, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-2", agent_id="analysis-agent-2",
            claimed_at="2026-12-01T00:00:09Z", delivery_expires_at="2026-12-01T00:01:09Z",
        )
        await gw1.atomic_claim_task(c1, c1_claim, now="2026-12-01T00:00:09Z", is_root=False)
        await gw1.acknowledge_claim(c1, c1_claim.assignment_id, c1_claim.runtime_principal_id, "2026-12-01T00:00:10Z")

        r_comp, r_to, r_can = await asyncio.gather(
            gw1.complete_turn(
                c1,
                CompletionCommand(
                    completion_command_id="comp-r6-c1",
                    assignment_id=c1_claim.assignment_id,
                    execution_kind="delegated_child",
                    completed_result=TaskResult(task_id=c1, output="c1 done"),
                ),
                c1_claim.proof_digest, 1, parent_id, parent_id, acc.deadline_derivation.wave_deadline,
                c1_claim.runtime_principal_id, c1_claim.bound_agent_id,
            ),
            gw2.evaluate_wave_timeout(
                WaveTimeoutEvaluationCommand(parent_task_id=parent_id, wave_id="wave-race6"),
                now=acc.deadline_derivation.wave_deadline,
            ),
            gw3.cancel_delegation_wave(
                WaveCancellationCommand(
                    cancellation_decision_id="cancel-r6", parent_task_id=parent_id, wave_id="wave-race6"
                ),
                operator_principal_id="op-cancel-1",
                now=acc.deadline_derivation.wave_deadline,
            ),
            return_exceptions=True,
        )
        rw = await gw1.get_resolved_delegation_wave(parent_id, "wave-race6")
        assert rw is not None and rw.resolution in ("SATISFIED", "TIMED_OUT", "CANCELLED")
        if rw.resolution == "CANCELLED":
            assert isinstance(r_can, tuple)
            assert isinstance(r_comp, (TaskNotClaimableError, ClaimNotFoundError))
            assert isinstance(r_to, WaveAlreadyResolvedError)
            assert await gw1.get_status(parent_id) == "cancelled"
            assert await client.llen("agent.hints.research") == 0
            assert await client.get(claimable_work_sequence_key("research")) == "1"
        else:
            expected_winner = r_comp if rw.resolution == "SATISFIED" else r_to
            assert isinstance(expected_winner, tuple)
            assert isinstance(r_can, WaveAlreadyResolvedError)
            assert await gw1.get_status(parent_id) == "resumable"
            assert await client.llen("agent.hints.research") == 1
            assert await client.get(claimable_work_sequence_key("research")) == "2"
    finally:
        await gw1.aclose()
        await gw2.aclose()
        await gw3.aclose()


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize("wave_action", ["timeout", "cancel"])
async def test_concurrency_race_7_recovery_resolution_vs_wave_timeout_or_cancellation(
    clean_redis: str, wave_action: str
) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    parent_id = f"race7-{wave_action}-{uuid4().hex[:6]}"
    c1, c2 = f"{parent_id}-c1", f"{parent_id}-c2"
    try:
        _, acc = await _setup_parent_for_wave(
            gw1, parent_id, wave_id=f"wave-r7-{wave_action}", child_ids=(c1, c2)
        )
        c1_claim = _make_claim(
            c1, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-1", agent_id="analysis-agent-1",
            claimed_at="2026-12-01T00:00:05Z", delivery_expires_at="2026-12-01T00:01:05Z",
        )
        await gw1.atomic_claim_task(c1, c1_claim, now="2026-12-01T00:00:05Z", is_root=False)
        await gw1.acknowledge_claim(
            c1, c1_claim.assignment_id, c1_claim.runtime_principal_id, "2026-12-01T00:00:06Z",
            execution_expires_at="2026-12-01T00:00:10Z",
        )
        expiry, _ = await gw1.transition_expired_claim(c1, "2026-12-01T00:00:15Z")
        rec_cmd = RecoveryDecisionCommand(
            recovery_decision_id="rec-r7",
            task_id=c1,
            expired_claim_id=expiry.claim_id,
            expired_assignment_id=expiry.assignment_id,
            expired_fencing_epoch=1,
            disposition="restore_claimable",
        )
        wave_coro = (
            gw2.evaluate_wave_timeout(
                WaveTimeoutEvaluationCommand(parent_task_id=parent_id, wave_id=acc.wave_id),
                now=acc.deadline_derivation.wave_deadline,
            )
            if wave_action == "timeout"
            else gw2.cancel_delegation_wave(
                WaveCancellationCommand(
                    cancellation_decision_id="cancel-r7", parent_task_id=parent_id, wave_id=acc.wave_id
                ),
                operator_principal_id="op-cancel-1",
                now="2026-12-01T00:00:20Z",
            )
        )
        res_rec, res_wave = await asyncio.gather(
            gw1.resolve_expired_claim(rec_cmd, "operator-1", "2026-12-01T00:00:20Z"),
            wave_coro,
            return_exceptions=True,
        )
        assert isinstance(res_wave, tuple)
        assert await gw1.get_status(c1) == "ended / barrier_resolved"
        assert await client.zscore(claimable_work_index_key("analysis"), c1) is None
        if isinstance(res_rec, tuple):
            assert await client.get(claimable_work_sequence_key("analysis")) == "3"
        else:
            assert isinstance(res_rec, RecoveryPreconditionFailedError)
            assert await client.get(claimable_work_sequence_key("analysis")) == "2"
    finally:
        await gw1.aclose()
        await gw2.aclose()


@pytest.mark.anyio
@pytest.mark.redis
@pytest.mark.parametrize("residual_action", ["acknowledge", "expire"])
async def test_concurrency_race_8_residual_unacknowledged_closure_vs_ack_or_expiry(
    clean_redis: str, residual_action: str
) -> None:
    gw1, gw2 = make_test_gateway(clean_redis), make_test_gateway(clean_redis)
    client = gw1._client
    parent_id = f"race8-{residual_action}-{uuid4().hex[:6]}"
    c1, c2 = f"{parent_id}-c1", f"{parent_id}-c2"
    try:
        await _setup_parent_for_wave(
            gw1,
            parent_id,
            wave_id=f"wave-r8-{residual_action}",
            child_ids=(c1, c2),
            barrier_policy="PARTIAL",
            required_success_fraction={"numerator": 1, "denominator": 2},
            required_success_count=1,
        )
        c1_claim = _make_claim(
            c1, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-1", agent_id="analysis-agent-1",
            claimed_at="2026-12-01T00:00:05Z", delivery_expires_at="2026-12-01T00:01:05Z",
        )
        await gw1.atomic_claim_task(c1, c1_claim, now="2026-12-01T00:00:05Z", is_root=False)
        await gw1.acknowledge_claim(c1, c1_claim.assignment_id, c1_claim.runtime_principal_id, "2026-12-01T00:00:06Z")

        c2_claim = _make_claim(
            c2, root_task_id=parent_id, capability="analysis", execution_kind="delegated_child",
            principal_id="principal-analysis-2", agent_id="analysis-agent-2",
            claimed_at="2026-12-01T00:00:07Z", delivery_expires_at="2026-12-01T00:00:30Z",
        )
        await gw1.atomic_claim_task(c2, c2_claim, now="2026-12-01T00:00:07Z", is_root=False)
        c2_member = delivery_expiry_member(c2, c2_claim.assignment_id, 1)
        c2_record = delivery_expiry_record_key(c2, c2_claim.assignment_id, 1)
        c2_record_val = await client.get(c2_record)

        res_coro = (
            gw2.acknowledge_claim(
                c2, c2_claim.assignment_id, c2_claim.runtime_principal_id, "2026-12-01T00:00:15Z"
            )
            if residual_action == "acknowledge"
            else gw2.expire_delivery_lease(c2, now="2026-12-01T00:00:40Z")
        )
        res_close, res_other = await asyncio.gather(
            gw1.complete_turn(
                c1,
                CompletionCommand(
                    completion_command_id="comp-r8-c1",
                    assignment_id=c1_claim.assignment_id,
                    execution_kind="delegated_child",
                    completed_result=TaskResult(task_id=c1, output="c1 ok"),
                ),
                c1_claim.proof_digest, 1, parent_id, parent_id, "2026-12-01T00:00:40Z",
                c1_claim.runtime_principal_id, c1_claim.bound_agent_id,
            ),
            res_coro,
            return_exceptions=True,
        )
        assert isinstance(res_close, tuple)
        assert await gw1.get_status(c2) == "ended / barrier_resolved"
        assert await gw1.get_active_claim(c2) is None
        assert await client.zscore(delivery_expiry_index_key("analysis"), c2_member) is None
        assert await client.zscore(claimable_work_index_key("analysis"), c2) is None
        assert await client.get(c2_record) == c2_record_val
        if residual_action == "acknowledge":
            assert isinstance(res_other, (ActiveClaim, ClaimNotFoundError, ClaimDeliveryLeaseExpiredError))
        else:
            assert isinstance(res_other, bool)
    finally:
        await gw1.aclose()
        await gw2.aclose()


# =============================================================================
# H. Representative live AOF/BGREWRITEAOF/restart closure
# =============================================================================


@pytest.mark.live_redis_rotation
def test_live_aof_bgrewriteaof_restart_increment_6_closure() -> None:
    cluster = LiveRedisAclCluster.start(
        build_service_images=False,
        publish_host_port=True,
        appendonly=True,
        persistent_data=True,
    )
    register_cluster(cluster)
    try:
        t0 = "2026-12-01T00:00:00Z"
        recovery_cmd_box: dict[str, Any] = {}
        comp_cmd_box: dict[str, Any] = {}
        wave_box: dict[str, Any] = {}

        async def _write_base_state() -> None:
            gw = make_test_gateway(cluster.redis_url)
            admin = fixture_admin_client(cluster.redis_url)
            try:
                # 1. Root recovery chain: expire -> restore_claimable -> reclaim -> complete
                t_rec = "aof-root-recovery"
                await _register_and_dispatch_root(gw, t_rec, capability="general", created_at=t0)
                c_r1 = _make_claim(
                    t_rec, capability="general", fencing_epoch=1, claimed_at=t0,
                    delivery_expires_at="2026-12-01T00:00:30Z",
                )
                await gw.atomic_claim_task(t_rec, c_r1, now=t0)
                await gw.acknowledge_claim(
                    t_rec, c_r1.assignment_id, c_r1.runtime_principal_id, "2026-12-01T00:00:05Z",
                    execution_expires_at="2026-12-01T00:00:10Z",
                )
                exp_r1, _ = await gw.transition_expired_claim(t_rec, "2026-12-01T00:00:20Z")
                rec_cmd = RecoveryDecisionCommand(
                    recovery_decision_id="rec-aof-1",
                    task_id=t_rec,
                    expired_claim_id=exp_r1.claim_id,
                    expired_assignment_id=exp_r1.assignment_id,
                    expired_fencing_epoch=1,
                    disposition="restore_claimable",
                )
                await gw.resolve_expired_claim(rec_cmd, "operator-1", "2026-12-01T00:00:25Z")
                c_r2 = _make_claim(
                    t_rec, capability="general", fencing_epoch=2, claimed_at="2026-12-01T00:00:30Z",
                    delivery_expires_at="2026-12-01T00:01:30Z",
                )
                await gw.atomic_claim_task(t_rec, c_r2, now="2026-12-01T00:00:30Z")
                await gw.acknowledge_claim(
                    t_rec, c_r2.assignment_id, c_r2.runtime_principal_id, "2026-12-01T00:00:35Z"
                )
                comp_cmd = CompletionCommand(
                    completion_command_id="comp-aof-r2",
                    assignment_id=c_r2.assignment_id,
                    execution_kind="initial",
                    completed_result=TaskResult(task_id=t_rec, output="aof-root-ok"),
                )
                await gw.complete_turn(
                    t_rec, comp_cmd, c_r2.proof_digest, 2, None, t_rec,
                    "2026-12-01T00:00:40Z", c_r2.runtime_principal_id, c_r2.bound_agent_id,
                )
                recovery_cmd_box["cmd"] = rec_cmd
                comp_cmd_box["cmd"] = comp_cmd
                comp_cmd_box["claim"] = c_r2

                # 2. Delivery supersession + acknowledgement
                t_sup = "aof-supersession"
                await _register_and_dispatch_root(gw, t_sup, capability="general", created_at=t0)
                c_s1 = _make_claim(
                    t_sup, capability="general", fencing_epoch=1, claimed_at=t0,
                    delivery_expires_at="2026-12-01T00:00:30Z",
                )
                await gw.atomic_claim_task(t_sup, c_s1, now=t0)
                c_s2 = _make_claim(
                    t_sup, capability="general", fencing_epoch=2, principal_id="principal-worker-2",
                    agent_id="worker-2", claimed_at="2026-12-01T00:00:40Z",
                    delivery_expires_at="2026-12-01T00:01:40Z",
                )
                await gw.atomic_claim_task(t_sup, c_s2, now="2026-12-01T00:00:40Z")
                await gw.acknowledge_claim(
                    t_sup, c_s2.assignment_id, c_s2.runtime_principal_id, "2026-12-01T00:00:45Z"
                )
                assert await admin.get(delivery_expiry_record_key(t_sup, c_s1.assignment_id, 1)) is not None
                assert await admin.get(delivery_expiry_record_key(t_sup, c_s2.assignment_id, 2)) is not None
            finally:
                await admin.aclose()
                await gw.aclose()

        asyncio.run(_write_base_state())

        rewrite = cluster.admin_cli("BGREWRITEAOF")
        assert rewrite.returncode == 0, rewrite.combined
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            info = cluster.admin_cli("INFO", "persistence")
            if "aof_rewrite_in_progress:0" in info.stdout:
                break
            time.sleep(0.1)
        else:
            raise AssertionError("BGREWRITEAOF did not complete in time")

        async def _write_incremental_tail() -> dict[str, bytes]:
            gw = make_test_gateway(cluster.redis_url)
            admin = fixture_admin_client(cluster.redis_url)
            try:
                # 3. Wave SATISFIED in incremental AOF tail
                w_parent = "aof-wave-parent"
                wc1, wc2 = "aof-wave-c1", "aof-wave-c2"
                await _setup_parent_for_wave(
                    gw, w_parent, wave_id="wave-aof-1", child_ids=(wc1, wc2),
                    barrier_policy="PARTIAL", required_success_fraction={"numerator": 1, "denominator": 2},
                    required_success_count=1, now_iso=t0,
                )
                c1_cl = _make_claim(
                    wc1, root_task_id=w_parent, capability="analysis", execution_kind="delegated_child",
                    principal_id="principal-analysis-1", agent_id="analysis-agent-1",
                    claimed_at="2026-12-01T00:00:05Z", delivery_expires_at="2026-12-01T00:01:05Z",
                )
                await gw.atomic_claim_task(wc1, c1_cl, now="2026-12-01T00:00:05Z", is_root=False)
                await gw.acknowledge_claim(wc1, c1_cl.assignment_id, c1_cl.runtime_principal_id, "2026-12-01T00:00:06Z")

                c2_cl = _make_claim(
                    wc2, root_task_id=w_parent, capability="analysis", execution_kind="delegated_child",
                    principal_id="principal-analysis-2", agent_id="analysis-agent-2",
                    claimed_at="2026-12-01T00:00:07Z", delivery_expires_at="2026-12-01T00:01:07Z",
                )
                await gw.atomic_claim_task(wc2, c2_cl, now="2026-12-01T00:00:07Z", is_root=False)
                wc_cmd = CompletionCommand(
                    completion_command_id="comp-aof-wc1",
                    assignment_id=c1_cl.assignment_id,
                    execution_kind="delegated_child",
                    completed_result=TaskResult(task_id=wc1, output="wave branch 1 ok"),
                )
                await gw.complete_turn(
                    wc1, wc_cmd, c1_cl.proof_digest, 1, w_parent, w_parent,
                    "2026-12-01T00:00:10Z", c1_cl.runtime_principal_id, c1_cl.bound_agent_id,
                )
                wave_box["wc1_claim"] = c1_cl
                wave_box["wc1_cmd"] = wc_cmd
                wave_box["wc2_claim"] = c2_cl
                return await _snapshot_redis(admin)
            finally:
                await admin.aclose()
                await gw.aclose()

        pre_restart_snapshot = asyncio.run(_write_incremental_tail())
        sync = cluster.admin_cli("WAITAOF", "1", "0", "5000")
        assert sync.returncode == 0, sync.combined
        assert cluster.run_healthcheck().returncode == 0

        cluster.restart_redis()
        assert cluster.run_healthcheck().returncode == 0
        port_out = _run_docker(
            ["docker", "port", cluster.redis_container, "6379/tcp"],
            timeout=30,
        ).stdout.strip()
        restarted_port = int(port_out.splitlines()[0].rsplit(":", 1)[-1])
        unregister_cluster(cluster)
        cluster.host_port = restarted_port
        register_cluster(cluster)

        async def _verify_post_restart_and_replay() -> None:
            gw = make_test_gateway(cluster.redis_url)
            admin = fixture_admin_client(cluster.redis_url)
            try:
                assert await gw.get_status("aof-root-recovery") == "completed"
                assert await gw.get_fencing_epoch("aof-root-recovery") == 2
                assert await gw.get_recovery_decision("aof-root-recovery", "rec-aof-1") is not None

                sup_asg1 = "asg-aof-supersession-1"
                sup_asg2 = "asg-aof-supersession-2"
                assert await admin.zscore(
                    delivery_expiry_index_key("general"),
                    delivery_expiry_member("aof-supersession", sup_asg1, 1),
                ) is None
                assert await admin.zscore(
                    delivery_expiry_index_key("general"),
                    delivery_expiry_member("aof-supersession", sup_asg2, 2),
                ) is None
                assert await admin.get(delivery_expiry_record_key("aof-supersession", sup_asg1, 1)) is not None
                assert await admin.get(delivery_expiry_record_key("aof-supersession", sup_asg2, 2)) is not None

                assert await gw.get_status("aof-wave-parent") == "resumable"
                assert await admin.zscore(claimable_work_index_key("research"), "aof-wave-parent") == 2.0
                assert await admin.get(claimable_work_sequence_key("research")) == "2"
                assert await gw.get_status("aof-wave-c2") == "ended / barrier_resolved"
                wc2_cl: ActiveClaim = wave_box["wc2_claim"]
                assert await admin.zscore(
                    delivery_expiry_index_key("analysis"),
                    delivery_expiry_member("aof-wave-c2", wc2_cl.assignment_id, 1),
                ) is None
                assert await admin.get(
                    delivery_expiry_record_key("aof-wave-c2", wc2_cl.assignment_id, 1)
                ) is not None
                rw = await gw.get_resolved_delegation_wave("aof-wave-parent", "wave-aof-1")
                assert rw is not None and rw.resolution == "SATISFIED"
                cont2 = await gw.get_continuation("aof-wave-parent", 2)
                assert cont2 is not None and isinstance(cont2, TaskContinuationV2)
                assert cont2.state == "released"

                assert await _snapshot_redis(admin) == pre_restart_snapshot

                # Selected replays after restart produce zero mutation
                _, rec_rep = await gw.resolve_expired_claim(
                    recovery_cmd_box["cmd"], "operator-1", "2026-12-01T00:01:00Z"
                )
                assert rec_rep
                c_r2: ActiveClaim = comp_cmd_box["claim"]
                _, _, comp_rep = await gw.complete_turn(
                    "aof-root-recovery", comp_cmd_box["cmd"], c_r2.proof_digest, 2,
                    None, "aof-root-recovery", "2026-12-01T00:00:40Z",
                    c_r2.runtime_principal_id, c_r2.bound_agent_id,
                )
                assert comp_rep
                wc1_cl: ActiveClaim = wave_box["wc1_claim"]
                _, _, wc_rep = await gw.complete_turn(
                    "aof-wave-c1", wave_box["wc1_cmd"], wc1_cl.proof_digest, 1,
                    "aof-wave-parent", "aof-wave-parent", "2026-12-01T00:00:10Z",
                    wc1_cl.runtime_principal_id, wc1_cl.bound_agent_id,
                )
                assert wc_rep
                assert await _snapshot_redis(admin) == pre_restart_snapshot
            finally:
                await admin.aclose()
                await gw.aclose()

        asyncio.run(_verify_post_restart_and_replay())
        logs = _run_docker(["docker", "logs", cluster.redis_container], timeout=30).combined
        assert "NOPERM" not in logs
    finally:
        unregister_cluster(cluster)
        cluster.cleanup()
