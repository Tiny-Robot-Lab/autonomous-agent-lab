import asyncio
import dataclasses
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest
from agent_contracts import (
    MAX_ACCEPTED_WAVE_BYTES,
    MAX_CHILD_INTENT_BYTES,
    MAX_CLAIMABLE_SEQUENCE,
    MAX_CONTROL_RECORD_BYTES,
    MAX_FRACTION_VALUE,
    MAX_ITEM_CONTROL_FIELDS_BYTES,
    MAX_ITEM_ID_BYTES,
    MAX_WAVE_CHILDREN,
    MAX_WAVE_IDENTIFIER_BYTES,
    MIN_WAVE_CHILDREN,
    AcceptedDelegationWave,
    ArtifactReference,
    AssignmentYieldRecord,
    CompletionCommand,
    DelegationGrant,
    DelegationGrantV2,
    DelegationProposalRecord,
    DelegationWaveProposalItem,
    DelegationWaveProposalRecord,
    DelegationWaveProposalRequest,
    DelegationWaveResponse,
    RequiredSuccessFraction,
    ResolvedDelegationWave,
    RootAuthorityRecord,
    StageArtifact,
    TaskContinuation,
    TaskContinuationV2,
    TaskInput,
    TaskRequested,
    WakeUpHint,
    WaveYieldRecord,
    compute_wave_proposal_fingerprint,
    derive_wave_deadline,
    deserialize_continuation,
    deserialize_delegation_grant,
    normalize_canonical_utc_timestamp,
)
from orchestrator.application.ports import (
    ClaimableWorkIndexWriteError,
    ClaimDeadlineNotExpiredError,
    ClaimNotFoundError,
    ClaimTimeoutConflictError,
    DelegationConflictError,
    DelegationReplayAuthorizationError,
    TaskAlreadyClaimedError,
    TaskNotClaimableError,
    WaveBudgetExceededError,
)
from orchestrator.application.use_cases import (
    AcceptDelegationProposal,
    AcceptDelegationWave,
    AcknowledgeAssignment,
    ClaimTask,
    CompleteTurn,
)
from orchestrator.domain.principal import RuntimePrincipal
from orchestrator.domain.task import (
    ConflictingChildTaskRegistrationError,
    CorruptAuthoritativeRecordError,
    ParentTaskNotFoundError,
)

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

PEPPER = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"


def _principal(
    principal_id: str = "principal-research-1",
    agent_id: str = "agent-research-1",
    capabilities: tuple[str, ...] = ("research",),
) -> RuntimePrincipal:
    return RuntimePrincipal(
        principal_id=principal_id,
        bound_agent_id=agent_id,
        authorized_capabilities=capabilities,
        active=True,
    )


async def _setup_acknowledged_wave_parent(
    store: InMemoryAuthoritativeTaskStore,
    *,
    parent_id: str = "root-wave-1",
    max_children: int = MAX_WAVE_CHILDREN,
    now_dt: datetime | None = None,
) -> tuple[RuntimePrincipal, str, str, str, StageArtifact]:
    dt = now_dt or datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    req = TaskRequested(
        task_id=parent_id,
        root_task_id=parent_id,
        parent_task_id=None,
        prompt="Research multi-angle wave topic",
        created_at=now_iso,
    )
    await store.register_root_task(req, initial_status="pending", required_capability="research")
    if max_children != MAX_WAVE_CHILDREN:
        store.authorities[parent_id] = RootAuthorityRecord.create_wave_baseline(
            parent_id, max_children_per_wave=max_children, created_at=now_iso
        )

    principal = _principal()
    claim_uc = ClaimTask(
        store,
        PEPPER,
        clock=lambda: dt,
        allow_wave_delegation_grant=True,
    )
    claim_resp = await claim_uc.execute(
        principal=principal,
        task_id=parent_id,
        request_id=f"req-{uuid4()}",
        capability="research",
        execution_kind="initial",
    )
    ack_uc = AcknowledgeAssignment(store, PEPPER, clock=lambda: dt + timedelta(seconds=1))
    await ack_uc.execute(
        principal=principal,
        task_id=parent_id,
        assignment_id=claim_resp.assignment.assignment_id,
        assignment_proof=claim_resp.assignment_proof,
    )

    active_claim = await store.get_active_claim(parent_id)
    assert active_claim is not None
    artifact = StageArtifact(
        producing_task_id=parent_id,
        artifact_id="art-research-1",
        artifact_version=1,
        artifact_type="research_material",
        producing_turn_id=active_claim.turn_id,
        created_at=now_iso,
        payload_schema_version=1,
        content={"material": "verified findings"},
        sealed=True,
    )
    await store.save_stage_artifact(
        artifact,
        active_claim.assignment_id,
        principal.principal_id,
        active_claim.fencing_epoch,
    )
    return (
        principal,
        parent_id,
        claim_resp.assignment.assignment_id,
        claim_resp.assignment_proof,
        artifact,
    )


def _wave_items(
    parent_id: str,
    count: int = 2,
    artifact_id: str = "art-research-1",
) -> tuple[DelegationWaveProposalItem, ...]:
    ref = ArtifactReference(parent_id, artifact_id, 1)
    return tuple(
        DelegationWaveProposalItem(
            item_id=f"item-{i + 1}",
            child_intent=f"Analyze angle {i + 1}",
            artifact_reference=ref,
            control_fields={"analysis_focus": f"angle_{i + 1}", "min_findings": 1},
        )
        for i in range(count)
    )


# ==============================================================================
# 1. Strict V2 Contracts, Bounds, and Deserialization
# ==============================================================================


def test_delegation_grant_v2_and_root_authority_v2_roundtrip_and_bounds() -> None:
    ts = "2026-11-27T10:00:00Z"
    grant_v2 = DelegationGrantV2(
        grant_id="grant-1",
        root_task_id="root-1",
        issued_to_assignment_id="assign-1",
        issued_to_principal_id="principal-1",
        fencing_epoch=1,
        turn_id="turn-1",
        issued_at=ts,
        max_children=4,
    )
    assert deserialize_delegation_grant(grant_v2.to_json()) == grant_v2

    grant_v1 = DelegationGrant(
        grant_id="grant-v1",
        root_task_id="root-1",
        issued_to_assignment_id="assign-1",
        issued_to_principal_id="principal-1",
        fencing_epoch=1,
        turn_id="turn-1",
        issued_at=ts,
    )
    assert deserialize_delegation_grant(grant_v1.to_json()) == grant_v1

    with pytest.raises(ValueError, match="between 2 and 4"):
        DelegationGrantV2(
            grant_id="grant-bad",
            root_task_id="root-1",
            issued_to_assignment_id="assign-1",
            issued_to_principal_id="principal-1",
            fencing_epoch=1,
            turn_id="turn-1",
            issued_at=ts,
            max_children=5,
        )
    with pytest.raises(TypeError, match="max_children must be an int"):
        DelegationGrantV2(
            grant_id="grant-bad-bool",
            root_task_id="root-1",
            issued_to_assignment_id="assign-1",
            issued_to_principal_id="principal-1",
            fencing_epoch=1,
            turn_id="turn-1",
            issued_at=ts,
            max_children=True,  # type: ignore[arg-type]
        )

    auth_v2 = RootAuthorityRecord.create_wave_baseline("root-1", max_children_per_wave=3, created_at=ts)
    assert auth_v2.version == 2
    assert auth_v2.max_children_per_wave == 3
    assert RootAuthorityRecord.from_json(auth_v2.to_json()) == auth_v2

    with pytest.raises(ValueError, match="between 2 and 4"):
        RootAuthorityRecord.create_wave_baseline("root-1", max_children_per_wave=5, created_at=ts)


def test_wave_proposal_request_bounds_canonicalization_and_forbidden_fields() -> None:
    items_2 = _wave_items("root-1", count=2)
    req = DelegationWaveProposalRequest(
        proposal_id="prop-1",
        items=items_2,
        barrier_policy="PARTIAL",
        required_success_fraction=RequiredSuccessFraction(2, 4),
        work_complexity="medium",
        uncertainty_level="low",
    )
    assert req.required_success_fraction == RequiredSuccessFraction(1, 2)
    assert DelegationWaveProposalRequest.from_json(req.to_json()) == req

    # Fingerprint changes if item order changes
    req_reordered = DelegationWaveProposalRequest(
        proposal_id="prop-1",
        items=(items_2[1], items_2[0]),
        barrier_policy="PARTIAL",
        required_success_fraction=RequiredSuccessFraction(1, 2),
        work_complexity="medium",
        uncertainty_level="low",
    )
    fp1 = compute_wave_proposal_fingerprint(parent_task_id="root-1", assignment_id="a-1", request=req)
    fp2 = compute_wave_proposal_fingerprint(
        parent_task_id="root-1", assignment_id="a-1", request=req_reordered
    )
    assert fp1 != fp2

    # Child count bounds: 1 and 5 rejected
    with pytest.raises(ValueError, match=f"{MIN_WAVE_CHILDREN} to {MAX_WAVE_CHILDREN}"):
        DelegationWaveProposalRequest(
            proposal_id="prop-1",
            items=_wave_items("root-1", count=1),
            barrier_policy="WAIT_ALL",
        )
    with pytest.raises(ValueError, match=f"{MIN_WAVE_CHILDREN} to {MAX_WAVE_CHILDREN}"):
        DelegationWaveProposalRequest(
            proposal_id="prop-1",
            items=_wave_items("root-1", count=5),
            barrier_policy="WAIT_ALL",
        )

    # Duplicate item_id rejected
    with pytest.raises(ValueError, match="Duplicate item_id"):
        DelegationWaveProposalRequest(
            proposal_id="prop-1",
            items=(items_2[0], items_2[0]),
            barrier_policy="WAIT_ALL",
        )

    # Fraction > 10,000 rejected
    with pytest.raises(ValueError, match=str(MAX_FRACTION_VALUE)):
        RequiredSuccessFraction(1, MAX_FRACTION_VALUE + 1)

    # Forbidden authority fields rejected
    with pytest.raises(ValueError, match="Forbidden authority fields"):
        DelegationWaveProposalRequest.from_dict({
            **req.to_dict(),
            "wave_id": "caller-forged-wave",
        })
    with pytest.raises(ValueError, match="Forbidden authority fields"):
        DelegationWaveProposalItem.from_dict({
            **items_2[0].to_dict(),
            "child_task_id": "caller-forged-child",
        })


def test_continuation_deserialization_v1_v2_and_unknown_fails_closed() -> None:
    ts = "2026-11-27T10:00:00Z"
    v1 = TaskContinuation(
        parent_task_id="p-1",
        child_task_id="c-1",
        created_at=ts,
        updated_at=ts,
        continuation_version=1,
    )
    v2 = TaskContinuationV2(
        parent_task_id="p-1",
        wave_id="w-1",
        required_child_task_ids=("c-1", "c-2"),
        created_at=ts,
        updated_at=ts,
        continuation_version=2,
    )
    assert isinstance(deserialize_continuation(v1.to_json(), expected_continuation_version=1), TaskContinuation)
    assert isinstance(deserialize_continuation(v2.to_json(), expected_continuation_version=2), TaskContinuationV2)

    with pytest.raises(ValueError, match="Unsupported contract version"):
        deserialize_continuation({**v2.to_dict(), "version": 3})
    with pytest.raises(ValueError, match="Continuation version mismatch"):
        deserialize_continuation(v2.to_dict(), expected_continuation_version=1)
    with pytest.raises(ValueError, match="version is required"):
        deserialize_continuation({"parent_task_id": "p-1"})


def test_accepted_wave_size_bound_and_record_roundtrips() -> None:
    assert MAX_ACCEPTED_WAVE_BYTES == 16 * 1024
    assert MAX_CONTROL_RECORD_BYTES == 16 * 1024
    ts = "2026-11-27T10:00:00Z"
    rec = DelegationWaveProposalRecord(
        parent_task_id="p-1",
        proposal_id="prop-1",
        wave_id="w-1",
        delegation_decision_id="dec-1",
        assignment_id="a-1",
        runtime_principal_id="prin-1",
        bound_agent_id="agent-1",
        fencing_epoch=1,
        proof_digest="digest",
        proposal_fingerprint="fp",
        delegation_grant_id="grant-1",
        required_child_task_ids=("c-2", "c-1"),
        barrier_policy="WAIT_ALL",
        accepted_at=ts,
        wave_deadline="2026-11-27T10:01:00Z",
        child_claim_deadline="2026-11-27T10:02:00Z",
    )
    assert rec.required_child_task_ids == ("c-1", "c-2")
    assert DelegationWaveProposalRecord.from_json(rec.to_json()) == rec
    ordered_rec = dataclasses.replace(rec, proposed_child_task_ids=("c-2", "c-1"))
    assert ordered_rec.proposed_child_task_ids == ("c-2", "c-1")
    assert DelegationWaveProposalRecord.from_json(ordered_rec.to_json()) == ordered_rec

    legacy_data = rec.to_dict()
    legacy_data.pop("proposed_child_task_ids", None)
    legacy_rec = DelegationWaveProposalRecord.from_dict(legacy_data)
    assert legacy_rec.proposed_child_task_ids is None

    for invalid_order in (
        ("c-1", "c-1"),
        ("c-1", "c-3"),
        ("c-1",),
        "c-1,c-2",
    ):
        with pytest.raises((TypeError, ValueError)):
            dataclasses.replace(rec, proposed_child_task_ids=invalid_order)
    oversized_id = "x" * (MAX_WAVE_IDENTIFIER_BYTES + 1)
    with pytest.raises(ValueError, match="UTF-8 byte bound"):
        dataclasses.replace(
            rec,
            required_child_task_ids=("c-1", oversized_id),
            proposed_child_task_ids=("c-1", oversized_id),
        )
    with pytest.raises(ValueError, match="parent_task_id"):
        dataclasses.replace(
            rec,
            required_child_task_ids=("c-1", "p-1"),
            proposed_child_task_ids=("p-1", "c-1"),
        )

    y = WaveYieldRecord(
        assignment_id="a-1",
        parent_task_id="p-1",
        principal_id="prin-1",
        proposal_id="prop-1",
        wave_id="w-1",
        required_child_task_ids=("c-2", "c-1"),
        delegation_decision_id="dec-1",
        yielded_at=ts,
    )
    assert y.required_child_task_ids == ("c-1", "c-2")
    assert WaveYieldRecord.from_json(y.to_json()) == y
    with pytest.raises(ValueError, match="is required"):
        WaveYieldRecord.from_dict({"assignment_id": "a-1"})

    resp = DelegationWaveResponse(
        parent_task_id="p-1",
        proposal_id="prop-1",
        wave_id="w-1",
        delegation_decision_id="dec-1",
        required_child_task_ids=("c-1", "c-2"),
        barrier_policy="WAIT_ALL",
        accepted_at=ts,
        wave_deadline="2026-11-27T10:01:00Z",
        child_claim_deadline="2026-11-27T10:02:00Z",
    )
    assert DelegationWaveResponse.from_json(resp.to_json()) == resp
    with pytest.raises(ValueError, match="continuation_version must be 2"):
        DelegationWaveResponse.from_dict({**resp.to_dict(), "continuation_version": 3})


@pytest.mark.anyio
async def test_wave_acceptance_preserves_minted_proposal_order() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assignment_id, proof, _artifact = await _setup_acknowledged_wave_parent(
        store, parent_id="root-proposal-order", now_dt=dt
    )
    request = DelegationWaveProposalRequest(
        proposal_id="proposal-order",
        items=_wave_items(parent_id, count=2),
        barrier_policy="WAIT_ALL",
    )
    child_uuid_a = "00000000-0000-0000-0000-000000000002"
    child_uuid_b = "00000000-0000-0000-0000-000000000001"
    uuid_values = [
        "wave-id",
        "decision-id",
        child_uuid_a,
        child_uuid_b,
        "hint-id-a",
        "hint-id-b",
    ]
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    with (
        patch("orchestrator.application.use_cases.uuid4", side_effect=uuid_values),
        patch.object(store, "accept_delegation_wave", wraps=store.accept_delegation_wave) as accept,
    ):
        response = await wave_uc.execute(
            principal,
            parent_id,
            assignment_id,
            proof,
            request,
        )

    proposal = store.wave_proposals[(parent_id, request.proposal_id)]
    proposed_order = (f"task-analysis-{child_uuid_a}", f"task-analysis-{child_uuid_b}")
    assert proposal.proposed_child_task_ids == proposed_order
    assert proposal.required_child_task_ids == tuple(sorted(proposed_order))
    call = accept.await_args.kwargs
    assert tuple(item.task_id for item in call["child_task_inputs"]) == proposed_order
    assert tuple(item.prompt for item in call["child_task_inputs"]) == (
        "Analyze angle 1",
        "Analyze angle 2",
    )
    assert tuple(hint.task_id for hint in call["wake_up_hints"]) == proposed_order
    assert response.required_child_task_ids == tuple(sorted(proposed_order))
    assert "proposed_child_task_ids" not in response.to_dict()

    reversed_request = dataclasses.replace(request, items=tuple(reversed(request.items)))
    assert compute_wave_proposal_fingerprint(
        parent_task_id=parent_id,
        assignment_id=assignment_id,
        request=request,
    ) != compute_wave_proposal_fingerprint(
        parent_task_id=parent_id,
        assignment_id=assignment_id,
        request=reversed_request,
    )


# ==============================================================================
# 2. Wave Acceptance, Consistency, Replay, Races, and Sibling Claimability
# ==============================================================================


@pytest.mark.anyio
@pytest.mark.parametrize("child_count", [2, 3, 4])
async def test_wait_all_wave_acceptance_and_sibling_claimability(child_count: int) -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assign_id, proof, _art = await _setup_acknowledged_wave_parent(
        store, parent_id=f"root-wait-{child_count}", max_children=4, now_dt=dt
    )

    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    req = DelegationWaveProposalRequest(
        proposal_id=f"prop-wait-{child_count}",
        items=_wave_items(parent_id, count=child_count),
        barrier_policy="WAIT_ALL",
        work_complexity="medium",
        uncertainty_level="low",
    )
    resp = await wave_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        assignment_id=assign_id,
        assignment_proof=proof,
        request=req,
    )
    assert isinstance(resp, DelegationWaveResponse)
    assert resp.status == "accepted"
    assert resp.barrier_policy == "WAIT_ALL"
    assert len(resp.required_child_task_ids) == child_count
    assert resp.required_child_task_ids == tuple(sorted(resp.required_child_task_ids))
    assert resp.continuation_version == 2

    # Parent lifecycle, retired claim, unchanged fence, consumed wave/grant, no Research hint
    assert store.statuses[parent_id] == "waiting_for_children"
    assert await store.get_active_claim(parent_id) is None
    assert await store.get_fencing_epoch(parent_id) == 1
    assert "1" in store.consumed_waves[parent_id]
    assert store.latest_continuation[parent_id] == 2
    assert len(store.hints) == child_count
    assert all(h.capability == "analysis" and h.execution_kind == "delegated_child" for h in store.hints)

    # AcceptedDelegationWave & TaskContinuationV2 persisted and consistent
    wave = await store.get_accepted_delegation_wave(parent_id, resp.wave_id)
    assert isinstance(wave, AcceptedDelegationWave)
    assert wave.state == "unresolved"
    assert wave.required_child_task_ids == resp.required_child_task_ids
    cont = await store.get_continuation(parent_id, 2)
    assert isinstance(cont, TaskContinuationV2)
    assert cont.wave_id == resp.wave_id
    assert cont.required_child_task_ids == resp.required_child_task_ids
    assert cont.state == "active"
    assert cont.is_claimable is False

    # Every sibling is independently claimable as delegated_child / analysis
    analysis_claim_uc = ClaimTask(store, PEPPER, clock=lambda: dt + timedelta(seconds=5))
    analysis_principal = _principal("prin-analysis-1", "agent-analysis-1", ("analysis",))
    for child_id in resp.required_child_task_ids:
        assert store.statuses[child_id] == "pending"
        assert await store.get_fencing_epoch(child_id) == 0
        child_claim = await analysis_claim_uc.execute(
            principal=analysis_principal,
            task_id=child_id,
            request_id=f"claim-{child_id}",
            capability="analysis",
            execution_kind="delegated_child",
        )
        assert child_claim.assignment.task_id == child_id
        assert child_claim.assignment.fencing_epoch == 1
        assert child_claim.assignment.delegation_grant_id is None

        # Child cannot be claimed as initial or resumed_continuation
        with pytest.raises(TaskNotClaimableError):
            await analysis_claim_uc.execute(
                principal=analysis_principal,
                task_id=child_id,
                request_id=f"bad-init-{child_id}",
                capability="analysis",
                execution_kind="initial",
            )


@pytest.mark.anyio
async def test_partial_wave_acceptance_and_exact_replay_no_duplicate_hints() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assign_id, proof, _art = await _setup_acknowledged_wave_parent(
        store, parent_id="root-partial-1", max_children=3, now_dt=dt
    )

    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    req = DelegationWaveProposalRequest(
        proposal_id="prop-partial",
        items=_wave_items(parent_id, count=3),
        barrier_policy="PARTIAL",
        required_success_fraction=RequiredSuccessFraction(2, 3),
    )
    first = await wave_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        assignment_id=assign_id,
        assignment_proof=proof,
        request=req,
    )
    assert first.barrier_policy == "PARTIAL"
    assert first.required_success_count == 2
    assert len(store.hints) == 3

    # Exact replay after claim retirement returns identical wave & child IDs with no new hints
    replay = await wave_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        assignment_id=assign_id,
        assignment_proof=proof,
        request=req,
    )
    assert replay == first
    assert len(store.hints) == 3

    # Changed semantic payload under same proposal_id fails closed
    changed_req = DelegationWaveProposalRequest(
        proposal_id="prop-partial",
        items=_wave_items(parent_id, count=3),
        barrier_policy="WAIT_ALL",
    )
    with pytest.raises(DelegationReplayAuthorizationError):
        await wave_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            assignment_id=assign_id,
            assignment_proof=proof,
            request=changed_req,
        )

    # Competing proposal_id after first wave fails closed
    competing_req = DelegationWaveProposalRequest(
        proposal_id="prop-competing",
        items=_wave_items(parent_id, count=2),
        barrier_policy="WAIT_ALL",
    )
    with pytest.raises(DelegationReplayAuthorizationError):
        await wave_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            assignment_id=assign_id,
            assignment_proof=proof,
            request=competing_req,
        )


@pytest.mark.anyio
async def test_replay_fails_closed_on_wave_continuation_inconsistency() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assign_id, proof, _art = await _setup_acknowledged_wave_parent(
        store, parent_id="root-inconsistent", max_children=2, now_dt=dt
    )
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    req = DelegationWaveProposalRequest(
        proposal_id="prop-1",
        items=_wave_items(parent_id, count=2),
        barrier_policy="WAIT_ALL",
    )
    resp = await wave_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        assignment_id=assign_id,
        assignment_proof=proof,
        request=req,
    )

    # Corrupt TaskContinuationV2 wave_id binding
    bad_cont = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id="wave-wrong",
        required_child_task_ids=resp.required_child_task_ids,
        created_at=resp.accepted_at,
        updated_at=resp.accepted_at,
        continuation_version=2,
    )
    store.continuations[(parent_id, 2)] = bad_cont

    with pytest.raises(CorruptAuthoritativeRecordError, match="inconsistent"):
        await wave_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            assignment_id=assign_id,
            assignment_proof=proof,
            request=req,
        )


@pytest.mark.anyio
async def test_all_or_nothing_rejection_on_authorization_and_target_conflicts() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assign_id, proof, _art = await _setup_acknowledged_wave_parent(
        store, parent_id="root-fail-closed", max_children=2, now_dt=dt
    )
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    req = DelegationWaveProposalRequest(
        proposal_id="prop-fail",
        items=_wave_items(parent_id, count=2),
        barrier_policy="WAIT_ALL",
    )

    # Wrong principal / proof
    wrong_principal = _principal("other-prin", "other-agent")
    with pytest.raises(ClaimNotFoundError):
        await wave_uc.execute(
            principal=wrong_principal,
            parent_task_id=parent_id,
            assignment_id=assign_id,
            assignment_proof=proof,
            request=req,
        )
    assert store.statuses[parent_id] == "working"
    assert len(store.hints) == 0
    assert len(store.accepted_waves) == 0

    # Unsealed artifact fails closed with zero mutation
    bad_items = _wave_items(parent_id, count=2, artifact_id="missing-art")
    bad_req = DelegationWaveProposalRequest(
        proposal_id="prop-bad-art",
        items=bad_items,
        barrier_policy="WAIT_ALL",
    )
    with pytest.raises(ValueError, match="Referenced artifact"):
        await wave_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            assignment_id=assign_id,
            assignment_proof=proof,
            request=bad_req,
        )
    assert store.statuses[parent_id] == "working"
    assert len(store.hints) == 0
    assert len(store.accepted_waves) == 0

    # Pre-existing child key conflict in store.accept_delegation_wave leaves zero partial state
    store.statuses["preexisting-child"] = "pending"
    with pytest.raises(ConflictingChildTaskRegistrationError):
        bad_wave = AcceptedDelegationWave(
            wave_id="wave-conflict",
            parent_task_id=parent_id,
            required_child_task_ids=("other-child", "preexisting-child"),
            barrier_policy="WAIT_ALL",
            deadline_derivation=AcceptDelegationWave(store, PEPPER).execute.__globals__["derive_wave_deadline"](
                work_complexity="medium",
                uncertainty_level="low",
                required_child_count=2,
                planned_parallelism=2,
                min_duration_seconds=30,
                max_duration_seconds=3600,
                accepted_at="2026-11-27T10:00:02Z",
            ),
            accepted_at="2026-11-27T10:00:02Z",
        )
        await store.accept_delegation_wave(
            parent_task_id=parent_id,
            proposal=DelegationWaveProposalRecord(
                parent_task_id=parent_id,
                proposal_id="prop-conflict",
                wave_id="wave-conflict",
                delegation_decision_id="dec-conflict",
                assignment_id=assign_id,
                runtime_principal_id=principal.principal_id,
                bound_agent_id=principal.bound_agent_id,
                fencing_epoch=1,
                proof_digest=(await store.get_active_claim(parent_id)).proof_digest,  # type: ignore[union-attr]
                proposal_fingerprint="fp",
                delegation_grant_id=(await store.get_active_claim(parent_id)).delegation_grant_id,  # type: ignore[union-attr,arg-type]
                required_child_task_ids=bad_wave.required_child_task_ids,
                barrier_policy="WAIT_ALL",
                accepted_at="2026-11-27T10:00:02Z",
                wave_deadline=bad_wave.wave_deadline or "2026-11-27T10:01:02Z",
                child_claim_deadline="2026-11-27T10:02:02Z",
            ),
            accepted_wave=bad_wave,
            child_task_inputs=[
                TaskInput("other-child", "p1", "2026-11-27T10:00:02Z", 1, (_art_ref(parent_id),)),
                TaskInput("preexisting-child", "p2", "2026-11-27T10:00:02Z", 1, (_art_ref(parent_id),)),
            ],
            parent_continuation=TaskContinuationV2(
                parent_task_id=parent_id,
                wave_id="wave-conflict",
                required_child_task_ids=bad_wave.required_child_task_ids,
                created_at="2026-11-27T10:00:02Z",
                updated_at="2026-11-27T10:00:02Z",
                continuation_version=2,
            ),
            yield_record=WaveYieldRecord(
                assignment_id=assign_id,
                parent_task_id=parent_id,
                principal_id=principal.principal_id,
                proposal_id="prop-conflict",
                wave_id="wave-conflict",
                required_child_task_ids=bad_wave.required_child_task_ids,
                delegation_decision_id="dec-conflict",
                yielded_at="2026-11-27T10:00:02Z",
            ),
            wake_up_hints=[
                WakeUpHint("h1", "analysis", "2026-11-27T10:00:02Z", "delegated_child", "other-child"),
                WakeUpHint("h2", "analysis", "2026-11-27T10:00:02Z", "delegated_child", "preexisting-child"),
            ],
            expected_fencing_epoch=1,
            now="2026-11-27T10:00:02Z",
        )
    assert "other-child" not in store.statuses
    assert store.statuses[parent_id] == "working"


def _art_ref(parent_id: str) -> ArtifactReference:
    return ArtifactReference(parent_id, "art-research-1", 1)


@pytest.mark.anyio
async def test_v1_single_child_path_remains_unchanged_when_opt_in_false() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    parent_id = "root-v1-compat"
    await store.register_root_task(
        TaskRequested(
            task_id=parent_id,
            prompt="V1 task",
            created_at=now_iso,
            root_task_id=parent_id,
            parent_task_id=None,
        ),
        initial_status="pending",
        required_capability="research",
    )
    # Explicitly seed v1 root authority for legacy compatibility test
    store.authorities[parent_id] = RootAuthorityRecord.create_default(parent_id, created_at=now_iso)
    principal = _principal()
    claim_uc = ClaimTask(store, PEPPER, clock=lambda: dt)  # default allow_wave_delegation_grant=False
    claim_resp = await claim_uc.execute(principal, parent_id, "req-v1", "research", "initial")
    assert claim_resp.assignment.delegation_grant_id is not None
    assert isinstance(
        await store.get_authority_grant(parent_id, claim_resp.assignment.delegation_grant_id),
        DelegationGrant,
    )

    ack_uc = AcknowledgeAssignment(store, PEPPER, clock=lambda: dt + timedelta(seconds=1))
    await ack_uc.execute(principal, parent_id, claim_resp.assignment.assignment_id, claim_resp.assignment_proof)
    active_claim = await store.get_active_claim(parent_id)
    assert active_claim is not None
    await store.save_stage_artifact(
        StageArtifact(
            producing_task_id=parent_id,
            artifact_id="art-v1",
            artifact_version=1,
            artifact_type="research_material",
            producing_turn_id=active_claim.turn_id,
            created_at=now_iso,
            payload_schema_version=1,
            content={"material": "ok"},
            sealed=True,
        ),
        active_claim.assignment_id,
        principal.principal_id,
        active_claim.fencing_epoch,
    )

    prop_uc = AcceptDelegationProposal(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    v1_resp = await prop_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        proposal_id="prop-v1",
        assignment_id=claim_resp.assignment.assignment_id,
        assignment_proof=claim_resp.assignment_proof,
        child_intent="Single child",
        artifact_reference=ArtifactReference(parent_id, "art-v1", 1),
    )
    assert v1_resp.continuation_version == 1
    assert isinstance(await store.get_continuation(parent_id, 1), TaskContinuation)


def test_root_authority_bool_and_utf8_payload_bounds_and_deadline_overflow() -> None:
    ts = "2026-11-27T10:00:00Z"
    with pytest.raises(TypeError, match="max_delegation_depth must be an int"):
        RootAuthorityRecord(
            root_task_id="r-1",
            created_at=ts,
            max_delegation_depth=True,  # type: ignore[arg-type]
        )
    with pytest.raises(TypeError, match="max_delegation_waves must be an int"):
        RootAuthorityRecord(
            root_task_id="r-1",
            created_at=ts,
            max_delegation_waves=True,  # type: ignore[arg-type]
        )
    with pytest.raises(TypeError, match="max_children_per_wave must be an int"):
        RootAuthorityRecord(
            root_task_id="r-1",
            created_at=ts,
            max_children_per_wave=True,  # type: ignore[arg-type]
        )
    with pytest.raises(ValueError, match="Unsupported contract version"):
        RootAuthorityRecord(root_task_id="r-1", created_at=ts, version=3)

    ref = ArtifactReference("r-1", "art-1", 1)
    # Multibyte UTF-8 child_intent (<2000 chars, >2000 UTF-8 bytes)
    multibyte_intent = "\U0001f680" * (MAX_CHILD_INTENT_BYTES // 4 + 1)
    assert len(multibyte_intent) < MAX_CHILD_INTENT_BYTES
    with pytest.raises(ValueError, match="UTF-8 byte bound"):
        DelegationWaveProposalItem(
            item_id="i-1",
            child_intent=multibyte_intent,
            artifact_reference=ref,
        )

    with pytest.raises(ValueError, match="UTF-8 byte bound"):
        DelegationWaveProposalItem(
            item_id="x" * (MAX_ITEM_ID_BYTES + 1),
            child_intent="Analyze",
            artifact_reference=ref,
        )

    with pytest.raises(ValueError, match="exceeds maximum bound"):
        DelegationWaveProposalItem(
            item_id="i-1",
            child_intent="Analyze",
            artifact_reference=ref,
            control_fields={"material_summary": "a" * (MAX_ITEM_CONTROL_FIELDS_BYTES + 1)},
        )

    with pytest.raises(ValueError, match="UTF-8 byte bound"):
        DelegationWaveProposalRequest(
            proposal_id="p" * (MAX_WAVE_IDENTIFIER_BYTES + 1),
            items=_wave_items("r-1", count=2),
            barrier_policy="WAIT_ALL",
        )

    # Aggregate 4-item request > 16 KiB
    big_items = tuple(
        DelegationWaveProposalItem(
            item_id=f"item-{i}",
            child_intent="x" * 1800,
            artifact_reference=ref,
            control_fields={"material_summary": "y" * 3500},
        )
        for i in range(4)
    )
    with pytest.raises(ValueError, match="exceeds maximum bound"):
        DelegationWaveProposalRequest(
            proposal_id="prop-agg",
            items=big_items,
            barrier_policy="WAIT_ALL",
        )

    # OverflowError in deadline derivation converted to deliberate ValueError
    with pytest.raises(ValueError, match="overflows supported datetime range"):
        derive_wave_deadline(
            work_complexity="low",
            uncertainty_level="low",
            required_child_count=1,
            planned_parallelism=1,
            min_duration_seconds=10**12,
            max_duration_seconds=10**12,
            accepted_at=ts,
        )

    # ResolvedDelegationWave 16 KiB bound
    with pytest.raises(ValueError, match="exceeds maximum bound"):
        ResolvedDelegationWave(
            wave_id="w" * (MAX_CONTROL_RECORD_BYTES + 1),
            parent_task_id="p-1",
            required_child_task_ids=("c-1", "c-2"),
            barrier_policy="WAIT_ALL",
            resolution="SATISFIED",
            resolved_at=ts,
            wave_deadline=ts,
        )


@pytest.mark.anyio
async def test_standalone_save_continuation_rejects_v2_and_claim_validates_grant_bounds() -> None:
    store = InMemoryAuthoritativeTaskStore()
    ts = "2026-11-27T10:00:00Z"
    v1 = TaskContinuation("p-1", "c-1", ts, ts, continuation_version=1)
    await store.save_continuation(v1)
    assert await store.get_continuation("p-1", 1) == v1

    v2 = TaskContinuationV2(
        parent_task_id="p-2",
        wave_id="w-1",
        required_child_task_ids=("c-1", "c-2"),
        created_at=ts,
        updated_at=ts,
        continuation_version=2,
    )
    with pytest.raises(ValueError, match="v1 only"):
        await store.save_continuation(v2)  # type: ignore[arg-type]
    assert ("p-2", 2) not in store.continuations
    assert "p-2" not in store.latest_continuation

    # atomic_claim_task rejects v2 grant when root authority is v1 or max_children exceeds auth
    await store.register_root_task(
        TaskRequested(task_id="r-v1", prompt="p", created_at=ts, root_task_id="r-v1", parent_task_id=None),
        initial_status="pending",
        required_capability="research",
    )
    store.authorities["r-v1"] = RootAuthorityRecord.create_default("r-v1", created_at=ts)
    principal = _principal()
    claim_uc = ClaimTask(store, PEPPER, clock=lambda: datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC))
    resp = await claim_uc.execute(principal, "r-v1", "req-1", "research", "initial")
    assert resp.assignment.fencing_epoch == 1

    await store.register_root_task(
        TaskRequested(task_id="r-v2", prompt="p", created_at=ts, root_task_id="r-v2", parent_task_id=None),
        initial_status="pending",
        required_capability="research",
    )
    store.authorities["r-v2"] = RootAuthorityRecord.create_wave_baseline("r-v2", max_children_per_wave=2, created_at=ts)
    active = await store.get_active_claim("r-v1")
    assert active is not None
    bad_grant = DelegationGrantV2(
        grant_id="g-bad",
        root_task_id="r-v2",
        issued_to_assignment_id="a-bad",
        issued_to_principal_id=principal.principal_id,
        fencing_epoch=1,
        turn_id="t-bad",
        issued_at=ts,
        max_children=3,  # exceeds root_authority max_children_per_wave=2
    )
    from agent_contracts import ActiveClaim
    bad_claim = ActiveClaim(
        task_id="r-v2",
        assignment_id="a-bad",
        claim_id="c-bad",
        root_task_id="r-v2",
        turn_id="t-bad",
        runtime_principal_id=principal.principal_id,
        bound_agent_id=principal.bound_agent_id,
        assigned_capability="research",
        execution_kind="initial",
        continuation_version=None,
        fencing_epoch=1,
        proof_digest=active.proof_digest,
        request_id="req-bad",
        claimed_at=ts,
        delivery_expires_at="2026-11-27T10:01:00Z",
        delegation_grant_id="g-bad",
    )
    with pytest.raises(DelegationConflictError):
        await store.atomic_claim_task("r-v2", bad_claim, grant=bad_grant, now=ts, is_root=True)
    assert store.statuses["r-v2"] == "pending"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "corruption_kind",
    [
        "missing_wave",
        "missing_continuation",
        "bad_continuation_latest",
        "bad_parent_status",
        "extra_child",
        "missing_yield",
        "bad_child_status",
        "bad_child_fence",
    ],
)
async def test_replay_projection_corruption_matrix_fails_closed(corruption_kind: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assign_id, proof, _art = await _setup_acknowledged_wave_parent(
        store, parent_id=f"root-corrupt-{corruption_kind}", max_children=2, now_dt=dt
    )
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    req = DelegationWaveProposalRequest(
        proposal_id="prop-corrupt",
        items=_wave_items(parent_id, count=2),
        barrier_policy="WAIT_ALL",
    )
    resp = await wave_uc.execute(principal, parent_id, assign_id, proof, req)

    if corruption_kind == "missing_wave":
        del store.accepted_waves[(parent_id, resp.wave_id)]
    elif corruption_kind == "missing_continuation":
        del store.continuations[(parent_id, 2)]
    elif corruption_kind == "bad_continuation_latest":
        store.latest_continuation[parent_id] = 1
    elif corruption_kind == "bad_parent_status":
        store.statuses[parent_id] = "resumable"
    elif corruption_kind == "extra_child":
        store.children[parent_id].add("rogue-child")
    elif corruption_kind == "missing_yield":
        del store.yield_records[(parent_id, assign_id)]
    elif corruption_kind == "bad_child_status":
        store.statuses[resp.required_child_task_ids[0]] = "completed"
    elif corruption_kind == "bad_child_fence":
        store.fences[resp.required_child_task_ids[0]] = 1

    with pytest.raises(CorruptAuthoritativeRecordError):
        await wave_uc.execute(principal, parent_id, assign_id, proof, req)


@pytest.mark.anyio
async def test_v2_child_completion_and_timeout_fail_closed_without_parent_resumption() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    principal, parent_id, assign_id, proof, _art = await _setup_acknowledged_wave_parent(
        store, parent_id="root-v2-term", max_children=2, now_dt=dt
    )
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    resp = await wave_uc.execute(
        principal,
        parent_id,
        assign_id,
        proof,
        DelegationWaveProposalRequest(
            proposal_id="prop-term",
            items=_wave_items(parent_id, count=2),
            barrier_policy="WAIT_ALL",
        ),
    )
    c1, c2 = resp.required_child_task_ids
    initial_hints = len(store.hints)

    # Claim and acknowledge child 1, then complete child 1 via WAIT_ALL projection ->
    # child 1 reaches failed outcome without releasing parent because child 2 is still pending.
    analysis_prin = _principal("prin-analysis-1", "agent-analysis-1", ("analysis",))
    claim_uc = ClaimTask(store, PEPPER, clock=lambda: dt + timedelta(seconds=5))
    c1_claim = await claim_uc.execute(
        analysis_prin, c1, "req-c1", "analysis", "delegated_child"
    )
    ack_uc = AcknowledgeAssignment(store, PEPPER, clock=lambda: dt + timedelta(seconds=6))
    await ack_uc.execute(analysis_prin, c1, c1_claim.assignment.assignment_id, c1_claim.assignment_proof)

    complete_uc = CompleteTurn(store, store, PEPPER, clock=lambda: dt + timedelta(seconds=7))
    cmd = CompletionCommand(
        completion_command_id="cmd-c1",
        assignment_id=c1_claim.assignment.assignment_id,
        execution_kind="delegated_child",
        failure_code="EXECUTION_FAILED",
    )
    c1_resp = await complete_uc.execute(
        principal=analysis_prin,
        task_id=c1,
        assignment_proof=c1_claim.assignment_proof,
        command_payload=cmd.to_dict(),
    )
    assert c1_resp.outcome.terminal_status == "failed"
    assert store.statuses[parent_id] == "waiting_for_children"
    assert store.statuses[c1] == "failed"
    assert c1 in store.terminal_outcomes
    assert (parent_id, resp.wave_id) not in store.resolved_waves
    assert len(store.hints) == initial_hints

    # Before child claim deadline, attempt claim_timeout on unclaimed child 2 -> must fail closed without parent resumption
    with pytest.raises((ClaimDeadlineNotExpiredError, ClaimTimeoutConflictError, TaskNotClaimableError, CorruptAuthoritativeRecordError)):
        await store.materialize_claim_timeout(c2, now=resp.child_claim_deadline)
    assert store.statuses[parent_id] == "waiting_for_children"
    assert store.statuses[c2] == "pending"
    assert c2 not in store.terminal_outcomes
    assert len(store.hints) == initial_hints


@pytest.mark.live_redis_acl
@pytest.mark.anyio
async def test_live_redis_gateway_wave_acceptance_claim_replay_and_fail_closed() -> None:
    import redis.asyncio as aioredis
    from orchestrator.infrastructure.redis_adapter import RedisGateway
    from orchestrator.infrastructure.redis_keys import (
        claimable_work_index_key,
        claimable_work_sequence_key,
    )

    from scripts.redis_acl_live_harness import LiveRedisAclCluster

    cluster = LiveRedisAclCluster.start(build_service_images=False, publish_host_port=True)
    gw = RedisGateway(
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
        dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
        now_iso = normalize_canonical_utc_timestamp(dt)
        principal = _principal()
        p2_wave_uc = None
        p2_request = None
        p2_assignment_id = None
        p2_assignment_proof = None

        # 1. V1 Research root claim still succeeds
        v1_root = "live-v1-root"
        await gw.register_root_task(
            TaskRequested(task_id=v1_root, prompt="v1", created_at=now_iso, root_task_id=v1_root, parent_task_id=None),
            initial_status="pending",
            required_capability="research",
        )
        await admin.set(
            f"task.authority:{v1_root}",
            RootAuthorityRecord.create_default(v1_root, created_at=now_iso).to_json(),
        )
        v1_claim_uc = ClaimTask(gw, PEPPER, clock=lambda: dt)
        v1_claim = await v1_claim_uc.execute(principal, v1_root, "req-v1", "research", "initial")
        assert v1_claim.assignment.delegation_grant_id is not None
        assert isinstance(await gw.get_authority_grant(v1_root, v1_claim.assignment.delegation_grant_id), DelegationGrant)

        # 2. V2 opted-in Research root claim succeeds with v2 authority and fails on mismatched grant/authority
        for child_count in (2, 3, 4):
            parent_id = f"live-v2-root-{child_count}"
            await gw.register_root_task(
                TaskRequested(task_id=parent_id, prompt="v2 wave", created_at=now_iso, root_task_id=parent_id, parent_task_id=None),
                initial_status="pending",
                required_capability="research",
            )
            # Root ingestion creates v2 wave baseline directly; no out-of-band store manipulation needed
            v2_claim_uc = ClaimTask(gw, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=True)
            v2_claim = await v2_claim_uc.execute(principal, parent_id, f"req-v2-{child_count}", "research", "initial")
            assert v2_claim.assignment.delegation_grant_id is not None
            grant = await gw.get_authority_grant(parent_id, v2_claim.assignment.delegation_grant_id)
            assert isinstance(grant, DelegationGrantV2)

            await AcknowledgeAssignment(gw, PEPPER, clock=lambda: dt + timedelta(seconds=1)).execute(
                principal, parent_id, v2_claim.assignment.assignment_id, v2_claim.assignment_proof
            )
            active_claim = await gw.get_active_claim(parent_id)
            assert active_claim is not None
            await gw.save_stage_artifact(
                StageArtifact(
                    producing_task_id=parent_id,
                    artifact_id="art-live-1",
                    artifact_version=1,
                    artifact_type="research_material",
                    producing_turn_id=active_claim.turn_id,
                    created_at=now_iso,
                    payload_schema_version=1,
                    content={"material": "live findings"},
                    sealed=True,
                ),
                active_claim.assignment_id,
                principal.principal_id,
                active_claim.fencing_epoch,
            )

            wave_uc = AcceptDelegationWave(gw, PEPPER, clock=lambda: dt + timedelta(seconds=2))
            req = DelegationWaveProposalRequest(
                proposal_id=f"prop-live-{child_count}",
                items=_wave_items(parent_id, count=child_count, artifact_id="art-live-1"),
                barrier_policy="PARTIAL" if child_count == 3 else "WAIT_ALL",
                required_success_fraction=RequiredSuccessFraction(2, 3) if child_count == 3 else None,
            )
            sequence_key = claimable_work_sequence_key("analysis")
            sequence_before = int(await admin.get(sequence_key) or 0)
            hint_count_before_acceptance = await admin.llen("agent.hints.analysis")
            resp, concurrent_resp = await asyncio.gather(
                wave_uc.execute(
                    principal,
                    parent_id,
                    v2_claim.assignment.assignment_id,
                    v2_claim.assignment_proof,
                    req,
                ),
                wave_uc.execute(
                    principal,
                    parent_id,
                    v2_claim.assignment.assignment_id,
                    v2_claim.assignment_proof,
                    req,
                ),
            )
            assert concurrent_resp == resp
            assert len(resp.required_child_task_ids) == child_count
            proposal_record = await gw.get_delegation_wave_proposal(parent_id, req.proposal_id)
            assert proposal_record is not None
            proposed_order = proposal_record.proposed_child_task_ids
            assert proposed_order is not None
            assert proposal_record.required_child_task_ids == tuple(sorted(proposed_order))
            assert await admin.get(sequence_key) == str(sequence_before + child_count)
            for position, child_id in enumerate(proposed_order, start=1):
                child_status_raw = await admin.get(f"task.status:{child_id}")
                assert child_status_raw is not None
                assert json.loads(child_status_raw)["status"] == "pending"
                assert await admin.zscore(claimable_work_index_key("analysis"), child_id) == (
                    sequence_before + position
                )
                assert await admin.zscore(claimable_work_index_key("general"), child_id) is None
                assert await admin.zscore(claimable_work_index_key("research"), child_id) is None
            new_hints = await admin.lrange(
                "agent.hints.analysis", hint_count_before_acceptance, -1
            )
            assert [json.loads(hint)["task_id"] for hint in new_hints] == list(proposed_order)
            assert await gw.get_status(parent_id) == "waiting_for_children"
            assert await gw.get_latest_continuation_version(parent_id) == 2
            cont = await gw.get_continuation(parent_id, 2)
            assert isinstance(cont, TaskContinuationV2)
            assert cont.wave_id == resp.wave_id

            # Exact replay returns identical wave & child IDs without duplicate hints
            hint_count_before = await admin.llen("agent.hints.analysis")
            sequence_before_replay = await admin.get(sequence_key)
            replay = await wave_uc.execute(
                principal, parent_id, v2_claim.assignment.assignment_id, v2_claim.assignment_proof, req
            )
            assert replay == resp
            assert await admin.llen("agent.hints.analysis") == hint_count_before
            assert await admin.get(sequence_key) == sequence_before_replay
            for child_id in proposed_order:
                assert await admin.zscore(claimable_work_index_key("analysis"), child_id) is not None

            if child_count == 2:
                p2_wave_uc = wave_uc
                p2_request = req
                p2_assignment_id = v2_claim.assignment.assignment_id
                p2_assignment_proof = v2_claim.assignment_proof

            # Standalone save_continuation(v2) rejected
            with pytest.raises(ValueError, match="v1 only"):
                await gw.save_continuation(cont)  # type: ignore[arg-type]

        # 3. First v2 WAIT_ALL child completion projects failed child without parent resumption; timeout fails closed
        p2 = "live-v2-root-2"
        children_p2 = await gw.get_children(p2)
        c1, c2 = sorted(children_p2)
        analysis_prin = _principal("prin-analysis-live", "agent-analysis-live", ("analysis",))
        c1_claim = await ClaimTask(gw, PEPPER, clock=lambda: dt + timedelta(seconds=5)).execute(
            analysis_prin, c1, "req-live-c1", "analysis", "delegated_child"
        )
        await AcknowledgeAssignment(gw, PEPPER, clock=lambda: dt + timedelta(seconds=6)).execute(
            analysis_prin, c1, c1_claim.assignment.assignment_id, c1_claim.assignment_proof
        )
        sequence_key = claimable_work_sequence_key("analysis")
        sequence_after_claim = await admin.get(sequence_key)
        assert await admin.zscore(claimable_work_index_key("analysis"), c1) is None
        assert p2_wave_uc is not None
        assert p2_request is not None
        assert p2_assignment_id is not None
        assert p2_assignment_proof is not None
        hint_count_after_claim = await admin.llen("agent.hints.analysis")
        replay_after_claim = await p2_wave_uc.execute(
            principal,
            p2,
            p2_assignment_id,
            p2_assignment_proof,
            p2_request,
        )
        assert replay_after_claim.required_child_task_ids == tuple(sorted((c1, c2)))
        assert await admin.zscore(claimable_work_index_key("analysis"), c1) is None
        assert await admin.get(sequence_key) == sequence_after_claim
        assert await admin.llen("agent.hints.analysis") == hint_count_after_claim
        complete_uc = CompleteTurn(gw, gw, PEPPER, clock=lambda: dt + timedelta(seconds=7))
        c1_live_resp = await complete_uc.execute(
            principal=analysis_prin,
            task_id=c1,
            assignment_proof=c1_claim.assignment_proof,
            command_payload=CompletionCommand(
                completion_command_id="cmd-live-c1",
                assignment_id=c1_claim.assignment.assignment_id,
                execution_kind="delegated_child",
                failure_code="EXECUTION_FAILED",
            ).to_dict(),
        )
        assert c1_live_resp.outcome.terminal_status == "failed"
        assert await gw.get_status(p2) == "waiting_for_children"
        assert await gw.get_status(c1) == "failed"

        with pytest.raises((ClaimDeadlineNotExpiredError, ClaimTimeoutConflictError, TaskNotClaimableError, CorruptAuthoritativeRecordError)):
            await gw.materialize_claim_timeout(c2, now="2026-11-27T10:02:00Z")
        assert await gw.get_status(p2) == "waiting_for_children"
        assert await gw.get_status(c2, now="2026-11-27T10:02:00Z") == "pending"
    finally:
        await admin.aclose()
        await gw.aclose()
        cluster.cleanup()


@pytest.mark.live_redis_acl
@pytest.mark.anyio
async def test_live_redis_wave_preflight_rejections_are_atomic() -> None:
    import redis.asyncio as aioredis
    from orchestrator.infrastructure.redis_adapter import RedisGateway
    from orchestrator.infrastructure.redis_keys import (
        claimable_work_index_key,
        claimable_work_sequence_key,
    )

    from scripts.redis_acl_live_harness import LiveRedisAclCluster

    class CaptureComplete(Exception):
        pass

    class SerializedProposal:
        def __init__(self, record: DelegationWaveProposalRecord, payload: dict[str, object]) -> None:
            self._record = record
            self._payload = payload

        def __getattr__(self, name: str) -> object:
            return getattr(self._record, name)

        def to_json(self) -> str:
            return json.dumps(self._payload, separators=(",", ":"))

    cluster = LiveRedisAclCluster.start(build_service_images=False, publish_host_port=True)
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
        dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
        now_iso = normalize_canonical_utc_timestamp(dt)
        parent_id = "live-wave-preflight-root"
        principal = _principal()
        await gateway.register_root_task(
            TaskRequested(
                task_id=parent_id,
                prompt="wave preflight",
                created_at=now_iso,
                root_task_id=parent_id,
                parent_task_id=None,
            ),
            initial_status="pending",
            required_capability="research",
        )
        claim = await ClaimTask(
            gateway,
            PEPPER,
            clock=lambda: dt,
            allow_wave_delegation_grant=True,
        ).execute(principal, parent_id, "req-wave-preflight", "research", "initial")
        await AcknowledgeAssignment(gateway, PEPPER, clock=lambda: dt).execute(
            principal, parent_id, claim.assignment.assignment_id, claim.assignment_proof
        )
        active_claim = await gateway.get_active_claim(parent_id)
        assert active_claim is not None

        first_ref = ArtifactReference(parent_id, "art-wave-preflight-1", 1)
        second_ref = ArtifactReference(parent_id, "art-wave-preflight-2", 1)
        for artifact_ref in (first_ref, second_ref):
            await gateway.save_stage_artifact(
                StageArtifact(
                    producing_task_id=parent_id,
                    artifact_id=artifact_ref.artifact_id,
                    artifact_version=artifact_ref.artifact_version,
                    artifact_type="research_material",
                    producing_turn_id=active_claim.turn_id,
                    created_at=now_iso,
                    payload_schema_version=1,
                    content={"material": artifact_ref.artifact_id},
                    sealed=True,
                ),
                active_claim.assignment_id,
                principal.principal_id,
                active_claim.fencing_epoch,
            )

        request = DelegationWaveProposalRequest(
            proposal_id="prop-wave-preflight",
            items=(
                DelegationWaveProposalItem(
                    item_id="preflight-first",
                    child_intent="Analyze first artifact",
                    artifact_reference=first_ref,
                ),
                DelegationWaveProposalItem(
                    item_id="preflight-second",
                    child_intent="Analyze second artifact",
                    artifact_reference=second_ref,
                ),
            ),
            barrier_policy="WAIT_ALL",
        )
        captured: dict[str, object] = {}

        async def capture_acceptance(**kwargs: object) -> tuple[object, bool]:
            captured.update(kwargs)
            raise CaptureComplete

        use_case = AcceptDelegationWave(gateway, PEPPER, clock=lambda: dt)
        with (
            patch.object(gateway, "accept_delegation_wave", new=capture_acceptance),
            pytest.raises(CaptureComplete),
        ):
            await use_case.execute(
                principal,
                parent_id,
                claim.assignment.assignment_id,
                claim.assignment_proof,
                request,
            )

        proposal = captured["proposal"]
        assert isinstance(proposal, DelegationWaveProposalRecord)
        child_ids = proposal.proposed_child_task_ids
        assert child_ids is not None and len(child_ids) == 2
        later_child = child_ids[1]
        proposal_id = proposal.proposal_id
        wave_id = proposal.wave_id
        sequence_key = claimable_work_sequence_key("analysis")
        index_keys = {
            capability: claimable_work_index_key(capability)
            for capability in ("general", "research", "analysis")
        }
        artifact_keys = [
            f"task.artifact:{parent_id}:{ref.artifact_id}:{ref.artifact_version}"
            for ref in (first_ref, second_ref)
        ]
        state_keys = [
            f"task.status:{parent_id}",
            f"task.claim:{parent_id}",
            f"task.authority:{parent_id}",
            f"task.authority_grant:{parent_id}:{claim.assignment.delegation_grant_id}",
            f"task.children:{parent_id}",
            f"task.consumed_grants:{parent_id}",
            f"task.consumed_waves:{parent_id}",
            f"task.assignment_yield:{parent_id}:{claim.assignment.assignment_id}",
            f"task.continuation:{parent_id}:2",
            f"task.continuation_latest:{parent_id}",
            f"task.delegation_wave_proposal:{parent_id}:{proposal_id}",
            f"task.delegation_wave:{parent_id}:{wave_id}",
            *artifact_keys,
            *[
                f"task.{suffix}:{child_id}"
                for child_id in child_ids
                for suffix in ("status", "lineage", "required_capability", "claim_deadline", "fence")
            ],
            *[f"task.input:{child_id}:1" for child_id in child_ids],
            *index_keys.values(),
            sequence_key,
            "agent.hints.analysis",
        ]

        async def snapshot() -> dict[str, object]:
            result: dict[str, object] = {}
            for key in state_keys:
                key_type = await admin.type(key)
                if key_type == "string":
                    value: object = await admin.get(key)
                elif key_type == "list":
                    value = await admin.lrange(key, 0, -1)
                elif key_type == "set":
                    value = sorted(await admin.smembers(key))
                elif key_type == "zset":
                    value = await admin.zrange(key, 0, -1, withscores=True)
                else:
                    value = None
                result[key] = (key_type, value)
            return result

        async def assert_rejection(
            expected_error: type[Exception],
            *,
            mutate: Callable[[], Awaitable[None]] | None = None,
            cleanup: Callable[[], Awaitable[None]] | None = None,
            kwargs: dict[str, object] | None = None,
        ) -> None:
            if mutate is not None:
                await mutate()
            before = await snapshot()
            with pytest.raises(expected_error):
                await gateway.accept_delegation_wave(**(kwargs or captured))  # type: ignore[arg-type]
            assert await snapshot() == before
            if cleanup is not None:
                await cleanup()

        async def seed_later_status() -> None:
            await admin.set(f"task.status:{later_child}", json.dumps({"status": "pending"}))

        async def cleanup_later_status() -> None:
            await admin.delete(f"task.status:{later_child}")

        await assert_rejection(
            ConflictingChildTaskRegistrationError,
            mutate=seed_later_status,
            cleanup=cleanup_later_status,
        )

        saved_second_artifact = await admin.get(artifact_keys[1])
        assert saved_second_artifact is not None
        bad_artifact = json.loads(saved_second_artifact)
        bad_artifact["sealed"] = False

        async def seed_bad_artifact() -> None:
            await admin.set(artifact_keys[1], json.dumps(bad_artifact, separators=(",", ":")))

        async def restore_second_artifact() -> None:
            await admin.set(artifact_keys[1], saved_second_artifact)

        await assert_rejection(
            ValueError,
            mutate=seed_bad_artifact,
            cleanup=restore_second_artifact,
        )

        for index_key in index_keys.values():
            async def seed_membership(key: str = index_key) -> None:
                await admin.zadd(key, {later_child: 777})

            async def cleanup_membership(key: str = index_key) -> None:
                await admin.zrem(key, later_child)

            await assert_rejection(
                ConflictingChildTaskRegistrationError,
                mutate=seed_membership,
                cleanup=cleanup_membership,
            )

        async def seed_wrong_index_type() -> None:
            await admin.set(index_keys["analysis"], "not-a-zset")

        async def cleanup_wrong_index_type() -> None:
            await admin.delete(index_keys["analysis"])

        await assert_rejection(
            CorruptAuthoritativeRecordError,
            mutate=seed_wrong_index_type,
            cleanup=cleanup_wrong_index_type,
        )

        async def seed_wrong_sequence_type() -> None:
            await admin.rpush(sequence_key, "not-a-string")

        async def cleanup_wrong_sequence_type() -> None:
            await admin.delete(sequence_key)

        await assert_rejection(
            CorruptAuthoritativeRecordError,
            mutate=seed_wrong_sequence_type,
            cleanup=cleanup_wrong_sequence_type,
        )

        for sequence_value, error_type in (
            ("01", CorruptAuthoritativeRecordError),
            (str(MAX_CLAIMABLE_SEQUENCE - 1), ClaimableWorkIndexWriteError),
        ):
            async def seed_sequence(value: str = sequence_value) -> None:
                await admin.set(sequence_key, value)

            async def cleanup_sequence() -> None:
                await admin.delete(sequence_key)

            await assert_rejection(
                error_type,
                mutate=seed_sequence,
                cleanup=cleanup_sequence,
            )

        for malformed_ids in ((child_ids[0], child_ids[0]), (child_ids[0], "task-wave-extra")):
            malformed_payload = json.loads(proposal.to_json())
            malformed_payload["proposed_child_task_ids"] = list(malformed_ids)
            tampered_kwargs = {
                **captured,
                "proposal": SerializedProposal(proposal, malformed_payload),
            }
            await assert_rejection(
                DelegationConflictError,
                kwargs=tampered_kwargs,
            )

        legacy_proposal = dataclasses.replace(proposal, proposed_child_task_ids=None)
        legacy_kwargs = {**captured, "proposal": legacy_proposal}
        accepted, is_replay = await gateway.accept_delegation_wave(**legacy_kwargs)  # type: ignore[arg-type]
        assert not is_replay
        assert accepted.proposed_child_task_ids is None

        progressed_child = proposal.required_child_task_ids[0]
        await ClaimTask(gateway, PEPPER, clock=lambda: dt + timedelta(seconds=1)).execute(
            _principal("preflight-analysis", "preflight-analysis-agent", ("analysis",)),
            progressed_child,
            "req-preflight-child",
            "analysis",
            "delegated_child",
        )
        assert await admin.zscore(index_keys["analysis"], progressed_child) is None
        proposal_key = f"task.delegation_wave_proposal:{parent_id}:{proposal_id}"
        legacy_raw = await admin.get(proposal_key)
        assert legacy_raw is not None
        legacy_data = json.loads(legacy_raw)
        assert "proposed_child_task_ids" not in legacy_data
        assert legacy_data["required_child_task_ids"] == list(proposal.required_child_task_ids)

        raw_admin = aioredis.from_url(
            cluster.redis_url,
            username="fixture-admin",
            password=cluster.admin_secret,
            decode_responses=False,
        )
        try:
            async def snapshot_all() -> dict[bytes, bytes | None]:
                return {key: await raw_admin.dump(key) for key in await raw_admin.keys("*")}

            for value in ("absent", None):
                payload = dict(legacy_data)
                if value is None:
                    payload["proposed_child_task_ids"] = None
                    await admin.set(proposal_key, json.dumps(payload))
                before = await snapshot_all()
                replay, is_replay = await gateway.accept_delegation_wave(**legacy_kwargs)  # type: ignore[arg-type]
                assert is_replay
                assert replay.proposed_child_task_ids is None
                assert replay.required_child_task_ids == proposal.required_child_task_ids
                assert await snapshot_all() == before
                assert await admin.zscore(index_keys["analysis"], progressed_child) is None

            ordered_payload = dict(legacy_data)
            ordered_payload["proposed_child_task_ids"] = list(reversed(proposal.required_child_task_ids))
            await admin.set(proposal_key, json.dumps(ordered_payload))
            before = await snapshot_all()
            replay, is_replay = await gateway.accept_delegation_wave(**legacy_kwargs)  # type: ignore[arg-type]
            assert is_replay
            assert replay.proposed_child_task_ids == tuple(reversed(proposal.required_child_task_ids))
            assert await snapshot_all() == before

            for malformed_order in (
                "not-an-array",
                [child_ids[0]],
                [child_ids[0], child_ids[0]],
                [child_ids[0], "foreign-child"],
                [child_ids[0], parent_id],
                [child_ids[0], "  "],
                [child_ids[0], "é" * 129],
            ):
                payload = dict(legacy_data)
                payload["proposed_child_task_ids"] = malformed_order
                await admin.set(proposal_key, json.dumps(payload))
                before = await snapshot_all()
                with pytest.raises(CorruptAuthoritativeRecordError, match="CORRUPT_PROPOSAL"):
                    await gateway.accept_delegation_wave(**legacy_kwargs)  # type: ignore[arg-type]
                assert await snapshot_all() == before
        finally:
            await raw_admin.aclose()
    finally:
        await admin.aclose()
        await gateway.aclose()
        cluster.cleanup()


@pytest.mark.anyio
async def test_normal_root_ingestion_persists_v2_authority_and_yields_grant_v2() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    root_id = "root-ingest-v2"

    # 1. Normal task ingestion registers root task with v2 wave authority
    task_req = TaskRequested(
        task_id=root_id,
        root_task_id=root_id,
        parent_task_id=None,
        prompt="Analyze deployment architecture",
        created_at=now_iso,
    )
    await store.register_root_task(task_req, initial_status="pending", required_capability="research")

    root_auth = await store.get_root_authority(root_id)
    assert root_auth is not None
    assert root_auth.version == 2
    assert root_auth.max_children_per_wave == 4
    assert root_auth.max_delegation_depth == 1
    assert root_auth.max_delegation_waves == 1
    assert ("research", "analysis") in root_auth.allowed_delegation_edges

    # 2. Initial Research claim with allow_wave_delegation_grant=True receives DelegationGrantV2
    principal = _principal()
    claim_uc = ClaimTask(store, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=True)
    claim_resp = await claim_uc.execute(principal, root_id, "req-v2-claim", "research", "initial")
    assert claim_resp.assignment.delegation_grant_id is not None
    grant = await store.get_authority_grant(root_id, claim_resp.assignment.delegation_grant_id)
    assert isinstance(grant, DelegationGrantV2)
    assert grant.version == 2
    assert grant.max_children == 4


@pytest.mark.anyio
async def test_single_child_delegation_succeeds_under_v2_root_and_consumes_one_wave_budget() -> None:
    from orchestrator.application.ports import WaveBudgetExceededError

    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    parent_id = "parent-sc-v2"

    req = TaskRequested(
        task_id=parent_id,
        root_task_id=parent_id,
        parent_task_id=None,
        prompt="Research security architecture",
        created_at=now_iso,
    )
    # Normal root registration creates v2 authority baseline
    await store.register_root_task(req, initial_status="pending", required_capability="research")

    principal = _principal()
    claim_uc = ClaimTask(store, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=True)
    claim_resp = await claim_uc.execute(principal, parent_id, "req-sc", "research", "initial")
    assert claim_resp.assignment.delegation_grant_id is not None
    grant = await store.get_authority_grant(parent_id, claim_resp.assignment.delegation_grant_id)
    assert isinstance(grant, DelegationGrantV2)

    await AcknowledgeAssignment(store, PEPPER, clock=lambda: dt + timedelta(seconds=1)).execute(
        principal, parent_id, claim_resp.assignment.assignment_id, claim_resp.assignment_proof
    )
    active_claim = await store.get_active_claim(parent_id)
    assert active_claim is not None

    artifact = StageArtifact(
        producing_task_id=parent_id,
        artifact_id="art-sc-1",
        artifact_version=1,
        artifact_type="research_material",
        producing_turn_id=active_claim.turn_id,
        created_at=now_iso,
        payload_schema_version=1,
        content={"material": "single-child evidence"},
        sealed=True,
    )
    await store.save_stage_artifact(
        artifact, active_claim.assignment_id, principal.principal_id, active_claim.fencing_epoch
    )

    # Single-child delegation succeeds under v2 authority and v2 grant
    prop_uc = AcceptDelegationProposal(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    sc_resp = await prop_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        proposal_id="prop-sc-1",
        assignment_id=claim_resp.assignment.assignment_id,
        assignment_proof=claim_resp.assignment_proof,
        child_intent="Security single-child analysis",
        artifact_reference=ArtifactReference(parent_id, "art-sc-1", 1),
    )
    assert sc_resp.continuation_version == 1
    assert sc_resp.status == "accepted"
    assert isinstance(await store.get_continuation(parent_id, 1), TaskContinuation)
    assert await store.get_status(parent_id) == "waiting_for_children"
    assert "1" in store.consumed_waves[parent_id]

    # Subsequent multi-child wave proposal cannot exceed wave budget
    # 1. At use-case boundary, claim has been retired
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=3))
    wave_req = DelegationWaveProposalRequest(
        proposal_id="prop-wave-after-sc",
        items=_wave_items(parent_id, count=2),
        barrier_policy="WAIT_ALL",
        parent_input_version=1,
    )
    with pytest.raises(DelegationReplayAuthorizationError):
        await wave_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            assignment_id=claim_resp.assignment.assignment_id,
            assignment_proof=claim_resp.assignment_proof,
            request=wave_req,
        )

    # 2. At authoritative store boundary, wave budget check rejects subsequent wave
    store.statuses[parent_id] = "working"
    fake_wave_record = DelegationWaveProposalRecord(
        parent_task_id=parent_id,
        proposal_id="prop-wave-after-sc",
        wave_id="w-after-sc",
        delegation_decision_id="dec-x",
        assignment_id=claim_resp.assignment.assignment_id,
        runtime_principal_id=principal.principal_id,
        bound_agent_id=principal.bound_agent_id,
        fencing_epoch=1,
        proof_digest="digest-fake",
        proposal_fingerprint="fp-fake",
        delegation_grant_id="grant-x",
        required_child_task_ids=("child-w1", "child-w2"),
        barrier_policy="WAIT_ALL",
        accepted_at=now_iso,
        wave_deadline=now_iso,
        child_claim_deadline=now_iso,
        continuation_version=2,
    )
    with pytest.raises(WaveBudgetExceededError, match="Wave budget exceeded"):
        await store.accept_delegation_wave(
            parent_task_id=parent_id,
            proposal=fake_wave_record,
            accepted_wave=None,  # type: ignore[arg-type]
            child_task_inputs=(),
            parent_continuation=TaskContinuationV2.create(
                parent_task_id=parent_id,
                wave_id="w-after-sc",
                required_child_task_ids=("child-w1", "child-w2"),
                continuation_version=2,
            ),
            yield_record=WaveYieldRecord(
                assignment_id=claim_resp.assignment.assignment_id,
                parent_task_id=parent_id,
                principal_id=principal.principal_id,
                proposal_id="prop-wave-after-sc",
                wave_id="w-after-sc",
                required_child_task_ids=("child-w1", "child-w2"),
                delegation_decision_id="dec-x",
                yielded_at=now_iso,
            ),
            wake_up_hints=(),
            expected_fencing_epoch=1,
            now=now_iso,
        )


@pytest.mark.anyio
async def test_multi_child_wave_prevents_subsequent_single_child_delegation() -> None:
    from orchestrator.application.ports import WaveBudgetExceededError

    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    principal, parent_id, assign_id, proof, _ = await _setup_acknowledged_wave_parent(
        store, parent_id="root-wave-then-sc", now_dt=dt
    )

    # 1. Propose multi-child wave
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    wave_req = DelegationWaveProposalRequest(
        proposal_id="prop-wave-first",
        items=_wave_items(parent_id, count=3),
        barrier_policy="WAIT_ALL",
        parent_input_version=1,
    )
    resp = await wave_uc.execute(principal, parent_id, assign_id, proof, wave_req)
    assert resp.continuation_version == 2
    assert await store.get_status(parent_id) == "waiting_for_children"
    assert "1" in store.consumed_waves[parent_id]

    # 2. Subsequent single-child proposal on the store is rejected because wave 1 is consumed
    store.statuses[parent_id] = "working"
    store.fences[parent_id] = 1
    with pytest.raises(WaveBudgetExceededError, match="Wave budget exceeded"):
        await store.accept_delegation_proposal(
            parent_task_id=parent_id,
            proposal=DelegationProposalRecord(
                parent_task_id=parent_id,
                proposal_id="prop-sc-after-wave",
                child_task_id="child-sc",
                delegation_decision_id="dec-2",
                assignment_id=assign_id,
                runtime_principal_id=principal.principal_id,
                bound_agent_id=principal.bound_agent_id,
                proof_digest=proof,
                proposal_fingerprint="fp-2",
                delegation_grant_id=resp.wave_id,
                child_claim_deadline="2026-11-28T12:05:00Z",
                accepted_at=now_iso,
                target_capability="analysis",
                continuation_version=1,
            ),
            child_task_input=TaskInput(task_id="child-sc", prompt="child", created_at=now_iso),
            parent_continuation=TaskContinuation(parent_id, "child-sc", now_iso, now_iso),
            yield_record=AssignmentYieldRecord(
                assignment_id=assign_id,
                parent_task_id=parent_id,
                principal_id=principal.principal_id,
                proposal_id="prop-sc-after-wave",
                child_task_id="child-sc",
                delegation_decision_id="dec-2",
                continuation_version=1,
                yielded_at=now_iso,
            ),
            wake_up_hint=WakeUpHint(
                hint_id="hint-2",
                capability="analysis",
                created_at=now_iso,
                execution_kind="delegated_child",
                task_id="child-sc",
            ),
            expected_fencing_epoch=1,
            now=now_iso,
        )


@pytest.mark.anyio
async def test_persisted_legacy_v1_root_authority_preserves_single_child_delegation() -> None:
    from orchestrator.application.ports import WaveBudgetExceededError

    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    parent_id = "root-legacy-v1"

    req = TaskRequested(
        task_id=parent_id,
        root_task_id=parent_id,
        parent_task_id=None,
        prompt="Legacy root task",
        created_at=now_iso,
    )
    await store.register_root_task(req, initial_status="pending", required_capability="research")
    # Explicitly seed legacy v1 root authority record
    store.authorities[parent_id] = RootAuthorityRecord.create_default(parent_id, created_at=now_iso)

    principal = _principal()
    # Claim with allow_wave_delegation_grant=False yields legacy DelegationGrant (v1)
    claim_uc = ClaimTask(store, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=False)
    claim_resp = await claim_uc.execute(principal, parent_id, "req-v1", "research", "initial")
    assert claim_resp.assignment.delegation_grant_id is not None
    grant = await store.get_authority_grant(parent_id, claim_resp.assignment.delegation_grant_id)
    assert isinstance(grant, DelegationGrant)
    assert grant.version == 1
    assert grant.max_children == 1

    await AcknowledgeAssignment(store, PEPPER, clock=lambda: dt + timedelta(seconds=1)).execute(
        principal, parent_id, claim_resp.assignment.assignment_id, claim_resp.assignment_proof
    )
    active_claim = await store.get_active_claim(parent_id)
    assert active_claim is not None

    artifact = StageArtifact(
        producing_task_id=parent_id,
        artifact_id="art-legacy-1",
        artifact_version=1,
        artifact_type="research_material",
        producing_turn_id=active_claim.turn_id,
        created_at=now_iso,
        payload_schema_version=1,
        content={"material": "legacy"},
        sealed=True,
    )
    await store.save_stage_artifact(
        artifact, active_claim.assignment_id, principal.principal_id, active_claim.fencing_epoch
    )

    # Legacy v1 authority with legacy v1 grant succeeds on single-child delegation
    prop_uc = AcceptDelegationProposal(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    sc_resp = await prop_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        proposal_id="prop-legacy-sc",
        assignment_id=claim_resp.assignment.assignment_id,
        assignment_proof=claim_resp.assignment_proof,
        child_intent="Legacy single child",
        artifact_reference=ArtifactReference(parent_id, "art-legacy-1", 1),
    )
    assert sc_resp.continuation_version == 1
    assert isinstance(await store.get_continuation(parent_id, 1), TaskContinuation)

    # Mismatched grant pairing (v1 authority with v2 grant) raises WaveBudgetExceededError
    mismatched_parent = "root-mismatched-grant"
    req_m = TaskRequested(
        task_id=mismatched_parent,
        root_task_id=mismatched_parent,
        parent_task_id=None,
        prompt="Mismatched task",
        created_at=now_iso,
    )
    await store.register_root_task(req_m, initial_status="pending", required_capability="research")
    store.statuses[mismatched_parent] = "working"
    store.fences[mismatched_parent] = 1
    store.authorities[mismatched_parent] = RootAuthorityRecord.create_default(mismatched_parent, created_at=now_iso)
    store.claims[mismatched_parent] = active_claim
    store.authority_grants[(mismatched_parent, "grant-bad-v2")] = DelegationGrantV2(
        grant_id="grant-bad-v2",
        root_task_id=mismatched_parent,
        issued_to_assignment_id=active_claim.assignment_id,
        issued_to_principal_id=principal.principal_id,
        fencing_epoch=1,
        turn_id=active_claim.turn_id,
        issued_at=now_iso,
        max_children=3,
    )
    with pytest.raises(WaveBudgetExceededError, match="Delegation grant bounds violation"):
        await store.accept_delegation_proposal(
            parent_task_id=mismatched_parent,
            proposal=DelegationProposalRecord(
                parent_task_id=mismatched_parent,
                proposal_id="prop-bad-v2",
                child_task_id="child-bad",
                delegation_decision_id="dec-1",
                assignment_id=active_claim.assignment_id,
                runtime_principal_id=principal.principal_id,
                bound_agent_id=principal.bound_agent_id,
                proof_digest=active_claim.proof_digest,
                proposal_fingerprint="fp-1",
                delegation_grant_id="grant-bad-v2",
                child_claim_deadline="2026-11-28T12:02:00Z",
                accepted_at=now_iso,
                target_capability="analysis",
                continuation_version=1,
            ),
            child_task_input=TaskInput(task_id="child-bad", prompt="bad", created_at=now_iso),
            parent_continuation=TaskContinuation(mismatched_parent, "child-bad", now_iso, now_iso),
            yield_record=AssignmentYieldRecord(
                assignment_id=active_claim.assignment_id,
                parent_task_id=mismatched_parent,
                principal_id=principal.principal_id,
                proposal_id="prop-bad-v2",
                child_task_id="child-bad",
                delegation_decision_id="dec-1",
                continuation_version=1,
                yielded_at=now_iso,
            ),
            wake_up_hint=WakeUpHint(
                hint_id="hint-1",
                capability="analysis",
                created_at=now_iso,
                execution_kind="delegated_child",
                task_id="child-bad",
            ),
            expected_fencing_epoch=1,
            now=now_iso,
        )


@pytest.mark.anyio
async def test_non_wave_and_unauthorized_claims_under_v2_root_baseline() -> None:
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)

    # 1. General tasks do not gain delegation grant
    gen_id = "root-gen-task"
    await store.register_root_task(
        TaskRequested(task_id=gen_id, prompt="General prompt", created_at=now_iso, root_task_id=gen_id, parent_task_id=None),
        initial_status="pending",
        required_capability="general",
    )
    gen_prin = _principal("prin-gen", "agent-worker", ("general",))
    claim_gen = await ClaimTask(store, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=True).execute(
        gen_prin, gen_id, "req-gen", "general", "initial"
    )
    assert claim_gen.assignment.delegation_grant_id is None

    # 2. Analysis capability claims do not gain delegation grant
    ana_id = "root-ana-task"
    await store.register_root_task(
        TaskRequested(task_id=ana_id, prompt="Analysis prompt", created_at=now_iso, root_task_id=ana_id, parent_task_id=None),
        initial_status="pending",
        required_capability="analysis",
    )
    ana_prin = _principal("prin-ana", "agent-analysis", ("analysis",))
    claim_ana = await ClaimTask(store, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=True).execute(
        ana_prin, ana_id, "req-ana", "analysis", "initial"
    )
    assert claim_ana.assignment.delegation_grant_id is None

    # 3. Resumed Research execution kind does not gain a second delegation grant
    res_id = "root-res-task"
    await store.register_root_task(
        TaskRequested(task_id=res_id, prompt="Research prompt", created_at=now_iso, root_task_id=res_id, parent_task_id=None),
        initial_status="resumable",
        required_capability="research",
    )
    await store.save_continuation(
        TaskContinuation(
            parent_task_id=res_id,
            child_task_id="child-1",
            created_at=now_iso,
            updated_at=now_iso,
            continuation_version=1,
            continuation_capability="research",
        )
    )
    res_prin = _principal()
    claim_res = await ClaimTask(store, PEPPER, clock=lambda: dt, allow_wave_delegation_grant=True).execute(
        res_prin, res_id, "req-res", "research", "resumed_continuation", expected_continuation_version=1
    )
    assert claim_res.assignment.delegation_grant_id is None


@pytest.mark.anyio
async def test_v2_root_authority_tolerates_legacy_v1_grant_and_enforces_fail_closed_invariants() -> None:
    """Deliberate cross-mode backward compatibility test for v2 root with legacy v1 grant.

    Proves:
    1. v2 root authority with max_children_per_wave=4 accepts a correctly bound legacy v1 grant
       for exactly one child.
    2. Single-child delegation creates continuation version 1 and consumes the shared one-wave budget.
    3. The same grant fails closed if any relevant binding is changed:
       - wrong root task;
       - wrong assignment;
       - wrong delegation grant ID;
       - wrong capability edge;
       - stale fence.
    4. A legacy v1 grant cannot authorize a multi-child proposal.
    5. No second delegation endpoint can consume another wave afterward.
    """
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 28, 12, 0, 0, tzinfo=UTC)
    now_iso = normalize_canonical_utc_timestamp(dt)
    parent_id = "root-v2-legacy-grant"

    # Set up root task with default v2 authority baseline (max_children_per_wave=4)
    # and acknowledged research claim via standard setup helper
    principal, parent_id, assign_id, proof, artifact = await _setup_acknowledged_wave_parent(
        store, parent_id=parent_id, now_dt=dt
    )
    auth = await store.get_root_authority(parent_id)
    assert auth is not None and auth.version == 2 and auth.max_children_per_wave == 4

    active_claim = await store.get_active_claim(parent_id)
    assert active_claim is not None

    # Replace grant with a legacy v1 DelegationGrant (version=1, max_children=1)
    v1_grant = DelegationGrant(
        grant_id="grant-v1-compat",
        root_task_id=parent_id,
        issued_to_assignment_id=assign_id,
        issued_to_principal_id=principal.principal_id,
        fencing_epoch=active_claim.fencing_epoch,
        turn_id=active_claim.turn_id,
        issued_at=now_iso,
    )
    store.authority_grants[(parent_id, v1_grant.grant_id)] = v1_grant
    active_claim = dataclasses.replace(active_claim, delegation_grant_id=v1_grant.grant_id)
    store.claims[parent_id] = active_claim

    # 4. A legacy v1 grant cannot authorize a multi-child proposal
    wave_uc = AcceptDelegationWave(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))
    multi_wave_req = DelegationWaveProposalRequest(
        proposal_id="prop-multi-with-v1-grant",
        items=_wave_items(parent_id, count=2, artifact_id=artifact.artifact_id),
        barrier_policy="WAIT_ALL",
        parent_input_version=1,
    )
    with pytest.raises(WaveBudgetExceededError, match="Delegation grant v2 bounds violation"):
        await wave_uc.execute(principal, parent_id, assign_id, proof, multi_wave_req)

    # 3. Fail-closed binding validation before acceptance
    prop_uc = AcceptDelegationProposal(store, PEPPER, clock=lambda: dt + timedelta(seconds=2))

    # 3a. Wrong root task
    with pytest.raises(DelegationReplayAuthorizationError):
        await prop_uc.execute(
            principal=principal,
            parent_task_id="wrong-root-task-id",
            proposal_id="prop-wrong-root",
            assignment_id=assign_id,
            assignment_proof=proof,
            child_intent="Analyze intent",
            artifact_reference=ArtifactReference(parent_id, artifact.artifact_id, 1),
        )

    # 3b. Wrong assignment ID
    with pytest.raises(ClaimNotFoundError):
        await prop_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            proposal_id="prop-wrong-assign",
            assignment_id="wrong-assignment-id",
            assignment_proof=proof,
            child_intent="Analyze intent",
            artifact_reference=ArtifactReference(parent_id, artifact.artifact_id, 1),
        )

    # 3c. Wrong delegation grant ID
    with pytest.raises(ParentTaskNotFoundError, match="Delegation grant 'wrong-grant-id' not found"):
        await store.accept_delegation_proposal(
            parent_task_id=parent_id,
            proposal=DelegationProposalRecord(
                parent_task_id=parent_id,
                proposal_id="prop-wrong-grant-id",
                child_task_id="child-test",
                delegation_decision_id="dec-1",
                assignment_id=active_claim.assignment_id,
                runtime_principal_id=principal.principal_id,
                bound_agent_id=principal.bound_agent_id,
                proof_digest=active_claim.proof_digest,
                proposal_fingerprint="fp-test",
                delegation_grant_id="wrong-grant-id",
                child_claim_deadline="2026-11-28T12:05:00Z",
                accepted_at=now_iso,
                target_capability="analysis",
                continuation_version=1,
            ),
            child_task_input=TaskInput(task_id="child-test", prompt="test", created_at=now_iso),
            parent_continuation=TaskContinuation(parent_id, "child-test", now_iso, now_iso),
            yield_record=AssignmentYieldRecord(
                assignment_id=active_claim.assignment_id,
                parent_task_id=parent_id,
                principal_id=principal.principal_id,
                proposal_id="prop-wrong-grant-id",
                child_task_id="child-test",
                delegation_decision_id="dec-1",
                continuation_version=1,
                yielded_at=now_iso,
            ),
            wake_up_hint=WakeUpHint(
                hint_id="hint-1",
                capability="analysis",
                created_at=now_iso,
                execution_kind="delegated_child",
                task_id="child-test",
            ),
            expected_fencing_epoch=active_claim.fencing_epoch,
            now=now_iso,
        )

    # 3d. Wrong capability edge
    with pytest.raises(ValueError, match="Unsupported target_capability 'code_generation'"):
        await prop_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            proposal_id="prop-wrong-cap",
            assignment_id=assign_id,
            assignment_proof=proof,
            child_intent="Analyze intent",
            artifact_reference=ArtifactReference(parent_id, artifact.artifact_id, 1),
            target_capability="code_generation",
        )

    # 3e. Stale fence
    store.fences[parent_id] = active_claim.fencing_epoch + 1
    with pytest.raises(TaskAlreadyClaimedError, match="Fencing epoch mismatch"):
        await prop_uc.execute(
            principal=principal,
            parent_task_id=parent_id,
            proposal_id="prop-stale-fence",
            assignment_id=assign_id,
            assignment_proof=proof,
            child_intent="Analyze intent",
            artifact_reference=ArtifactReference(parent_id, artifact.artifact_id, 1),
        )
    # Restore valid fence
    store.fences[parent_id] = active_claim.fencing_epoch

    # 1. v2 root authority accepts correctly bound legacy v1 grant for exactly 1 child
    sc_resp = await prop_uc.execute(
        principal=principal,
        parent_task_id=parent_id,
        proposal_id="prop-valid-sc-compat",
        assignment_id=assign_id,
        assignment_proof=proof,
        child_intent="Valid single child analysis intent",
        artifact_reference=ArtifactReference(parent_id, artifact.artifact_id, 1),
    )
    assert sc_resp.status == "accepted"

    # 2. Creates continuation version 1 and consumes the shared one-wave budget
    assert sc_resp.continuation_version == 1
    assert isinstance(await store.get_continuation(parent_id, 1), TaskContinuation)
    assert await store.get_status(parent_id) == "waiting_for_children"
    assert "1" in store.consumed_waves[parent_id]

    # 5. No second delegation endpoint can consume another wave afterward
    # 5a. At use-case boundary, claim has been retired
    with pytest.raises(DelegationReplayAuthorizationError):
        await wave_uc.execute(principal, parent_id, assign_id, proof, multi_wave_req)

    # 5b. At store boundary, wave budget check rejects subsequent wave
    store.statuses[parent_id] = "working"
    with pytest.raises(WaveBudgetExceededError, match="Wave budget exceeded"):
        await store.accept_delegation_wave(
            parent_task_id=parent_id,
            proposal=DelegationWaveProposalRecord(
                parent_task_id=parent_id,
                proposal_id="prop-second-wave",
                wave_id="w-second",
                delegation_decision_id="dec-2",
                assignment_id=assign_id,
                runtime_principal_id=principal.principal_id,
                bound_agent_id=principal.bound_agent_id,
                fencing_epoch=1,
                proof_digest="digest-2",
                proposal_fingerprint="fp-2",
                delegation_grant_id="grant-compat",
                required_child_task_ids=("c-1", "c-2"),
                barrier_policy="WAIT_ALL",
                accepted_at=now_iso,
                wave_deadline=now_iso,
                child_claim_deadline=now_iso,
                continuation_version=2,
            ),
            accepted_wave=None,  # type: ignore[arg-type]
            child_task_inputs=(),
            parent_continuation=TaskContinuationV2.create(
                parent_task_id=parent_id,
                wave_id="w-second",
                required_child_task_ids=("c-1", "c-2"),
                continuation_version=2,
            ),
            yield_record=WaveYieldRecord(
                assignment_id=assign_id,
                parent_task_id=parent_id,
                principal_id=principal.principal_id,
                proposal_id="prop-second-wave",
                wave_id="w-second",
                required_child_task_ids=("c-1", "c-2"),
                delegation_decision_id="dec-2",
                yielded_at=now_iso,
            ),
            wake_up_hints=(),
            expected_fencing_epoch=1,
            now=now_iso,
        )

    # 5c. At store boundary, wave budget check rejects subsequent single-child proposal
    with pytest.raises(WaveBudgetExceededError, match="Wave budget exceeded"):
        await store.accept_delegation_proposal(
            parent_task_id=parent_id,
            proposal=DelegationProposalRecord(
                parent_task_id=parent_id,
                proposal_id="prop-second-sc",
                child_task_id="child-sc-2",
                delegation_decision_id="dec-3",
                assignment_id=assign_id,
                runtime_principal_id=principal.principal_id,
                bound_agent_id=principal.bound_agent_id,
                proof_digest=active_claim.proof_digest,
                proposal_fingerprint="fp-3",
                delegation_grant_id="grant-v1-compat",
                child_claim_deadline="2026-11-28T12:05:00Z",
                accepted_at=now_iso,
                target_capability="analysis",
                continuation_version=1,
            ),
            child_task_input=TaskInput(task_id="child-sc-2", prompt="test-2", created_at=now_iso),
            parent_continuation=TaskContinuation(parent_id, "child-sc-2", now_iso, now_iso),
            yield_record=AssignmentYieldRecord(
                assignment_id=assign_id,
                parent_task_id=parent_id,
                principal_id=principal.principal_id,
                proposal_id="prop-second-sc",
                child_task_id="child-sc-2",
                delegation_decision_id="dec-3",
                continuation_version=1,
                yielded_at=now_iso,
            ),
            wake_up_hint=WakeUpHint(
                hint_id="hint-2",
                capability="analysis",
                created_at=now_iso,
                execution_kind="delegated_child",
                task_id="child-sc-2",
            ),
            expected_fencing_epoch=1,
            now=now_iso,
        )
