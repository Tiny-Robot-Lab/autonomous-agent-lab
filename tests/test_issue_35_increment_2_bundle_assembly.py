"""Focused assembly tests for Issue #35 Increment 2 (ADR-0012, decisions D1-D5).

Covers the dormant Orchestrator-side authoritative ContributionBundle assembler
(``orchestrator.application.contribution_assembly``) and the dormant
bundle-carrying version=3 continuation-context envelope, including every
required assembly case: success/mixed/adverse/residual closures, all fail-closed
mismatches, both byte bounds, determinism/replay, leakage discipline, and the
dormancy tripwires (no production Research activation, no Redis/Lua changes).

Nothing here activates version=3 on the production resumed-Research path.
"""

from __future__ import annotations

from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from agent_contracts import (
    CLAIM_TIMED_OUT_SAFE_SUMMARY,
    CONTINUATION_CONTEXT_V3_CONTRACT_VERSION,
    CONTINUATION_V2_STATE_RELEASED,
    MAX_CONTRIBUTION_BUNDLE_BYTES,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
    ActiveClaim,
    ArtifactReference,
    ContributionBundle,
    RequiredCapabilityRecord,
    ResolvedDelegationWave,
    ResumedContinuationContext,
    StageArtifact,
    TaskContinuationV2,
    TaskInput,
    TaskResult,
    TerminalOutcome,
    derive_terminal_outcome_id,
)
from agent_infrastructure.orchestrator_client import OrchestratorClient
from orchestrator.application.contribution_assembly import (
    assemble_bundle_carrying_context,
    assemble_contribution_bundle,
)
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage

TS = "2026-11-27T10:00:00Z"
TS_RES = "2026-11-27T10:00:10Z"
TS_DL = "2026-11-27T10:05:00Z"
PARENT_ID = "parent-1"
WAVE_ID = "wave-1"
ROOT_ID = "root-1"
ASSIGNMENT_ID = "asgn-parent-1"
EPOCH = 1


class FakeStores:
    """Minimal stub exposing exactly the reader methods the assembler uses."""

    def __init__(self) -> None:
        self.statuses: dict[str, str] = {}
        self.lineages: dict[str, TaskLineage] = {}
        self.capabilities: dict[str, RequiredCapabilityRecord] = {}
        self.claims: dict[str, ActiveClaim] = {}
        self.epochs: dict[str, int] = {}
        self.resolved_waves: dict[tuple[str, str], ResolvedDelegationWave] = {}
        self.outcomes: dict[str, TerminalOutcome] = {}
        self.results: dict[str, TaskResult] = {}

    async def get_active_claim(self, task_id: str) -> ActiveClaim | None:
        return self.claims.get(task_id)

    async def get_fencing_epoch(self, task_id: str) -> int:
        return self.epochs.get(task_id, 0)

    async def get_status(self, task_id: str, now: str = "") -> str | None:
        return self.statuses.get(task_id)

    async def get_resolved_delegation_wave(
        self, parent_task_id: str, wave_id: str
    ) -> ResolvedDelegationWave | None:
        return self.resolved_waves.get((parent_task_id, wave_id))

    async def get_lineage(self, task_id: str) -> TaskLineage | None:
        return self.lineages.get(task_id)

    async def get_required_capability(self, task_id: str) -> Any | None:
        return self.capabilities.get(task_id)

    async def get_terminal_outcome(self, task_id: str) -> TerminalOutcome | None:
        return self.outcomes.get(task_id)

    async def get_canonical_result(self, task_id: str) -> TaskResult | None:
        return self.results.get(task_id)


def _claim() -> ActiveClaim:
    return ActiveClaim(
        task_id=PARENT_ID,
        assignment_id=ASSIGNMENT_ID,
        claim_id="claim-1",
        root_task_id=ROOT_ID,
        turn_id="turn-parent-1",
        runtime_principal_id="p-research",
        bound_agent_id="agent-research-1",
        assigned_capability="research",
        execution_kind="resumed_continuation",
        fencing_epoch=EPOCH,
        proof_digest="d" * 64,
        request_id="req-parent-1",
        claimed_at=TS,
        delivery_expires_at=TS_DL,
        state="acknowledged",
        acknowledged_at=TS_RES,
        continuation_version=2,
    )


def _fingerprint(child_id: str, status: str) -> str:
    import hashlib

    return hashlib.sha256(f"{child_id}:{status}".encode()).hexdigest()


def _outcome_id(child_id: str, status: str) -> str:
    return derive_terminal_outcome_id(_fingerprint(child_id, status))


def _outcome(
    child_id: str,
    status: str,
    failure_code: str | None = None,
    safe_summary: str = "Child analysis completed.",
) -> TerminalOutcome:
    return TerminalOutcome(
        outcome_id=_outcome_id(child_id, status),
        task_id=child_id,
        assignment_id=f"asgn-{child_id}",
        completion_command_id=f"cmd-{child_id}",
        semantic_fingerprint=_fingerprint(child_id, status),
        runtime_principal_id="p-SENTINEL-PRINCIPAL",
        bound_agent_id="agent-SENTINEL-EXECUTOR",
        execution_kind="delegated_child",
        terminal_status=status,
        failure_code=failure_code,
        safe_summary=safe_summary,
        completed_at=TS_RES,
    )


def _result(child_id: str, output: str) -> TaskResult:
    return TaskResult(
        task_id=child_id,
        status="completed",
        output=output,
        sources=[{"uri": f"https://example.com/{child_id}"}],
    )


def _resolved_wave(
    child_ids: tuple[str, ...],
    entries: dict[str, str],
    resolution: str,
    barrier_policy: str = "WAIT_ALL",
    required_success_fraction: dict[str, int] | None = None,
) -> ResolvedDelegationWave:
    child_outcomes = {
        cid: {
            "status": status,
            "outcome_id": (
                None
                if status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED
                else _outcome_id(cid, status)
            ),
        }
        for cid, status in entries.items()
    }
    completed = sum(1 for s in entries.values() if s == "completed")
    terminal = sum(1 for s in entries.values() if s != RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED)
    residual = tuple(
        cid for cid, s in entries.items() if s == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED
    )
    carry_triggering = resolution in ("SATISFIED", "UNSATISFIABLE")
    return ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id=WAVE_ID,
        parent_task_id=PARENT_ID,
        required_child_task_ids=child_ids,
        accepted_at=TS,
        accepted_wave_fingerprint="a" * 64,
        resolution=resolution,
        resolved_at=TS_RES,
        barrier_policy=barrier_policy,
        required_success_fraction=required_success_fraction,
        completed_count=completed,
        terminal_count=terminal,
        unresolved_count=len(residual),
        child_outcomes=child_outcomes,
        residual_child_task_ids=residual,
        residual_disposition=RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        triggering_child_task_id=child_ids[0] if carry_triggering else None,
        triggering_assignment_id=f"asgn-{child_ids[0]}" if carry_triggering else None,
        triggering_fencing_epoch=1 if carry_triggering else None,
        wave_deadline=TS_DL,
        deadline_policy_id="deterministic_bounded_baseline_v1",
        deadline_policy_version=1,
    )


def _v2_context(
    resolved_wave: ResolvedDelegationWave,
    child_ids: tuple[str, ...],
    artifact_content: dict[str, Any] | None = None,
) -> ResumedContinuationContext:
    art_ref = ArtifactReference(
        artifact_id="art-primary-1",
        producing_task_id=PARENT_ID,
        artifact_version=1,
    )
    continuation = TaskContinuationV2(
        parent_task_id=PARENT_ID,
        wave_id=WAVE_ID,
        continuation_version=2,
        state=CONTINUATION_V2_STATE_RELEASED,
        required_child_task_ids=child_ids,
        wave_resolution=resolved_wave.resolution,  # type: ignore[arg-type]
        artifact_references=(art_ref,),
        input_version=1,
        created_at=TS,
        updated_at=TS_RES,
        version=2,
    )
    stage_artifact = StageArtifact(
        producing_task_id=PARENT_ID,
        artifact_id="art-primary-1",
        artifact_type="research_material",
        content=artifact_content or {"material": "Sealed primary evidence"},
        created_at=TS,
        producing_turn_id="turn-parent-1",
        artifact_version=1,
        payload_schema_version=1,
        sealed=True,
    )
    parent_input = TaskInput(
        task_id=PARENT_ID,
        prompt="Synthesize specialist findings",
        created_at=TS,
        input_version=1,
        artifact_references=(),
        metadata={},
        version=1,
    )
    return ResumedContinuationContext(
        parent_task_input=parent_input,
        continuation=continuation,
        stage_artifact=stage_artifact,
        resolved_wave=resolved_wave,
        root_task_id=ROOT_ID,
        assignment_id=ASSIGNMENT_ID,
        fencing_epoch=EPOCH,
        version=2,
    )


def _seed_common(
    store: FakeStores,
    child_ids: tuple[str, ...],
    resolved_wave: ResolvedDelegationWave,
    statuses: dict[str, str],
) -> None:
    store.claims[PARENT_ID] = _claim()
    store.epochs[PARENT_ID] = EPOCH
    store.resolved_waves[(PARENT_ID, WAVE_ID)] = resolved_wave
    store.statuses[PARENT_ID] = "resumable"
    for cid in child_ids:
        store.statuses[cid] = statuses[cid]
        store.lineages[cid] = TaskLineage(
            task_id=cid,
            root_task_id=ROOT_ID,
            parent_task_id=PARENT_ID,
        )
        store.capabilities[cid] = RequiredCapabilityRecord(
            task_id=cid,
            required_capability="analysis",
            created_at=TS,
            version=1,
        )


def _scenario(
    entries: dict[str, str],
    resolution: str,
    barrier_policy: str = "WAIT_ALL",
    required_success_fraction: dict[str, int] | None = None,
) -> tuple[FakeStores, ResumedContinuationContext, tuple[str, ...]]:
    child_ids = tuple(entries.keys())
    resolved_wave = _resolved_wave(
        child_ids,
        entries,
        resolution,
        barrier_policy,
        required_success_fraction,
    )
    context = _v2_context(resolved_wave, child_ids)
    store = FakeStores()
    _seed_common(store, child_ids, resolved_wave, dict(entries))
    for cid, status in entries.items():
        if status == "completed":
            store.outcomes[cid] = _outcome(cid, status)
            store.results[cid] = _result(cid, f"Findings from {cid}.")
        elif status in ("failed", "claim_timed_out"):
            summary = (
                CLAIM_TIMED_OUT_SAFE_SUMMARY
                if status == "claim_timed_out"
                else "Task execution failed."
            )
            code = None if status == "claim_timed_out" else "EXECUTION_FAILED"
            store.outcomes[cid] = _outcome(cid, status, code, summary)
    return store, context, child_ids


async def _assemble(store: FakeStores, context: ResumedContinuationContext) -> ContributionBundle:
    return await assemble_contribution_bundle(
        task_store=store,  # type: ignore[arg-type]
        completion_store=store,  # type: ignore[arg-type]
        parent_context=context,
        assignment_id=ASSIGNMENT_ID,
        expected_fencing_epoch=EPOCH,
    )


# ---------------------------------------------------------------------------
# Success-path assembly
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_all_success_bundle_assembly() -> None:
    store, context, child_ids = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle = await _assemble(store, context)
    assert bundle.parent_task_id == PARENT_ID
    assert bundle.wave_id == WAVE_ID
    assert bundle.resolution == "SATISFIED"
    assert bundle.required_child_task_ids == child_ids
    assert [c.child_task_id for c in bundle.contributions] == list(child_ids)
    for contrib in bundle.contributions:
        assert contrib.status == "completed"
        assert contrib.required_capability == "analysis"
        assert contrib.outcome_id == _outcome_id(contrib.child_task_id, "completed")
        assert contrib.result_output == f"Findings from {contrib.child_task_id}."
        assert contrib.sources is not None and len(contrib.sources) == 1
        assert contrib.failure_summary is None
        assert contrib.artifact_reference is None
    assert len(bundle.to_json().encode("utf-8")) <= MAX_CONTRIBUTION_BUNDLE_BYTES


@pytest.mark.anyio
async def test_mixed_success_failure_bundle_assembly() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed"},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 2},
    )
    bundle = await _assemble(store, context)
    assert bundle.resolution == "SATISFIED"
    completed, failed = bundle.contributions
    assert completed.status == "completed"
    assert completed.result_output == "Findings from child-1."
    assert failed.status == "failed"
    assert failed.outcome_id == _outcome_id("child-2", "failed")
    assert failed.result_output is None
    assert failed.sources is None
    assert failed.failure_summary == "Task execution failed."


@pytest.mark.anyio
async def test_dispatch_failed_uses_resolved_wave_entry_only() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "dispatch_failed"},
        resolution="SATISFIED",
    )
    # No TerminalOutcome exists for dispatch_failed; nothing is seeded.
    assert "child-2" not in store.outcomes
    assert "child-2" not in store.results
    bundle = await _assemble(store, context)
    dispatched = bundle.contributions[1]
    assert dispatched.status == "dispatch_failed"
    assert dispatched.outcome_id == _outcome_id("child-2", "dispatch_failed")
    assert dispatched.result_output is None
    assert dispatched.sources is None
    assert dispatched.failure_summary is None
    assert dispatched.artifact_reference is None


@pytest.mark.anyio
async def test_claim_timed_out_bundle_assembly() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "claim_timed_out"},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 2},
    )
    bundle = await _assemble(store, context)
    timed_out = bundle.contributions[1]
    assert timed_out.status == "claim_timed_out"
    assert timed_out.outcome_id == _outcome_id("child-2", "claim_timed_out")
    assert timed_out.result_output is None
    assert timed_out.failure_summary == CLAIM_TIMED_OUT_SAFE_SUMMARY
    # Adverse children persist no TaskResult.
    assert "child-2" not in store.results


@pytest.mark.anyio
async def test_unsatisfiable_zero_success_bundle_is_valid() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "failed",
            "child-2": "failed",
            "child-3": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        },
        resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 3},
    )
    bundle = await _assemble(store, context)
    assert bundle.resolution == "UNSATISFIABLE"
    assert all(c.result_output is None for c in bundle.contributions)
    residual = bundle.contributions[2]
    assert residual.status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED
    assert residual.outcome_id is None


@pytest.mark.anyio
async def test_timed_out_partial_residual_closure() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "completed",
            "child-2": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        },
        resolution="TIMED_OUT",
    )
    bundle = await _assemble(store, context)
    assert bundle.resolution == "TIMED_OUT"
    assert bundle.contributions[0].result_output == "Findings from child-1."
    residual = bundle.contributions[1]
    assert residual.outcome_id is None
    assert residual.result_output is None
    assert residual.sources is None
    assert residual.failure_summary is None


@pytest.mark.anyio
async def test_zero_success_all_adverse_bundle_is_valid() -> None:
    store, context, _ = _scenario(
        {"child-1": "failed", "child-2": "claim_timed_out"},
        resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 2},
    )
    bundle = await _assemble(store, context)
    assert bundle.resolution == "UNSATISFIABLE"
    assert [c.status for c in bundle.contributions] == ["failed", "claim_timed_out"]
    assert all(c.artifact_reference is None for c in bundle.contributions)


@pytest.mark.anyio
async def test_partial_residual_closure_satisfied() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "completed",
            "child-2": "completed",
            "child-3": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        },
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 3},
    )
    bundle = await _assemble(store, context)
    assert bundle.resolution == "SATISFIED"
    assert bundle.contributions[2].status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED


# ---------------------------------------------------------------------------
# Fail-closed assembly
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_membership_missing_from_continuation_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    tampered_wave = _resolved_wave(
        ("child-1", "child-2"), {"child-1": "completed", "child-2": "completed"}, "SATISFIED"
    )
    object.__setattr__(
        context,
        "continuation",
        TaskContinuationV2(
            parent_task_id=PARENT_ID,
            wave_id=WAVE_ID,
            continuation_version=2,
            state=CONTINUATION_V2_STATE_RELEASED,
            required_child_task_ids=("child-1",),
            wave_resolution="SATISFIED",  # type: ignore[arg-type]
            artifact_references=context.continuation.artifact_references,  # type: ignore[union-attr]
            input_version=1,
            created_at=TS,
            updated_at=TS_RES,
            version=2,
        ),
    )
    store.resolved_waves[(PARENT_ID, WAVE_ID)] = tampered_wave
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_membership_extra_reordered_duplicate_fail_closed() -> None:
    base_entries = {"child-1": "completed", "child-2": "completed"}
    # Extra member: constructor preserves set membership, so the assembler must
    # observe the continuation/wave disagreement and fail closed.
    store, context, _ = _scenario(base_entries, resolution="SATISFIED")
    object.__setattr__(
        context,
        "continuation",
        TaskContinuationV2(
            parent_task_id=PARENT_ID,
            wave_id=WAVE_ID,
            continuation_version=2,
            state=CONTINUATION_V2_STATE_RELEASED,
            required_child_task_ids=("child-1", "child-2", "child-3"),
            wave_resolution="SATISFIED",  # type: ignore[arg-type]
            artifact_references=context.continuation.artifact_references,  # type: ignore[union-attr]
            input_version=1,
            created_at=TS,
            updated_at=TS_RES,
            version=2,
        ),
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, context)

    # Reordered member: constructors normalize to canonical sorted order, so a
    # genuinely reordered bound snapshot is simulated by bypassing
    # normalization, exactly as a corrupt authoritative read would present it.
    store, context, _ = _scenario(base_entries, resolution="SATISFIED")
    object.__setattr__(
        context.continuation,
        "required_child_task_ids",
        ("child-2", "child-1"),
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await _assemble(store, context)

    # Duplicate membership is rejected at the contract boundary itself.
    with pytest.raises(ValueError, match="uplicate"):
        TaskContinuationV2(
            parent_task_id=PARENT_ID,
            wave_id=WAVE_ID,
            continuation_version=2,
            state=CONTINUATION_V2_STATE_RELEASED,
            required_child_task_ids=("child-1", "child-1"),
            wave_resolution="SATISFIED",  # type: ignore[arg-type]
            artifact_references=(),
            input_version=1,
            created_at=TS,
            updated_at=TS_RES,
            version=2,
        )


@pytest.mark.anyio
async def test_successful_child_missing_task_result_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    del store.results["child-2"]
    with pytest.raises(CorruptAuthoritativeRecordError, match="Canonical TaskResult"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_adverse_child_with_unexpected_result_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed"},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 2},
    )
    store.results["child-2"] = _result("child-2", "Smuggled content.")
    with pytest.raises(CorruptAuthoritativeRecordError, match="Unexpected TaskResult"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_missing_capability_record_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    del store.capabilities["child-1"]
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Cc]apability"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_lineage_mismatch_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    store.lineages["child-2"] = TaskLineage(
        task_id="child-2",
        root_task_id=ROOT_ID,
        parent_task_id="some-other-parent",
    )
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Ll]ineage"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_resolved_wave_status_mismatch_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    store.statuses["child-2"] = "failed"
    with pytest.raises(CorruptAuthoritativeRecordError, match="does not match resolved-wave"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_resolved_wave_outcome_identity_mismatch_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    tampered = _outcome("child-2", "completed")
    object.__setattr__(tampered, "outcome_id", "outcome-tampered")
    store.outcomes["child-2"] = tampered
    with pytest.raises(CorruptAuthoritativeRecordError, match="outcome_id"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_residual_entry_without_outcome_id_assembles_normally() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "completed",
            "child-2": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        },
        resolution="TIMED_OUT",
    )
    bundle = await _assemble(store, context)
    assert bundle.resolution == "TIMED_OUT"
    residual = bundle.contributions[1]
    assert residual.status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED
    assert residual.outcome_id is None
    assert residual.result_output is None
    assert residual.sources is None
    assert residual.failure_summary is None
    assert residual.artifact_reference is None


@pytest.mark.anyio
async def test_residual_entry_with_outcome_id_fails_closed() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "completed",
            "child-2": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        },
        resolution="TIMED_OUT",
    )
    # The wave contract itself rejects residual outcome_id at construction, so
    # simulate corrupt authoritative state by tampering past normalization.
    # The tampered snapshot is identical in the store and the bound context, so
    # only the assembler's residual consistency check can fail closed.
    tampered_entries = dict(context.resolved_wave.child_outcomes or {})
    tampered_entries["child-2"] = MappingProxyType(
        {
            "status": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
            "outcome_id": "outcome-spurious",
        }
    )
    object.__setattr__(
        context.resolved_wave,
        "child_outcomes",
        MappingProxyType(tampered_entries),
    )
    store.resolved_waves[(PARENT_ID, WAVE_ID)] = context.resolved_wave
    bundle: ContributionBundle | None = None
    with pytest.raises(CorruptAuthoritativeRecordError, match="outcome_id"):
        bundle = await _assemble(store, context)
    assert bundle is None


@pytest.mark.anyio
async def test_fence_change_during_assembly_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    reads = {"epochs": 0}
    real_epoch = store.get_fencing_epoch

    async def flapping_epoch(task_id: str) -> int:
        reads["epochs"] += 1
        if reads["epochs"] > 1:
            return EPOCH + 1
        return await real_epoch(task_id)

    store.get_fencing_epoch = flapping_epoch  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Ff]encing epoch"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_claim_reassignment_during_assembly_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    reads = {"claims": 0}
    real_claim = store.get_active_claim

    async def vanishing_claim(task_id: str) -> ActiveClaim | None:
        reads["claims"] += 1
        if reads["claims"] > 1:
            return None
        return await real_claim(task_id)

    store.get_active_claim = vanishing_claim  # type: ignore[method-assign]
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Cc]laim"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_child_status_drift_during_assembly_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    wave_before = context.resolved_wave.to_dict()
    outcome_before = store.outcomes["child-2"].outcome_id
    reads = {"child-2": 0}
    real_get_status = store.get_status

    async def drifting_status(task_id: str, now: str = "") -> str | None:
        if task_id == "child-2":
            reads["child-2"] += 1
            if reads["child-2"] > 1:
                # Drift lands strictly between the per-child assembly read and
                # the final revalidation; no store write occurs.
                return "failed"
        return await real_get_status(task_id, now)

    store.get_status = drifting_status  # type: ignore[method-assign]
    bundle: ContributionBundle | None = None
    with pytest.raises(
        CorruptAuthoritativeRecordError,
        match="Child status changed during bundle assembly",
    ):
        bundle = await _assemble(store, context)
    assert bundle is None
    # Read-only double: no write or lifecycle mutation occurred.
    assert context.resolved_wave.to_dict() == wave_before
    assert store.outcomes["child-2"].outcome_id == outcome_before
    assert "child-2" in store.results


# ---------------------------------------------------------------------------
# Bounds, determinism, leakage
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_bundle_overflow_fails_closed_without_truncation() -> None:
    entries = {
        "child-1": "completed",
        "child-2": "completed",
        "child-3": "completed",
        "child-4": "completed",
    }
    store, context, child_ids = _scenario(entries, resolution="SATISFIED")
    for cid in child_ids:
        store.results[cid] = _result(cid, "x" * 9000)
    with pytest.raises(ValueError, match="exceeds maximum bound"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_composed_context_overflow_fails_closed() -> None:
    entries = {"child-1": "completed", "child-2": "completed"}
    store, reference_context, _ = _scenario(entries, resolution="SATISFIED")
    for cid in entries:
        store.results[cid] = _result(cid, "y" * 14000)
    bundle = await _assemble(store, reference_context)
    assert len(bundle.to_json().encode("utf-8")) <= MAX_CONTRIBUTION_BUNDLE_BYTES

    heavy_content = {"material": "z" * 40000}
    child_ids = tuple(entries.keys())
    heavy_context = _v2_context(reference_context.resolved_wave, child_ids, heavy_content)  # type: ignore[arg-type]
    store_heavy = FakeStores()
    _seed_common(store_heavy, child_ids, reference_context.resolved_wave, dict(entries))  # type: ignore[arg-type]
    for cid in entries:
        store_heavy.outcomes[cid] = _outcome(cid, "completed")
        store_heavy.results[cid] = _result(cid, "y" * 14000)
    with pytest.raises(ValueError, match="exceeds maximum bound"):
        await assemble_bundle_carrying_context(
            task_store=store_heavy,  # type: ignore[arg-type]
            completion_store=store_heavy,  # type: ignore[arg-type]
            parent_context=heavy_context,
            assignment_id=ASSIGNMENT_ID,
            expected_fencing_epoch=EPOCH,
        )


@pytest.mark.anyio
async def test_deterministic_ordering_and_exact_replay() -> None:
    store, context, child_ids = _scenario(
        {
            "child-1": "completed",
            "child-2": "failed",
            "child-3": RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
        },
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 3},
    )
    first = await _assemble(store, context)
    second = await _assemble(store, context)
    assert first == second
    assert first.to_json() == second.to_json()
    assert [c.child_task_id for c in first.contributions] == list(child_ids)


@pytest.mark.anyio
async def test_no_runtime_executor_principal_proof_prompt_or_event_leakage() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed"},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 2},
    )
    bundle = await _assemble(store, context)
    payload = bundle.to_json()
    for sentinel in (
        "SENTINEL",
        "fencing_epoch",
        "proof_digest",
        "continuation_version",
        "turn_id",
        "routing",
        "telemetry",
        "assignment_id",
        "execution_kind",
        "prompt",
    ):
        assert sentinel not in payload, f"leaked sentinel {sentinel!r} in bundle payload"


@pytest.mark.anyio
async def test_artifact_reference_absent_without_authoritative_binding() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle = await _assemble(store, context)
    assert all(c.artifact_reference is None for c in bundle.contributions)


# ---------------------------------------------------------------------------
# Dormant version=3 envelope, client parsing, and dormancy tripwires
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_v3_envelope_round_trip_and_composed_bound() -> None:
    store, context, child_ids = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle = await _assemble(store, context)
    assert context.version == 2
    assert context.contribution_bundle is None

    v3 = await assemble_bundle_carrying_context(
        task_store=store,  # type: ignore[arg-type]
        completion_store=store,  # type: ignore[arg-type]
        parent_context=context,
        assignment_id=ASSIGNMENT_ID,
        expected_fencing_epoch=EPOCH,
    )
    assert v3.version == CONTINUATION_CONTEXT_V3_CONTRACT_VERSION
    assert v3.contribution_bundle == bundle
    assert v3.resolved_wave == context.resolved_wave
    assert tuple(v3.contribution_bundle.required_child_task_ids) == child_ids

    round_tripped = ResumedContinuationContext.from_dict(v3.to_dict())
    assert round_tripped == v3
    assert ResumedContinuationContext.from_json(v3.to_json()) == v3
    assert len(v3.to_json().encode("utf-8")) <= MAX_CONTRIBUTION_BUNDLE_BYTES * 2


def test_v3_envelope_rejects_bundle_mismatch_and_v1_v2_reject_bundle() -> None:
    _, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle_dict = {
        "version": 1,
        "parent_task_id": "other-parent",
        "wave_id": WAVE_ID,
        "barrier_policy": "WAIT_ALL",
        "resolution": "SATISFIED",
        "required_child_task_ids": ["child-1", "child-2"],
        "contributions": [
            {
                "child_task_id": cid,
                "required_capability": "analysis",
                "status": "completed",
                "outcome_id": _outcome_id(cid, "completed"),
                "result_output": "Findings",
                "sources": [{"uri": "https://example.com/x"}],
            }
            for cid in ("child-1", "child-2")
        ],
    }
    v3_dict = dict(context.to_dict())
    v3_dict["version"] = CONTINUATION_CONTEXT_V3_CONTRACT_VERSION
    v3_dict["contribution_bundle"] = bundle_dict
    with pytest.raises(ValueError, match="does not match"):
        ResumedContinuationContext.from_dict(v3_dict)

    v3_missing = dict(context.to_dict())
    v3_missing["version"] = CONTINUATION_CONTEXT_V3_CONTRACT_VERSION
    with pytest.raises(ValueError, match="contribution_bundle is required"):
        ResumedContinuationContext.from_dict(v3_missing)

    # A version=2 envelope carrying a bundle is rejected. The shallow variant
    # reaches the strict unknown-field check; the deeply nested variant is
    # already refused by the credential-scan traversal bound. Both fail closed.
    shallow_bundle = dict(bundle_dict)
    shallow_bundle["contributions"] = [
        {k: v for k, v in entry.items() if k != "sources"} for entry in bundle_dict["contributions"]
    ]
    v2_with_bundle = dict(context.to_dict())
    v2_with_bundle["contribution_bundle"] = shallow_bundle
    with pytest.raises(TypeError, match="unexpected"):
        ResumedContinuationContext.from_dict(v2_with_bundle)

    v2_with_deep_bundle = dict(context.to_dict())
    v2_with_deep_bundle["contribution_bundle"] = bundle_dict
    with pytest.raises(ValueError, match="nesting depth"):
        ResumedContinuationContext.from_dict(v2_with_deep_bundle)


@pytest.mark.anyio
async def test_client_parses_v3_and_serves_cached_bundle() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    v3 = await assemble_bundle_carrying_context(
        task_store=store,  # type: ignore[arg-type]
        completion_store=store,  # type: ignore[arg-type]
        parent_context=context,
        assignment_id=ASSIGNMENT_ID,
        expected_fencing_epoch=EPOCH,
    )
    client = OrchestratorClient(base_url="http://localhost:1", runtime_token="token")
    assert await client.get_contribution_bundle(PARENT_ID) is None

    client._cached_contexts[PARENT_ID] = v3
    served = await client.get_contribution_bundle(PARENT_ID)
    assert served == v3.contribution_bundle

    client._cached_contexts[PARENT_ID] = context
    assert await client.get_contribution_bundle(PARENT_ID) is None


def test_production_research_path_and_lua_unchanged() -> None:
    # Increment 3 activation shape: the v3 envelope is produced by the
    # application layer only. No new endpoint, no Research-side assembly, and
    # no Redis/Lua claim-version change exist.
    repo = Path(__file__).resolve().parents[1]
    api_source = (repo / "services/orchestrator/src/orchestrator/presentation/api.py").read_text()
    use_cases_source = (
        repo / "services/orchestrator/src/orchestrator/application/use_cases.py"
    ).read_text()
    processor_source = (
        repo / "services/research_agent/src/research_agent/application/processor.py"
    ).read_text()
    redis_source = (
        repo / "services/orchestrator/src/orchestrator/infrastructure/redis_adapter.py"
    ).read_text()
    # Activation wiring lives exactly once, in GetResumedContinuationContext.
    assert "assemble_bundle_carrying_context" in use_cases_source
    # The claim path still admits continuation versions 1 and 2 only.
    assert "claim.continuation_version in (1, 2)" in use_cases_source
    for source, name in (
        (api_source, "api.py"),
        (processor_source, "processor.py"),
    ):
        assert "contribution_assembly" not in source, name
        assert "assemble_bundle_carrying_context" not in source, name
    assert "assemble_bundle_carrying_context" not in redis_source
    assert "ContributionBundle" not in redis_source
    assert "CONTINUATION_CONTEXT_V3" not in redis_source
    # Research consumes the assembled bundle; it never assembles one.
    assert "get_contribution_bundle" in processor_source
    # The production continuation-context endpoint is unchanged.
    assert "get_resumed_continuation_context" in api_source
