"""Authoritative ContributionBundle assembly (Issue #35 Increment 2, dormant).

Governed by ADR-0012 and the Increment 2 human decisions (D1-D5):

- The Orchestrator assembles; Research must not reconstruct authoritative state.
- Assembly runs in the Orchestrator Python application layer AFTER the existing
  authenticated/atomic v2 context read, using bounded sequential canonical reads
  in immutable required-membership order plus up-front binding and final
  revalidation. Any mismatch fails closed.
- ``dispatch_failed`` contributions source their canonical status/outcome_id from
  the immutable resolved-wave child entry only; no TerminalOutcome is required
  (none exists) and no TaskResult, sources, artifact output, or failure summary
  is fabricated.
- ``contribution_bundle.artifact_reference`` stays None: no authoritative record
  currently binds an artifact to a child contribution/outcome, and Increment 2
  does not invent bindings, read the write-only artifact index, or treat child
  TaskInput artifact references as child-produced output.
- The assembled bundle travels in the dormant version=3 continuation-context
  envelope (see ``assemble_bundle_carrying_context``). Nothing on the production
  resumed-Research path constructs version=3 or calls this module; activation
  waits for Increment 3. No Redis/Lua changes.
- No atomic snapshot semantics are claimed: bounded sequential reads plus final
  revalidation leave an unavoidable read-only interval between the final check
  and return. That interval cannot rewrite lifecycle truth because the
  resolved-wave snapshot and canonical outcome/result records are immutable
  first-resolution-wins inputs. The bundle remains input only; the existing
  fenced parent completion stays the authoritative commit point and
  revalidates commit authority. Any future post-resolution mutation path would
  require re-evaluating the sequential-read strategy.
"""

from __future__ import annotations

from agent_contracts import (
    CONTINUATION_CONTEXT_V3_CONTRACT_VERSION,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    ChildContribution,
    ContributionBundle,
    ResolvedDelegationWave,
    ResumedContinuationContext,
    TaskContinuationV2,
)

from orchestrator.domain.task import CorruptAuthoritativeRecordError

from .ports import AuthoritativeTaskStore, TurnCompletionStore


def _fail(message: str) -> CorruptAuthoritativeRecordError:
    return CorruptAuthoritativeRecordError(message)


async def assemble_contribution_bundle(
    *,
    task_store: AuthoritativeTaskStore,
    completion_store: TurnCompletionStore,
    parent_context: ResumedContinuationContext,
    assignment_id: str,
    expected_fencing_epoch: int,
    now: str = "",
) -> ContributionBundle:
    """Assemble the authoritative bundle for one resolved wave, fail-closed.

    ``parent_context`` must be the version=2 envelope returned by the existing
    authenticated/atomic v2 context read. Every required child is read in
    immutable required-membership order; claim/assignment binding, fencing
    epoch, parent status, continuation/wave identity, exact membership, and
    child status/outcome identity are bound up front and revalidated at the end.
    """
    if not isinstance(parent_context, ResumedContinuationContext):
        raise TypeError(
            "parent_context must be a ResumedContinuationContext, "
            f"got {type(parent_context).__name__}"
        )
    if parent_context.version != 2:
        raise ValueError(
            "assemble_contribution_bundle requires the version=2 resumed context, "
            f"got version={parent_context.version!r}"
        )

    clean_assignment = str(assignment_id).strip()
    if not clean_assignment:
        raise ValueError("assignment_id must be a non-empty string")
    if type(expected_fencing_epoch) is bool or not isinstance(expected_fencing_epoch, int):
        raise TypeError(
            f"expected_fencing_epoch must be an int, got {type(expected_fencing_epoch).__name__}"
        )

    continuation = parent_context.continuation
    resolved_wave = parent_context.resolved_wave
    if not isinstance(continuation, TaskContinuationV2):
        raise CorruptAuthoritativeRecordError(
            "Bound parent context does not carry a TaskContinuationV2"
        )
    if not isinstance(resolved_wave, ResolvedDelegationWave):
        raise CorruptAuthoritativeRecordError(
            "Bound parent context does not carry a ResolvedDelegationWave"
        )

    parent_task_id = continuation.parent_task_id
    wave_id = continuation.wave_id
    required_ids = tuple(resolved_wave.required_child_task_ids)
    if tuple(continuation.required_child_task_ids) != required_ids:
        raise _fail(
            "Bound continuation.required_child_task_ids does not match "
            "resolved_wave.required_child_task_ids"
        )
    if parent_context.assignment_id != clean_assignment:
        raise _fail(
            f"Bound context assignment_id '{parent_context.assignment_id}' does not match "
            f"assembly assignment_id '{clean_assignment}'"
        )
    if parent_context.fencing_epoch != expected_fencing_epoch:
        raise _fail(
            f"Bound context fencing_epoch {parent_context.fencing_epoch} does not match "
            f"expected fencing epoch {expected_fencing_epoch}"
        )

    # Up-front binding: active claim/assignment, fencing epoch, parent status,
    # and the immutable resolved-wave snapshot.
    claim = await task_store.get_active_claim(parent_task_id)
    if claim is None or claim.assignment_id != clean_assignment:
        raise _fail(
            f"Active claim for task '{parent_task_id}' and assignment "
            f"'{clean_assignment}' not found during bundle assembly"
        )
    if claim.fencing_epoch != expected_fencing_epoch:
        raise _fail(
            f"Claim fencing epoch {claim.fencing_epoch} does not match expected "
            f"fencing epoch {expected_fencing_epoch} during bundle assembly"
        )
    cur_epoch = await task_store.get_fencing_epoch(parent_task_id)
    if cur_epoch != expected_fencing_epoch:
        raise _fail(
            f"Current fencing epoch {cur_epoch} does not match expected fencing "
            f"epoch {expected_fencing_epoch} during bundle assembly"
        )
    parent_status = await task_store.get_status(parent_task_id, now)
    if parent_status is None:
        raise _fail(f"Parent status not found for task '{parent_task_id}'")
    bound_wave = await task_store.get_resolved_delegation_wave(parent_task_id, wave_id)
    if bound_wave is None:
        raise _fail(f"Resolved delegation wave '{wave_id}' not found for task '{parent_task_id}'")
    if bound_wave.to_dict() != resolved_wave.to_dict():
        raise _fail(
            f"Resolved delegation wave '{wave_id}' does not match the bound parent context snapshot"
        )
    bound_entries = dict(resolved_wave.child_outcomes or {})

    contributions: list[ChildContribution] = []
    observed_status: dict[str, str] = {}
    observed_outcome_id: dict[str, str | None] = {}

    for child_task_id in required_ids:
        entry = bound_entries.get(child_task_id)
        if entry is None:
            raise _fail(f"Resolved-wave child entry missing for required child '{child_task_id}'")
        entry_status = entry["status"]
        entry_outcome_id = entry["outcome_id"]

        live_status = await task_store.get_status(child_task_id, now)
        if live_status is None:
            raise _fail(f"Child status not found for required child '{child_task_id}'")

        capability_record = await task_store.get_required_capability(child_task_id)
        if capability_record is None or capability_record.task_id != child_task_id:
            raise _fail(
                f"Required capability record missing or unbound for child '{child_task_id}'"
            )
        required_capability = capability_record.required_capability

        lineage = await task_store.get_lineage(child_task_id)
        if lineage is None or lineage.task_id != child_task_id:
            raise _fail(f"Lineage missing or unbound for child '{child_task_id}'")
        if lineage.parent_task_id != parent_task_id:
            raise _fail(
                f"Lineage parent '{lineage.parent_task_id}' does not match parent task "
                f"'{parent_task_id}' for child '{child_task_id}'"
            )
        if lineage.root_task_id != parent_context.root_task_id:
            raise _fail(
                f"Lineage root '{lineage.root_task_id}' does not match context root "
                f"'{parent_context.root_task_id}' for child '{child_task_id}'"
            )

        if entry_status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
            # Canonical residual state defines no outcome/result/content (D3/D4).
            # A residual entry carrying an outcome_id is corrupt/inconsistent
            # authoritative state: fail closed rather than silently discarding
            # or normalizing the unexpected identifier.
            if entry_outcome_id is not None:
                raise _fail(
                    f"Resolved-wave entry for residual child '{child_task_id}' "
                    "unexpectedly carries outcome_id; canonical "
                    "'ended / barrier_resolved' state defines none"
                )
            # The frozen snapshot wins: post-resolution terminal records, if any,
            # are never admitted as contributions (first-resolution-wins).
            contributions.append(
                ChildContribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                )
            )
            observed_status[child_task_id] = live_status
            observed_outcome_id[child_task_id] = None
            continue

        if live_status != entry_status:
            raise _fail(
                f"Live status '{live_status}' does not match resolved-wave status "
                f"'{entry_status}' for child '{child_task_id}'"
            )

        if entry_status == "dispatch_failed":
            # D3: the immutable resolved-wave child entry is the canonical source.
            # No TerminalOutcome exists for dispatch_failed; nothing is fabricated.
            if not entry_outcome_id:
                raise _fail(
                    f"Resolved-wave entry for dispatch_failed child '{child_task_id}' "
                    "carries no authoritative outcome_id"
                )
            contributions.append(
                ChildContribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                    outcome_id=entry_outcome_id,
                )
            )
            observed_status[child_task_id] = live_status
            observed_outcome_id[child_task_id] = None
            continue

        outcome = await completion_store.get_terminal_outcome(child_task_id)
        if outcome is None:
            raise _fail(
                f"Terminal outcome missing for terminal child '{child_task_id}' "
                f"with status '{entry_status}'"
            )
        if outcome.task_id != child_task_id:
            raise _fail(
                f"Terminal outcome task_id '{outcome.task_id}' is not bound to child "
                f"'{child_task_id}'"
            )
        if outcome.terminal_status != entry_status:
            raise _fail(
                f"Terminal outcome status '{outcome.terminal_status}' does not match "
                f"resolved-wave status '{entry_status}' for child '{child_task_id}'"
            )
        if outcome.outcome_id != entry_outcome_id:
            raise _fail(
                f"Terminal outcome_id '{outcome.outcome_id}' does not match "
                f"resolved-wave outcome_id '{entry_outcome_id}' for child '{child_task_id}'"
            )

        if entry_status == "completed":
            result = await completion_store.get_canonical_result(child_task_id)
            if result is None:
                raise _fail(f"Canonical TaskResult missing for completed child '{child_task_id}'")
            if result.task_id != child_task_id or result.status != "completed":
                raise _fail(
                    f"Canonical TaskResult is not bound to completed child '{child_task_id}'"
                )
            contributions.append(
                ChildContribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                    outcome_id=outcome.outcome_id,
                    result_output=result.output,
                    sources=result.sources,
                )
            )
        else:
            # failed / claim_timed_out: canonical safe failure summary only; a
            # persisted TaskResult for an adverse child is corruption, not content.
            adverse_result = await completion_store.get_canonical_result(child_task_id)
            if adverse_result is not None:
                raise _fail(
                    f"Unexpected TaskResult persisted for adverse child '{child_task_id}' "
                    f"with status '{entry_status}'"
                )
            contributions.append(
                ChildContribution(
                    child_task_id=child_task_id,
                    required_capability=required_capability,
                    status=entry_status,
                    outcome_id=outcome.outcome_id,
                    failure_summary=outcome.safe_summary,
                )
            )
        observed_status[child_task_id] = live_status
        observed_outcome_id[child_task_id] = outcome.outcome_id

    bundle = ContributionBundle(
        parent_task_id=parent_task_id,
        wave_id=wave_id,
        barrier_policy=resolved_wave.barrier_policy,
        resolution=resolved_wave.resolution,
        required_child_task_ids=required_ids,
        contributions=tuple(contributions),
    )

    # Final revalidation: claim/assignment binding, fencing epoch, parent status,
    # immutable resolution snapshot, and per-child status/outcome identity must
    # be unchanged since the up-front binding. Any drift fails closed.
    re_claim = await task_store.get_active_claim(parent_task_id)
    if re_claim is None or re_claim.assignment_id != clean_assignment:
        raise _fail(f"Active claim for task '{parent_task_id}' changed during bundle assembly")
    if re_claim.fencing_epoch != expected_fencing_epoch:
        raise _fail("Claim fencing epoch changed during bundle assembly")
    re_epoch = await task_store.get_fencing_epoch(parent_task_id)
    if re_epoch != expected_fencing_epoch:
        raise _fail("Fencing epoch changed during bundle assembly")
    re_parent_status = await task_store.get_status(parent_task_id, now)
    if re_parent_status != parent_status:
        raise _fail("Parent status changed during bundle assembly")
    re_wave = await task_store.get_resolved_delegation_wave(parent_task_id, wave_id)
    if re_wave is None or re_wave.to_dict() != resolved_wave.to_dict():
        raise _fail("Resolved delegation wave changed during bundle assembly")
    for child_task_id in required_ids:
        re_status = await task_store.get_status(child_task_id, now)
        if re_status != observed_status[child_task_id]:
            raise _fail(f"Child status changed during bundle assembly for '{child_task_id}'")
        expected_outcome_id = observed_outcome_id[child_task_id]
        if expected_outcome_id is not None:
            re_outcome = await completion_store.get_terminal_outcome(child_task_id)
            if re_outcome is None or re_outcome.outcome_id != expected_outcome_id:
                raise _fail(f"Child outcome changed during bundle assembly for '{child_task_id}'")

    return bundle


async def assemble_bundle_carrying_context(
    *,
    task_store: AuthoritativeTaskStore,
    completion_store: TurnCompletionStore,
    parent_context: ResumedContinuationContext,
    assignment_id: str,
    expected_fencing_epoch: int,
    now: str = "",
) -> ResumedContinuationContext:
    """Assemble the bundle and return the dormant version=3 envelope.

    Increment 2 defines and tests this envelope but never activates it on the
    production resumed-Research path: no production caller constructs
    version=3 or invokes this function (Increment 3 owns activation). The
    version=3 constructor enforces the FULL composed serialized context against
    the 65536-byte bound, fail-closed.
    """
    bundle = await assemble_contribution_bundle(
        task_store=task_store,
        completion_store=completion_store,
        parent_context=parent_context,
        assignment_id=assignment_id,
        expected_fencing_epoch=expected_fencing_epoch,
        now=now,
    )
    return ResumedContinuationContext(
        parent_task_input=parent_context.parent_task_input,
        continuation=parent_context.continuation,
        stage_artifact=parent_context.stage_artifact,
        resolved_wave=parent_context.resolved_wave,
        root_task_id=parent_context.root_task_id,
        assignment_id=parent_context.assignment_id,
        fencing_epoch=parent_context.fencing_epoch,
        contribution_bundle=bundle,
        version=CONTINUATION_CONTEXT_V3_CONTRACT_VERSION,
    )
