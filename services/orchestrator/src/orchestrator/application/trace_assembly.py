"""Authoritative trace assembler (Issue #36, Increment 2, inert).

Governed by ADR-0013 (Accepted) and ADR-0014 (Accepted):

- The assembler is a strictly observational, read-only application-layer
  projection. It introduces no writer, durable trace record, secondary
  trace store, event-sourced authority, root-wide index, or lifecycle
  mutation. It reads only through the narrow
  :class:`AuthoritativeTraceReader` protocol plus the existing
  :class:`TurnCompletionStore` completion/outcome boundary.
- It never reads ``agent.events``, inference telemetry, fallback
  transitions, or any operational telemetry; Increment 2 attaches no
  telemetry and always reports the weakest honest telemetry status.
- It adds no API route, no authorization wiring, no UI behavior, and no
  presentation import. It is externally inert: constructing and
  executing it performs bounded exact-key and per-task set reads only.

Result boundary (mirrors the existing ``GetTaskChildren`` /
``GetTaskCollaboration`` query convention):

- ``None``: the requested task is unknown (no authoritative lineage).
- :class:`TraceNotRootError` (``ValueError``): the task exists but is
  not an authoritative root. The endpoint never redirects or climbs.
- :class:`CorruptAuthoritativeRecordError`: fail-closed structural
  ``unavailable``. Covers corrupt records, contradictory evidence,
  cross-root/parent mismatch, fence inconsistency, impossible lifecycle
  combinations, recovery/cancellation discovery disagreement, bound
  violations, and authoritative state that changed between the first
  read and the final reread. No partial trace body is returned: the
  exception carries no projection.
- :class:`TraceRootProjection`: success with ``structural_status`` of
  ``complete`` or ``in_progress`` and honest Increment 2 telemetry
  status. An ``unavailable`` projection with a task body is never
  returned.

Traversal is exactly the accepted v1 policy: read the root lineage,
read the root's complete direct-child membership, read each listed
child's lineage and bounded lifecycle evidence, and stop. No
grandchildren are traversed: each child's own membership list is read
(and must be empty) but no grandchild lineage, status, claim, or
audit record is ever read.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType

from agent_contracts import (
    CONTINUATION_V2_STATE_ACTIVE,
    CONTINUATION_V2_STATE_CLOSED,
    CONTINUATION_V2_STATE_RELEASED,
    MAX_RECOVERY_DECISION_RECORD_BYTES,
    MAX_RECOVERY_TRACE_BYTES,
    MAX_RECOVERY_TRACE_DECISIONS,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    AcceptedDelegationWave,
    ActiveClaim,
    AssignmentCompletionRecord,
    AssignmentYieldRecord,
    ClaimExpiryRecord,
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
    TerminalOutcome,
    TraceRootProjection,
    TraceRoutingSelection,
    TraceTaskProjection,
    TraceTurnProjection,
    WaveCancellationRecord,
    WaveYieldRecord,
    check_no_credential_bearing_keys,
    compute_recovery_decision_fingerprint,
    normalize_canonical_utc_timestamp,
    reject_forbidden_trace_fields,
)

from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage

from .ports import AuthoritativeTraceReader, TurnCompletionStore

# ADR-0013 Increment 2 reads no telemetry, so the projection always
# reports the weakest honest operational status supported by the
# accepted contract: no inference telemetry was recorded or observed
# within the evidence available to the projection.
_TRACE_TELEMETRY_STATUS_INCREMENT_2: str = "not_recorded"

# Stored lifecycle states that carry a canonical TerminalOutcome.
_OUTCOME_STATUSES: frozenset[str] = frozenset(
    {"completed", "failed", "claim_timed_out"}
)

# Stored lifecycle states with no canonical TerminalOutcome.
_OUTCOMELESS_TERMINAL_STATUSES: frozenset[str] = frozenset(
    {"cancelled", "dispatch_failed", RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED}
)

# Turn projection order is deterministic: retired turns sorted by durable
# assignment handle, with at most one live claim turn present.


class TraceNotRootError(ValueError):
    """Raised when the supplied task exists but is not an authoritative root."""


class AuthoritativeStateChangedError(CorruptAuthoritativeRecordError):
    """Raised only when the complete final reread differs from the first read.

    It subclasses :class:`CorruptAuthoritativeRecordError`, so every existing
    handler (trace-v1 included) still treats it as the same fail-closed error
    with unchanged behavior. The v2 and story routes map it to a distinct,
    retryable response (ADR-0017 addendum, D6). It is raised nowhere else:
    other authoritative validation failures stay the base error, and the
    state may have changed for reasons that are not a reread difference.
    """


def _fail(message: str) -> CorruptAuthoritativeRecordError:
    """Build the fail-closed error for structural unavailability."""
    return CorruptAuthoritativeRecordError(message)


_GrantRecord = DelegationGrant | DelegationGrantV2
_YieldRecord = AssignmentYieldRecord | WaveYieldRecord


@dataclass(frozen=True)
class _GrantBinding:
    """One consumed authority grant with its exact consumed-grant member ID."""

    grant_id: str
    grant: _GrantRecord


@dataclass(frozen=True)
class _YieldBinding:
    """One discriminated assignment-yield record keyed by assignment ID."""

    assignment_id: str
    record: _YieldRecord


@dataclass(frozen=True)
class _RecoveryEvidence:
    """Immutable recovery-history evidence for one traced task."""

    count: int
    member_ids: tuple[str, ...]
    records: tuple[RecoveryDecisionRecord, ...]
    total_bytes: int


@dataclass(frozen=True)
class _CancellationEvidence:
    """Immutable cancellation evidence for one traced wave."""

    wave_id: str
    reference: str | None
    record: WaveCancellationRecord | None


@dataclass(frozen=True)
class _TaskSnapshot:
    """Immutable first-read evidence snapshot for one traced task.

    Every relied-upon source is preserved with presence versus absence,
    exact typed record identity and content, and set/list membership
    semantics. Validation-only records stay internal: reading them never
    projects their fields.
    """

    task_id: str
    lineage: TaskLineage
    status: str
    claim: ActiveClaim | None
    fence: int | None
    routing: RoutingDecision | None
    latest_continuation: int | None
    continuation_v1: TaskContinuation | None
    continuation_v2: TaskContinuationV2 | None
    child_membership: tuple[str, ...]
    consumed_grants: tuple[str, ...]
    delegation_decisions: tuple[str, ...]
    consumed_waves: tuple[str, ...]
    grants: tuple[_GrantBinding, ...]
    yields: tuple[_YieldBinding, ...]
    proposals_v1: tuple[DelegationProposalRecord, ...]
    proposals_wave: tuple[DelegationWaveProposalRecord, ...]
    accepted_wave: AcceptedDelegationWave | None
    resolved_wave: ResolvedDelegationWave | None
    cancellations: tuple[_CancellationEvidence, ...]
    expiry: ClaimExpiryRecord | None
    recovery: _RecoveryEvidence
    outcome: TerminalOutcome | None
    completion_record: CompletionRecord | None
    assignment_completion: AssignmentCompletionRecord | None


async def _read_recovery_evidence(
    reader: AuthoritativeTraceReader,
    task_id: str,
) -> _RecoveryEvidence:
    """Read bounded recovery history through the accepted count/set discipline.

    Required order per touched task: ``SCARD`` pre-check through the
    foundation count seam, fail closed before ``SMEMBERS`` when the
    count exceeds ``MAX_RECOVERY_TRACE_DECISIONS``, exact member-count
    comparison after ``SMEMBERS``, per-member validation before key
    construction, then bounded per-record reads with per-record and
    aggregate canonical-byte safeguards. Canonical ``to_json`` bytes
    are the established deterministic byte-count path; Python object
    memory is never estimated. No truncation, pagination, scan, or
    lifecycle write limit is involved.
    """
    count = await reader.get_recovery_decision_count(task_id)
    if type(count) is bool or not isinstance(count, int) or count < 0:
        raise _fail(
            f"Corrupt recovery-index count for task '{task_id}'"
        )
    if count > MAX_RECOVERY_TRACE_DECISIONS:
        raise _fail(
            f"Recovery history for task '{task_id}' exceeds the bounded "
            f"trace-read limit of {MAX_RECOVERY_TRACE_DECISIONS} decisions"
        )
    member_ids = await reader.get_recovery_decision_ids(task_id)
    if tuple(member_ids) != tuple(sorted(member_ids)):
        raise _fail(
            f"Recovery-index membership for task '{task_id}' is not in "
            "canonical sorted order"
        )
    if len(member_ids) != count:
        raise _fail(
            f"Recovery-index membership for task '{task_id}' changed "
            f"between SCARD ({count}) and SMEMBERS ({len(member_ids)})"
        )
    records: list[RecoveryDecisionRecord] = []
    total_bytes = 0
    seen_epochs: set[int] = set()
    for member_id in member_ids:
        record = await reader.get_recovery_decision(task_id, member_id)
        if record is None:
            raise _fail(
                f"Recovery-index member '{member_id}' for task '{task_id}' "
                "names a missing decision record"
            )
        raw = record.to_json().encode("utf-8")
        if len(raw) > MAX_RECOVERY_DECISION_RECORD_BYTES:
            raise _fail(
                f"Recovery decision '{member_id}' for task '{task_id}' "
                "exceeds the per-record byte bound"
            )
        total_bytes += len(raw)
        if total_bytes > MAX_RECOVERY_TRACE_BYTES:
            raise _fail(
                f"Recovery history for task '{task_id}' exceeds the "
                "aggregate trace-read byte bound"
            )
        if record.recovery_decision_id != member_id:
            raise _fail(
                f"Recovery-index member '{member_id}' for task '{task_id}' "
                "does not match its decision record identity"
            )
        if record.task_id != task_id:
            raise _fail(
                f"Recovery decision '{member_id}' is not bound to task "
                f"'{task_id}'"
            )
        expected_fingerprint = compute_recovery_decision_fingerprint(
            task_id=record.task_id,
            expired_claim_id=record.expired_claim_id,
            expired_assignment_id=record.expired_assignment_id,
            expired_fencing_epoch=record.expired_fencing_epoch,
            disposition=record.disposition,
        )
        if record.semantic_fingerprint != expected_fingerprint:
            raise _fail(
                f"Recovery decision '{member_id}' for task '{task_id}' "
                "fails semantic fingerprint cross-validation"
            )
        try:
            normalized = normalize_canonical_utc_timestamp(record.resolved_at)
        except (ValueError, TypeError) as exc:
            raise _fail(
                f"Recovery decision '{member_id}' for task '{task_id}' "
                f"carries a non-canonical resolved_at: {exc}"
            ) from exc
        if normalized != record.resolved_at:
            raise _fail(
                f"Recovery decision '{member_id}' for task '{task_id}' "
                "carries a non-normalized resolved_at"
            )
        if record.expired_fencing_epoch in seen_epochs:
            raise _fail(
                f"Duplicate expired_fencing_epoch "
                f"{record.expired_fencing_epoch} in recovery history for "
                f"task '{task_id}'"
            )
        seen_epochs.add(record.expired_fencing_epoch)
        records.append(record)
    records.sort(
        key=lambda item: (
            item.expired_fencing_epoch,
            item.resolved_at,
            item.recovery_decision_id,
        )
    )
    return _RecoveryEvidence(
        count=count,
        member_ids=tuple(member_ids),
        records=tuple(records),
        total_bytes=total_bytes,
    )


async def _read_task_snapshot(
    reader: AuthoritativeTraceReader,
    completion_store: TurnCompletionStore,
    task_id: str,
    root_task_id: str,
) -> _TaskSnapshot:
    """Read the complete first-read evidence snapshot for one traced task."""
    lineage = await reader.get_lineage(task_id)
    if lineage is None:
        raise _fail(f"Lineage missing for traced task '{task_id}'")
    if lineage.task_id != task_id:
        raise _fail(
            f"Lineage for task '{task_id}' is bound to '{lineage.task_id}'"
        )
    status = await reader.get_stored_status(task_id)
    if status is None or not isinstance(status, str) or not status:
        raise _fail(f"Stored status missing for traced task '{task_id}'")
    claim = await reader.get_active_claim(task_id)
    if claim is not None and claim.task_id != task_id:
        raise _fail(
            f"Active claim for task '{task_id}' is bound to '{claim.task_id}'"
        )
    fence = await reader.get_optional_fence(task_id)
    routing = await reader.get_typed_routing(task_id)
    if routing is not None and routing.task_id != task_id:
        raise _fail(
            f"Routing record for task '{task_id}' is bound to "
            f"'{routing.task_id}'"
        )
    latest = await reader.get_latest_continuation_version(task_id)
    continuation_v1 = await reader.get_continuation(task_id, 1)
    if continuation_v1 is not None and not isinstance(
        continuation_v1, TaskContinuation
    ):
        raise _fail(
            f"Continuation version 1 for task '{task_id}' is not a "
            f"TaskContinuation (got {type(continuation_v1).__name__})"
        )
    continuation_v2 = await reader.get_continuation(task_id, 2)
    if continuation_v2 is not None and not isinstance(
        continuation_v2, TaskContinuationV2
    ):
        raise _fail(
            f"Continuation version 2 for task '{task_id}' is not a "
            f"TaskContinuationV2 (got {type(continuation_v2).__name__})"
        )
    child_membership = tuple(await reader.get_children(task_id))
    consumed_grants = tuple(await reader.get_consumed_grants(task_id))
    delegation_decisions = tuple(await reader.get_delegation_decisions(task_id))
    consumed_waves = tuple(await reader.get_consumed_waves(task_id))

    grants: list[_GrantBinding] = []
    for grant_id in consumed_grants:
        grant = await reader.get_authority_grant(root_task_id, grant_id)
        if grant is None:
            raise _fail(
                f"Consumed grant '{grant_id}' for task '{task_id}' has no "
                "authority-grant record"
            )
        if grant.root_task_id != root_task_id:
            raise _fail(
                f"Authority grant '{grant_id}' is bound to root "
                f"'{grant.root_task_id}', not '{root_task_id}'"
            )
        if grant.grant_id != grant_id:
            raise _fail(
                f"Authority-grant identity '{grant.grant_id}' does not match "
                f"consumed-grant member '{grant_id}'"
            )
        grants.append(_GrantBinding(grant_id=grant_id, grant=grant))

    yields: list[_YieldBinding] = []
    for binding in grants:
        issued = binding.grant.issued_to_assignment_id
        record = await reader.get_assignment_yield(
            task_id,
            issued,
            expected_grant_version=binding.grant.version,
        )
        if record is None:
            raise _fail(
                f"Consumed grant '{binding.grant_id}' for task '{task_id}' "
                f"has no assignment-yield record for assignment '{issued}'"
            )
        if record.parent_task_id != task_id or record.assignment_id != issued:
            raise _fail(
                f"Assignment-yield record for task '{task_id}' is not bound "
                "to its consumed grant"
            )
        yields.append(_YieldBinding(assignment_id=issued, record=record))

    proposals_v1: list[DelegationProposalRecord] = []
    proposals_wave: list[DelegationWaveProposalRecord] = []
    for binding in yields:
        record = binding.record
        if isinstance(record, AssignmentYieldRecord):
            proposal = await reader.get_delegation_proposal(
                task_id, record.proposal_id
            )
            if proposal is None:
                raise _fail(
                    f"Assignment yield for task '{task_id}' names missing "
                    f"delegation proposal '{record.proposal_id}'"
                )
            proposals_v1.append(proposal)
        elif isinstance(record, WaveYieldRecord):
            proposal = await reader.get_delegation_wave_proposal(
                task_id, record.proposal_id
            )
            if proposal is None:
                raise _fail(
                    f"Wave yield for task '{task_id}' names missing wave "
                    f"proposal '{record.proposal_id}'"
                )
            proposals_wave.append(proposal)
        else:
            raise _fail(
                f"Assignment-yield record for task '{task_id}' has an "
                f"unsupported type {type(record).__name__}"
            )

    wave_ids = {
        proposal.wave_id
        for proposal in proposals_wave
    } | {
        binding.record.wave_id
        for binding in yields
        if isinstance(binding.record, WaveYieldRecord)
    }
    if continuation_v2 is not None:
        wave_ids.add(continuation_v2.wave_id)
    if len(wave_ids) > 1:
        raise _fail(
            f"Multiple wave identities {sorted(wave_ids)} for task '{task_id}'"
        )
    accepted_wave: AcceptedDelegationWave | None = None
    resolved_wave: ResolvedDelegationWave | None = None
    cancellations: list[_CancellationEvidence] = []
    if wave_ids:
        (wave_id,) = tuple(wave_ids)
        accepted_wave = await reader.get_accepted_delegation_wave(
            task_id, wave_id
        )
        if accepted_wave is None:
            raise _fail(
                f"Wave '{wave_id}' for task '{task_id}' has delegation "
                "evidence but no accepted wave"
            )
        resolved_wave = await reader.get_resolved_delegation_wave(
            task_id, wave_id
        )
        reference = await reader.get_cancellation_reference(task_id, wave_id)
        cancellation_record: WaveCancellationRecord | None = None
        if reference is not None:
            cancellation_record = await reader.get_wave_cancellation_record(
                task_id, reference
            )
            if cancellation_record is None:
                raise _fail(
                    f"Cancellation reference '{reference}' for task "
                    f"'{task_id}' names a missing cancellation record"
                )
        cancellations.append(
            _CancellationEvidence(
                wave_id=wave_id,
                reference=reference,
                record=cancellation_record,
            )
        )

    expiry = await reader.get_claim_expiry(task_id)
    if expiry is not None and expiry.task_id != task_id:
        raise _fail(
            f"Claim-expiry record for task '{task_id}' is bound to "
            f"'{expiry.task_id}'"
        )
    recovery = await _read_recovery_evidence(reader, task_id)

    outcome = await completion_store.get_terminal_outcome(task_id)
    if outcome is not None and outcome.task_id != task_id:
        raise _fail(
            f"Terminal outcome for task '{task_id}' is bound to "
            f"'{outcome.task_id}'"
        )
    completion_record: CompletionRecord | None = None
    assignment_completion: AssignmentCompletionRecord | None = None
    if outcome is not None:
        completion_record = await completion_store.get_completion_record(
            task_id, outcome.completion_command_id
        )
        assignment_completion = await completion_store.get_assignment_completion(
            task_id, outcome.assignment_id
        )

    return _TaskSnapshot(
        task_id=task_id,
        lineage=lineage,
        status=status,
        claim=claim,
        fence=fence,
        routing=routing,
        latest_continuation=latest,
        continuation_v1=continuation_v1
        if isinstance(continuation_v1, TaskContinuation)
        else None,
        continuation_v2=continuation_v2
        if isinstance(continuation_v2, TaskContinuationV2)
        else None,
        child_membership=child_membership,
        consumed_grants=consumed_grants,
        delegation_decisions=delegation_decisions,
        consumed_waves=consumed_waves,
        grants=tuple(grants),
        yields=tuple(yields),
        proposals_v1=tuple(proposals_v1),
        proposals_wave=tuple(proposals_wave),
        accepted_wave=accepted_wave,
        resolved_wave=resolved_wave,
        cancellations=tuple(cancellations),
        expiry=expiry,
        recovery=recovery,
        outcome=outcome,
        completion_record=completion_record,
        assignment_completion=assignment_completion,
    )


def _validate_claim_and_fence(snapshot: _TaskSnapshot) -> None:
    """Validate active-claim consistency against status, fence, and outcome."""
    task_id = snapshot.task_id
    claim = snapshot.claim
    if claim is None:
        return
    if snapshot.status in _OUTCOME_STATUSES | _OUTCOMELESS_TERMINAL_STATUSES:
        raise _fail(
            f"Active claim present for terminal task '{task_id}' with "
            f"status '{snapshot.status}'"
        )
    if snapshot.status == "recovery_required":
        raise _fail(
            f"Active claim present for task '{task_id}' in "
            "'recovery_required' (claim retirement is atomic with expiry)"
        )
    if snapshot.fence is None:
        raise _fail(
            f"Active claim present for task '{task_id}' with no durable fence"
        )
    if snapshot.fence != claim.fencing_epoch:
        raise _fail(
            f"Active-claim fencing epoch {claim.fencing_epoch} disagrees "
            f"with durable fence {snapshot.fence} for task '{task_id}'"
        )
    if snapshot.outcome is not None:
        raise _fail(
            f"Active claim coexists with canonical terminal outcome for "
            f"task '{task_id}'"
        )


def _validate_completion_linkage(snapshot: _TaskSnapshot) -> None:
    """Validate outcome, completion-record, and assignment-completion binding."""
    task_id = snapshot.task_id
    outcome = snapshot.outcome
    if outcome is None:
        if snapshot.status in _OUTCOME_STATUSES:
            raise _fail(
                f"Terminal status '{snapshot.status}' for task '{task_id}' "
                "has no canonical terminal outcome"
            )
        if snapshot.completion_record is not None:
            raise _fail(
                f"Completion record present for task '{task_id}' with no "
                "canonical terminal outcome"
            )
        if snapshot.assignment_completion is not None:
            raise _fail(
                f"Assignment-completion record present for task '{task_id}' "
                "with no canonical terminal outcome"
            )
        return
    if snapshot.status != outcome.terminal_status:
        raise _fail(
            f"Stored status '{snapshot.status}' for task '{task_id}' does "
            f"not match terminal outcome status "
            f"'{outcome.terminal_status}'"
        )
    if outcome.terminal_status not in _OUTCOME_STATUSES:
        raise _fail(
            f"Terminal outcome for task '{task_id}' carries unexpected "
            f"status '{outcome.terminal_status}'"
        )
    record = snapshot.completion_record
    if record is None:
        if outcome.terminal_status != "claim_timed_out":
            raise _fail(
                f"Completion record missing for terminal task '{task_id}' "
                f"with status '{outcome.terminal_status}'"
            )
    else:
        if (
            record.task_id != task_id
            or record.assignment_id != outcome.assignment_id
            or record.completion_command_id != outcome.completion_command_id
            or record.outcome_id != outcome.outcome_id
        ):
            raise _fail(
                f"Completion record for task '{task_id}' is inconsistent "
                "with its canonical terminal outcome"
            )
    assignment_completion = snapshot.assignment_completion
    if assignment_completion is None:
        if outcome.terminal_status != "claim_timed_out":
            raise _fail(
                f"Assignment-completion record missing for terminal task "
                f"'{task_id}' with status '{outcome.terminal_status}'"
            )
    else:
        if (
            assignment_completion.task_id != task_id
            or assignment_completion.assignment_id != outcome.assignment_id
            or assignment_completion.outcome_id != outcome.outcome_id
            or assignment_completion.completion_command_id
            != outcome.completion_command_id
            or assignment_completion.execution_kind != outcome.execution_kind
            or assignment_completion.continuation_version
            != outcome.continuation_version
        ):
            raise _fail(
                f"Assignment-completion record for task '{task_id}' is "
                "inconsistent with its canonical terminal outcome"
            )
        if snapshot.fence is None:
            raise _fail(
                f"Assignment-completion record present for task '{task_id}' "
                "with no durable fence"
            )
        if assignment_completion.fencing_epoch != snapshot.fence:
            raise _fail(
                f"Assignment-completion fencing epoch "
                f"{assignment_completion.fencing_epoch} disagrees with "
                f"durable fence {snapshot.fence} for task '{task_id}'"
            )


def _validate_recovery_linkage(snapshot: _TaskSnapshot) -> None:
    """Validate expiry/recovery lifecycle semantics (ADR-0014 section 10)."""
    task_id = snapshot.task_id
    expiry = snapshot.expiry
    records = snapshot.recovery.records
    if expiry is not None and snapshot.fence is None:
        raise _fail(
            f"Claim-expiry record present for task '{task_id}' with no "
            "durable fence"
        )
    if expiry is None:
        return
    matching = [
        record
        for record in records
        if (
            record.expired_claim_id == expiry.claim_id
            and record.expired_assignment_id == expiry.assignment_id
            and record.expired_fencing_epoch == expiry.expired_fencing_epoch
        )
    ]
    if snapshot.status == "recovery_required":
        if matching:
            raise _fail(
                f"Task '{task_id}' remains 'recovery_required' although its "
                "current expiry cycle already has an indexed recovery "
                "decision"
            )
        # Current unresolved recovery: legitimately in progress. On the
        # first cycle the recovery index may be absent/empty.
        return
    if snapshot.status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
        # Residual closed child: consume accepted ADR-0011/ADR-0012 state
        # as authoritative; a retained expiry without a recovery decision
        # for that cycle is not corruption.
        return
    if not matching:
        raise _fail(
            f"Task '{task_id}' with status '{snapshot.status}' retains "
            "claim-expiry evidence with no matching indexed recovery "
            "decision"
        )


def _validate_non_delegating(snapshot: _TaskSnapshot) -> None:
    """Verify wholesale absence for a task with no delegation evidence."""
    task_id = snapshot.task_id
    if (
        snapshot.consumed_grants
        or snapshot.consumed_waves
        or snapshot.delegation_decisions
        or snapshot.grants
        or snapshot.yields
        or snapshot.proposals_v1
        or snapshot.proposals_wave
    ):
        raise _fail(
            f"Task '{task_id}' carries partial delegation evidence without "
            "a complete bounded chain"
        )
    if (
        snapshot.latest_continuation is not None
        or snapshot.continuation_v1 is not None
        or snapshot.continuation_v2 is not None
        or snapshot.accepted_wave is not None
        or snapshot.resolved_wave is not None
        or snapshot.cancellations
    ):
        raise _fail(
            f"Task '{task_id}' carries continuation or wave evidence "
            "without a complete bounded delegation chain"
        )


def _validate_v1_chain(snapshot: _TaskSnapshot, child_ids: set[str]) -> None:
    """Validate the bounded v1 grant-to-yield-to-proposal discovery chain."""
    task_id = snapshot.task_id
    if len(snapshot.grants) != 1 or len(snapshot.yields) != 1:
        raise _fail(
            f"Task '{task_id}' carries partial v1 delegation evidence "
            "without exactly one grant and yield"
        )
    if (
        len(snapshot.consumed_grants) != 1
        or len(snapshot.delegation_decisions) != 1
        or tuple(snapshot.consumed_waves) != ("1",)
    ):
        raise _fail(
            f"Task '{task_id}' delegation membership is not the complete "
            "bounded single-delegation set"
        )
    binding = snapshot.grants[0]
    if not isinstance(binding.grant, DelegationGrant):
        raise _fail(
            f"Single-delegation grant for task '{task_id}' is not a v1 "
            "authority grant"
        )
    if len(snapshot.proposals_v1) != 1 or snapshot.proposals_wave:
        raise _fail(
            f"Task '{task_id}' carries partial v1 proposal evidence"
        )
    yield_binding = snapshot.yields[0]
    record = yield_binding.record
    if not isinstance(record, AssignmentYieldRecord):
        raise _fail(
            f"Single-delegation yield for task '{task_id}' is not a v1 "
            "assignment-yield record"
        )
    proposal = snapshot.proposals_v1[0]
    if proposal.parent_task_id != task_id:
        raise _fail(
            f"Delegation proposal '{proposal.proposal_id}' is not bound to "
            f"parent task '{task_id}'"
        )
    if (
        proposal.proposal_id != record.proposal_id
        or proposal.assignment_id != record.assignment_id
        or proposal.assignment_id != binding.grant.issued_to_assignment_id
        or proposal.delegation_grant_id != binding.grant_id
        or proposal.child_task_id != record.child_task_id
        or proposal.delegation_decision_id != record.delegation_decision_id
    ):
        raise _fail(
            f"Single-delegation chain for task '{task_id}' disagrees "
            "across grant, yield, and proposal identifiers"
        )
    if proposal.delegation_decision_id != snapshot.delegation_decisions[0]:
        raise _fail(
            f"Delegation proposal for task '{task_id}' is absent from the "
            "complete delegation-decision set"
        )
    if proposal.continuation_version != 1:
        raise _fail(
            f"Delegation proposal for task '{task_id}' is not bound to "
            "continuation version 1"
        )
    if set(child_ids) != {proposal.child_task_id}:
        raise _fail(
            f"Delegated child for task '{task_id}' disagrees with "
            "authoritative child membership"
        )
    if snapshot.latest_continuation != 1 or snapshot.continuation_v2 is not None:
        raise _fail(
            f"Continuation-latest pointer for task '{task_id}' is "
            "inconsistent with single delegation"
        )
    continuation = snapshot.continuation_v1
    if continuation is None:
        raise _fail(
            f"Continuation version 1 missing for delegating task '{task_id}'"
        )
    if (
        continuation.parent_task_id != task_id
        or continuation.child_task_id != proposal.child_task_id
    ):
        raise _fail(
            f"Continuation version 1 for task '{task_id}' is inconsistent "
            "with the accepted delegation"
        )
    if snapshot.accepted_wave is not None or snapshot.resolved_wave is not None:
        raise _fail(
            f"Single-delegation task '{task_id}' unexpectedly carries wave "
            "records"
        )
    if snapshot.cancellations:
        raise _fail(
            f"Single-delegation task '{task_id}' unexpectedly carries "
            "cancellation evidence"
        )
    if snapshot.status == "claim_timed_out":
        raise _fail(
            f"Pre-assignment timeout task '{task_id}' unexpectedly carries "
            "delegation evidence"
        )
    if snapshot.status in ("pending", "pending_dispatch"):
        raise _fail(
            f"Task '{task_id}' carries a complete delegation chain while "
            f"still '{snapshot.status}'"
        )
    if snapshot.status not in (
        "waiting_for_children",
        "resumable",
        "working",
        "recovery_required",
        "completed",
        "failed",
    ):
        # Acceptance retires the delegating claim atomically and moves the
        # parent to waiting_for_children. A terminal child outcome (including
        # claim_timed_out) makes the parent resumable per ADR-0007; the
        # resumable parent may then be claimed for its resumed continuation
        # (working with continuation version 1 and a matching fence), and an
        # expired resumed claim moves it to recovery_required while the
        # immutable v1 chain remains. Terminal completed/failed parents
        # retain the chain as historical evidence. All other statuses
        # (pending, pending_dispatch, claim_timed_out, cancelled,
        # dispatch_failed, and child-only residual dispositions) cannot
        # validly carry the v1 chain.
        raise _fail(
            f"Task '{task_id}' carries a single delegation while in "
            f"status '{snapshot.status}'"
        )


def _validate_v2_chain(snapshot: _TaskSnapshot, child_ids: set[str]) -> None:
    """Validate the bounded wave grant-to-yield-to-proposal discovery chain."""
    task_id = snapshot.task_id
    if len(snapshot.grants) != 1 or len(snapshot.yields) != 1:
        raise _fail(
            f"Task '{task_id}' carries partial wave delegation evidence "
            "without exactly one grant and yield"
        )
    if (
        len(snapshot.consumed_grants) != 1
        or len(snapshot.delegation_decisions) != 1
        or tuple(snapshot.consumed_waves) != ("1",)
    ):
        raise _fail(
            f"Task '{task_id}' delegation membership is not the complete "
            "bounded single-wave set"
        )
    binding = snapshot.grants[0]
    if not isinstance(binding.grant, DelegationGrantV2):
        raise _fail(
            f"Wave delegation grant for task '{task_id}' is not a v2 "
            "authority grant"
        )
    if len(snapshot.proposals_wave) != 1 or snapshot.proposals_v1:
        raise _fail(f"Task '{task_id}' carries partial wave proposal evidence")
    yield_binding = snapshot.yields[0]
    record = yield_binding.record
    if not isinstance(record, WaveYieldRecord):
        raise _fail(
            f"Wave delegation yield for task '{task_id}' is not a v2 wave "
            "yield record"
        )
    proposal = snapshot.proposals_wave[0]
    if proposal.parent_task_id != task_id:
        raise _fail(
            f"Wave proposal '{proposal.proposal_id}' is not bound to parent "
            f"task '{task_id}'"
        )
    if (
        proposal.proposal_id != record.proposal_id
        or proposal.assignment_id != record.assignment_id
        or proposal.assignment_id != binding.grant.issued_to_assignment_id
        or proposal.delegation_grant_id != binding.grant_id
        or proposal.delegation_decision_id != record.delegation_decision_id
        or set(proposal.required_child_task_ids)
        != set(record.required_child_task_ids)
    ):
        raise _fail(
            f"Wave delegation chain for task '{task_id}' disagrees across "
            "grant, yield, and proposal identifiers"
        )
    if proposal.delegation_decision_id != snapshot.delegation_decisions[0]:
        raise _fail(
            f"Wave proposal for task '{task_id}' is absent from the "
            "complete delegation-decision set"
        )
    if proposal.continuation_version != 2:
        raise _fail(
            f"Wave proposal for task '{task_id}' is not bound to "
            "continuation version 2"
        )
    if set(child_ids) != set(proposal.required_child_task_ids):
        raise _fail(
            f"Wave children for task '{task_id}' disagree with authoritative "
            "child membership"
        )
    if snapshot.latest_continuation != 2 or snapshot.continuation_v1 is not None:
        raise _fail(
            f"Continuation-latest pointer for task '{task_id}' is "
            "inconsistent with wave delegation"
        )
    continuation = snapshot.continuation_v2
    if continuation is None:
        raise _fail(
            f"Continuation version 2 missing for delegating task '{task_id}'"
        )
    if (
        continuation.parent_task_id != task_id
        or set(continuation.required_child_task_ids)
        != set(proposal.required_child_task_ids)
    ):
        raise _fail(
            f"Continuation version 2 for task '{task_id}' is inconsistent "
            "with the accepted wave"
        )
    accepted = snapshot.accepted_wave
    if accepted is None:
        raise _fail(
            f"Accepted wave missing for delegating task '{task_id}'"
        )
    if (
        accepted.parent_task_id != task_id
        or accepted.wave_id != continuation.wave_id
        or set(accepted.required_child_task_ids)
        != set(proposal.required_child_task_ids)
        or accepted.state != "unresolved"
    ):
        raise _fail(
            f"Accepted wave for task '{task_id}' is inconsistent with the "
            "delegation chain"
        )
    resolved = snapshot.resolved_wave
    if resolved is not None:
        if (
            resolved.parent_task_id != task_id
            or resolved.wave_id != continuation.wave_id
            or set(resolved.required_child_task_ids)
            != set(accepted.required_child_task_ids)
        ):
            raise _fail(
                f"Resolved wave for task '{task_id}' is inconsistent with "
                "the accepted wave"
            )
        if resolved.resolution == "CANCELLED":
            if continuation.state != CONTINUATION_V2_STATE_CLOSED:
                raise _fail(
                    f"Continuation for CANCELLED wave on task '{task_id}' "
                    f"is not closed (got '{continuation.state}')"
                )
            if continuation.wave_resolution is not None:
                raise _fail(
                    f"Closed continuation for CANCELLED wave on task "
                    f"'{task_id}' unexpectedly carries a wave resolution"
                )
        else:
            if continuation.state != CONTINUATION_V2_STATE_RELEASED:
                raise _fail(
                    f"Continuation for resolved wave on task '{task_id}' "
                    f"is not released (got '{continuation.state}')"
                )
            if continuation.wave_resolution != resolved.resolution:
                raise _fail(
                    f"Continuation wave resolution for task '{task_id}' "
                    "disagrees with the resolved wave"
                )
    else:
        if continuation.state != CONTINUATION_V2_STATE_ACTIVE:
            raise _fail(
                f"Continuation for unresolved wave on task '{task_id}' is "
                f"not active (got '{continuation.state}')"
            )
        if continuation.wave_resolution is not None:
            raise _fail(
                f"Active continuation for unresolved wave on task "
                f"'{task_id}' unexpectedly carries a wave resolution"
            )
        if snapshot.status != "waiting_for_children":
            raise _fail(
                f"Task '{task_id}' has an unresolved wave while in status "
                f"'{snapshot.status}'"
            )
    if snapshot.status == "claim_timed_out":
        raise _fail(
            f"Pre-assignment timeout task '{task_id}' unexpectedly carries "
            "delegation evidence"
        )
    if snapshot.status == "dispatch_failed":
        # Registration-time dispatch failure precedes any delegation: the
        # writer never accepts a wave after it. A root dispatch_failed
        # status coexisting with a v2 grant/yield/proposal chain is corrupt.
        # Child-side dispatch_failed entries inside an accepted resolved
        # wave remain valid barrier evidence and are validated separately
        # in _validate_wave_entries.
        raise _fail(
            f"Dispatch-failed task '{task_id}' unexpectedly carries a wave "
            "delegation chain"
        )
    if snapshot.status in ("pending", "pending_dispatch"):
        raise _fail(
            f"Task '{task_id}' carries a complete wave delegation chain "
            f"while still '{snapshot.status}'"
        )
    if (
        snapshot.status == "working"
        and resolved is None
        and snapshot.continuation_v2 is not None
    ):
        # A working parent with an accepted but unresolved wave never
        # legitimately occurs (resumed continuation claims require a
        # resolved wave first).
        raise _fail(
            f"Task '{task_id}' is 'working' with an accepted but "
            "unresolved wave"
        )


def _validate_cancellation(snapshot: _TaskSnapshot) -> None:
    """Validate the deterministic cancellation reference and record.

    Rules: unresolved/open waves carry no reference; non-CANCELLED
    resolutions carry no reference; CANCELLED waves carry a present,
    validated reference bound to a matching cancellation record. The
    reference and record are validation-only and never projected.

    Converse status invariant: a task whose stored status is
    ``cancelled`` must carry a resolved wave whose resolution is
    ``CANCELLED``. Cancellation is platform-written only through the
    wave-cancellation path, so a cancelled status with no resolved
    wave, or with a SATISFIED/TIMED_OUT/UNSATISFIABLE resolution, is
    corrupt even when the forward-direction checks would otherwise
    pass.
    """
    task_id = snapshot.task_id
    if snapshot.status == "cancelled":
        if snapshot.resolved_wave is None:
            raise _fail(
                f"Cancelled task '{task_id}' has no resolved wave"
            )
        if snapshot.resolved_wave.resolution != "CANCELLED":
            raise _fail(
                f"Cancelled task '{task_id}' carries resolved wave "
                f"'{snapshot.resolved_wave.wave_id}' with resolution "
                f"'{snapshot.resolved_wave.resolution}', not 'CANCELLED'"
            )
    evidence_by_wave = {item.wave_id: item for item in snapshot.cancellations}
    if snapshot.resolved_wave is None:
        for item in snapshot.cancellations:
            if item.reference is not None:
                raise _fail(
                    f"Unresolved wave '{item.wave_id}' for task '{task_id}' "
                    "unexpectedly carries a cancellation reference"
                )
        return
    resolved = snapshot.resolved_wave
    item = evidence_by_wave.get(resolved.wave_id)
    if item is None:
        raise _fail(
            f"Resolved wave '{resolved.wave_id}' for task '{task_id}' has "
            "no cancellation evidence"
        )
    if resolved.resolution == "CANCELLED":
        if item.reference is None:
            # Missing reference on legacy CANCELLED state fails closed;
            # replay never silently backfills it.
            raise _fail(
                f"CANCELLED wave '{resolved.wave_id}' for task '{task_id}' "
                "has no cancellation reference"
            )
        record = item.record
        if record is None:
            raise _fail(
                f"Cancellation reference '{item.reference}' for task "
                f"'{task_id}' names a missing cancellation record"
            )
        if (
            record.cancellation_decision_id != item.reference
            or record.parent_task_id != task_id
            or record.wave_id != resolved.wave_id
            or record.resolution != "CANCELLED"
            or resolved.resolution != "CANCELLED"
        ):
            raise _fail(
                f"Cancellation record for task '{task_id}' disagrees with "
                "its reference and resolved wave"
            )
        if (
            record.prior_parent_status != "waiting_for_children"
            or record.terminal_parent_status != "cancelled"
        ):
            raise _fail(
                f"Cancellation record for task '{task_id}' carries "
                "unexpected parent-status transitions"
            )
        if snapshot.status != "cancelled":
            raise _fail(
                f"CANCELLED wave for task '{task_id}' disagrees with "
                f"parent status '{snapshot.status}'"
            )
        if snapshot.continuation_v2 is None:
            raise _fail(
                f"CANCELLED wave for task '{task_id}' has no closed "
                "continuation evidence"
            )
        if (
            snapshot.continuation_v2.wave_id != resolved.wave_id
            or snapshot.continuation_v2.state != CONTINUATION_V2_STATE_CLOSED
        ):
            raise _fail(
                f"Closed continuation for CANCELLED wave on task "
                f"'{task_id}' is not bound to the wave"
            )
        if snapshot.outcome is not None:
            raise _fail(
                f"Cancelled task '{task_id}' unexpectedly carries a "
                "canonical terminal outcome"
            )
    else:
        if item.reference is not None:
            raise _fail(
                f"Non-CANCELLED resolution '{resolved.resolution}' for task "
                f"'{task_id}' unexpectedly carries a cancellation reference"
            )
        if item.record is not None:
            raise _fail(
                f"Non-CANCELLED resolution '{resolved.resolution}' for task "
                f"'{task_id}' unexpectedly carries a cancellation record"
            )


def _validate_root_assembly(
    root: _TaskSnapshot,
    children: tuple[_TaskSnapshot, ...],
) -> None:
    """Validate root/child linkage and per-child terminal configurations."""
    root_id = root.task_id
    if root.status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
        raise _fail(
            f"Root task '{root_id}' unexpectedly carries residual member "
            "status"
        )
    if len(root.child_membership) != len(set(root.child_membership)):
        raise _fail(
            f"Duplicate child membership for root task '{root_id}'"
        )
    if root_id in root.child_membership:
        raise _fail(
            f"Root task '{root_id}' lists itself as its own child"
        )
    seen = {child.task_id for child in children}
    if set(root.child_membership) != seen:
        raise _fail(
            f"Child lineage for root task '{root_id}' disagrees with "
            "authoritative child membership"
        )
    for child in children:
        if child.task_id == root_id:
            raise _fail(
                f"Root task '{root_id}' lists itself as its own child"
            )
        if (
            child.lineage.root_task_id != root_id
            or child.lineage.parent_task_id != root_id
        ):
            raise _fail(
                f"Child lineage for '{child.task_id}' is not bound to root "
                f"task '{root_id}'"
            )
        if child.status == "cancelled":
            raise _fail(
                f"Child task '{child.task_id}' unexpectedly carries "
                "cancelled status"
            )
        if child.child_membership:
            # Depth-1 policy: a listed child with its own children means a
            # deeper delegation depth was exercised. Only the membership
            # list is read; no grandchild record is ever touched.
            raise _fail(
                f"Child task '{child.task_id}' carries deeper delegation "
                f"membership {sorted(child.child_membership)} beyond depth 1"
            )

    has_v1 = bool(root.proposals_v1)
    has_v2 = bool(root.proposals_wave)
    if has_v1 and has_v2:
        raise _fail(
            f"Root task '{root_id}' carries both single-delegation and "
            "wave delegation evidence"
        )
    if has_v1 or has_v2:
        if not children:
            raise _fail(
                f"Root task '{root_id}' carries delegation evidence with "
                "no children"
            )
        if has_v1:
            _validate_v1_chain(root, set(root.child_membership))
        else:
            _validate_v2_chain(root, set(root.child_membership))
    else:
        _validate_non_delegating(root)
        if children:
            raise _fail(
                f"Root task '{root_id}' lists children "
                f"{sorted(root.child_membership)} with no delegation "
                "evidence"
            )
    for child in children:
        _validate_non_delegating(child)
    _validate_wave_entries(root, children)


def _validate_wave_entries(
    root: _TaskSnapshot,
    children: tuple[_TaskSnapshot, ...],
) -> None:
    """Cross-check resolved-wave child entries against live child state.

    Consumes authoritative barrier/aggregation state without redefining
    it: terminal entries must agree with live status and canonical
    outcomes, residual entries must carry the canonical residual
    disposition with no outcome, and dispatch-failed entries must carry
    their authoritative outcome reference with no TerminalOutcome.
    """
    resolved = root.resolved_wave
    if resolved is None:
        for child in children:
            if child.status in (
                RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
                "dispatch_failed",
            ):
                raise _fail(
                    f"Child task '{child.task_id}' carries wave-derived "
                    f"status '{child.status}' with no resolved wave on "
                    f"root '{root.task_id}'"
                )
        return
    entries = resolved.child_outcomes or {}
    if set(entries) != {child.task_id for child in children}:
        raise _fail(
            f"Resolved-wave membership for root '{root.task_id}' "
            "disagrees with authoritative child membership"
        )
    for child in children:
        entry = entries.get(child.task_id)
        if not isinstance(entry, Mapping):
            raise _fail(
                f"Resolved-wave entry for child '{child.task_id}' is not "
                "an authoritative outcome binding"
            )
        entry_status = entry.get("status")
        entry_outcome_id = entry.get("outcome_id")
        if entry_status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
            if entry_outcome_id is not None:
                raise _fail(
                    f"Residual wave entry for child '{child.task_id}' "
                    "unexpectedly carries an outcome reference"
                )
            if child.status != RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
                raise _fail(
                    f"Residual wave entry for child '{child.task_id}' "
                    f"disagrees with live status '{child.status}'"
                )
            if child.outcome is not None:
                raise _fail(
                    f"Residual child '{child.task_id}' unexpectedly "
                    "carries a canonical terminal outcome"
                )
            continue
        if entry_status == "dispatch_failed":
            if not entry_outcome_id:
                raise _fail(
                    f"Dispatch-failed wave entry for child "
                    f"'{child.task_id}' carries no authoritative outcome "
                    "reference"
                )
            if child.status != "dispatch_failed":
                raise _fail(
                    f"Dispatch-failed wave entry for child "
                    f"'{child.task_id}' disagrees with live status "
                    f"'{child.status}'"
                )
            if child.outcome is not None:
                raise _fail(
                    f"Dispatch-failed child '{child.task_id}' "
                    "unexpectedly carries a canonical terminal outcome"
                )
            continue
        if child.outcome is None:
            raise _fail(
                f"Terminal wave entry for child '{child.task_id}' has no "
                "canonical terminal outcome"
            )
        if (
            child.status != entry_status
            or child.outcome.terminal_status != entry_status
            or child.outcome.outcome_id != entry_outcome_id
        ):
            raise _fail(
                f"Resolved-wave entry for child '{child.task_id}' "
                "disagrees with live lifecycle and outcome state"
            )


def _is_terminally_configured(
    snapshot: _TaskSnapshot,
    *,
    is_root: bool,
) -> bool:
    """Decide whether one task reached a canonical terminal configuration."""
    status = snapshot.status
    if status in ("pending_dispatch", "pending", "working", "recovery_required"):
        return False
    if status == "waiting_for_children":
        return False
    if status == "cancelled":
        return (
            is_root
            and snapshot.resolved_wave is not None
            and snapshot.resolved_wave.resolution == "CANCELLED"
            and snapshot.outcome is None
            and snapshot.claim is None
        )
    if status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED:
        return not is_root
    if status == "dispatch_failed":
        return True
    if status == "resumable":
        if snapshot.outcome is not None or snapshot.claim is not None:
            return False
        if snapshot.resolved_wave is not None and (
            snapshot.resolved_wave.resolution != "CANCELLED"
        ):
            return True
        return any(
            record.restored_status == "resumable"
            for record in snapshot.recovery.records
        )
    if status in _OUTCOME_STATUSES:
        return snapshot.outcome is not None and snapshot.claim is None
    return False


class _TurnBuilder:
    """Merge per-assignment authoritative evidence into one turn projection.

    Every field is set only from a genuinely retained authoritative
    source; missing optional identifiers remain absent and are never
    invented. Conflicting values for one assignment from different
    records fail closed.
    """

    def __init__(self, task_id: str, assignment_id: str) -> None:
        self._task_id = task_id
        self._fields: dict[str, object] = {"assignment_id": assignment_id}

    def set_once(self, name: str, value: object) -> None:
        """Set an optional turn field, failing closed on conflict."""
        if value is None:
            return
        existing = self._fields.get(name)
        if existing is None:
            self._fields[name] = value
            return
        if existing != value:
            raise _fail(
                f"Conflicting '{name}' values for assignment "
                f"'{self._fields['assignment_id']}' on task '{self._task_id}'"
            )

    def build(self, *, retired: bool) -> TraceTurnProjection:
        """Build the turn projection with honest identity semantics."""
        if retired and "turn_id" not in self._fields:
            self._fields["turn_identity_status"] = "not_retained"
        if "turn_id" in self._fields and "turn_identity_status" in self._fields:
            raise _fail(
                f"Turn for assignment '{self._fields['assignment_id']}' on "
                f"task '{self._task_id}' carries both turn_id and "
                "turn_identity_status"
            )
        return TraceTurnProjection(
            task_id=self._task_id,
            **self._fields,  # type: ignore[arg-type]
        )


def _build_turns(snapshot: _TaskSnapshot) -> list[TraceTurnProjection]:
    """Reconstruct turns solely from authoritative assignment/audit evidence.

    The active claim yields the live turn (genuine ``turn_id`` included).
    Retired turns derive from durable completion, assignment-completion,
    yield, delegation, expiry, recovery, continuation, wave, and outcome
    records with ``assignment_id`` as the durable correlation handle.
    Because Increment 2 reads no telemetry, a retired turn with no
    retained ``turn_id`` honestly reports ``turn_identity_status`` of
    ``"not_retained"``. Expired-form provenance is preserved under its
    ``expired_`` names and never collapsed into active field names.
    """
    task_id = snapshot.task_id
    builders: dict[str, _TurnBuilder] = {}

    def builder_for(assignment_id: str) -> _TurnBuilder:
        builder = builders.get(assignment_id)
        if builder is None:
            builder = _TurnBuilder(task_id, assignment_id)
            builders[assignment_id] = builder
        return builder

    active_assignment: str | None = None
    if snapshot.claim is not None:
        claim = snapshot.claim
        active_assignment = claim.assignment_id
        builder = builder_for(claim.assignment_id)
        builder.set_once("claim_id", claim.claim_id)
        builder.set_once("fencing_epoch", claim.fencing_epoch)
        builder.set_once("turn_id", claim.turn_id)
        builder.set_once("execution_kind", claim.execution_kind)
        builder.set_once("bound_agent_id", claim.bound_agent_id)
        builder.set_once("continuation_version", claim.continuation_version)

    for yield_binding in snapshot.yields:
        record = yield_binding.record
        builder = builder_for(yield_binding.assignment_id)
        builder.set_once("proposal_id", record.proposal_id)
        builder.set_once(
            "delegation_decision_id", record.delegation_decision_id
        )
        builder.set_once("continuation_version", record.continuation_version)
        if isinstance(record, WaveYieldRecord):
            builder.set_once("wave_id", record.wave_id)
    for proposal in snapshot.proposals_v1:
        builder = builder_for(proposal.assignment_id)
        builder.set_once("bound_agent_id", proposal.bound_agent_id)
    for proposal in snapshot.proposals_wave:
        builder = builder_for(proposal.assignment_id)
        builder.set_once("bound_agent_id", proposal.bound_agent_id)
        builder.set_once("wave_id", proposal.wave_id)

    if snapshot.outcome is not None:
        outcome = snapshot.outcome
        builder = builder_for(outcome.assignment_id)
        builder.set_once("completion_command_id", outcome.completion_command_id)
        builder.set_once("outcome_id", outcome.outcome_id)
        builder.set_once("terminal_status", outcome.terminal_status)
        builder.set_once("failure_code", outcome.failure_code)
        # The accepted Increment 1 trace vocabulary for safe_summary
        # covers only the fixed failure and claim_timed_out summaries;
        # the completed-success summary is outside that vocabulary, so a
        # completed turn leaves safe_summary absent rather than
        # projecting a value the contract forbids. terminal_status and
        # outcome_id already carry the success semantics.
        if outcome.terminal_status in ("failed", "claim_timed_out"):
            builder.set_once("safe_summary", outcome.safe_summary)
        builder.set_once("execution_kind", outcome.execution_kind)
        builder.set_once("bound_agent_id", outcome.bound_agent_id)
        builder.set_once("continuation_version", outcome.continuation_version)

    if snapshot.expiry is not None:
        expiry = snapshot.expiry
        builder = builder_for(expiry.assignment_id)
        builder.set_once("claim_id", expiry.claim_id)
        builder.set_once("expired_fencing_epoch", expiry.expired_fencing_epoch)
        builder.set_once("execution_kind", expiry.execution_kind)
        builder.set_once("bound_agent_id", expiry.bound_agent_id)
        builder.set_once("continuation_version", expiry.continuation_version)

    for record in snapshot.recovery.records:
        builder = builder_for(record.expired_assignment_id)
        builder.set_once("expired_assignment_id", record.expired_assignment_id)
        builder.set_once("expired_claim_id", record.expired_claim_id)
        builder.set_once("expired_fencing_epoch", record.expired_fencing_epoch)
        builder.set_once("recovery_decision_id", record.recovery_decision_id)
        builder.set_once("disposition", record.disposition)
        builder.set_once("restored_status", record.restored_status)
        builder.set_once("execution_kind", snapshot.expiry.execution_kind if (
            snapshot.expiry is not None
            and snapshot.expiry.assignment_id == record.expired_assignment_id
        ) else None)

    ordered = sorted(builders)
    turns: list[TraceTurnProjection] = []
    for assignment_id in ordered:
        builder = builders[assignment_id]
        retired = assignment_id != active_assignment
        turns.append(builder.build(retired=retired))
    return turns


def _project_task(
    snapshot: _TaskSnapshot,
    *,
    is_root: bool,
    child_ids: tuple[str, ...],
) -> TraceTaskProjection:
    """Project one traced task from its validated snapshot."""
    routing: TraceRoutingSelection | None = None
    if snapshot.routing is not None:
        record = snapshot.routing
        routing = TraceRoutingSelection(
            prompt_classification=record.prompt_classification,
            required_capabilities=tuple(record.required_capabilities),
            selected_agent_id=record.selected_agent_id,
            dispatch_target=record.dispatch_target,
        )
    return TraceTaskProjection(
        task_id=snapshot.task_id,
        root_task_id=snapshot.lineage.root_task_id,
        parent_task_id=None if is_root else snapshot.lineage.parent_task_id,
        child_task_ids=child_ids,
        turns=tuple(_build_turns(snapshot)),
        routing=routing,
        unattached_telemetry=(),
    )


def _validate_snapshot(snapshot: _TaskSnapshot, *, is_root: bool) -> None:
    """Run every intrinsic cross-record invariant for one snapshot."""
    _validate_claim_and_fence(snapshot)
    _validate_completion_linkage(snapshot)
    _validate_recovery_linkage(snapshot)
    _validate_cancellation(snapshot)
    if is_root and snapshot.status == "claim_timed_out":
        # Pre-assignment timeout is child-only per PARENT/CHILD lifecycle
        # contracts: the writer refuses timeout materialization for a task
        # with no parent. Any root claim_timed_out status is corrupt.
        raise _fail(
            f"Root task '{snapshot.task_id}' unexpectedly carries "
            "pre-assignment timeout status 'claim_timed_out'"
        )
    if (
        is_root
        and snapshot.outcome is not None
        and snapshot.outcome.terminal_status == "claim_timed_out"
    ):
        # A root may not project a pre-assignment timeout turn either: the
        # genuine platform-minted timeout-unassigned-* assignment identity
        # belongs only to delegated children. Any root timeout outcome is
        # corrupt, including mismatched-status cases that also fail at the
        # completion-consistency boundary.
        raise _fail(
            f"Root task '{snapshot.task_id}' unexpectedly carries a "
            "pre-assignment claim-timed-out outcome"
        )
    if snapshot.status == "claim_timed_out" and snapshot.claim is not None:
        raise _fail(
            f"Pre-assignment timeout task '{snapshot.task_id}' "
            "unexpectedly carries an active claim"
        )


def _assemble_candidate(
    root: _TaskSnapshot,
    children: tuple[_TaskSnapshot, ...],
) -> TraceRootProjection:
    """Validate the full assembly and project the candidate trace."""
    _validate_snapshot(root, is_root=True)
    for child in children:
        _validate_snapshot(child, is_root=False)
    _validate_root_assembly(root, children)
    for child in children:
        _validate_cancellation(child)

    complete = _is_terminally_configured(root, is_root=True) and all(
        _is_terminally_configured(child, is_root=False) for child in children
    )
    ordered_children = tuple(sorted(children, key=lambda item: item.task_id))
    tasks = (
        _project_task(
            root,
            is_root=True,
            child_ids=tuple(
                child.task_id for child in ordered_children
            ) if ordered_children else (),
        ),
    ) + tuple(
        _project_task(child, is_root=False, child_ids=())
        for child in ordered_children
    )
    projection = TraceRootProjection(
        root_task_id=root.task_id,
        structural_status="complete" if complete else "in_progress",
        telemetry_status=_TRACE_TELEMETRY_STATUS_INCREMENT_2,
        tasks=tasks,
    )
    payload = projection.to_dict()
    check_no_credential_bearing_keys(payload, "TraceRootProjection")
    reject_forbidden_trace_fields(payload, "TraceRootProjection")
    return projection


@dataclass(frozen=True)
class _ValidatedTrace:
    """Request-local result of one read, validate and reread sequence."""

    candidate: TraceRootProjection
    root: _TaskSnapshot
    children: tuple[_TaskSnapshot, ...]


@dataclass(frozen=True)
class TraceV2Evidence:
    """Already-reread facts handed to the trace-v2 projector.

    Built from the validated, reread snapshots; carrying it adds no read.
    Holds only the stored lifecycle status per traced task and the root's
    accepted and resolved wave records (``None`` when there is no wave).
    """

    candidate: TraceRootProjection
    lifecycle_status_by_task: Mapping[str, str]
    accepted_wave: AcceptedDelegationWave | None
    resolved_wave: ResolvedDelegationWave | None


class AssembleAuthoritativeTrace:
    """Assemble the authoritative Increment 2 trace for one root task.

    Depends on :class:`AuthoritativeTraceReader` for pure structural
    reads and on :class:`TurnCompletionStore` only for the existing
    completion/outcome boundary. Performs reads only, exposes no
    mutation capability, and creates no writer, store, cache, snapshot,
    transaction, or index. Never reads ``agent.events`` or operational
    telemetry, adds no route or authorization wiring, and carries no UI
    behavior.
    """

    def __init__(
        self,
        reader: AuthoritativeTraceReader,
        completion_store: TurnCompletionStore | None = None,
    ) -> None:
        if completion_store is None:
            if isinstance(reader, TurnCompletionStore):
                completion_store = reader
            else:
                raise ValueError(
                    "AssembleAuthoritativeTrace requires a "
                    "TurnCompletionStore completion/outcome boundary"
                )
        self._reader = reader
        self._completion_store = completion_store

    async def execute(self, root_task_id: str) -> TraceRootProjection | None:
        """Assemble the authoritative trace for one root task.

        Returns ``None`` for an unknown task, raises
        :class:`TraceNotRootError` when the task exists but is not a
        root, and raises :class:`CorruptAuthoritativeRecordError` for
        every fail-closed structural ``unavailable`` case (including
        authoritative state that changed between the first read and the
        final reread). A successful return carries ``structural_status``
        of ``complete`` or ``in_progress`` with honest Increment 2
        telemetry status.
        """
        if not isinstance(root_task_id, str) or not root_task_id.strip():
            raise ValueError("root_task_id must be a non-empty string")
        clean_root = root_task_id.strip()
        validated = await self._read_validated(clean_root)
        return None if validated is None else validated.candidate

    async def execute_v2_evidence(
        self, root_task_id: str
    ) -> TraceV2Evidence | None:
        """Run the same read, validate and reread sequence for trace-v2.

        Performs exactly the reads of :meth:`execute`, in the same order,
        with the same errors. Returns the validated v1 candidate together
        with the already-reread facts the v2 projector needs, or ``None``
        for an unknown task. No extra read is made.
        """
        if not isinstance(root_task_id, str) or not root_task_id.strip():
            raise ValueError("root_task_id must be a non-empty string")
        validated = await self._read_validated(root_task_id.strip())
        if validated is None:
            return None
        return TraceV2Evidence(
            candidate=validated.candidate,
            lifecycle_status_by_task=MappingProxyType(
                {
                    validated.root.task_id: validated.root.status,
                    **{c.task_id: c.status for c in validated.children},
                }
            ),
            accepted_wave=validated.root.accepted_wave,
            resolved_wave=validated.root.resolved_wave,
        )

    async def _read_validated(self, clean_root: str) -> _ValidatedTrace | None:
        """Read, validate and reread one root. Holds no instance state."""

        lineage = await self._reader.get_lineage(clean_root)
        if lineage is None:
            return None
        if lineage.task_id != clean_root:
            raise _fail(
                f"Lineage for task '{clean_root}' is bound to "
                f"'{lineage.task_id}'"
            )
        if lineage.root_task_id != clean_root or lineage.parent_task_id is not None:
            raise TraceNotRootError(
                f"Task '{clean_root}' exists but is not an authoritative "
                "root"
            )

        root = await _read_task_snapshot(
            self._reader, self._completion_store, clean_root, clean_root
        )
        if root.lineage != lineage:
            raise _fail(
                f"Root lineage for task '{clean_root}' changed during assembly"
            )
        children: list[_TaskSnapshot] = []
        for child_id in root.child_membership:
            child = await _read_task_snapshot(
                self._reader, self._completion_store, child_id, clean_root
            )
            children.append(child)
        candidate = _assemble_candidate(root, tuple(children))

        reread_root = await _read_task_snapshot(
            self._reader, self._completion_store, clean_root, clean_root
        )
        if reread_root != root:
            raise AuthoritativeStateChangedError(
                f"Authoritative state for root task '{clean_root}' changed "
                "during assembly"
            )
        for child in children:
            reread_child = await _read_task_snapshot(
                self._reader, self._completion_store, child.task_id, clean_root
            )
            if reread_child != child:
                raise AuthoritativeStateChangedError(
                    f"Authoritative state for child task '{child.task_id}' "
                    "changed during assembly"
                )
        return _ValidatedTrace(
            candidate=candidate, root=root, children=tuple(children)
        )
