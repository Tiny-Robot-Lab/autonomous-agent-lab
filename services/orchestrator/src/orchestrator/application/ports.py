from collections.abc import Collection, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

from agent_contracts import (
    ASSIGNMENT_YIELD_CONTRACT_VERSION,
    DELEGATION_GRANT_CONTRACT_VERSION,
    DELEGATION_GRANT_V2_CONTRACT_VERSION,
    MAX_CLAIMABLE_READ_LIMIT,
    MAX_REACHABILITY_READ_LIMIT,
    MAX_RECOVERY_DECISION_ID_BYTES,
    MAX_WAVE_IDENTIFIER_BYTES,
    WAVE_YIELD_CONTRACT_VERSION,
    AcceptedDelegationWave,
    ActiveClaim,
    AgentCandidate,
    AgentEvent,
    AssignmentCompletionRecord,
    AssignmentYieldRecord,
    ClaimableWorkCandidate,
    ClaimedUnacknowledgedDelivery,
    ClaimExpiryRecord,
    CompletionCommand,
    CompletionRecord,
    DelegationGrant,
    DelegationGrantV2,
    DelegationProposalRecord,
    DelegationWaveProposalRecord,
    FallbackTransition,
    InferenceExecutionTelemetry,
    PendingDispatchIntent,
    RecoveryDecisionCommand,
    RecoveryDecisionRecord,
    RequiredCapabilityRecord,
    ResolvedDelegationWave,
    ResumedContinuationContext,
    RootAuthorityRecord,
    RoutingDecision,
    StageArtifact,
    TaskContinuation,
    TaskContinuationV2,
    TaskInput,
    TaskRequested,
    TaskResult,
    TerminalOutcome,
    WakeUpHint,
    WaveCancellationCommand,
    WaveCancellationRecord,
    WaveTimeoutEvaluationCommand,
    WaveYieldRecord,
)

from orchestrator.domain.advisor import AdvisorRecommendation
from orchestrator.domain.assessment import RoutingAssessment
from orchestrator.domain.capability import AgentCapability
from orchestrator.domain.task import TaskLineage


class TaskNotClaimableError(Exception):
    """Raised when a task is not in a claimable lifecycle status."""


class TaskAlreadyClaimedError(Exception):
    """Raised when a task has an active, unexpired claim by another request."""


class ClaimNotFoundError(Exception):
    """Raised when an expected active claim does not exist."""


class InvalidClaimProofError(Exception):
    """Raised when an assignment proof digest verification fails."""


class ClaimDeliveryLeaseExpiredError(Exception):
    """Raised when attempting an operation on an unacknowledged claim whose delivery lease has expired."""


class CapabilityMismatchError(Exception):
    """Raised when an authenticated principal attempts an operation for an unauthorized or mismatched capability."""


class FencingEpochRaceError(TaskAlreadyClaimedError):
    """Raised when a concurrent claim conflict or epoch race is detected."""


class ChildClaimDeadlineExpiredError(TaskNotClaimableError):
    """Raised when an attempt is made to claim a child task after its claim deadline has passed."""


class ClaimDeadlineNotExpiredError(TaskNotClaimableError):
    """Raised when an attempt is made to materialize claim timeout before or at the claim deadline."""


class DelegationConflictError(Exception):
    """Raised when a delegation proposal conflicts with existing authoritative state."""


class WaveBudgetExceededError(Exception):
    """Raised when a delegation attempt violates the maximum allowed waves for the task."""


class GrantAlreadyConsumedError(Exception):
    """Raised when an authority grant has already been consumed."""


class DelegationReplayAuthorizationError(Exception):
    """Raised when retired delegation proposal replay authorization fails."""


class CompletionConflictError(Exception):
    """Raised when a completion conflicts with canonical terminal state.

    Covers a changed semantic payload under an already-accepted completion
    command ID, a different command after canonical terminal state, and a
    pre-existing conflicting canonical result, outcome, or audit record.
    """


class CompletionReplayAuthorizationError(Exception):
    """Raised when retired completion replay authorization fails.

    Always surfaced to callers as one generic authorization failure that
    reveals no result, outcome, command, task-state, or existence information.
    """


class ClaimTimeoutConflictError(Exception):
    """Raised when materializing a claim timeout conflicts with existing terminal state."""


class RecoveryConflictError(Exception):
    """Raised when a recovery decision conflicts with an existing decision or semantic payload."""


class RecoveryPreconditionFailedError(Exception):
    """Raised when recovery preconditions (status, claim, fence, or expiry record) are not met."""


class WaveDeadlineNotReachedError(TaskNotClaimableError):
    """Raised when wave-deadline evaluation is attempted before the frozen wave_deadline."""


class WaveAlreadyResolvedError(DelegationConflictError):
    """Raised when a wave-resolving operation loses to a prior authoritative resolution."""


class WaveCancellationConflictError(DelegationConflictError):
    """Raised when a wave cancellation command conflicts with an existing cancellation decision."""


class ClaimableWorkIndexCorruptionError(RuntimeError):
    """Raised when a derived claimable-work index entry is structurally corrupt."""


class ClaimableWorkIndexWriteError(RuntimeError):
    """Raised when an index write fails after its sequence allocation is rolled back."""


class ReachabilityRecordCorruptionError(RuntimeError):
    """Raised when inert reachability metadata or its index is malformed."""


class ReachabilityRecordConflictError(RuntimeError):
    """Raised when an existing reachability identity is rebound to new semantics."""


class ReachabilityRecordWriteError(RuntimeError):
    """Raised when an inert reachability record and index cannot be updated atomically."""


@runtime_checkable
class ClaimableWorkIndex(Protocol):
    """Narrow port for non-authoritative, capability-indexed task candidates."""

    async def add_membership(
        self, capability: str, task_id: str
    ) -> tuple[ClaimableWorkCandidate, bool]:
        """Add a candidate atomically; the boolean is true only for a new member."""
        ...

    async def remove_membership(self, capability: str, task_id: str) -> bool:
        """Remove a candidate idempotently; return whether it was present."""
        ...

    async def read_candidates(
        self, capability: str, limit: int = MAX_CLAIMABLE_READ_LIMIT
    ) -> tuple[ClaimableWorkCandidate, ...]:
        """Read a bounded ordered page without authoritative reads or mutations."""
        ...


@runtime_checkable
class ReachabilityMetadataStore(Protocol):
    """Narrow inert port for non-authoritative dispatch and delivery reachability."""

    async def establish_pending_dispatch(
        self, intent: PendingDispatchIntent
    ) -> bool:
        """Establish an immutable intent; return false for an identical replay."""
        ...

    async def clear_pending_dispatch(self, intent: PendingDispatchIntent) -> bool:
        """Remove an identical intent from discovery; retain its immutable record."""
        ...

    async def read_pending_dispatch(
        self,
        capability: str,
        limit: int = MAX_REACHABILITY_READ_LIMIT,
    ) -> tuple[PendingDispatchIntent, ...]:
        """Read a deterministic, bounded page without lifecycle access or mutation."""
        ...

    async def establish_delivery_expiry(
        self, delivery: ClaimedUnacknowledgedDelivery
    ) -> bool:
        """Track one immutable unacknowledged claim incarnation."""
        ...

    async def clear_delivery_expiry(
        self, delivery: ClaimedUnacknowledgedDelivery
    ) -> bool:
        """Remove an identical claim incarnation from discovery; retain its record."""
        ...

    async def read_due_delivery_expiries(
        self,
        capability: str,
        now: str,
        limit: int = MAX_REACHABILITY_READ_LIMIT,
    ) -> tuple[ClaimedUnacknowledgedDelivery, ...]:
        """Read due entries in bounded deadline order without lifecycle access."""
        ...


@runtime_checkable
class TaskQueue(Protocol):
    async def enqueue(
        self,
        task: TaskRequested,
        capability: AgentCapability = AgentCapability.GENERAL,
        target: str | None = None,
    ) -> None: ...


@runtime_checkable
class TaskDispatcher(Protocol):
    async def dispatch(
        self,
        task: TaskRequested,
        target: str,
        capability: str | None = None,
    ) -> None: ...


@runtime_checkable
class WakeUpHintDispatcher(Protocol):
    async def dispatch_hint(
        self,
        hint: WakeUpHint,
        target: str | None = None,
        capability: str | None = None,
    ) -> None: ...


@runtime_checkable
class AuthoritativeTaskStore(Protocol):
    """Authoritative platform storage port for task existence, forward lineage, and parent membership.

    Governed by ADR-0006:
    - Persists durable task existence and forward lineage;
    - Commits child task state, forward lineage, and parent membership as one consistency boundary;
    - Tracks lifecycle transitions: pending_dispatch -> pending / dispatch_failed.
    """

    async def register_root_task(
        self,
        task: TaskRequested,
        initial_status: str = "pending_dispatch",
        required_capability: str = "general",
    ) -> None: ...

    async def register_child_task(
        self,
        task: TaskRequested,
        initial_status: str = "pending_dispatch",
        required_capability: str = "analysis",
    ) -> None:
        """Atomically persist pre-validated child task status, forward lineage, and parent membership.

        Domain validation (parent existence and depth-1 policy) is enforced by the
        platform application use case (RegisterChildTask) prior to invoking this method.
        """
        ...

    async def get_required_capability(
        self, task_id: str
    ) -> RequiredCapabilityRecord | None: ...

    async def get_lineage(self, task_id: str) -> TaskLineage | None: ...

    async def get_children(self, parent_task_id: str) -> list[str]: ...

    async def update_status(self, task_id: str, status: str) -> None: ...

    async def mark_root_dispatch_failed(self, task_id: str) -> None: ...

    async def get_status(self, task_id: str, now: str = "") -> str | None: ...

    async def save_task_input(self, task_input: TaskInput) -> None: ...

    async def get_task_input(
        self, task_id: str, input_version: int = 1
    ) -> TaskInput | None: ...

    async def save_stage_artifact(
        self,
        artifact: StageArtifact,
        expected_assignment_id: str,
        expected_principal_id: str,
        expected_fencing_epoch: int,
    ) -> None: ...

    async def get_stage_artifact(
        self, producing_task_id: str, artifact_id: str, artifact_version: int = 1
    ) -> StageArtifact | None: ...

    async def save_continuation(self, continuation: TaskContinuation) -> None: ...

    async def get_continuation(
        self, parent_task_id: str, continuation_version: int = 1
    ) -> TaskContinuation | TaskContinuationV2 | None: ...

    async def get_latest_continuation_version(self, parent_task_id: str) -> int | None: ...

    async def save_root_authority(self, authority: RootAuthorityRecord) -> None: ...

    async def get_root_authority(self, root_task_id: str) -> RootAuthorityRecord | None: ...

    async def save_authority_grant(self, grant: DelegationGrant | DelegationGrantV2) -> None: ...

    async def get_authority_grant(
        self, root_task_id: str, grant_id: str
    ) -> DelegationGrant | DelegationGrantV2 | None: ...

    async def save_active_claim(self, claim: ActiveClaim) -> None: ...

    async def get_active_claim(self, task_id: str) -> ActiveClaim | None: ...

    async def get_fencing_epoch(self, task_id: str) -> int: ...

    async def atomic_claim_task(
        self,
        task_id: str,
        claim: ActiveClaim,
        grant: DelegationGrant | DelegationGrantV2 | None = None,
        now: str = "",
        expected_continuation_version: int = -1,
        is_root: bool = True,
    ) -> tuple[ActiveClaim, bool]:
        """Atomically claim a task.

        Returns (active_claim, is_replay).
        Raises TaskNotClaimableError, TaskAlreadyClaimedError, etc.
        """
        ...

    async def acknowledge_claim(
        self,
        task_id: str,
        assignment_id: str,
        principal_id: str,
        acknowledged_at: str,
        execution_expires_at: str | None = None,
    ) -> ActiveClaim: ...

    async def expire_delivery_lease(self, task_id: str, now: str) -> bool: ...

    async def materialize_claim_timeout(
        self,
        child_task_id: str,
        now: str = "",
    ) -> tuple[TerminalOutcome, bool]:
        """Atomically materialize claim_timed_out terminal outcome for an unclaimed child.

        Returns (outcome, is_replay).
        """
        ...

    async def transition_expired_claim(
        self,
        task_id: str,
        now: str = "",
    ) -> tuple[ClaimExpiryRecord, bool]:
        """Atomically detect an expired acknowledged execution claim and transition task to recovery_required.

        Returns (claim_expiry_record, is_replay).
        """
        ...

    async def resolve_expired_claim(
        self,
        command: RecoveryDecisionCommand,
        operator_principal_id: str,
        now: str = "",
    ) -> tuple[RecoveryDecisionRecord, bool]:
        """Atomically apply an operator recovery decision to clear recovery_required.

        Returns (recovery_decision_record, is_replay).
        """
        ...

    async def get_claim_expiry(
        self,
        task_id: str,
    ) -> ClaimExpiryRecord | None: ...

    async def get_recovery_decision(
        self,
        task_id: str,
        recovery_decision_id: str,
    ) -> RecoveryDecisionRecord | None: ...

    async def accept_delegation_proposal(
        self,
        parent_task_id: str,
        proposal: DelegationProposalRecord,
        child_task_input: TaskInput,
        parent_continuation: TaskContinuation,
        yield_record: AssignmentYieldRecord,
        wake_up_hint: WakeUpHint,
        expected_fencing_epoch: int,
        now: str,
    ) -> tuple[DelegationProposalRecord, bool]:
        """Atomically accept a research -> analysis delegation proposal.

        Returns (accepted_proposal_record, is_replay).
        """
        ...

    async def get_delegation_proposal(
        self,
        parent_task_id: str,
        proposal_id: str,
    ) -> DelegationProposalRecord | None:
        """Retrieve an accepted delegation proposal record by parent_task_id and proposal_id."""
        ...

    async def accept_delegation_wave(
        self,
        parent_task_id: str,
        proposal: DelegationWaveProposalRecord,
        accepted_wave: AcceptedDelegationWave,
        child_task_inputs: Sequence[TaskInput],
        parent_continuation: TaskContinuationV2,
        yield_record: WaveYieldRecord,
        wake_up_hints: Sequence[WakeUpHint],
        expected_fencing_epoch: int,
        now: str,
    ) -> tuple[DelegationWaveProposalRecord, bool]:
        """Atomically accept a bounded multi-child research -> analysis delegation wave.

        Returns (accepted_wave_proposal_record, is_replay).
        """
        ...

    async def get_delegation_wave_proposal(
        self,
        parent_task_id: str,
        proposal_id: str,
    ) -> DelegationWaveProposalRecord | None:
        """Retrieve an accepted wave proposal record by parent_task_id and proposal_id."""
        ...

    async def get_accepted_delegation_wave(
        self,
        parent_task_id: str,
        wave_id: str,
    ) -> AcceptedDelegationWave | None:
        """Retrieve an accepted delegation wave record by parent_task_id and wave_id."""
        ...

    async def get_resolved_delegation_wave(
        self,
        parent_task_id: str,
        wave_id: str,
    ) -> ResolvedDelegationWave | None:
        """Retrieve an immutable resolved delegation wave record by parent_task_id and wave_id."""
        ...

    async def get_child_completion_marker(
        self,
        child_task_id: str,
    ) -> dict[str, Any] | None:
        """Retrieve a child completion projection marker by child_task_id."""
        ...

    async def get_wave_yield(
        self,
        parent_task_id: str,
        assignment_id: str,
    ) -> WaveYieldRecord | None:
        """Retrieve a persisted wave yield record by parent_task_id and assignment_id."""
        ...

    async def get_child_claim_deadline(
        self,
        child_task_id: str,
    ) -> str | None:
        """Retrieve a child task's authoritative claim deadline."""
        ...

    async def evaluate_wave_timeout(
        self,
        command: WaveTimeoutEvaluationCommand,
        now: str = "",
    ) -> tuple[ResolvedDelegationWave, bool]:
        """Atomically evaluate a frozen delegation-wave deadline and resolve TIMED_OUT if reached.

        Returns (resolved_wave, is_replay).
        """
        ...

    async def cancel_delegation_wave(
        self,
        command: WaveCancellationCommand,
        operator_principal_id: str,
        now: str = "",
    ) -> tuple[WaveCancellationRecord, ResolvedDelegationWave, bool]:
        """Atomically cancel an active delegation wave and terminate the collaborative parent.

        Returns (cancellation_record, resolved_wave, is_replay).
        """
        ...

    async def get_wave_cancellation_record(
        self,
        parent_task_id: str,
        cancellation_decision_id: str,
    ) -> WaveCancellationRecord | None:
        """Retrieve a persisted wave cancellation decision record."""
        ...

    async def read_resumed_continuation_v2_context(
        self,
        parent_task_id: str,
        assignment_id: str,
        principal_id: str,
        bound_agent_id: str,
        expected_fencing_epoch: int,
    ) -> ResumedContinuationContext:
        """Read and atomically validate a released v2 continuation context snapshot."""
        ...


@runtime_checkable
class TurnCompletionStore(Protocol):
    """Authoritative platform port for universal fenced turn completion.

    Governed by ADR-0007 (Decision 11) and Issue #222:
    - One single-node Lua script commits canonical TerminalOutcome,
      completion-command replay record, assignment-completion audit, terminal
      lifecycle status, active-claim retirement, and (for delegated children)
      parent projection with a single non-secret Research wake-up hint. All
      expected validation rejections happen in read-only Phase 1 with zero
      mutation; Phase 2 holds only prevalidated writes. Redis serializes
      script execution atomically with respect to other clients; no rollback
      is claimed for unexpected command errors, host failures,
      out-of-memory conditions, or persistence failures;
    - Failed turns persist no TaskResult;
    - Identical retries return the recorded outcome with zero writes.
    """

    async def complete_turn(
        self,
        task_id: str,
        command: CompletionCommand,
        proof_digest: str,
        fencing_epoch: int,
        parent_task_id: str | None,
        root_task_id: str,
        completed_at: str,
    ) -> tuple[TerminalOutcome, TaskResult | None, bool]:
        """Atomically commit a fenced turn completion.

        Returns (outcome, result_or_None, is_replay). Raises
        CompletionConflictError on conflicting terminal state, ClaimNotFoundError
        when the active claim is absent or mismatched, TaskAlreadyClaimedError on
        fencing epoch mismatch, and TaskNotClaimableError on lifecycle or
        lineage violations.
        """
        ...

    async def get_completion_record(
        self,
        task_id: str,
        completion_command_id: str,
    ) -> CompletionRecord | None:
        """Retrieve a completion-command replay record without mutating state."""
        ...

    async def get_terminal_outcome(self, task_id: str) -> TerminalOutcome | None:
        """Retrieve the canonical terminal outcome for a task, if any."""
        ...

    async def get_canonical_result(self, task_id: str) -> TaskResult | None:
        """Retrieve the canonical TaskResult for a completed task, if any."""
        ...

    async def get_assignment_completion(
        self,
        task_id: str,
        assignment_id: str,
    ) -> AssignmentCompletionRecord | None:
        """Retrieve the assignment-completion audit record, if any."""
        ...


def discriminate_assignment_yield(
    data: dict[str, Any],
) -> AssignmentYieldRecord | WaveYieldRecord:
    """Parse one stored assignment-yield payload into its exact typed union member.

    The discriminator triple (contract version, yield reason, continuation
    version) must consistently identify exactly one yield type: version 1 with
    ``delegation_proposal`` and continuation version 1 parses only as
    :class:`AssignmentYieldRecord`; version 2 with ``delegation_wave`` and
    continuation version 2 parses only as :class:`WaveYieldRecord`. Unknown,
    contradictory, malformed, or ambiguous discriminator combinations raise
    ``ValueError``. After a validation failure the caller must not fall back
    to parsing the same payload as the other type.
    """
    if not isinstance(data, dict):
        raise TypeError(f"assignment-yield payload must be a dict, got {type(data).__name__}")
    version = data.get("version")
    yield_reason = data.get("yield_reason")
    continuation_version = data.get("continuation_version")
    if (
        version == ASSIGNMENT_YIELD_CONTRACT_VERSION
        and yield_reason == "delegation_proposal"
        and continuation_version == 1
    ):
        return AssignmentYieldRecord.from_dict(data)
    if (
        version == WAVE_YIELD_CONTRACT_VERSION
        and yield_reason == "delegation_wave"
        and continuation_version == 2
    ):
        return WaveYieldRecord.from_dict(data)
    raise ValueError(
        "Ambiguous or contradictory assignment-yield discriminator: "
        f"version={version!r}, yield_reason={yield_reason!r}, "
        f"continuation_version={continuation_version!r}"
    )


def validate_assignment_yield_grant_version(
    record: AssignmentYieldRecord | WaveYieldRecord,
    expected_grant_version: int | None,
) -> None:
    """Cross-check a discriminated yield record against its governing grant version.

    A v1 yield requires a v1 authority grant and a v2 yield requires a v2
    authority grant. ``None`` disables the check. Mismatches raise
    ``ValueError``.
    """
    if expected_grant_version is None:
        return
    if type(expected_grant_version) is bool or not isinstance(expected_grant_version, int):
        raise TypeError(
            "expected_grant_version must be an int or None, "
            f"got {type(expected_grant_version).__name__}"
        )
    if isinstance(record, WaveYieldRecord):
        if expected_grant_version != DELEGATION_GRANT_V2_CONTRACT_VERSION:
            raise ValueError(
                "Wave yield record requires authority-grant version "
                f"{DELEGATION_GRANT_V2_CONTRACT_VERSION}, got {expected_grant_version}"
            )
        return
    if isinstance(record, AssignmentYieldRecord):
        if expected_grant_version != DELEGATION_GRANT_CONTRACT_VERSION:
            raise ValueError(
                "Single-delegation yield record requires authority-grant version "
                f"{DELEGATION_GRANT_CONTRACT_VERSION}, got {expected_grant_version}"
            )
        return
    raise TypeError(f"record must be an assignment-yield record, got {type(record).__name__}")


def validate_recovery_index_member(value: bytes | str) -> str:
    """Validate one raw recovery-index member before key construction.

    Returns the exact stored ID. Rejects undecodable bytes, empty values,
    padded variants (leading/trailing whitespace), and members exceeding
    ``MAX_RECOVERY_DECISION_ID_BYTES`` UTF-8 bytes with ``ValueError``.
    """
    if isinstance(value, bytes):
        try:
            text = value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"Recovery index member is not valid UTF-8: {exc}") from exc
    elif isinstance(value, str):
        text = value
    else:
        raise TypeError(
            f"Recovery index member must be bytes or str, got {type(value).__name__}"
        )
    if not text or text != text.strip():
        raise ValueError("Recovery index member must be a non-empty exact unstripped ID")
    if len(text.encode("utf-8")) > MAX_RECOVERY_DECISION_ID_BYTES:
        raise ValueError(
            "Recovery index member exceeds maximum UTF-8 byte bound of "
            f"{MAX_RECOVERY_DECISION_ID_BYTES} bytes"
        )
    return text


def validate_cancellation_reference_value(value: bytes | str) -> str:
    """Validate one raw cancellation-reference value before record lookup.

    Returns the exact stored cancellation decision ID. Rejects undecodable
    bytes, empty values, whitespace variants, and values exceeding
    ``MAX_WAVE_IDENTIFIER_BYTES`` UTF-8 bytes with ``ValueError``. No record
    lookup may use a value that has not passed this validation.
    """
    if isinstance(value, bytes):
        try:
            text = value.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"Cancellation reference is not valid UTF-8: {exc}") from exc
    elif isinstance(value, str):
        text = value
    else:
        raise TypeError(
            f"Cancellation reference must be bytes or str, got {type(value).__name__}"
        )
    if not text or text != text.strip():
        raise ValueError("Cancellation reference must be a non-empty exact unstripped ID")
    if len(text.encode("utf-8")) > MAX_WAVE_IDENTIFIER_BYTES:
        raise ValueError(
            "Cancellation reference exceeds maximum UTF-8 byte bound of "
            f"{MAX_WAVE_IDENTIFIER_BYTES} bytes"
        )
    return text


@runtime_checkable
class AuthoritativeTraceReader(Protocol):
    """Narrow read-only structural protocol for ADR-0014 audit discovery.

    Exposes only the pure authoritative reads the future trace assembler
    needs. It carries no mutation methods and excludes the side-effecting
    ``AuthoritativeTaskStore.get_status``. Implementations must match on
    absence (``None`` or empty), corruption (fail-closed record error), and
    wrong-type (fail-closed record error) behavior. Completion and outcome
    records stay behind ``TurnCompletionStore`` where that is the established
    boundary.

    Recovery-history discipline: consult ``get_recovery_decision_count``
    (``SCARD`` pre-check) before ``get_recovery_decision_ids``
    (``SMEMBERS``); fail closed before ``SMEMBERS`` when the count exceeds
    ``MAX_RECOVERY_TRACE_DECISIONS``; reread and compare cardinality after
    ``SMEMBERS``; then run bounded per-record reads within
    ``MAX_RECOVERY_TRACE_BYTES``. Never truncate, paginate, scan, or use
    ``KEYS``.
    """

    async def get_lineage(self, task_id: str) -> TaskLineage | None: ...
    async def get_children(self, parent_task_id: str) -> list[str]: ...
    async def get_stored_status(self, task_id: str) -> str | None: ...
    async def get_active_claim(self, task_id: str) -> ActiveClaim | None: ...
    async def get_optional_fence(self, task_id: str) -> int | None: ...
    async def get_typed_routing(self, task_id: str) -> RoutingDecision | None: ...
    async def get_latest_continuation_version(self, parent_task_id: str) -> int | None: ...
    async def get_continuation(
        self, parent_task_id: str, continuation_version: int = 1
    ) -> TaskContinuation | TaskContinuationV2 | None: ...
    async def get_consumed_grants(self, parent_task_id: str) -> list[str]: ...
    async def get_delegation_decisions(self, parent_task_id: str) -> list[str]: ...
    async def get_consumed_waves(self, parent_task_id: str) -> list[str]: ...
    async def get_authority_grant(
        self, root_task_id: str, grant_id: str
    ) -> DelegationGrant | DelegationGrantV2 | None: ...
    async def get_assignment_yield(
        self,
        parent_task_id: str,
        assignment_id: str,
        expected_grant_version: int | None = None,
    ) -> AssignmentYieldRecord | WaveYieldRecord | None: ...
    async def get_delegation_proposal(
        self, parent_task_id: str, proposal_id: str
    ) -> DelegationProposalRecord | None: ...
    async def get_delegation_wave_proposal(
        self, parent_task_id: str, proposal_id: str
    ) -> DelegationWaveProposalRecord | None: ...
    async def get_claim_expiry(self, task_id: str) -> ClaimExpiryRecord | None: ...
    async def get_recovery_decision_count(self, task_id: str) -> int: ...
    async def get_recovery_decision_ids(self, task_id: str) -> list[str]: ...
    async def get_recovery_decision(
        self, task_id: str, recovery_decision_id: str
    ) -> RecoveryDecisionRecord | None: ...
    async def get_cancellation_reference(
        self, parent_task_id: str, wave_id: str
    ) -> str | None: ...
    async def get_wave_cancellation_record(
        self, parent_task_id: str, cancellation_decision_id: str
    ) -> WaveCancellationRecord | None: ...
    async def get_accepted_delegation_wave(
        self, parent_task_id: str, wave_id: str
    ) -> AcceptedDelegationWave | None: ...
    async def get_resolved_delegation_wave(
        self, parent_task_id: str, wave_id: str
    ) -> ResolvedDelegationWave | None: ...
    async def get_child_completion_marker(
        self, child_task_id: str
    ) -> dict[str, Any] | None: ...
    async def get_child_claim_deadline(self, child_task_id: str) -> str | None: ...


@dataclass(frozen=True)
class TraceTelemetryObservation:
    """Immutable normalized operational observation for trace telemetry attachment.

    Issue #36 Increment 3B narrow reader seam. One observation is
    produced per ``agent.events`` stream entry that carries inference
    or fallback content for a traced task. Frozen, content-minimal,
    and safe by construction:

    - carries no ``AgentEvent``, ``AgentEvent.detail``, raw event or
      raw telemetry dictionary, routing dictionary, or
      ``ToolExecutionTelemetry``;
    - carries no prompt/output/evidence/source/artifact data, no
      principal/proof/credential data, no raw exception, no provider
      body, and no arbitrary metadata;
    - envelope and nested correlation stay separate here; the pure
      attachment layer resolves them independently per record
      (envelope-only, nested-only, agreement, or ambiguity) without
      ever choosing a winner on disagreement.

    Tool-only, routing-only, and lifecycle-only entries produce no
    observation. Entries without a recoverable task ID are dropped by
    the reader and never reach attachment. Out-of-scope tasks are
    filtered by the reader; attachment ignores untraced tasks again
    defensively.
    """

    event_id: str
    stream_position: tuple[int, int]
    stream_order: int
    task_id: str | None
    envelope_assignment_id: str | None = None
    envelope_turn_id: str | None = None
    envelope_execution_kind: str | None = None
    envelope_continuation_version: int | None = None
    attempt: InferenceExecutionTelemetry | None = None
    transition: FallbackTransition | None = None
    is_malformed: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id.strip():
            raise ValueError("event_id must be a non-empty string")
        object.__setattr__(self, "event_id", self.event_id.strip())
        if (
            not isinstance(self.stream_position, tuple)
            or len(self.stream_position) != 2
            or type(self.stream_position[0]) is bool
            or type(self.stream_position[1]) is bool
            or not isinstance(self.stream_position[0], int)
            or not isinstance(self.stream_position[1], int)
            or self.stream_position[0] < 0
            or self.stream_position[1] < 0
        ):
            raise ValueError("stream_position must be a pair of non-negative ints")
        if (
            type(self.stream_order) is bool
            or not isinstance(self.stream_order, int)
            or self.stream_order < 0
        ):
            raise ValueError("stream_order must be a non-negative integer")
        if self.task_id is not None and (
            not isinstance(self.task_id, str) or not self.task_id.strip()
        ):
            raise ValueError("task_id must be a non-empty string or None")
        if self.task_id is not None:
            object.__setattr__(self, "task_id", self.task_id.strip())
        for field_name in (
            "envelope_assignment_id",
            "envelope_turn_id",
            "envelope_execution_kind",
        ):
            value = getattr(self, field_name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"{field_name} must be a non-empty string or None")
            if isinstance(value, str):
                object.__setattr__(self, field_name, value.strip())
        version = self.envelope_continuation_version
        if version is not None and (
            type(version) is bool or not isinstance(version, int) or version < 1
        ):
            raise ValueError("envelope_continuation_version must be an int >= 1 or None")
        if self.attempt is not None and not isinstance(
            self.attempt, InferenceExecutionTelemetry
        ):
            raise TypeError(
                "attempt must be an InferenceExecutionTelemetry or None, "
                f"got {type(self.attempt).__name__}"
            )
        if self.transition is not None and not isinstance(
            self.transition, FallbackTransition
        ):
            raise TypeError(
                "transition must be a FallbackTransition or None, "
                f"got {type(self.transition).__name__}"
            )
        if type(self.is_malformed) is not bool:
            raise TypeError(
                "is_malformed must be a bool, "
                f"got {type(self.is_malformed).__name__}"
            )


@dataclass(frozen=True)
class TraceTelemetryRead:
    """Bounded typed result of one trace telemetry observation-window read.

    Issue #36 Increment 3B narrow reader seam. Carries the immutable
    normalized observations retained within the trace observation
    window plus a truncation signal:

    - ``observations`` holds only :class:`TraceTelemetryObservation`
      values in deterministic oldest-first order;
    - ``window_truncated`` is ``True`` exactly when more retained
      stream entries existed than the trace observation window could
      inspect (one additional entry was requested only to detect
      this). A truncated window never proves completeness: the unread
      retained prefix may hold matching, conflicting, malformed, or
      unattached evidence for any traced task.

    Frozen, content-minimal, and safe by construction: carries no
    ``AgentEvent``, no raw event or raw telemetry dictionary, no
    ``AgentEvent.detail``, no routing dictionary, no
    ``ToolExecutionTelemetry``, no stream length, and no arbitrary
    metadata. Read-only: exposes no publish or mutation capability.
    """

    observations: tuple[TraceTelemetryObservation, ...] = ()
    window_truncated: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.observations, tuple):
            raise TypeError(
                "observations must be a tuple of TraceTelemetryObservation, "
                f"got {type(self.observations).__name__}"
            )
        for item in self.observations:
            if not isinstance(item, TraceTelemetryObservation):
                raise TypeError(
                    "observations must contain only TraceTelemetryObservation, "
                    f"got {type(item).__name__}"
                )
        if type(self.window_truncated) is not bool:
            raise TypeError(
                "window_truncated must be a bool, "
                f"got {type(self.window_truncated).__name__}"
            )


@runtime_checkable
class TraceTelemetryReader(Protocol):
    """Narrow read-only operational telemetry seam for Increment 3B trace attachment.

    Accepts the exact traced task-ID scope collected from a successful
    authoritative projection, reads one bounded observation window of
    the existing ``agent.events`` stream in deterministic oldest-first
    order, filters to the supplied scope, and returns an immutable
    :class:`TraceTelemetryRead` value.

    The window holds at most ``TRACE_TELEMETRY_READ_LIMIT`` of the
    newest retained entries; one additional entry is requested on the
    same single ``XREVRANGE`` call only to detect truncation, never
    to extend the window. ``window_truncated`` reports whether more
    retained entries existed than the window inspected.

    Exposes no publish or mutation method, returns no ``AgentEvent``,
    no raw event dictionary, no ``AgentEvent.detail``, no routing
    dictionary, and no ``ToolExecutionTelemetry``. Uses the existing
    ``XREVRANGE`` authority on the existing stream; requires no new
    Redis key, command, ACL, replay, lock, transaction, generation
    counter, snapshot, or durable store. ``RedisGateway`` satisfies
    this protocol structurally, as does the in-memory fake used for
    Increment 3B tests.
    """

    async def read_trace_telemetry(
        self, task_ids: Collection[str]
    ) -> TraceTelemetryRead: ...


class StateReader(Protocol):
    async def agents(self) -> list[dict[str, Any]]: ...
    async def events(self, limit: int = 50) -> list[dict[str, str]]: ...
    async def routing_decision(self, task_id: str) -> dict[str, Any] | None: ...
    async def task_inference_telemetry(self, task_id: str) -> dict[str, Any] | None: ...


class TelemetryStorageError(RuntimeError):
    """Raised when telemetry storage or event stream is unavailable or read fails."""


class EventPublisher(Protocol):
    async def publish(self, event: AgentEvent) -> None: ...


@runtime_checkable
class RoutingRecorder(Protocol):
    async def record_routing_decision(self, decision: RoutingDecision) -> None: ...


class CandidateFinder(Protocol):
    async def execute(
        self,
        capability: AgentCapability | str,
        as_of: Any = None,
    ) -> list[AgentCandidate]: ...


class CapabilityRouter(Protocol):
    def route(self, prompt: str) -> AgentCapability: ...


@runtime_checkable
class AssessingCapabilityRouter(CapabilityRouter, Protocol):
    def assess(self, prompt: str) -> RoutingAssessment: ...


@runtime_checkable
class RoutingAdvisor(Protocol):
    async def advise(
        self,
        prompt: str,
        assessment: RoutingAssessment,
    ) -> AdvisorRecommendation: ...


class ResultReader(Protocol):
    async def get_result(self, task_id: str, now: str = "") -> dict[str, Any] | None: ...


class SnapshotNotConvergedError(RuntimeError):
    """The records kept changing while a consistent snapshot was being taken.

    Not a corruption error: the records may all be valid. The message never
    contains a task or wave identifier.
    """


class ResultSnapshotReader(Protocol):
    """Read a task's recorded result answer as of one instant.

    Never evaluates expiry and never writes. Composition must supply this
    explicitly; it is not detected from an object's methods.
    """

    async def read_result_snapshot(self, task_id: str) -> dict[str, Any] | None: ...


class CollaborationSnapshot(Protocol):
    """The records behind one collaboration response, all from one instant.

    Reads follow the same absence and corruption rules as the authoritative
    store. ``get_status`` reports the recorded status and never evaluates
    expiry. Asking for a record outside the snapshot is a programming error.
    """

    async def get_status(self, task_id: str) -> str | None: ...
    async def get_terminal_outcome(self, task_id: str) -> TerminalOutcome | None: ...
    async def get_canonical_result(self, task_id: str) -> TaskResult | None: ...
    async def get_lineage(self, task_id: str) -> TaskLineage | None: ...
    async def get_task_input(self, task_id: str, input_version: int = 1) -> TaskInput | None: ...
    async def get_required_capability(self, task_id: str) -> RequiredCapabilityRecord | None: ...
    async def get_latest_continuation_version(self, parent_task_id: str) -> int | None: ...
    async def get_continuation(
        self, parent_task_id: str, continuation_version: int = 1
    ) -> TaskContinuation | TaskContinuationV2 | None: ...
    async def get_accepted_delegation_wave(
        self, parent_task_id: str, wave_id: str
    ) -> AcceptedDelegationWave | None: ...
    async def get_resolved_delegation_wave(
        self, parent_task_id: str, wave_id: str
    ) -> ResolvedDelegationWave | None: ...


class CollaborationSnapshotReader(Protocol):
    """Capture a parent task's collaboration records as of one instant.

    Never evaluates expiry and never writes. Raises
    :class:`SnapshotNotConvergedError` if the wave keeps changing. Composition
    must supply this explicitly; it is not detected from an object's methods.
    """

    async def read_collaboration_snapshot(
        self, parent_task_id: str
    ) -> CollaborationSnapshot: ...
