"""Bounded operational telemetry attachment (Issue #36, Increment 3B, inert).

Governed by ADR-0013 (Accepted) and the human-approved frozen
Increment 3B decisions. Pure deterministic functions only: no I/O, no
clock, no randomness, no mutation of the input projection.

Attachment contract (exact ``(task_id, assignment_id)`` join):

- Telemetry attaches only when the observed ``task_id`` matches the
  authoritative task and the observed ``assignment_id`` matches an
  authoritative assignment of that task. ``expired_assignment_id``
  is provenance-only and never an independent attachment target.
- Task-only, turn-only, execution-kind-only, continuation-only,
  provider-only, or expired-assignment-only evidence never attaches.
- Envelope and nested correlation resolve independently per record:
  both present requires exact agreement, one present is used, both
  absent stays absent, and disagreement is ambiguity that never
  chooses a winner.
- Authoritative values always win: matching operational values
  corroborate, missing operational values are permitted, missing
  authoritative values are never filled from telemetry, and
  mismatched operational values exclude that record while marking
  the affected coverage partial.
- Exact duplicate safe projections collapse to one; conflicting safe
  projections are all excluded; unrelated non-conflicting records
  remain; any conflict marks the affected history partial.
- Unattached markers stay content-free, deduplicated by
  ``(task_id, assignment_id-or-empty, reason)`` and sorted by that
  key.

Telemetry never invalidates authoritative structure: malformed
operational evidence excludes the malformed content, adds the
applicable marker, and marks coverage partial while the authoritative
projection stays identical and the structural status is preserved
exactly.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace

from agent_contracts import (
    TRACE_MAX_NESTING_DEPTH,
    TRACE_RESPONSE_ALLOWLIST,
    TraceFallbackTransition,
    TraceInferenceAttempt,
    TraceRootProjection,
    TraceTaskProjection,
    TraceTurnProjection,
    TraceTurnTelemetry,
    TraceUnattachedTelemetry,
    check_no_credential_bearing_keys,
    compute_root_telemetry_status,
    reject_forbidden_trace_fields,
    trace_attempt_identity_key,
    trace_transition_identity_key,
)

from orchestrator.application.ports import (
    TraceTelemetryObservation,
    TraceTelemetryRead,
)
from orchestrator.domain.task import CorruptAuthoritativeRecordError

#: One bounded trace observation window per trace request. Repository
#: evidence: ``agent.events`` is written with ``maxlen=500,
#: approximate=True`` (orchestrator ``RedisGateway.publish`` and the
#: worker event bus), and ADR-0005/ADR-0013 record the same bounded
#: operational-log retention. The approximate trimming means the
#: stream itself may retain more than this limit, so it is the
#: maximum number of newest retained entries one trace request
#: inspects, never a claim about the total retained stream. The
#: narrow reader passes limit plus one as the explicit ``XREVRANGE``
#: count on a single call so a trace request never issues an
#: unbounded read, never paginates, and never invents an unrelated
#: limit; the extra entry only detects truncation and is never
#: retained.
TRACE_TELEMETRY_READ_LIMIT: int = 500

#: Terminal evidence that proves a telemetry-applicable turn existed.
#: ``claim_timed_out`` without a genuine claim/fence is the
#: legitimate no-inference path, never aged out.
_TERMINAL_EVIDENCE_STATUSES: frozenset[str] = frozenset({"completed", "failed"})


def _split_optional_text(value: object) -> tuple[str | None, bool]:
    """Split an observed correlation scalar into (clean value, is_invalid).

    ``None``/``""`` (including whitespace-only) means absent and is
    not invalid. A non-empty string cleans to its stripped form.
    Anything else is invalid and resolves as absent with a malformed
    signal; invalid content is never coerced.
    """
    if value is None:
        return None, False
    if isinstance(value, str):
        clean = value.strip()
        if not clean:
            return None, False
        return clean, False
    return None, True


def _split_optional_version(value: object) -> tuple[int | None, bool]:
    """Split an observed continuation version into (value, is_invalid)."""
    if value is None:
        return None, False
    if isinstance(value, str):
        clean = value.strip()
        if not clean:
            return None, False
        if clean.isdigit():
            number = int(clean)
            if number >= 1:
                return number, False
        return None, True
    if type(value) is bool or not isinstance(value, int) or value < 1:
        return None, True
    return value, False


def _resolve_observed(
    envelope: str | int | None, nested: str | int | None
) -> tuple[str | int | None, bool]:
    """Resolve one correlation field from envelope and nested values.

    Both present requires exact agreement; one present is used; both
    absent stays absent. Returns ``(value, is_ambiguous)``; ambiguity
    never chooses a winner.
    """
    if envelope is not None and nested is not None:
        if envelope == nested:
            return envelope, False
        return None, True
    if envelope is not None:
        return envelope, False
    if nested is not None:
        return nested, False
    return None, False


@dataclass(frozen=True)
class _ResolvedSide:
    """One record's resolved observed correlation plus validity signals."""

    is_attempt: bool
    assignment_id: str | None
    assignment_ambiguous: bool
    turn_id: str | None
    turn_ambiguous: bool
    execution_kind: str | None
    execution_kind_ambiguous: bool
    continuation_version: int | None
    continuation_version_ambiguous: bool
    malformed: bool


def _resolve_side(
    *,
    is_attempt: bool,
    envelope_assignment_id: object,
    envelope_turn_id: object,
    envelope_execution_kind: object,
    envelope_continuation_version: object,
    nested_assignment_id: object,
    nested_turn_id: object,
    nested_execution_kind: object,
    nested_continuation_version: object,
) -> _ResolvedSide:
    """Resolve envelope and nested correlation independently for one record."""
    malformed = False
    env_assignment, bad = _split_optional_text(envelope_assignment_id)
    malformed = malformed or bad
    env_turn, bad = _split_optional_text(envelope_turn_id)
    malformed = malformed or bad
    env_kind, bad = _split_optional_text(envelope_execution_kind)
    malformed = malformed or bad
    env_version, bad = _split_optional_version(envelope_continuation_version)
    malformed = malformed or bad
    nested_assignment, bad = _split_optional_text(nested_assignment_id)
    malformed = malformed or bad
    nested_turn, bad = _split_optional_text(nested_turn_id)
    malformed = malformed or bad
    nested_kind, bad = _split_optional_text(nested_execution_kind)
    malformed = malformed or bad
    nested_version, bad = _split_optional_version(nested_continuation_version)
    malformed = malformed or bad
    assignment_id, assignment_ambiguous = _resolve_observed(
        env_assignment, nested_assignment
    )
    turn_id, turn_ambiguous = _resolve_observed(env_turn, nested_turn)
    execution_kind, execution_kind_ambiguous = _resolve_observed(env_kind, nested_kind)
    continuation_version, continuation_version_ambiguous = _resolve_observed(
        env_version, nested_version
    )
    return _ResolvedSide(
        is_attempt=is_attempt,
        assignment_id=assignment_id,
        assignment_ambiguous=assignment_ambiguous,
        turn_id=turn_id,
        turn_ambiguous=turn_ambiguous,
        execution_kind=execution_kind,
        execution_kind_ambiguous=execution_kind_ambiguous,
        continuation_version=continuation_version,
        continuation_version_ambiguous=continuation_version_ambiguous,
        malformed=malformed,
    )


def _project_attempt(record: object) -> TraceInferenceAttempt:
    """Project one validated operational attempt to the trace-safe type.

    Copies only ``attempt_index``, ``provider_name``, ``status``,
    ``latency_ms``, and the constrained ``failure_reason``. Excluded
    fields (``model_name``, ``finish_reason``, ``status_code``, token
    counts, ``turn_id``, ``assignment_id``, ``execution_kind``,
    ``continuation_version``) may be present on a valid operational
    record but are ignored here and never copied. Raises on invalid
    content; invalid records are never silently coerced.
    """
    if not hasattr(record, "attempt_index"):
        raise TypeError(
            f"attempt record must carry attempt_index, got {type(record).__name__}"
        )
    return TraceInferenceAttempt(
        attempt_index=record.attempt_index,  # type: ignore[attr-defined]
        provider_name=record.provider_name,  # type: ignore[attr-defined]
        status=record.status,  # type: ignore[attr-defined]
        latency_ms=record.latency_ms,  # type: ignore[attr-defined]
        failure_reason=record.failure_reason,  # type: ignore[attr-defined]
    )


def _project_transition(record: object) -> TraceFallbackTransition:
    """Project one validated operational transition to the trace-safe type.

    Copies only ``attempt_index``, ``failed_provider``,
    ``target_provider``, and the constrained ``reason``. An
    unconstrained legacy free-text reason is rejected rather than
    sanitized. Raises on invalid content; never coerced.
    """
    if not hasattr(record, "attempt_index"):
        raise TypeError(
            f"transition record must carry attempt_index, got {type(record).__name__}"
        )
    return TraceFallbackTransition(
        attempt_index=record.attempt_index,  # type: ignore[attr-defined]
        failed_provider=record.failed_provider,  # type: ignore[attr-defined]
        target_provider=record.target_provider,  # type: ignore[attr-defined]
        reason=record.reason,  # type: ignore[attr-defined]
    )


class _AssignmentGroup:
    """Mutable per-(task, assignment) accumulation while attaching."""

    def __init__(self, *, task_id: str, assignment_id: str, turn_index: int) -> None:
        self.task_id = task_id
        self.assignment_id = assignment_id
        self.turn_index = turn_index
        # Each side: (stream_position, stream_order, record, observed turn_id).
        self.attempt_sides: list[
            tuple[tuple[int, int], int, object, str | None]
        ] = []
        self.transition_sides: list[
            tuple[tuple[int, int], int, object, str | None]
        ] = []
        self.partial = False
        self.referenced = False


def _classify_inference_applicability(turn: TraceTurnProjection) -> str:
    """Classify one telemetry-less turn over the accepted projection only.

    - Pre-assignment ``claim_timed_out`` with no genuine claim/fence is
      the legitimate no-inference path (never aged out, never partial).
    - Terminal completed/failed applicable turns with durable terminal
      evidence may be aged out.
    - Active, yielded, resumed, recovery, or otherwise nonterminal or
      uncertain turns are not recorded.
    - Uncertain classification chooses ``not_recorded`` rather than
      ``aged_out``; this helper never reaches into Redis or private
      assembler snapshots to strengthen an aged-out claim.
    """
    terminal = turn.terminal_status
    if (
        terminal == "claim_timed_out"
        and turn.claim_id is None
        and turn.fencing_epoch is None
    ):
        return "no_inference_path"
    if terminal in _TERMINAL_EVIDENCE_STATUSES:
        return "aged_out"
    if terminal == "claim_timed_out":
        return "aged_out"
    return "not_recorded"


def _assert_allowlisted(payload: object) -> None:
    """Fail closed when any response key leaves the trace allowlist."""
    if isinstance(payload, dict):
        for key, value in payload.items():
            if key not in TRACE_RESPONSE_ALLOWLIST:
                raise ValueError(f"response key {key!r} is not allowlisted")
            _assert_allowlisted(value)
    elif isinstance(payload, (list, tuple)):
        for item in payload:
            _assert_allowlisted(item)


def _dedupe_projected(
    projected: list[tuple[int, tuple[int, int], int, object, str | None]],
) -> tuple[dict[int, tuple[object, str | None]], bool]:
    """Deduplicate projected records by attempt index.

    Entries are ``(attempt_index, stream_position, stream_order,
    projected_record, observed_turn_id)``. Exact duplicate safe
    projections collapse to one; conflicting safe projections for one
    index are all excluded. Stream order is only a deterministic
    secondary ordering before deduplication, never conflict authority:
    conflicts drop every side regardless of order. Returns
    ``(survivors, had_conflict)`` with survivors mapping each index
    to ``(record, observed_turn_id)``.
    """
    grouped: dict[int, list[tuple[tuple[int, int], int, object, str | None]]] = {}
    for entry in projected:
        grouped.setdefault(entry[0], []).append(entry)
    survivors: dict[int, tuple[object, str | None]] = {}
    had_conflict = False
    for index in sorted(grouped):
        entries = sorted(grouped[index], key=lambda item: (item[1], item[2]))
        unique: list[tuple[tuple[int, int], int, object, str | None]] = []
        for entry in entries:
            if not any(entry[3] == kept[3] for kept in unique):
                unique.append(entry)
        if len(unique) > 1:
            had_conflict = True
            continue
        survivors[index] = (unique[0][3], unique[0][4])
    return survivors, had_conflict


def _build_group_telemetry(
    *,
    group: _AssignmentGroup,
    authoritative_turn: TraceTurnProjection,
    mark: Callable[[str], None],
) -> tuple[TraceTurnTelemetry | None, str, str | None]:
    """Build one turn's telemetry history, coverage, and turn-ID fill.

    Returns ``(telemetry_or_None, coverage, fill_turn_id_or_None)``.
    ``mark`` records an ``assignment_ambiguous`` marker for the
    enclosing task. Never invents assignment, claim, fence,
    execution-kind, continuation, agent, terminal, completion,
    recovery, or delegation identity.
    """
    # Cross-record turn ambiguity over the corroboration-passing sides,
    # evaluated before projection so a turn-less side is never lost
    # inside an exact-duplicate collapse: more than one distinct
    # operational turn ID with no authoritative anchor excludes every
    # turn-carrying side while safe turn-less records may remain.
    pre_turns: set[str] = {
        turn for _, _, _, turn in group.attempt_sides if turn is not None
    } | {turn for _, _, _, turn in group.transition_sides if turn is not None}
    if authoritative_turn.turn_id is None and len(pre_turns) > 1:
        group.partial = True
        mark("assignment_ambiguous")
        attempt_sides = [
            entry for entry in group.attempt_sides if entry[3] is None
        ]
        transition_sides = [
            entry for entry in group.transition_sides if entry[3] is None
        ]
    else:
        attempt_sides = list(group.attempt_sides)
        transition_sides = list(group.transition_sides)

    attempt_projected: list[tuple[int, tuple[int, int], int, object, str | None]] = []
    for position, order, record, observed_turn in sorted(
        attempt_sides, key=lambda item: (item[0], item[1])
    ):
        identity = trace_attempt_identity_key(
            group.task_id, group.assignment_id, record.attempt_index  # type: ignore[attr-defined]
        )
        try:
            projected = _project_attempt(record)
        except (TypeError, ValueError):
            group.partial = True
            mark("assignment_ambiguous")
            continue
        attempt_projected.append((identity[2], position, order, projected, observed_turn))
    transition_projected: list[
        tuple[int, tuple[int, int], int, object, str | None]
    ] = []
    for position, order, record, observed_turn in sorted(
        transition_sides, key=lambda item: (item[0], item[1])
    ):
        identity = trace_transition_identity_key(
            group.task_id, group.assignment_id, record.attempt_index  # type: ignore[attr-defined]
        )
        try:
            projected_transition = _project_transition(record)
        except (TypeError, ValueError):
            group.partial = True
            mark("assignment_ambiguous")
            continue
        transition_projected.append(
            (identity[2], position, order, projected_transition, observed_turn)
        )

    attempts, attempts_conflict = _dedupe_projected(attempt_projected)
    if attempts_conflict:
        group.partial = True
        mark("assignment_ambiguous")
    transitions, transitions_conflict = _dedupe_projected(transition_projected)
    if transitions_conflict:
        group.partial = True
        mark("assignment_ambiguous")

    # Turn fill from the final surviving safe evidence: pre-filtering
    # above guarantees at most one distinct operational turn ID when
    # the authoritative turn is absent, so a single survivor fills the
    # honest historical turn and removes the not_retained marker.
    surviving_turns: set[str] = {
        turn for _, turn in attempts.values() if turn is not None
    } | {turn for _, turn in transitions.values() if turn is not None}
    fill_turn_id: str | None = None
    if authoritative_turn.turn_id is None and len(surviving_turns) == 1:
        (fill_turn_id,) = tuple(sorted(surviving_turns))

    ordered_attempts = [record for _, (record, _) in sorted(attempts.items())]
    ordered_transitions = [record for _, (record, _) in sorted(transitions.items())]
    # Topology validation: omit orphan/dangling/provider-mismatched
    # transitions and mark partial; never weaken the constructor.
    by_index: dict[int, TraceInferenceAttempt] = {
        attempt.attempt_index: attempt  # type: ignore[union-attr]
        for attempt in ordered_attempts
    }
    kept_transitions: list[TraceFallbackTransition] = []
    for transition in ordered_transitions:
        source = by_index.get(transition.attempt_index)  # type: ignore[union-attr]
        target = by_index.get(transition.attempt_index + 1)  # type: ignore[union-attr]
        if (
            source is None
            or target is None
            or transition.failed_provider != source.provider_name  # type: ignore[union-attr]
            or transition.target_provider != target.provider_name  # type: ignore[union-attr]
        ):
            group.partial = True
            continue
        kept_transitions.append(transition)  # type: ignore[arg-type]

    if not ordered_attempts and not kept_transitions:
        if group.referenced:
            mark("assignment_ambiguous")
            return None, "partial", None
        return None, _classify_inference_applicability(authoritative_turn), None

    desired = "partial" if group.partial else "complete"
    try:
        telemetry = TraceTurnTelemetry(
            attempts=tuple(ordered_attempts),
            fallback_transitions=tuple(kept_transitions),
            history_status=desired,
        )
    except ValueError:
        if desired != "complete":
            raise
        telemetry = TraceTurnTelemetry(
            attempts=tuple(ordered_attempts),
            fallback_transitions=tuple(kept_transitions),
            history_status="partial",
        )
    return telemetry, telemetry.history_status, fill_turn_id


def _nested_correlation(record: object) -> tuple[object, object, object, object]:
    """Read nested correlation from a typed operational record, if present."""
    if record is None:
        return None, None, None, None
    return (
        getattr(record, "assignment_id", None),
        getattr(record, "turn_id", None),
        getattr(record, "execution_kind", None),
        getattr(record, "continuation_version", None),
    )


def attach_telemetry_to_trace(
    projection: TraceRootProjection,
    read: TraceTelemetryRead | Sequence[TraceTelemetryObservation],
) -> TraceRootProjection:
    """Attach bounded operational telemetry to an authoritative projection.

    Pure and deterministic: never mutates the input projection, builds
    authoritative task/assignment maps from the projection, keeps task
    scopes separate, ignores untraced tasks, applies the frozen
    join/corroboration decisions, projects only ``TraceInferenceAttempt``
    and ``TraceFallbackTransition``, reconstructs immutable trace
    contracts, computes telemetry status with the accepted Increment
    3A helper, and reruns the final privacy checks.

    Accepts the typed :class:`TraceTelemetryRead` produced by the
    narrow reader; a bare observation sequence remains accepted as a
    non-truncated read for direct pure-function callers. A truncated
    window can never prove completeness: when
    ``window_truncated`` is ``True`` the final root telemetry status
    is always ``partial``, because the unread retained prefix may hold
    matching, conflicting, malformed, or unattached evidence for any
    traced task. Structural status is never altered by truncation.

    Raises :class:`CorruptAuthoritativeRecordError` on duplicate
    authoritative assignment IDs within one task (internal fail-closed
    condition) and :class:`TypeError` on mistyped inputs.
    """
    if not isinstance(projection, TraceRootProjection):
        raise TypeError(
            "projection must be a TraceRootProjection, "
            f"got {type(projection).__name__}"
        )
    window_truncated = False
    if isinstance(read, TraceTelemetryRead):
        observations: Sequence[TraceTelemetryObservation] = read.observations
        window_truncated = read.window_truncated
    else:
        if isinstance(read, (str, bytes)) or not isinstance(read, Sequence):
            raise TypeError(
                "read must be a TraceTelemetryRead or a sequence "
                "of TraceTelemetryObservation"
            )
        observations = read
    for observation in observations:
        if not isinstance(observation, TraceTelemetryObservation):
            raise TypeError(
                "observations must contain only TraceTelemetryObservation, "
                f"got {type(observation).__name__}"
            )

    tasks: list[TraceTaskProjection] = list(projection.tasks)
    scope = {task.task_id for task in tasks}
    authoritative: dict[str, dict[str, int]] = {}
    for task in tasks:
        per_task: dict[str, int] = {}
        for index, turn in enumerate(task.turns):
            if turn.assignment_id in per_task:
                raise CorruptAuthoritativeRecordError(
                    f"Duplicate authoritative assignment ID "
                    f"'{turn.assignment_id}' for task '{task.task_id}'"
                )
            per_task[turn.assignment_id] = index
        authoritative[task.task_id] = per_task

    groups: dict[tuple[str, str], _AssignmentGroup] = {}
    for task in tasks:
        for index, turn in enumerate(task.turns):
            key = (task.task_id, turn.assignment_id)
            groups[key] = _AssignmentGroup(
                task_id=task.task_id,
                assignment_id=turn.assignment_id,
                turn_index=index,
            )

    markers: dict[tuple[str, str, str], TraceUnattachedTelemetry] = {}

    def _mark(task_id: str, assignment_id: str | None, reason: str) -> None:
        key = (task_id, assignment_id or "", reason)
        if key not in markers:
            markers[key] = TraceUnattachedTelemetry(
                task_id=task_id,
                assignment_id=assignment_id,
                reason=reason,
            )

    task_by_id = {task.task_id: task for task in tasks}
    ordered = sorted(
        (obs for obs in observations if obs.task_id in scope),
        key=lambda obs: (obs.stream_position, obs.stream_order),
    )
    for obs in ordered:
        task_id = obs.task_id
        if task_id is None or task_id not in authoritative:
            continue  # Unreachable: the scope filter above already narrowed this.
        known = authoritative[task_id]
        author_turns = task_by_id[task_id].turns
        sides: list[tuple[bool, object]] = []
        if obs.attempt is not None:
            sides.append((True, obs.attempt))
        if obs.transition is not None:
            sides.append((False, obs.transition))
        side_malformed_only = obs.is_malformed and not sides
        for is_attempt, record in sides:
            nested = _nested_correlation(record)
            resolved = _resolve_side(
                is_attempt=is_attempt,
                envelope_assignment_id=obs.envelope_assignment_id,
                envelope_turn_id=obs.envelope_turn_id,
                envelope_execution_kind=obs.envelope_execution_kind,
                envelope_continuation_version=obs.envelope_continuation_version,
                nested_assignment_id=nested[0],
                nested_turn_id=nested[1],
                nested_execution_kind=nested[2],
                nested_continuation_version=nested[3],
            )
            tainted = obs.is_malformed or resolved.malformed
            if resolved.assignment_ambiguous:
                _mark(task_id, None, "assignment_ambiguous")
                continue
            if resolved.assignment_id is None:
                _mark(task_id, None, "assignment_absent")
                continue
            if resolved.assignment_id not in known:
                _mark(task_id, resolved.assignment_id, "assignment_unrecognized")
                continue
            group = groups[(task_id, resolved.assignment_id)]
            group.referenced = True
            if tainted:
                group.partial = True
            authoritative_turn = author_turns[known[resolved.assignment_id]]
            if resolved.turn_ambiguous:
                _mark(task_id, resolved.assignment_id, "assignment_ambiguous")
                group.partial = True
                continue
            if (
                resolved.execution_kind_ambiguous
                or resolved.continuation_version_ambiguous
            ):
                _mark(task_id, resolved.assignment_id, "assignment_ambiguous")
                group.partial = True
                continue
            if authoritative_turn.execution_kind is not None and (
                resolved.execution_kind is not None
                and resolved.execution_kind != authoritative_turn.execution_kind
            ):
                _mark(task_id, resolved.assignment_id, "assignment_ambiguous")
                group.partial = True
                continue
            if authoritative_turn.continuation_version is not None and (
                resolved.continuation_version is not None
                and resolved.continuation_version
                != authoritative_turn.continuation_version
            ):
                _mark(task_id, resolved.assignment_id, "assignment_ambiguous")
                group.partial = True
                continue
            if authoritative_turn.turn_id is not None and (
                resolved.turn_id is not None
                and resolved.turn_id != authoritative_turn.turn_id
            ):
                _mark(task_id, resolved.assignment_id, "assignment_ambiguous")
                group.partial = True
                continue
            entry = (obs.stream_position, obs.stream_order, record, resolved.turn_id)
            if is_attempt:
                group.attempt_sides.append(entry)
            else:
                group.transition_sides.append(entry)
        if side_malformed_only:
            # Malformed content with no valid record: resolve the
            # envelope-only assignment for marker classification.
            resolved = _resolve_side(
                is_attempt=True,
                envelope_assignment_id=obs.envelope_assignment_id,
                envelope_turn_id=obs.envelope_turn_id,
                envelope_execution_kind=obs.envelope_execution_kind,
                envelope_continuation_version=obs.envelope_continuation_version,
                nested_assignment_id=None,
                nested_turn_id=None,
                nested_execution_kind=None,
                nested_continuation_version=None,
            )
            if resolved.assignment_ambiguous:
                _mark(task_id, None, "assignment_ambiguous")
            elif resolved.assignment_id is None:
                _mark(task_id, None, "assignment_absent")
            elif resolved.assignment_id not in known:
                _mark(task_id, resolved.assignment_id, "assignment_unrecognized")
            else:
                group = groups[(task_id, resolved.assignment_id)]
                group.referenced = True
                group.partial = True

    new_tasks: list[TraceTaskProjection] = []
    coverages: list[str] = []
    for task in tasks:
        known = authoritative[task.task_id]
        rebuilt_turns: list[TraceTurnProjection] = list(task.turns)
        for assignment_id, turn_index in known.items():
            group = groups[(task.task_id, assignment_id)]
            authoritative_turn = task.turns[turn_index]
            telemetry, coverage, fill_turn_id = _build_group_telemetry(
                group=group,
                authoritative_turn=authoritative_turn,
                mark=lambda reason, _task_id=task.task_id,
                _assignment_id=assignment_id: _mark(
                    _task_id, _assignment_id, reason
                ),
            )
            coverages.append(coverage)
            if telemetry is not None:
                if fill_turn_id is not None:
                    rebuilt_turns[turn_index] = replace(
                        authoritative_turn,
                        turn_id=fill_turn_id,
                        turn_identity_status=None,
                        telemetry=telemetry,
                    )
                else:
                    rebuilt_turns[turn_index] = replace(
                        authoritative_turn,
                        telemetry=telemetry,
                    )
        task_markers = sorted(
            (marker for key, marker in markers.items() if key[0] == task.task_id),
            key=lambda item: (
                item.task_id,
                item.assignment_id or "",
                item.reason,
            ),
        )
        new_tasks.append(
            replace(
                task,
                turns=tuple(rebuilt_turns),
                unattached_telemetry=tuple(task_markers),
            )
        )

    telemetry_status = compute_root_telemetry_status(
        coverages, has_unattached_telemetry=bool(markers)
    )
    if window_truncated:
        # A truncated observation window cannot prove completeness for
        # the requested scope: the unread retained prefix may hold
        # matching, conflicting, malformed, or unattached evidence, so
        # the honest root status is always partial. No marker is added
        # for truncation itself and structural status is untouched.
        telemetry_status = "partial"
    enriched = TraceRootProjection(
        root_task_id=projection.root_task_id,
        structural_status=projection.structural_status,
        telemetry_status=telemetry_status,
        tasks=tuple(new_tasks),
        version=projection.version,
    )
    if enriched.structural_status != projection.structural_status:
        raise CorruptAuthoritativeRecordError(
            "Telemetry attachment altered the authoritative structural status"
        )
    payload = enriched.to_dict()
    check_no_credential_bearing_keys(
        payload, "attach_telemetry_to_trace", max_depth=TRACE_MAX_NESTING_DEPTH
    )
    reject_forbidden_trace_fields(payload, "attach_telemetry_to_trace")
    _assert_allowlisted(payload)
    return enriched
