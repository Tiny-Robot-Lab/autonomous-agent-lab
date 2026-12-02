"""Versioned observational trace projection contracts (Issue #36, Increment 1).

Governed by ADR-0013 (Accepted): the trace is a strictly observational,
read-only projection assembled from existing authoritative records and
bounded sanitized telemetry. This module defines the inert contract
boundary only:

- versioned response dataclasses with unknown-field rejection;
- separate authoritative structural and operational telemetry
  completeness vocabularies;
- durable turn correlation with honest absence semantics
  (``assignment_id`` durable handle, optional ``turn_id``,
  ``turn_identity_status = "not_retained"`` marker);
- exact ``(task_id, assignment_id)`` telemetry join contract;
- explicit response allowlist and hard denylist with nested
  forbidden-field scanning (exact normalized enumeration, never
  broad substring matching);
- one-preferred-source map for every externally returnable field;
- validation-only record list kept separate from projected fields.

This module introduces no writer, store, index, assembler, route,
authorization wiring, Redis access, or lifecycle mutation. It reads
nothing and attaches no telemetry; it only validates and represents
the projection boundary so a future assembler can be reviewed against
a test-detectable contract.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Any

from .active_claim import ALLOWED_CLAIM_EXECUTION_KINDS, ALLOWED_PRIOR_CLAIMABLE_STATUSES
from .messages import VALID_INFERENCE_EXECUTION_STATUSES
from .recovery import ALLOWED_RECOVERY_DISPOSITIONS
from .serialization import (
    canonical_json_dumps,
    check_no_credential_bearing_keys,
    tokenize_key_name,
)
from .terminal_completion import (
    ALLOWED_COMPLETION_FAILURE_CODES,
    ALLOWED_COMPLETION_TERMINAL_STATUSES,
    CLAIM_TIMED_OUT_SAFE_SUMMARY,
    SAFE_COMPLETION_SUMMARIES,
)

TRACE_CONTRACT_VERSION: int = 1

# Decision 9: authoritative structural status vocabulary (exact).
TRACE_STRUCTURAL_STATUSES: frozenset[str] = frozenset({
    "complete",
    "in_progress",
    "unavailable",
})

# Decision 9: operational telemetry status vocabulary (exact).
TRACE_TELEMETRY_STATUSES: frozenset[str] = frozenset({
    "complete",
    "partial",
    "aged_out",
    "not_recorded",
})

# Decision 9: trace-level ``not_recorded`` maps to the existing
# ``no_inference_recorded`` projection outcome (zero matching events with
# no durable terminal evidence). ``aged_out`` continues to require durable
# terminal evidence that telemetry once had a turn to belong to.
INFERENCE_HISTORY_NO_RECORD_STATUS: str = "no_inference_recorded"

# Decision 5: honest unavailability marker used when a historical
# ``turn_id`` is unavailable. Never fabricate or derive a ``turn_id``.
TURN_IDENTITY_NOT_RETAINED: str = "not_retained"
ALLOWED_TURN_IDENTITY_STATUSES: frozenset[str] = frozenset({
    TURN_IDENTITY_NOT_RETAINED,
})

# Decision 5: safe unmatched telemetry stays task-level/unattached and
# marks telemetry completeness ``partial``. It never fabricates a turn
# and never alters authoritative structural status.
TELEMETRY_STATUS_FOR_UNATTACHED_TELEMETRY: str = "partial"

# Reasons an observed telemetry item stays unattached at task level.
ALLOWED_UNATTACHED_TELEMETRY_REASONS: frozenset[str] = frozenset({
    "assignment_absent",
    "assignment_unrecognized",
    "assignment_ambiguous",
})

# Increment 3A: bounded per-turn telemetry history completeness (exact).
# ``complete`` requires contiguous attempts beginning at 0 with every
# transition endpoint matched; ``partial`` retains only safe
# non-conflicting projected records while signalling a gap, conflict,
# malformed discarded record, duplicate disagreement, or missing endpoint
# in the observed evidence. ``aged_out``/``not_recorded`` never appear at
# the individual telemetry-object level; they belong to the enclosing
# root telemetry status.
TRACE_TURN_TELEMETRY_HISTORY_STATUSES: frozenset[str] = frozenset({
    "complete",
    "partial",
})

# Increment 3A: closed per-turn coverage classification for the pure root
# aggregation helper. ``complete``/``partial`` describe attached history;
# ``aged_out`` means no attached telemetry but durable terminal evidence
# proves a telemetry-applicable turn existed; ``not_recorded`` means no
# attached telemetry and available evidence cannot prove emission or
# retention; ``no_inference_path`` marks a legitimate path known not to
# emit inference telemetry (never forces partial, never aged_out).
TRACE_TURN_TELEMETRY_COVERAGES: frozenset[str] = frozenset({
    "complete",
    "partial",
    "aged_out",
    "not_recorded",
    "no_inference_path",
})

# Constrained trace-safe reason vocabulary for fallback transitions.
# The operational FallbackTransition accepts arbitrary non-empty text;
# trace v1 requires the closed ``[a-z0-9_]+`` form and never silently
# sanitizes free text into it.
TRACE_CONSTRAINED_REASON_PATTERN: str = r"[a-z0-9_]+"

TRACE_RESPONSE_ALLOWLIST: frozenset[str] = frozenset({
    # Envelope and assembly structure (projection-derived).
    "version",
    "root_task_id",
    "structural_status",
    "telemetry_status",
    "tasks",
    # Per-task lineage and membership.
    "task_id",
    "parent_task_id",
    "child_task_ids",
    "turns",
    "routing",
    "unattached_telemetry",
    # Durable and live turn correlation (operator correlation identifiers).
    "assignment_id",
    "expired_assignment_id",
    "claim_id",
    "expired_claim_id",
    "fencing_epoch",
    "expired_fencing_epoch",
    "continuation_version",
    "turn_id",
    "turn_identity_status",
    "execution_kind",
    "bound_agent_id",
    # Delegation, completion, recovery, and wave correlation.
    "proposal_id",
    "delegation_decision_id",
    "completion_command_id",
    "outcome_id",
    "terminal_status",
    "failure_code",
    "safe_summary",
    "recovery_decision_id",
    "disposition",
    "restored_status",
    "wave_id",
    # Routing selection identifiers only (never rationale or candidates).
    "prompt_classification",
    "required_capabilities",
    "selected_agent_id",
    "dispatch_target",
    # Task-level unattached telemetry classification (``assignment_id``
    # above is reused here; ``reason`` classifies why it stays unattached
    # and also carries the constrained fallback-transition reason).
    "reason",
    # Bounded safe per-turn telemetry projection (trace-specific types only;
    # raw operational dictionaries never cross).
    "telemetry",
    "history_status",
    "attempts",
    "fallback_transitions",
    "attempt_index",
    "provider_name",
    "status",
    "latency_ms",
    "failure_reason",
    "failed_provider",
    "target_provider",
})


def normalize_trace_field_key(key: str) -> str:
    """Normalize a response key for denylist comparison.

    Uses the repository's established delimiter/case normalization
    discipline (camelCase splitting plus ``_``/``-``/``.``/whitespace
    delimiters, lowercased) so known aliases such as
    ``runtimePrincipalId`` or ``runtime-principal-id`` match their
    canonical ``runtime_principal_id`` denylist entry. Comparison is
    exact equality against the enumerated denylist; no substring
    matching is performed, so allowed executor identifiers such as
    ``bound_agent_id``, ``selected_agent_id``, ``dispatch_target``,
    and ordinary ``agent_id`` are never rejected by resemblance.
    """
    if not isinstance(key, str):
        raise TypeError(f"trace field key must be a string, got {type(key).__name__}")
    return "_".join(tokenize_key_name(key.strip()))


# Decision 11 hard denylist: exact response-key spellings and known aliases
# that must never cross the trace boundary, at any nesting level. Entries
# are stored in normalized form (see ``normalize_trace_field_key``) and
# compared by exact equality only. Comments record the authoritative
# spelling or contract each entry covers.
TRACE_RESPONSE_DENYLIST: frozenset[str] = frozenset({
    # AgentEvent.detail.
    "detail",
    # TaskRequested.prompt and task-input content.
    "prompt",
    "task_input",
    "task_input_reference",
    "child_task_execution_material",
    # TaskResult.output and specialist contribution text.
    "output",
    "text",
    "contribution_bundle",
    "contribution_bundles",
    "contribution",
    "contributions",
    "child_contribution",
    "child_contributions",
    # Evidence, source content, source URLs, and unrestricted source metadata.
    "evidence",
    "source",
    "sources",
    "source_content",
    "source_metadata",
    "source_url",
    "source_urls",
    "url",
    "urls",
    "content",
    "metadata",
    # Artifact payloads/references (trace v1 projects none).
    "artifact_reference",
    "artifact_references",
    "artifacts",
    "stage_artifact",
    "stage_artifacts",
    # Continuation context/control payloads.
    "continuation_context",
    "resumed_continuation_context",
    "control_fields",
    # Unrestricted routing/event dictionaries and candidate data.
    "routing_decision",
    "candidates_evaluated",
    "agent_event",
    "agent_events",
    "events",
    # Routing rationale and free-text routing provenance reasons.
    "rationale",
    "final_selection_reason",
    "deterministic_assessment_reason",
    "advisor_reason",
    "provenance",
    # Proof material.
    "assignment_proof",
    "proof_digest",
    "proof",
    "token_digest",
    # Tokens and authorization headers.
    "token",
    "tokens",
    "bearer",
    "bearer_token",
    "authorization",
    "authorization_header",
    "access_token",
    "auth_token",
    "refresh_token",
    "id_token",
    "client_secret",
    "api_key",
    "apikey",
    "secret",
    "secret_key",
    "secrets",
    "password",
    "credential",
    "credentials",
    # Raw authenticated-principal identity by semantics (exact enumeration).
    "runtime_principal_id",
    "operator_principal_id",
    "principal_id",
    "issued_to_principal_id",
    "principal",
    "principals",
    "operator_principal",
    "credential_subject",
    "credential_subjects",
    "authentication_subject",
    "authentication_subjects",
    "subject",
    "subjects",
    "actor",
    "actors",
    "principal_digest",
    "principal_digests",
    "digest",
    "digests",
    "semantic_fingerprint",
    # Raw authentication claims.
    "claims",
    "raw_claims",
    "authentication_claims",
    "auth_claims",
    # Raw exceptions and tracebacks.
    "exception",
    "exceptions",
    "raw_exception",
    "error",
    "error_body",
    "error_detail",
    "error_message",
    "error_text",
    "failure_text",
    "raw_error",
    "stack_trace",
    "stacktrace",
    "traceback",
    "tracebacks",
    # Provider response bodies (raw inference/provider payloads).
    "provider_body",
    "provider_error",
    "provider_response",
    "response_body",
    # Raw operational telemetry containers (only join-key scalars cross).
    "inference_telemetry",
    "tool_execution_telemetry",
    "fallback_transition",
    "error_code",
})


def _check_denylist_key(key: str, context: str) -> None:
    """Fail closed when a single response key matches the hard denylist."""
    normalized = normalize_trace_field_key(key)
    if normalized in TRACE_RESPONSE_DENYLIST:
        raise ValueError(f"Denylisted trace field '{key.strip()}' is forbidden in {context}")


TRACE_MAX_NESTING_DEPTH: int = 8


def reject_forbidden_trace_fields(value: Any, context: str, _depth: int = 0) -> None:
    """Recursively reject denylisted keys at any nesting level.

    Pure, deterministic, and inert: inspects key names only (never values),
    uses exact normalized enumeration without substring matching, and
    fails closed on the first denylisted hit. Depth-bounded at
    ``TRACE_MAX_NESTING_DEPTH`` (8) to accommodate the bounded per-turn
    telemetry nesting ``tasks -> turns -> telemetry -> attempts`` while
    remaining fail-closed beyond that bound.
    """
    if _depth > TRACE_MAX_NESTING_DEPTH:
        raise ValueError(
            f"{context} exceeds maximum structural nesting depth of {TRACE_MAX_NESTING_DEPTH}"
        )
    if isinstance(value, Mapping):
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"{context} key must be a string, got {type(k).__name__}")
            _check_denylist_key(k, context)
            reject_forbidden_trace_fields(v, context, _depth + 1)
    elif isinstance(value, (list, tuple)):
        for item in value:
            reject_forbidden_trace_fields(item, context, _depth + 1)


def validate_structural_status(status: str) -> str:
    """Validate an authoritative structural completeness value (exact vocabulary)."""
    if not isinstance(status, str):
        raise TypeError(f"structural_status must be a string, got {type(status).__name__}")
    clean = status.strip()
    if clean not in TRACE_STRUCTURAL_STATUSES:
        raise ValueError(
            f"Unsupported structural_status '{status}'. Allowed: {sorted(TRACE_STRUCTURAL_STATUSES)}"
        )
    return clean


def validate_telemetry_status(status: str) -> str:
    """Validate an operational telemetry completeness value (exact vocabulary)."""
    if not isinstance(status, str):
        raise TypeError(f"telemetry_status must be a string, got {type(status).__name__}")
    clean = status.strip()
    if clean not in TRACE_TELEMETRY_STATUSES:
        raise ValueError(
            f"Unsupported telemetry_status '{status}'. Allowed: {sorted(TRACE_TELEMETRY_STATUSES)}"
        )
    return clean


def trace_telemetry_to_history_status(telemetry_status: str) -> str | None:
    """Map a trace telemetry status to the inference-history projection outcome.

    Only the trace-level ``not_recorded`` value maps, to the existing
    ``no_inference_recorded`` outcome. Every other telemetry status has
    no history-outcome mapping and returns ``None``; in particular this
    mapping never invents an ``aged_out`` distinction the evidence cannot
    prove.
    """
    clean = validate_telemetry_status(telemetry_status)
    if clean == "not_recorded":
        return INFERENCE_HISTORY_NO_RECORD_STATUS
    return None


def validate_turn_telemetry_history_status(status: str) -> str:
    """Validate a per-turn telemetry history completeness value (exact)."""
    if not isinstance(status, str):
        raise TypeError(f"history_status must be a string, got {type(status).__name__}")
    clean = status.strip()
    if clean not in TRACE_TURN_TELEMETRY_HISTORY_STATUSES:
        raise ValueError(
            f"Unsupported history_status '{status}'. Allowed: {sorted(TRACE_TURN_TELEMETRY_HISTORY_STATUSES)}"
        )
    return clean


def validate_turn_telemetry_coverage(coverage: str) -> str:
    """Validate a per-turn coverage classification for root aggregation."""
    if not isinstance(coverage, str):
        raise TypeError(f"turn coverage must be a string, got {type(coverage).__name__}")
    clean = coverage.strip()
    if clean not in TRACE_TURN_TELEMETRY_COVERAGES:
        raise ValueError(
            f"Unsupported turn coverage '{coverage}'. Allowed: {sorted(TRACE_TURN_TELEMETRY_COVERAGES)}"
        )
    return clean


def compute_root_telemetry_status(
    turn_coverages: Collection[str],
    has_unattached_telemetry: bool = False,
) -> str:
    """Compute only the root telemetry status from classified turn observations.

    Pure, deterministic, and inert: reads no events and changes no
    structure. Each entry of ``turn_coverages`` is one already-classified
    authoritative turn (``complete``, ``partial``, ``aged_out``,
    ``not_recorded``, or ``no_inference_path``). ``has_unattached_telemetry``
    signals task-level unattached telemetry observed anywhere in the root.

    Aggregation semantics (Increment 3A):

    - any unattached telemetry => ``partial``;
    - any ``partial`` turn => ``partial``;
    - every applicable turn ``complete`` with no unattached => ``complete``;
    - no retained telemetry but durable terminal evidence proves one or more
      applicable turns existed => ``aged_out``;
    - no retained telemetry and evidence cannot prove emission => ``not_recorded``;
    - ``no_inference_path`` never forces ``partial`` and is never ``aged_out``;
    - mixed ``complete`` with ``aged_out``/``not_recorded`` => ``partial``;
    - an active applicable turn with no telemetry and no proof is
      ``not_recorded`` only when every applicable turn is in that state;
      otherwise mixed coverage is ``partial``.
    - structural status is not an input; ``unavailable`` is never returned.
    """
    if type(has_unattached_telemetry) is not bool:
        raise TypeError(
            "has_unattached_telemetry must be a bool, "
            f"got {type(has_unattached_telemetry).__name__}"
        )
    if isinstance(turn_coverages, (str, bytes)):
        raise TypeError("turn_coverages must be a collection of strings, not a string")
    try:
        coverages = list(turn_coverages)  # type: ignore[arg-type]
    except TypeError as exc:
        raise TypeError("turn_coverages must be a collection of strings") from exc
    clean: list[str] = [validate_turn_telemetry_coverage(c) for c in coverages]
    if has_unattached_telemetry:
        return validate_telemetry_status("partial")
    if any(c == "partial" for c in clean):
        return validate_telemetry_status("partial")
    has_complete = any(c == "complete" for c in clean)
    has_aged = any(c == "aged_out" for c in clean)
    has_unknown = any(c == "not_recorded" for c in clean)
    applicable = [c for c in clean if c != "no_inference_path"]
    if has_complete:
        if has_aged or has_unknown:
            return validate_telemetry_status("partial")
        return validate_telemetry_status("complete")
    if not applicable:
        return validate_telemetry_status("not_recorded")
    if has_aged:
        return validate_telemetry_status("aged_out")
    return validate_telemetry_status("not_recorded")


def trace_attempt_identity_key(
    task_id: str,
    assignment_id: str,
    attempt_index: int,
) -> tuple[str, str, int]:
    """Return the duplicate/conflict identity for a trace inference attempt.

    The nested projection omits ``task_id``/``assignment_id`` because the
    enclosing authoritative turn supplies them; this helper reattaches them
    to form the Increment 3B identity ``(task_id, assignment_id,
    attempt_index)`` without reading any event. Different assignments may
    reuse the same ``attempt_index`` without conflict; ``turn_id``,
    ``execution_kind``, and ``continuation_version`` are corroboration only
    and never part of identity.
    """
    if not isinstance(task_id, str) or not task_id.strip():
        raise ValueError("task_id must be a non-empty string")
    if not isinstance(assignment_id, str) or not assignment_id.strip():
        raise ValueError("assignment_id must be a non-empty string")
    if type(attempt_index) is bool or not isinstance(attempt_index, int):
        raise TypeError(f"attempt_index must be an int, got {type(attempt_index).__name__}")
    if attempt_index < 0:
        raise ValueError(f"attempt_index must be a non-negative integer, got {attempt_index!r}")
    return (task_id.strip(), assignment_id.strip(), attempt_index)


def trace_transition_identity_key(
    task_id: str,
    assignment_id: str,
    attempt_index: int,
) -> tuple[str, str, int]:
    """Return the duplicate/conflict identity for a trace fallback transition.

    Same ``(task_id, assignment_id, attempt_index)`` shape as attempts; the
    nested type omits the enclosing join keys. ``turn_id`` is corroboration
    only and never part of identity.
    """
    return trace_attempt_identity_key(task_id, assignment_id, attempt_index)


def validate_turn_id_corroboration(
    *,
    authoritative_turn_id: str | None,
    telemetry_turn_ids: Collection[str | None],
) -> str | None:
    """Validate telemetry ``turn_id`` corroboration without attaching anything.

    Pure and inert: assumes the caller already established the exact
    ``(task_id, assignment_id)`` join; ``turn_id`` alone never authorizes
    attachment. Rules: if the authoritative turn already has a ``turn_id``,
    every retained telemetry ``turn_id`` must match it; if the authoritative
    retired turn has no ``turn_id`` and matched telemetry carries a single
    unambiguous ``turn_id``, that value is returned as the projectable
    candidate (this increment does not project it); two different telemetry
    ``turn_id`` values for the same assignment are ambiguous and raise;
    absent ``turn_id`` never blocks an otherwise valid assignment join.
    """
    if authoritative_turn_id is not None:
        if not isinstance(authoritative_turn_id, str) or not authoritative_turn_id.strip():
            raise ValueError("authoritative_turn_id must be a non-empty string or None")
        clean_authoritative = authoritative_turn_id.strip()
    else:
        clean_authoritative = None
    if isinstance(telemetry_turn_ids, (str, bytes)) or telemetry_turn_ids is None:
        raise TypeError("telemetry_turn_ids must be a collection of strings and/or None")
    try:
        raw_ids = list(telemetry_turn_ids)  # type: ignore[arg-type]
    except TypeError as exc:
        raise TypeError("telemetry_turn_ids must be a collection of strings and/or None") from exc
    distinct: set[str] = set()
    for candidate in raw_ids:
        if candidate is None:
            continue
        if not isinstance(candidate, str) or not candidate.strip():
            raise ValueError("telemetry turn_id entries must be non-empty strings or None")
        distinct.add(candidate.strip())
    if clean_authoritative is not None:
        for candidate in distinct:
            if candidate != clean_authoritative:
                raise ValueError(
                    "telemetry turn_id conflicts with authoritative turn_id; "
                    "telemetry stays unattached and never changes authoritative structure"
                )
        return clean_authoritative
    if not distinct:
        return None
    if len(distinct) > 1:
        raise ValueError(
            "ambiguous telemetry turn_ids for the same authoritative assignment; "
            "must not choose one"
        )
    (only,) = tuple(sorted(distinct))
    return only


@dataclass(frozen=True)
class TraceFieldSource:
    """One preferred source rule for a single externally returnable trace field.

    ``activity`` distinguishes the live claim source (``active``) from
    durable audit sources (``retired``); ``both`` means the live record
    while a turn is live and the named audit records after retirement.
    ``projection`` marks envelope and assembly-derived fields computed by
    the projection itself rather than read from a record. ``immutable``
    marks delegation bindings fixed at acceptance time. ``restricted``
    marks operator correlation identifiers (never credentials, never
    authority); ``False`` marks ordinary structural fields.
    """

    response_field: str
    meaning: str
    preferred_source: str
    activity: str
    cardinality: str
    restricted: bool


TRACE_FIELD_SOURCES: dict[str, TraceFieldSource] = {
    "version": TraceFieldSource(
        response_field="version",
        meaning="trace contract version",
        preferred_source="trace projection envelope (TRACE_CONTRACT_VERSION)",
        activity="projection",
        cardinality="required",
        restricted=False,
    ),
    "root_task_id": TraceFieldSource(
        response_field="root_task_id",
        meaning="authoritative lineage",
        preferred_source="task.lineage:{task}",
        activity="both",
        cardinality="required",
        restricted=False,
    ),
    "structural_status": TraceFieldSource(
        response_field="structural_status",
        meaning="authoritative structural completeness",
        preferred_source="trace projection (cross-record consistency verdict)",
        activity="projection",
        cardinality="required",
        restricted=False,
    ),
    "telemetry_status": TraceFieldSource(
        response_field="telemetry_status",
        meaning="operational telemetry completeness",
        preferred_source="trace projection (validated sanitized telemetry coverage)",
        activity="projection",
        cardinality="required",
        restricted=False,
    ),
    "tasks": TraceFieldSource(
        response_field="tasks",
        meaning="bounded root-plus-children assembly",
        preferred_source="trace projection (authoritative parent-to-child membership)",
        activity="projection",
        cardinality="required",
        restricted=False,
    ),
    "task_id": TraceFieldSource(
        response_field="task_id",
        meaning="authoritative task identity",
        preferred_source="task.lineage:{task}",
        activity="both",
        cardinality="required",
        restricted=False,
    ),
    "parent_task_id": TraceFieldSource(
        response_field="parent_task_id",
        meaning="authoritative lineage",
        preferred_source="task.lineage:{task}",
        activity="both",
        cardinality="path_specific",
        restricted=False,
    ),
    "child_task_ids": TraceFieldSource(
        response_field="child_task_ids",
        meaning=(
            "delegation membership; carries the source-of-truth table's "
            "child_task_id meaning across the bounded child set (absent "
            "when empty for non-delegating tasks)"
        ),
        preferred_source="authoritative child membership / accepted delegation records",
        activity="both",
        cardinality="path_specific",
        restricted=False,
    ),
    "turns": TraceFieldSource(
        response_field="turns",
        meaning="per-task execution turns (absent when empty)",
        preferred_source="trace projection (active claim and retired audit records per turn)",
        activity="projection",
        cardinality="path_specific",
        restricted=False,
    ),
    "routing": TraceFieldSource(
        response_field="routing",
        meaning="routing selection identifiers",
        preferred_source="task.routing:{task} (identifiers only)",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "unattached_telemetry": TraceFieldSource(
        response_field="unattached_telemetry",
        meaning="task-level telemetry that cannot be safely attached to a turn",
        preferred_source="bounded operational telemetry stream (task-level only)",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "assignment_id": TraceFieldSource(
        response_field="assignment_id",
        meaning="durable retired-turn handle",
        preferred_source=(
            "task.claim:{task} while live; retired: assignment yield, "
            "completion, assignment-completion, and delegation records, "
            "and ClaimExpiryRecord.assignment_id"
        ),
        activity="both",
        cardinality="required_per_turn",
        restricted=True,
    ),
    "expired_assignment_id": TraceFieldSource(
        response_field="expired_assignment_id",
        meaning="retired turn handle (expired_ prefix is load-bearing provenance)",
        preferred_source="recovery-decision records",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "claim_id": TraceFieldSource(
        response_field="claim_id",
        meaning="live/audit turn binding (correlation data only, never authority)",
        preferred_source="task.claim:{task}; audit records where retained",
        activity="both",
        cardinality="optional",
        restricted=True,
    ),
    "expired_claim_id": TraceFieldSource(
        response_field="expired_claim_id",
        meaning="retired claim binding (expiry records retain claim_id under its own name)",
        preferred_source="recovery-decision records",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "fencing_epoch": TraceFieldSource(
        response_field="fencing_epoch",
        meaning="fence correlation (grants no authority when observed)",
        preferred_source="active claim record and task.fence:{task}",
        activity="active",
        cardinality="optional",
        restricted=True,
    ),
    "expired_fencing_epoch": TraceFieldSource(
        response_field="expired_fencing_epoch",
        meaning="retired fence correlation",
        preferred_source="expiry, recovery, and grant records",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "continuation_version": TraceFieldSource(
        response_field="continuation_version",
        meaning="continuation correlation",
        preferred_source="continuation-latest pointer and versioned record",
        activity="both",
        cardinality="optional",
        restricted=True,
    ),
    "turn_id": TraceFieldSource(
        response_field="turn_id",
        meaning="operational turn handle (only when genuinely retained)",
        preferred_source="active claim record; else validated sanitized telemetry",
        activity="both",
        cardinality="optional",
        restricted=True,
    ),
    "turn_identity_status": TraceFieldSource(
        response_field="turn_identity_status",
        meaning="honest unavailability marker when historical turn_id is lost",
        preferred_source='trace projection ("not_retained")',
        activity="projection",
        cardinality="path_specific",
        restricted=False,
    ),
    "execution_kind": TraceFieldSource(
        response_field="execution_kind",
        meaning="turn shape",
        preferred_source="active claim record; retired audit records; telemetry corroboration",
        activity="both",
        cardinality="path_specific",
        restricted=False,
    ),
    "bound_agent_id": TraceFieldSource(
        response_field="bound_agent_id",
        meaning="executor correlation",
        preferred_source="active claim record; retired audit records where retained",
        activity="both",
        cardinality="optional",
        restricted=True,
    ),
    "proposal_id": TraceFieldSource(
        response_field="proposal_id",
        meaning="delegation correlation",
        preferred_source="task.delegation_proposal:{parent}:{proposal}",
        activity="immutable",
        cardinality="path_specific",
        restricted=True,
    ),
    "delegation_decision_id": TraceFieldSource(
        response_field="delegation_decision_id",
        meaning="delegation correlation",
        preferred_source="task.delegation_proposal:{parent}:{proposal}",
        activity="immutable",
        cardinality="path_specific",
        restricted=True,
    ),
    "completion_command_id": TraceFieldSource(
        response_field="completion_command_id",
        meaning="completion correlation",
        preferred_source="task.completion:{task}:{command}",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "outcome_id": TraceFieldSource(
        response_field="outcome_id",
        meaning="outcome correlation",
        preferred_source="task.outcome:{task} (TerminalOutcome)",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "terminal_status": TraceFieldSource(
        response_field="terminal_status",
        meaning="canonical turn outcome",
        preferred_source="task.outcome:{task} (TerminalOutcome.terminal_status)",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "failure_code": TraceFieldSource(
        response_field="failure_code",
        meaning="bounded failure semantics under the closed failure-code vocabulary",
        preferred_source="task.outcome:{task} (closed contract vocabulary)",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "safe_summary": TraceFieldSource(
        response_field="safe_summary",
        meaning="bounded safe failure summary (fixed strings only)",
        preferred_source="task.outcome:{task} (fixed safe summaries)",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "recovery_decision_id": TraceFieldSource(
        response_field="recovery_decision_id",
        meaning="recovery correlation",
        preferred_source="task.recovery_decision:{task}:{id}",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "disposition": TraceFieldSource(
        response_field="disposition",
        meaning="constrained recovery semantics",
        preferred_source="task.recovery_decision:{task}:{id} (RecoveryDecisionRecord)",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "restored_status": TraceFieldSource(
        response_field="restored_status",
        meaning="constrained recovery semantics",
        preferred_source="task.recovery_decision:{task}:{id} (RecoveryDecisionRecord)",
        activity="retired",
        cardinality="path_specific",
        restricted=True,
    ),
    "wave_id": TraceFieldSource(
        response_field="wave_id",
        meaning="wave correlation",
        preferred_source="accepted/resolved wave records and versioned continuation state",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "prompt_classification": TraceFieldSource(
        response_field="prompt_classification",
        meaning="routing selection identifier",
        preferred_source="task.routing:{task} (identifiers only)",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "required_capabilities": TraceFieldSource(
        response_field="required_capabilities",
        meaning="routing selection identifiers",
        preferred_source="task.routing:{task} (identifiers only)",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "selected_agent_id": TraceFieldSource(
        response_field="selected_agent_id",
        meaning="routing selection identifier (selected executor)",
        preferred_source="task.routing:{task} (identifiers only)",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "dispatch_target": TraceFieldSource(
        response_field="dispatch_target",
        meaning="routing selection identifier (dispatch target)",
        preferred_source="task.routing:{task} (identifiers only)",
        activity="both",
        cardinality="path_specific",
        restricted=True,
    ),
    "reason": TraceFieldSource(
        response_field="reason",
        meaning="why observed telemetry stays unattached at task level",
        preferred_source="trace projection (unattached-telemetry classification)",
        activity="projection",
        cardinality="required",
        restricted=False,
    ),
    "telemetry": TraceFieldSource(
        response_field="telemetry",
        meaning="bounded safe per-turn telemetry history",
        preferred_source="trace projection after exact authoritative assignment join",
        activity="projection",
        cardinality="path_specific",
        restricted=True,
    ),
    "history_status": TraceFieldSource(
        response_field="history_status",
        meaning="per-turn telemetry history completeness",
        preferred_source="trace projection from validated bounded operational evidence",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "attempts": TraceFieldSource(
        response_field="attempts",
        meaning="safe projected inference attempts in index order",
        preferred_source="validated InferenceExecutionTelemetry projected through TraceInferenceAttempt",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "fallback_transitions": TraceFieldSource(
        response_field="fallback_transitions",
        meaning="safe projected fallback transitions in index order",
        preferred_source="validated FallbackTransition projected through TraceFallbackTransition",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "attempt_index": TraceFieldSource(
        response_field="attempt_index",
        meaning="join-scoped attempt order within the enclosing assignment",
        preferred_source="validated InferenceExecutionTelemetry/FallbackTransition projected through safe trace type",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "provider_name": TraceFieldSource(
        response_field="provider_name",
        meaning="normalized provider identifier for one attempt",
        preferred_source="validated InferenceExecutionTelemetry projected through TraceInferenceAttempt",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "status": TraceFieldSource(
        response_field="status",
        meaning="closed inference execution status class for one attempt",
        preferred_source="validated InferenceExecutionTelemetry projected through TraceInferenceAttempt",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "latency_ms": TraceFieldSource(
        response_field="latency_ms",
        meaning="finite non-negative attempt latency",
        preferred_source="validated InferenceExecutionTelemetry projected through TraceInferenceAttempt",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "failure_reason": TraceFieldSource(
        response_field="failure_reason",
        meaning="constrained failure class for non-success attempts",
        preferred_source="validated InferenceExecutionTelemetry projected through TraceInferenceAttempt",
        activity="projection",
        cardinality="path_specific",
        restricted=True,
    ),
    "failed_provider": TraceFieldSource(
        response_field="failed_provider",
        meaning="normalized failed provider for one fallback transition",
        preferred_source="validated FallbackTransition projected through TraceFallbackTransition",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
    "target_provider": TraceFieldSource(
        response_field="target_provider",
        meaning="normalized target provider for one fallback transition",
        preferred_source="validated FallbackTransition projected through TraceFallbackTransition",
        activity="projection",
        cardinality="required",
        restricted=True,
    ),
}

# Records the assembler reads for consistency validation whose payloads
# and non-allowlisted identifiers are never projected merely because they
# were read. Kept strictly separate from TRACE_FIELD_SOURCES.
TRACE_VALIDATION_ONLY_SOURCES: tuple[str, ...] = (
    "task.children:{root} (parent-to-child membership)",
    "task.status:{task} (authoritative lifecycle state)",
    "task.claim:{task} presence and task.fence:{task} (active binding and durable fence)",
    "task.routing:{task} beyond selection identifiers (rationale, provenance, candidates)",
    "task.delegation_proposal:{parent}:{proposal} beyond correlation IDs (proofs, principals)",
    "task.assignment_yield:{parent}:{assignment} beyond correlation IDs (yield context)",
    "task.claim_expiry:{task} beyond correlation IDs (expiry context)",
    "task.recovery_decision:{task}:{id} beyond correlation IDs (operator identity)",
    "task.completion:{task}:{command} and task.outcome:{task} beyond correlation IDs",
    "continuation records, context payloads, and continuation-latest pointer beyond version",
    "accepted/resolved wave records and barrier state (membership, policy, resolution)",
    "contribution bundles and aggregation inputs (membership, outcome binding)",
    "raw InferenceExecutionTelemetry records (parsed and validated but never directly projected)",
    "raw FallbackTransition records (parsed and validated but never directly projected)",
    "malformed raw events, unprojected operational fields, and full AgentEvent.detail (excluded)",
)

TRACE_ALLOWED_ACTIVITIES: frozenset[str] = frozenset({
    "active",
    "retired",
    "both",
    "projection",
    "immutable",
})


def validate_trace_version(version: int) -> int:
    """Validate the trace contract version (exact, no coercion)."""
    if type(version) is bool or not isinstance(version, int):
        raise TypeError(f"version must be an int, got {type(version).__name__}")
    if version != TRACE_CONTRACT_VERSION:
        raise ValueError(f"Unsupported trace contract version: {version}")
    return version


def can_attach_telemetry_to_turn(
    *,
    task_id: str,
    telemetry_task_id: str | None,
    telemetry_assignment_id: str | None,
    authoritative_assignment_ids: Collection[str] | Mapping[str, Any],
    turn_id: str | None = None,
) -> bool:
    """Decide whether observed telemetry may attach to a specific execution turn.

    Deterministic join contract (Decision 5), inert and testable here
    without reading any event or performing any attachment:

    - attachment requires exact ``(task_id, assignment_id)`` agreement
      with authoritative assignment/audit evidence for that task;
    - task-only joins are prohibited;
    - turn-only joins are prohibited;
    - ``turn_id`` may corroborate but never independently authorizes
      attachment, so it is accepted for signature compatibility and
      ignored by the decision;
    - unknown, stale, absent, or ambiguous ``assignment_id`` values
      return ``False`` and must stay unattached at task level.

    ``authoritative_assignment_ids`` is the set of assignment IDs the
    authoritative records genuinely bind to ``task_id`` (active claim
    plus retired yield/completion/expiry/delegation evidence). Values
    are compared after stripping; no normalization or derivation is
    performed on unrecognized values.
    """
    if not isinstance(task_id, str) or not task_id.strip():
        return False
    clean_task = task_id.strip()
    if not isinstance(telemetry_task_id, str) or telemetry_task_id.strip() != clean_task:
        return False
    if not isinstance(telemetry_assignment_id, str) or not telemetry_assignment_id.strip():
        return False
    clean_assignment = telemetry_assignment_id.strip()
    if isinstance(authoritative_assignment_ids, Mapping):
        authoritative: Collection[str] = tuple(authoritative_assignment_ids.keys())
    else:
        authoritative = authoritative_assignment_ids
    for known in authoritative:
        if isinstance(known, str) and known.strip() == clean_assignment:
            return True
    return False


def _require_nonempty_id(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value.strip()


def _optional_id(value: Any, field_name: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string or None")
    return value.strip()


def _optional_epoch(value: Any, field_name: str) -> int | None:
    if value is None:
        return None
    if type(value) is bool or not isinstance(value, int):
        raise TypeError(f"{field_name} must be an int or None, got {type(value).__name__}")
    if value < 1:
        raise ValueError(f"{field_name} must be >= 1 when present, got {value}")
    return value


def _optional_version(value: Any) -> int | None:
    if value is None:
        return None
    if type(value) is bool or not isinstance(value, int):
        raise TypeError(f"continuation_version must be an int or None, got {type(value).__name__}")
    if value < 1:
        raise ValueError(f"continuation_version must be >= 1 when present, got {value}")
    return value


_ALLOWED_SAFE_SUMMARIES: frozenset[str] = frozenset(SAFE_COMPLETION_SUMMARIES.values()) | frozenset({
    CLAIM_TIMED_OUT_SAFE_SUMMARY,
})


@dataclass(frozen=True)
class TraceRoutingSelection:
    """Routing selection identifiers only (never rationale or candidates).

    Sourced from ``task.routing:{task}`` identifiers:
    ``prompt_classification``, ``required_capabilities``,
    ``selected_agent_id``, and ``dispatch_target``. Unknown-field
    rejection keeps ``rationale``, ``candidates_evaluated``, and
    provenance reasons out of the response.
    """

    prompt_classification: str
    required_capabilities: tuple[str, ...]
    selected_agent_id: str | None = None
    dispatch_target: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "prompt_classification", _require_nonempty_id(
            self.prompt_classification, "prompt_classification"))
        if not isinstance(self.required_capabilities, (list, tuple)) or not self.required_capabilities:
            raise ValueError("required_capabilities must be a non-empty collection")
        clean_caps: list[str] = []
        for cap in self.required_capabilities:
            clean_caps.append(_require_nonempty_id(cap, "required_capability entry"))
        object.__setattr__(self, "required_capabilities", tuple(clean_caps))
        object.__setattr__(self, "selected_agent_id", _optional_id(
            self.selected_agent_id, "selected_agent_id"))
        object.__setattr__(self, "dispatch_target", _optional_id(
            self.dispatch_target, "dispatch_target"))

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "prompt_classification": self.prompt_classification,
            "required_capabilities": list(self.required_capabilities),
        }
        if self.selected_agent_id is not None:
            data["selected_agent_id"] = self.selected_agent_id
        if self.dispatch_target is not None:
            data["dispatch_target"] = self.dispatch_target
        check_no_credential_bearing_keys(
            data, "TraceRoutingSelection.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceRoutingSelection.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceRoutingSelection:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceRoutingSelection payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceRoutingSelection payload")
        allowed = {
            "prompt_classification",
            "required_capabilities",
            "selected_agent_id",
            "dispatch_target",
        }
        unexpected = set(data.keys()) - allowed
        if unexpected:
            raise TypeError(f"unexpected TraceRoutingSelection fields: {sorted(unexpected)}")
        for req in ("prompt_classification", "required_capabilities"):
            if req not in data:
                raise ValueError(f"{req} is required")
        return cls(
            prompt_classification=data["prompt_classification"],
            required_capabilities=tuple(data["required_capabilities"]),
            selected_agent_id=data.get("selected_agent_id"),
            dispatch_target=data.get("dispatch_target"),
        )

    @classmethod
    def from_json(cls, value: str) -> TraceRoutingSelection:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


TRACE_INFERENCE_ATTEMPT_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "attempt_index",
    "provider_name",
    "status",
    "latency_ms",
    "failure_reason",
})


TRACE_FALLBACK_TRANSITION_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "attempt_index",
    "failed_provider",
    "target_provider",
    "reason",
})


TRACE_TURN_TELEMETRY_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "attempts",
    "fallback_transitions",
    "history_status",
})


@dataclass(frozen=True)
class TraceInferenceAttempt:
    """Minimal trace-v1 safe inference-attempt projection.

    Projects only ``attempt_index``, normalized ``provider_name``, closed
    ``status`` vocabulary, finite non-negative ``latency_ms``, and the
    constrained ``failure_reason`` class. Omits ``model_name``,
    ``finish_reason``, ``status_code``, token counts, ``turn_id``,
    ``assignment_id``, ``execution_kind``, ``continuation_version``, and any
    free-text reason or error content; turn/task correlation belongs to the
    enclosing authoritative turn. Frozen, immutable, and version-compatible.
    """

    attempt_index: int
    provider_name: str
    status: str
    latency_ms: float
    failure_reason: str | None = None

    def __post_init__(self) -> None:
        if type(self.attempt_index) is bool or not isinstance(self.attempt_index, int):
            raise TypeError(f"attempt_index must be an int, got {type(self.attempt_index).__name__}")
        if self.attempt_index < 0:
            raise ValueError(f"attempt_index must be a non-negative integer, got {self.attempt_index!r}")
        if not isinstance(self.provider_name, str) or not self.provider_name.strip():
            raise ValueError("provider_name must be a non-empty string")
        object.__setattr__(self, "provider_name", self.provider_name.strip().lower())
        if not isinstance(self.status, str) or not self.status.strip():
            raise ValueError("status must be a non-empty string")
        norm_status = self.status.strip().lower()
        if norm_status not in VALID_INFERENCE_EXECUTION_STATUSES:
            raise ValueError(
                f"Invalid status: {self.status!r}. Must be one of: {sorted(VALID_INFERENCE_EXECUTION_STATUSES)}"
            )
        object.__setattr__(self, "status", norm_status)
        if type(self.latency_ms) is bool or not isinstance(self.latency_ms, (int, float)):
            raise ValueError(f"latency_ms must be a non-negative number, got {self.latency_ms!r}")
        try:
            is_finite = math.isfinite(self.latency_ms)
        except (TypeError, OverflowError):
            is_finite = False
        if not is_finite or self.latency_ms < 0:
            raise ValueError(f"latency_ms must be a finite non-negative number, got {self.latency_ms!r}")
        object.__setattr__(self, "latency_ms", float(self.latency_ms))
        if norm_status == "succeeded":
            if self.failure_reason is not None:
                raise ValueError("succeeded status requires failure_reason to be None")
        else:
            if not isinstance(self.failure_reason, str) or not self.failure_reason:
                raise ValueError(f"{norm_status} status requires a non-empty failure_reason")
            if not re.fullmatch(TRACE_CONSTRAINED_REASON_PATTERN, self.failure_reason):
                raise ValueError(
                    "failure_reason must contain only lowercase letters, digits, and underscores"
                )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "attempt_index": self.attempt_index,
            "provider_name": self.provider_name,
            "status": self.status,
            "latency_ms": self.latency_ms,
        }
        if self.failure_reason is not None:
            data["failure_reason"] = self.failure_reason
        check_no_credential_bearing_keys(
            data, "TraceInferenceAttempt.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceInferenceAttempt.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceInferenceAttempt:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceInferenceAttempt payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceInferenceAttempt payload")
        unexpected = set(data.keys()) - TRACE_INFERENCE_ATTEMPT_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceInferenceAttempt fields: {sorted(unexpected)}")
        for req in ("attempt_index", "provider_name", "status", "latency_ms"):
            if req not in data:
                raise ValueError(f"{req} is required")
        return cls(
            attempt_index=data["attempt_index"],
            provider_name=data["provider_name"],
            status=data["status"],
            latency_ms=data["latency_ms"],
            failure_reason=data.get("failure_reason"),
        )

    @classmethod
    def from_json(cls, value: str) -> TraceInferenceAttempt:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


@dataclass(frozen=True)
class TraceFallbackTransition:
    """Minimal trace-v1 safe fallback-transition projection.

    Projects only ``attempt_index``, normalized ``failed_provider`` and
    ``target_provider``, and the closed ``[a-z0-9_]+`` ``reason`` class.
    Omits ``turn_id``, ``assignment_id``, ``execution_kind``, and
    ``continuation_version``; correlation belongs to the enclosing turn.
    Never silently sanitizes free text into the constrained vocabulary.
    """

    attempt_index: int
    failed_provider: str
    target_provider: str
    reason: str

    def __post_init__(self) -> None:
        if type(self.attempt_index) is bool or not isinstance(self.attempt_index, int):
            raise TypeError(f"attempt_index must be an int, got {type(self.attempt_index).__name__}")
        if self.attempt_index < 0:
            raise ValueError(f"attempt_index must be a non-negative integer, got {self.attempt_index!r}")
        if not isinstance(self.failed_provider, str) or not self.failed_provider.strip():
            raise ValueError("failed_provider must be a non-empty string")
        object.__setattr__(self, "failed_provider", self.failed_provider.strip().lower())
        if not isinstance(self.target_provider, str) or not self.target_provider.strip():
            raise ValueError("target_provider must be a non-empty string")
        object.__setattr__(self, "target_provider", self.target_provider.strip().lower())
        if self.failed_provider == self.target_provider:
            raise ValueError("failed_provider and target_provider must differ")
        if not isinstance(self.reason, str) or not re.fullmatch(
            TRACE_CONSTRAINED_REASON_PATTERN, self.reason
        ):
            raise ValueError("reason must match [a-z0-9_]+ exactly; free text is forbidden")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "attempt_index": self.attempt_index,
            "failed_provider": self.failed_provider,
            "target_provider": self.target_provider,
            "reason": self.reason,
        }
        check_no_credential_bearing_keys(
            data, "TraceFallbackTransition.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceFallbackTransition.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceFallbackTransition:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceFallbackTransition payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceFallbackTransition payload")
        unexpected = set(data.keys()) - TRACE_FALLBACK_TRANSITION_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceFallbackTransition fields: {sorted(unexpected)}")
        for req in ("attempt_index", "failed_provider", "target_provider", "reason"):
            if req not in data:
                raise ValueError(f"{req} is required")
        return cls(
            attempt_index=data["attempt_index"],
            failed_provider=data["failed_provider"],
            target_provider=data["target_provider"],
            reason=data["reason"],
        )

    @classmethod
    def from_json(cls, value: str) -> TraceFallbackTransition:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


@dataclass(frozen=True)
class TraceTurnTelemetry:
    """One immutable bounded telemetry history belonging to an authoritative turn.

    ``attempts`` are deterministically ordered by ``attempt_index`` with no
    duplicate indices; the final contract never contains two contradictory
    records with the same identity. ``history_status`` is ``complete`` only
    for contiguous attempts beginning at 0 with every transition endpoint
    matched, otherwise ``partial`` while retaining only safe non-conflicting
    records. Nested types repeat neither ``task_id`` nor ``assignment_id``.
    """

    attempts: tuple[TraceInferenceAttempt, ...]
    fallback_transitions: tuple[TraceFallbackTransition, ...]
    history_status: str

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "history_status", validate_turn_telemetry_history_status(self.history_status)
        )
        if not isinstance(self.attempts, (list, tuple)):
            raise TypeError("attempts must be a tuple or list")
        clean_attempts: list[TraceInferenceAttempt] = []
        for item in self.attempts:
            if not isinstance(item, TraceInferenceAttempt):
                raise TypeError(
                    f"attempts entries must be TraceInferenceAttempt, got {type(item).__name__}"
                )
            clean_attempts.append(item)
        object.__setattr__(self, "attempts", tuple(clean_attempts))
        if not isinstance(self.fallback_transitions, (list, tuple)):
            raise TypeError("fallback_transitions must be a tuple or list")
        clean_transitions: list[TraceFallbackTransition] = []
        for item in self.fallback_transitions:
            if not isinstance(item, TraceFallbackTransition):
                raise TypeError(
                    "fallback_transitions entries must be TraceFallbackTransition, "
                    f"got {type(item).__name__}"
                )
            clean_transitions.append(item)
        object.__setattr__(self, "fallback_transitions", tuple(clean_transitions))
        if not self.attempts and not self.fallback_transitions:
            raise ValueError("TraceTurnTelemetry requires at least one attempt or transition")
        attempt_indices = [a.attempt_index for a in self.attempts]
        if attempt_indices != sorted(attempt_indices):
            raise ValueError("attempts must be deterministically ordered by attempt_index")
        if len(set(attempt_indices)) != len(attempt_indices):
            raise ValueError(
                "duplicate attempt_index with identical or conflicting content is invalid; "
                "exact duplicates must already have been deduplicated by the attachment layer"
            )
        if self.history_status == "complete" and (
            not attempt_indices or attempt_indices != list(range(len(attempt_indices)))
        ):
            raise ValueError(
                "complete history requires contiguous attempt indices beginning at 0"
            )
        transition_indices = [t.attempt_index for t in self.fallback_transitions]
        if transition_indices != sorted(transition_indices):
            raise ValueError("fallback_transitions must be deterministically ordered by attempt_index")
        if len(set(transition_indices)) != len(transition_indices):
            raise ValueError(
                "multiple transitions for one attempt_index are invalid; "
                "exact duplicate transitions must already have been deduplicated"
            )
        by_index: dict[int, TraceInferenceAttempt] = {a.attempt_index: a for a in self.attempts}
        for trans in self.fallback_transitions:
            source = by_index.get(trans.attempt_index)
            if source is None:
                raise ValueError(
                    f"fallback transition for attempt_index {trans.attempt_index} "
                    "has no source attempt"
                )
            target = by_index.get(trans.attempt_index + 1)
            if target is None:
                raise ValueError(
                    f"fallback transition for attempt_index {trans.attempt_index} "
                    "has no target attempt (missing endpoint or transition after final attempt)"
                )
            if trans.failed_provider != source.provider_name:
                raise ValueError(
                    f"fallback transition failed_provider must match provider of attempt_index "
                    f"{trans.attempt_index}"
                )
            if trans.target_provider != target.provider_name:
                raise ValueError(
                    f"fallback transition target must match provider of attempt_index "
                    f"{trans.attempt_index + 1}"
                )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "attempts": [a.to_dict() for a in self.attempts],
            "fallback_transitions": [t.to_dict() for t in self.fallback_transitions],
            "history_status": self.history_status,
        }
        check_no_credential_bearing_keys(
            data, "TraceTurnTelemetry.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceTurnTelemetry.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceTurnTelemetry:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceTurnTelemetry payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceTurnTelemetry payload")
        unexpected = set(data.keys()) - TRACE_TURN_TELEMETRY_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceTurnTelemetry fields: {sorted(unexpected)}")
        for req in ("attempts", "fallback_transitions", "history_status"):
            if req not in data:
                raise ValueError(f"{req} is required")
        raw_attempts = data["attempts"]
        raw_transitions = data["fallback_transitions"]
        if not isinstance(raw_attempts, (list, tuple)):
            raise TypeError("attempts must be a list or tuple")
        if not isinstance(raw_transitions, (list, tuple)):
            raise TypeError("fallback_transitions must be a list or tuple")
        return cls(
            attempts=tuple(
                a if isinstance(a, TraceInferenceAttempt) else TraceInferenceAttempt.from_dict(a)
                for a in raw_attempts
            ),
            fallback_transitions=tuple(
                t
                if isinstance(t, TraceFallbackTransition)
                else TraceFallbackTransition.from_dict(t)
                for t in raw_transitions
            ),
            history_status=data["history_status"],
        )

    @classmethod
    def from_json(cls, value: str) -> TraceTurnTelemetry:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


TRACE_TURN_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "task_id",
    "assignment_id",
    "expired_assignment_id",
    "claim_id",
    "expired_claim_id",
    "fencing_epoch",
    "expired_fencing_epoch",
    "continuation_version",
    "turn_id",
    "turn_identity_status",
    "execution_kind",
    "bound_agent_id",
    "proposal_id",
    "delegation_decision_id",
    "completion_command_id",
    "outcome_id",
    "terminal_status",
    "failure_code",
    "safe_summary",
    "recovery_decision_id",
    "disposition",
    "restored_status",
    "wave_id",
    "telemetry",
})


@dataclass(frozen=True)
class TraceTurnProjection:
    """One execution turn within a traced task (inert response contract).

    ``assignment_id`` is the durable retired-turn correlation handle and
    is required per turn; every other identifier is optional and stays
    absent when the authoritative records do not genuinely retain it.
    ``turn_id`` appears only when genuinely retained; when historical
    ``turn_id`` is unavailable the bounded marker is
    ``turn_identity_status = "not_retained"`` and ``turn_id`` must be
    absent. The ``expired_*`` fields preserve provenance and are never
    normalized into their non-expired counterparts. ``telemetry`` belongs
    to the enclosing turn's authoritative ``(task_id, assignment_id)``,
    grants no authority, and never alters assignment, claim, fence,
    continuation, terminal, recovery, delegation, or wave fields; absence
    remains absence. Unknown-field rejection keeps fabricated identifiers
    (``routing_decision_id``, ``contribution_bundle_id``,
    barrier/wave-resolution identifiers, rejected-proposal identifiers)
    out of the response.
    """

    task_id: str
    assignment_id: str
    expired_assignment_id: str | None = None
    claim_id: str | None = None
    expired_claim_id: str | None = None
    fencing_epoch: int | None = None
    expired_fencing_epoch: int | None = None
    continuation_version: int | None = None
    turn_id: str | None = None
    turn_identity_status: str | None = None
    execution_kind: str | None = None
    bound_agent_id: str | None = None
    proposal_id: str | None = None
    delegation_decision_id: str | None = None
    completion_command_id: str | None = None
    outcome_id: str | None = None
    terminal_status: str | None = None
    failure_code: str | None = None
    safe_summary: str | None = None
    recovery_decision_id: str | None = None
    disposition: str | None = None
    restored_status: str | None = None
    wave_id: str | None = None
    telemetry: TraceTurnTelemetry | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _require_nonempty_id(self.task_id, "task_id"))
        object.__setattr__(self, "assignment_id", _require_nonempty_id(
            self.assignment_id, "assignment_id"))
        for field_name in (
            "expired_assignment_id",
            "claim_id",
            "expired_claim_id",
            "bound_agent_id",
            "proposal_id",
            "delegation_decision_id",
            "completion_command_id",
            "outcome_id",
            "recovery_decision_id",
            "wave_id",
        ):
            object.__setattr__(self, field_name, _optional_id(
                getattr(self, field_name), field_name))
        object.__setattr__(self, "fencing_epoch", _optional_epoch(
            self.fencing_epoch, "fencing_epoch"))
        object.__setattr__(self, "expired_fencing_epoch", _optional_epoch(
            self.expired_fencing_epoch, "expired_fencing_epoch"))
        object.__setattr__(self, "continuation_version", _optional_version(
            self.continuation_version))

        if self.turn_id is not None:
            object.__setattr__(self, "turn_id", _require_nonempty_id(self.turn_id, "turn_id"))
        if self.turn_identity_status is not None:
            if not isinstance(self.turn_identity_status, str):
                raise TypeError("turn_identity_status must be a string or None")
            clean_marker = self.turn_identity_status.strip()
            if clean_marker not in ALLOWED_TURN_IDENTITY_STATUSES:
                raise ValueError(
                    "Unsupported turn_identity_status "
                    f"'{self.turn_identity_status}'. "
                    f"Allowed: {sorted(ALLOWED_TURN_IDENTITY_STATUSES)}"
                )
            object.__setattr__(self, "turn_identity_status", clean_marker)
        if self.turn_id is not None and self.turn_identity_status is not None:
            raise ValueError("turn_id and turn_identity_status are mutually exclusive")

        if self.execution_kind is not None:
            if not isinstance(self.execution_kind, str) or not self.execution_kind.strip():
                raise ValueError("execution_kind must be a non-empty string or None")
            clean_kind = self.execution_kind.strip()
            if clean_kind not in ALLOWED_CLAIM_EXECUTION_KINDS:
                raise ValueError(
                    f"Invalid execution_kind '{self.execution_kind}'. "
                    f"Allowed: {sorted(ALLOWED_CLAIM_EXECUTION_KINDS)}"
                )
            object.__setattr__(self, "execution_kind", clean_kind)

        if self.terminal_status is not None:
            if not isinstance(self.terminal_status, str) or not self.terminal_status.strip():
                raise ValueError("terminal_status must be a non-empty string or None")
            clean_terminal = self.terminal_status.strip()
            if clean_terminal not in ALLOWED_COMPLETION_TERMINAL_STATUSES:
                raise ValueError(
                    f"Invalid terminal_status '{self.terminal_status}'. "
                    f"Allowed: {sorted(ALLOWED_COMPLETION_TERMINAL_STATUSES)}"
                )
            object.__setattr__(self, "terminal_status", clean_terminal)

        if self.failure_code is not None:
            if not isinstance(self.failure_code, str) or not self.failure_code.strip():
                raise ValueError("failure_code must be a non-empty string or None")
            clean_code = self.failure_code.strip()
            if clean_code not in ALLOWED_COMPLETION_FAILURE_CODES:
                raise ValueError(
                    f"Unsupported failure_code '{self.failure_code}'. "
                    f"Allowed: {sorted(ALLOWED_COMPLETION_FAILURE_CODES)}"
                )
            object.__setattr__(self, "failure_code", clean_code)

        if self.safe_summary is not None:
            if not isinstance(self.safe_summary, str) or not self.safe_summary.strip():
                raise ValueError("safe_summary must be a non-empty string or None")
            clean_summary = self.safe_summary.strip()
            if clean_summary not in _ALLOWED_SAFE_SUMMARIES:
                raise ValueError(
                    "safe_summary must be a fixed safe summary string; "
                    "free-text failure detail is forbidden"
                )
            object.__setattr__(self, "safe_summary", clean_summary)

        if self.disposition is not None:
            if not isinstance(self.disposition, str) or not self.disposition.strip():
                raise ValueError("disposition must be a non-empty string or None")
            clean_disposition = self.disposition.strip()
            if clean_disposition not in ALLOWED_RECOVERY_DISPOSITIONS:
                raise ValueError(
                    f"Unsupported disposition '{self.disposition}'. "
                    f"Allowed: {sorted(ALLOWED_RECOVERY_DISPOSITIONS)}"
                )
            object.__setattr__(self, "disposition", clean_disposition)

        if self.restored_status is not None:
            if not isinstance(self.restored_status, str) or not self.restored_status.strip():
                raise ValueError("restored_status must be a non-empty string or None")
            clean_restored = self.restored_status.strip()
            if clean_restored not in ALLOWED_PRIOR_CLAIMABLE_STATUSES:
                raise ValueError(
                    f"Invalid restored_status '{self.restored_status}'. "
                    f"Allowed: {sorted(ALLOWED_PRIOR_CLAIMABLE_STATUSES)}"
                )
            object.__setattr__(self, "restored_status", clean_restored)

        if self.telemetry is not None and not isinstance(self.telemetry, TraceTurnTelemetry):
            raise TypeError(
                f"telemetry must be a TraceTurnTelemetry or None, got {type(self.telemetry).__name__}"
            )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "task_id": self.task_id,
            "assignment_id": self.assignment_id,
        }
        for field_name in (
            "expired_assignment_id",
            "claim_id",
            "expired_claim_id",
            "fencing_epoch",
            "expired_fencing_epoch",
            "continuation_version",
            "turn_id",
            "turn_identity_status",
            "execution_kind",
            "bound_agent_id",
            "proposal_id",
            "delegation_decision_id",
            "completion_command_id",
            "outcome_id",
            "terminal_status",
            "failure_code",
            "safe_summary",
            "recovery_decision_id",
            "disposition",
            "restored_status",
            "wave_id",
        ):
            value = getattr(self, field_name)
            if value is not None:
                data[field_name] = value
        if self.telemetry is not None:
            data["telemetry"] = self.telemetry.to_dict()
        check_no_credential_bearing_keys(
            data, "TraceTurnProjection.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceTurnProjection.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceTurnProjection:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceTurnProjection payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceTurnProjection payload")
        unexpected = set(data.keys()) - TRACE_TURN_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceTurnProjection fields: {sorted(unexpected)}")
        for req in ("task_id", "assignment_id"):
            if req not in data:
                raise ValueError(f"{req} is required")
        kwargs: dict[str, Any] = {k: data[k] for k in TRACE_TURN_ALLOWED_FIELDS if k in data}
        if isinstance(kwargs.get("telemetry"), dict):
            kwargs["telemetry"] = TraceTurnTelemetry.from_dict(kwargs["telemetry"])
        return cls(**kwargs)

    @classmethod
    def from_json(cls, value: str) -> TraceTurnProjection:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


TRACE_UNATTACHED_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "task_id",
    "assignment_id",
    "reason",
})


@dataclass(frozen=True)
class TraceUnattachedTelemetry:
    """Task-level telemetry that cannot be safely attached to a turn.

    Future Increment 3 attachment point: carries the observed
    ``task_id`` and, when present, the unrecognized ``assignment_id``,
    plus the classification ``reason``. It never invents a turn and
    never carries turn authority. Safe unmatched telemetry marks
    telemetry completeness ``partial`` (see
    ``TELEMETRY_STATUS_FOR_UNATTACHED_TELEMETRY``).
    """

    task_id: str
    reason: str
    assignment_id: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _require_nonempty_id(self.task_id, "task_id"))
        if not isinstance(self.reason, str) or not self.reason.strip():
            raise ValueError("reason must be a non-empty string")
        clean_reason = self.reason.strip()
        if clean_reason not in ALLOWED_UNATTACHED_TELEMETRY_REASONS:
            raise ValueError(
                f"Unsupported reason '{self.reason}'. "
                f"Allowed: {sorted(ALLOWED_UNATTACHED_TELEMETRY_REASONS)}"
            )
        object.__setattr__(self, "reason", clean_reason)
        object.__setattr__(self, "assignment_id", _optional_id(
            self.assignment_id, "assignment_id"))

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "task_id": self.task_id,
            "reason": self.reason,
        }
        if self.assignment_id is not None:
            data["assignment_id"] = self.assignment_id
        check_no_credential_bearing_keys(
            data, "TraceUnattachedTelemetry.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceUnattachedTelemetry.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceUnattachedTelemetry:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceUnattachedTelemetry payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceUnattachedTelemetry payload")
        unexpected = set(data.keys()) - TRACE_UNATTACHED_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceUnattachedTelemetry fields: {sorted(unexpected)}")
        for req in ("task_id", "reason"):
            if req not in data:
                raise ValueError(f"{req} is required")
        return cls(
            task_id=data["task_id"],
            reason=data["reason"],
            assignment_id=data.get("assignment_id"),
        )

    @classmethod
    def from_json(cls, value: str) -> TraceUnattachedTelemetry:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


TRACE_TASK_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "task_id",
    "root_task_id",
    "parent_task_id",
    "child_task_ids",
    "turns",
    "routing",
    "unattached_telemetry",
})


@dataclass(frozen=True)
class TraceTaskProjection:
    """One traced task: authoritative lineage plus its turns and telemetry.

    Roots require ``root_task_id == task_id`` with ``parent_task_id``
    absent; children require a non-empty ``parent_task_id`` distinct
    from ``task_id``. ``turns`` and ``child_task_ids`` stay absent when
    empty (including the legitimate pre-assignment path, which carries
    no assignment, claim, turn, or fencing identifiers at all).
    """

    task_id: str
    root_task_id: str
    parent_task_id: str | None = None
    child_task_ids: tuple[str, ...] = ()
    turns: tuple[TraceTurnProjection, ...] = ()
    routing: TraceRoutingSelection | None = None
    unattached_telemetry: tuple[TraceUnattachedTelemetry, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "task_id", _require_nonempty_id(self.task_id, "task_id"))
        object.__setattr__(self, "root_task_id", _require_nonempty_id(
            self.root_task_id, "root_task_id"))
        if self.parent_task_id is None:
            if self.root_task_id != self.task_id:
                raise ValueError("root tasks must have root_task_id equal to task_id")
        else:
            object.__setattr__(self, "parent_task_id", _require_nonempty_id(
                self.parent_task_id, "parent_task_id"))
            if self.parent_task_id == self.task_id:
                raise ValueError("parent_task_id must not equal task_id")
            if self.root_task_id == self.task_id:
                raise ValueError("child tasks must not have root_task_id equal to task_id")

        if not isinstance(self.child_task_ids, (list, tuple)):
            raise TypeError("child_task_ids must be a tuple or list")
        clean_children: list[str] = []
        for child in self.child_task_ids:
            clean_children.append(_require_nonempty_id(child, "child_task_id entry"))
        if len(set(clean_children)) != len(clean_children):
            raise ValueError("Duplicate child task ID in child_task_ids")
        if self.task_id in clean_children:
            raise ValueError("child_task_ids must not contain task_id")
        object.__setattr__(self, "child_task_ids", tuple(clean_children))

        if not isinstance(self.turns, (list, tuple)):
            raise TypeError("turns must be a tuple or list")
        clean_turns: list[TraceTurnProjection] = []
        for turn in self.turns:
            if not isinstance(turn, TraceTurnProjection):
                raise TypeError(
                    f"turns entries must be TraceTurnProjection, got {type(turn).__name__}"
                )
            if turn.task_id != self.task_id:
                raise ValueError("turn task_id must match the enclosing task_id")
            clean_turns.append(turn)
        object.__setattr__(self, "turns", tuple(clean_turns))

        if self.routing is not None and not isinstance(self.routing, TraceRoutingSelection):
            raise TypeError(
                f"routing must be a TraceRoutingSelection or None, got {type(self.routing).__name__}"
            )

        if not isinstance(self.unattached_telemetry, (list, tuple)):
            raise TypeError("unattached_telemetry must be a tuple or list")
        clean_unattached: list[TraceUnattachedTelemetry] = []
        for item in self.unattached_telemetry:
            if not isinstance(item, TraceUnattachedTelemetry):
                raise TypeError(
                    "unattached_telemetry entries must be TraceUnattachedTelemetry, "
                    f"got {type(item).__name__}"
                )
            if item.task_id != self.task_id:
                raise ValueError("unattached telemetry task_id must match the enclosing task_id")
            clean_unattached.append(item)
        object.__setattr__(self, "unattached_telemetry", tuple(clean_unattached))

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "task_id": self.task_id,
            "root_task_id": self.root_task_id,
        }
        if self.parent_task_id is not None:
            data["parent_task_id"] = self.parent_task_id
        if self.child_task_ids:
            data["child_task_ids"] = list(self.child_task_ids)
        if self.turns:
            data["turns"] = [turn.to_dict() for turn in self.turns]
        if self.routing is not None:
            data["routing"] = self.routing.to_dict()
        if self.unattached_telemetry:
            data["unattached_telemetry"] = [item.to_dict() for item in self.unattached_telemetry]
        check_no_credential_bearing_keys(
            data, "TraceTaskProjection.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceTaskProjection.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceTaskProjection:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceTaskProjection payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceTaskProjection payload")
        unexpected = set(data.keys()) - TRACE_TASK_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceTaskProjection fields: {sorted(unexpected)}")
        for req in ("task_id", "root_task_id"):
            if req not in data:
                raise ValueError(f"{req} is required")
        raw_turns = data.get("turns", ())
        if not isinstance(raw_turns, (list, tuple)):
            raise TypeError("turns must be a list or tuple")
        raw_unattached = data.get("unattached_telemetry", ())
        if not isinstance(raw_unattached, (list, tuple)):
            raise TypeError("unattached_telemetry must be a list or tuple")
        raw_routing = data.get("routing")
        if raw_routing is None:
            routing = None
        elif isinstance(raw_routing, dict):
            routing = TraceRoutingSelection.from_dict(raw_routing)
        else:
            raise TypeError("routing must be a dict or None")
        raw_children = data.get("child_task_ids", ())
        if not isinstance(raw_children, (list, tuple)):
            raise TypeError("child_task_ids must be a list or tuple")
        return cls(
            task_id=data["task_id"],
            root_task_id=data["root_task_id"],
            parent_task_id=data.get("parent_task_id"),
            child_task_ids=tuple(raw_children),
            turns=tuple(
                t if isinstance(t, TraceTurnProjection) else TraceTurnProjection.from_dict(t)
                for t in raw_turns
            ),
            routing=routing,
            unattached_telemetry=tuple(
                u
                if isinstance(u, TraceUnattachedTelemetry)
                else TraceUnattachedTelemetry.from_dict(u)
                for u in raw_unattached
            ),
        )

    @classmethod
    def from_json(cls, value: str) -> TraceTaskProjection:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


TRACE_ROOT_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "version",
    "root_task_id",
    "structural_status",
    "telemetry_status",
    "tasks",
})


@dataclass(frozen=True)
class TraceRootProjection:
    """Versioned trace-v1 response envelope for one root collaboration.

    The root entry (``parent_task_id`` absent, ``root_task_id == task_id``)
    must be present; child entries reference it. The two completeness
    dimensions are independent: missing or aged-out operational telemetry
    moves only ``telemetry_status`` and never ``structural_status``.
    """

    root_task_id: str
    structural_status: str
    telemetry_status: str
    tasks: tuple[TraceTaskProjection, ...]
    version: int = TRACE_CONTRACT_VERSION

    def __post_init__(self) -> None:
        validate_trace_version(self.version)
        object.__setattr__(self, "root_task_id", _require_nonempty_id(
            self.root_task_id, "root_task_id"))
        object.__setattr__(self, "structural_status", validate_structural_status(
            self.structural_status))
        object.__setattr__(self, "telemetry_status", validate_telemetry_status(
            self.telemetry_status))
        if not isinstance(self.tasks, (list, tuple)) or not self.tasks:
            raise ValueError("tasks must be a non-empty collection")
        clean_tasks: list[TraceTaskProjection] = []
        for task in self.tasks:
            if not isinstance(task, TraceTaskProjection):
                raise TypeError(
                    f"tasks entries must be TraceTaskProjection, got {type(task).__name__}"
                )
            if task.root_task_id != self.root_task_id:
                raise ValueError("every task root_task_id must match the envelope root_task_id")
            clean_tasks.append(task)
        object.__setattr__(self, "tasks", tuple(clean_tasks))
        roots = [t for t in clean_tasks if t.parent_task_id is None]
        if len(roots) != 1 or roots[0].task_id != self.root_task_id:
            raise ValueError("tasks must contain exactly the root entry for root_task_id")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "version": self.version,
            "root_task_id": self.root_task_id,
            "structural_status": self.structural_status,
            "telemetry_status": self.telemetry_status,
            "tasks": [task.to_dict() for task in self.tasks],
        }
        check_no_credential_bearing_keys(
            data, "TraceRootProjection.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceRootProjection.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceRootProjection:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        check_no_credential_bearing_keys(
            data, "TraceRootProjection payload", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_fields(data, "TraceRootProjection payload")
        unexpected = set(data.keys()) - TRACE_ROOT_ALLOWED_FIELDS
        if unexpected:
            raise TypeError(f"unexpected TraceRootProjection fields: {sorted(unexpected)}")
        for req in ("root_task_id", "structural_status", "telemetry_status", "tasks"):
            if req not in data:
                raise ValueError(f"{req} is required")
        raw_tasks = data["tasks"]
        if not isinstance(raw_tasks, (list, tuple)):
            raise TypeError("tasks must be a list or tuple")
        version = data.get("version", TRACE_CONTRACT_VERSION)
        return cls(
            root_task_id=data["root_task_id"],
            structural_status=data["structural_status"],
            telemetry_status=data["telemetry_status"],
            tasks=tuple(
                t if isinstance(t, TraceTaskProjection) else TraceTaskProjection.from_dict(t)
                for t in raw_tasks
            ),
            version=validate_trace_version(version),
        )

    @classmethod
    def from_json(cls, value: str) -> TraceRootProjection:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))
