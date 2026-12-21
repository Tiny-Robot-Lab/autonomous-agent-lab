"""Execution Story explanation engine (Issue #321, ES-1C, ADR-0017 B).

A pure, deterministic, side-effect-free transformer from a validated
:class:`TraceRootProjectionV2` to a closed-template :class:`ExecutionStory`.

Rules (ADR-0017 sections 4, 4a, 6, 8):

- Closed, versioned template registry. Every statement carries
  ``template_id``, ``category``, ``basis`` and ``message``. A statement is
  built only from a registered template; its message must match that
  template exactly. No generated rationale and no free text.
- Messages are fixed text. The only substitutions are exact non-negative
  ints and a closed lifecycle-status word. Task, assignment and other
  identifiers appear only in structured ``basis`` references.
- Categories: ``recorded`` (a projected field says so), ``derived`` (follows
  from a named invariant over projected fields), ``operational`` (telemetry,
  possibly partial), ``unknown`` (not retained or not provable).
- A statement is emitted only when every field it rests on is present.
  Barrier statements are gated on the ADR-0017 section 4 resolution/parent
  pair table; any other pair yields a single ``unknown`` statement.
- Never stated: why an agent was chosen, motive, who cancelled or when,
  chronology between turns, deadline passage, or use of a contribution.
  ``resumable`` is never stated as resumed, and structural completeness is
  never stated as task completion.
- Statement order is by topic family, then task id, then assignment id. It
  is not a timeline.

No I/O, no store, no route, no assembler. Nothing here shows that any record
was read from Redis.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from string import Formatter
from typing import Any

from .delegation_wave import (
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    BarrierPolicy,
    WaveResolution,
)
from .lifecycle import ALL_TASK_LIFECYCLE_STATUSES
from .serialization import canonical_json_dumps, check_no_credential_bearing_keys
from .terminal_completion import ALLOWED_COMPLETION_FAILURE_CODES
from .trace_projection import TRACE_MAX_NESTING_DEPTH, TraceTurnProjection
from .trace_projection_v2 import (
    TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION,
    TRACE_V2_CONTRACT_VERSION,
    TRACE_V2_RESPONSE_ALLOWLIST,
    TraceRootProjectionV2,
    TraceTaskProjectionV2,
    TraceWaveV2,
    reject_forbidden_trace_v2_fields,
)

EXECUTION_STORY_VERSION: int = 1
EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION: int = 1
EXECUTION_STORY_ORDERING: str = "family_then_task_id_then_assignment_id"

CATEGORY_RECORDED = "recorded"
CATEGORY_DERIVED = "derived"
CATEGORY_OPERATIONAL = "operational"
CATEGORY_UNKNOWN = "unknown"
EXECUTION_STORY_CATEGORIES: frozenset[str] = frozenset({
    CATEGORY_RECORDED,
    CATEGORY_DERIVED,
    CATEGORY_OPERATIONAL,
    CATEGORY_UNKNOWN,
})

_LIFECYCLE_PARAM = "lifecycle"
_RESUMED_KIND = "resumed_continuation"
_RESIDUAL = RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED

# Closed word for the one non-int substitution: the root's lifecycle status.
_LIFECYCLE_WORDS: Mapping[str, str] = {
    status: status.replace("_", " ") for status in sorted(ALL_TASK_LIFECYCLE_STATUSES)
}


# --- Closed template registry -----------------------------------------------


@dataclass(frozen=True)
class StoryTemplate:
    """One registered template: fixed message with typed placeholders."""

    template_id: str
    family: str
    category: str
    message: str

    @property
    def params(self) -> tuple[str, ...]:
        return tuple(name for _, name, _, _ in Formatter().parse(self.message) if name)

    def pattern(self) -> re.Pattern[str]:
        words = "|".join(re.escape(w) for w in sorted(_LIFECYCLE_WORDS.values()))
        out: list[str] = []
        for literal, name, _, _ in Formatter().parse(self.message):
            out.append(re.escape(literal))
            if name:
                out.append(f"(?:{words})" if name == _LIFECYCLE_PARAM else r"(?:0|[1-9][0-9]*)")
        return re.compile("".join(out))


_REGISTRY: dict[str, StoryTemplate] = {}


def _register(template_id: str, family: str, category: str, message: str) -> None:
    if template_id in _REGISTRY:
        raise ValueError(f"duplicate template id: {template_id}")
    if category not in EXECUTION_STORY_CATEGORIES:
        raise ValueError(f"unknown category for {template_id}: {category}")
    _REGISTRY[template_id] = StoryTemplate(template_id, family, category, message)


_R, _D, _O, _U = CATEGORY_RECORDED, CATEGORY_DERIVED, CATEGORY_OPERATIONAL, CATEGORY_UNKNOWN

# scope / structure / limits
_register("es.scope.projection", "scope", _R,
          "This story covers the root task and its required children only (maximum depth "
          "{max_depth}, at most {max_waves} wave of {min_children} to {max_children} children).")
_register("es.structure.complete", "structure", _R,
          "Records are consistent and in a settled configuration (structural status: complete). "
          "The root task is recorded as {lifecycle}. Structural completeness does not mean the "
          "task finished.")
_register("es.structure.in_progress", "structure", _R,
          "Records are not yet in a settled configuration (structural status: in progress). "
          "The root task is recorded as {lifecycle}.")
_register("es.structure.unavailable", "structure", _U,
          "Record consistency could not be established (structural status: unavailable). "
          "The root task is recorded as {lifecycle}.")
_register("es.limits.recorded_status_only", "structure", _U,
          "Statuses are the recorded values. Deadlines and claim expiry are not evaluated, so a "
          "recorded status can lag what is actually happening.")

# lifecycle (root and children)
_ROOT_LIFECYCLE: Mapping[str, str] = {
    "pending_dispatch": "pending dispatch.",
    "pending": "pending.",
    "working": "working.",
    "waiting_for_children": "waiting for its children.",
    "resumable": "resumable.",
    "recovery_required": "requiring recovery.",
    "completed": "completed. This does not say every child succeeded.",
    "failed": "failed. It finished without completing.",
    "dispatch_failed": "dispatch failed.",
    "claim_timed_out": "claim timed out.",
    "cancelled": "cancelled. It finished without completing.",
}
_CHILD_LIFECYCLE: Mapping[str, str] = {**_ROOT_LIFECYCLE, "completed": "completed."}
for _status, _tail in _ROOT_LIFECYCLE.items():
    _register(f"es.lifecycle.root.{_status}", "lifecycle_root", _R,
              f"The root task is recorded as {_tail}")
    _register(f"es.lifecycle.child.{_status}", "lifecycle_child", _R,
              f"A required child task is recorded as {_CHILD_LIFECYCLE[_status]}")
_register("es.lifecycle.child.ended_barrier_resolved", "lifecycle_child", _R,
          "A required child task is recorded as ended by the barrier (ended / barrier_resolved).")

# delegation and wave policy
_register("es.delegation.none", "delegation", _R,
          "No delegation is recorded for the root task.")
_register("es.delegation.single", "delegation", _R,
          "One child task is recorded for the root task (single delegation). No wave policy or "
          "threshold is projected for single delegation.")
_register("es.delegation.wave", "delegation", _R,
          "The root task delegated work to {children} required child tasks as one wave.")
_register("es.delegation.unexplained", "delegation", _U,
          "{children} child tasks are recorded without a wave record, so how the parent waits "
          "for them is not explained.")
_register("es.wave.policy.wait_all", "wave_policy", _R,
          "The recorded barrier policy is WAIT_ALL: the parent waits until every required child "
          "reaches a terminal state, whether or not each one succeeded.")
_register("es.wave.policy.partial", "wave_policy", _R,
          "The recorded barrier policy is PARTIAL with a required success fraction of "
          "{numerator}/{denominator}.")
_register("es.wave.threshold.partial", "wave_policy", _D,
          "For {children} children this means at least {required} must succeed (completed) "
          "for the barrier to be satisfied.")

# wave resolution (gated on the ADR-0017 section 4 pair table)
_register("es.wave.resolution.unresolved", "wave_resolution", _R,
          "No wave resolution is recorded, and the parent is recorded as waiting for its "
          "children.")
_register("es.wave.resolution.satisfied.wait_all", "wave_resolution", _D,
          "The wave is recorded as SATISFIED. For a WAIT_ALL wave, that resolution means the "
          "barrier condition (every required child terminal) was met; this projection does not "
          "assert any child's outcome.")
_register("es.wave.resolution.satisfied.partial", "wave_resolution", _D,
          "The wave is recorded as SATISFIED. For a PARTIAL wave, that resolution means the "
          "barrier condition (at least {required} of {children} children succeeding) was met; "
          "this projection does not assert any child's outcome.")
_register("es.wave.resolution.unsatisfiable.partial", "wave_resolution", _D,
          "The wave is recorded as UNSATISFIABLE. Under PARTIAL this means the required "
          "{required} of {children} successes can no longer be reached, so the parent was "
          "released without the threshold being met.")
_register("es.wave.resolution.timed_out", "wave_resolution", _D,
          "The wave is recorded as TIMED_OUT, so the parent was released without the barrier "
          "being satisfied. The deadline and the time it passed are not part of this "
          "projection.")
_register("es.wave.resolution.cancelled", "wave_resolution", _R,
          "The wave is recorded as CANCELLED and the parent as cancelled. The parent does not "
          "resume.")
_register("es.wave.resolution.cancelled_actor_unknown", "wave_resolution", _U,
          "Who cancelled the wave and when is not part of this projection.")
_register("es.wave.resolution.unsupported_pair", "wave_resolution", _U,
          "The recorded wave resolution and parent status do not form a supported pair, so no "
          "barrier explanation is given.")

# parent after release
_register("es.parent.released", "parent", _D,
          "The resolved wave released the parent from waiting. The parent is now recorded as "
          "{lifecycle}.")
_register("es.parent.resumable_not_resumed", "parent", _D,
          "Resumable means released and eligible to be claimed. No resumed turn is recorded, so "
          "resumption is not stated.")
_register("es.parent.resumption_not_recorded", "parent", _U,
          "The parent's status has moved past resumable, but no resumed turn is recorded in "
          "this projection, so resumption is not stated.")

# turns
_register("es.turn.none", "turn", _U, "No turn is recorded for this task.")
_register("es.turn.kind.initial", "turn", _R, "A turn is recorded as an initial execution.")
_register("es.turn.kind.delegated_child", "turn", _R,
          "A turn is recorded as a delegated child execution.")
_register("es.turn.kind.resumed_continuation", "turn", _R,
          "A turn is recorded as a resumed continuation.")
_register("es.turn.kind.unknown", "turn", _U, "The execution kind of this turn is not recorded.")
_register("es.turn.identity_not_retained", "turn", _U,
          "The historical turn identifier is not retained, so this turn is identified by its "
          "assignment only.")
_register("es.turn.delegation_recorded", "turn", _R,
          "A delegation record (proposal, decision or both) is recorded for this turn.")
_register("es.turn.outcome.completed", "turn", _R,
          "A canonical completed outcome is recorded for this turn's task. This does not say the "
          "root task or the collaboration completed.")
_register("es.turn.outcome.failed", "turn", _R,
          "A failed outcome is recorded for this turn's task.")
_register("es.turn.outcome.claim_timed_out", "turn", _R,
          "A claim-timed-out outcome is recorded for this turn's task.")
_register("es.turn.outcome.none", "turn", _U,
          "No terminal outcome is recorded for this turn.")
_FAILURE_MEANING: Mapping[str, str] = {
    "EXECUTION_FAILED": "execution failed",
    "PROVIDER_UNAVAILABLE": "no inference provider was available",
    "TOOL_DENIED": "a required tool invocation was denied",
    "INVALID_INPUT": "the task input was invalid",
}
for _code, _meaning in _FAILURE_MEANING.items():
    _register(f"es.turn.failure.{_code.lower()}", "turn", _R,
              f"The recorded failure code is {_code}: {_meaning}.")

# recovery
_register("es.recovery.expired_claim", "recovery", _R,
          "An expired claim is recorded for this turn.")
_register("es.recovery.not_recorded", "recovery", _U,
          "No recovery decision is recorded for the expired claim. Whether one was made is not "
          "shown, and recovery history may be incomplete.")
_register("es.recovery.restored.pending", "recovery", _R,
          "A recovery decision is recorded: the task was restored to claimable as pending.")
_register("es.recovery.restored.resumable", "recovery", _R,
          "A recovery decision is recorded: the task was restored to claimable as resumable.")
_register("es.recovery.decision_incomplete", "recovery", _U,
          "A recovery decision is recorded, but its disposition or restored status is not "
          "present, so the outcome of the recovery is not stated.")

# routing and telemetry
_register("es.routing.recorded", "routing", _R,
          "A routing selection is recorded for this task. Why that selection was made is not "
          "part of this projection.")
_register("es.telemetry.turn.complete", "telemetry_turn", _O,
          "Operational telemetry for this turn lists {attempts} inference attempts and "
          "{transitions} fallback transitions (history complete).")
_register("es.telemetry.turn.partial", "telemetry_turn", _O,
          "Operational telemetry for this turn lists {attempts} inference attempts and "
          "{transitions} fallback transitions (history partial: some records are missing).")
_register("es.telemetry.unattached", "telemetry_turn", _O,
          "{unattached} telemetry items for this task could not be attached to any recorded "
          "turn.")
_register("es.telemetry.root.complete", "telemetry_root", _O,
          "Operational telemetry is recorded as complete. It describes inference attempts only "
          "and never changes the recorded lifecycle.")
_register("es.telemetry.root.partial", "telemetry_root", _O,
          "Operational telemetry is recorded as partial: some of it is missing or could not be "
          "attached, so counts can be lower than what happened.")
_register("es.telemetry.root.aged_out", "telemetry_root", _U,
          "Operational telemetry for turns that existed is no longer retained (aged out).")
_register("es.telemetry.root.not_recorded", "telemetry_root", _U,
          "Operational telemetry is not included in this projection. This does not show that none occurred.")
_register("es.ordering.not_chronological", "ordering", _U,
          "Statements are grouped by topic and sorted by identifier. Their order is not a "
          "timeline.")

EXECUTION_STORY_TEMPLATES: Mapping[str, StoryTemplate] = dict(_REGISTRY)
_PATTERNS: Mapping[str, re.Pattern[str]] = {k: t.pattern() for k, t in _REGISTRY.items()}


# --- Output contract -----------------------------------------------------------


@dataclass(frozen=True)
class StoryBasisRef:
    """One ``(task_id, field)`` the statement rests on, with an optional turn handle.

    ``field`` must be a trace-v2 allowlisted field name. ``task_id`` is absent
    for envelope-level fields. ``assignment_id`` identifies a turn.
    """

    field: str
    task_id: str | None = None
    assignment_id: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.field, str) or self.field not in TRACE_V2_RESPONSE_ALLOWLIST:
            raise ValueError(f"basis field is not a trace-v2 projection field: {self.field!r}")
        for name in ("task_id", "assignment_id"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ValueError(f"basis {name} must be a non-empty string or None")
        if self.assignment_id is not None and self.task_id is None:
            raise ValueError("basis assignment_id requires task_id")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {"field": self.field}
        if self.task_id is not None:
            data["task_id"] = self.task_id
        if self.assignment_id is not None:
            data["assignment_id"] = self.assignment_id
        return data


@dataclass(frozen=True)
class StoryStatement:
    """One statement: registered template, its category, its basis and its message."""

    template_id: str
    category: str
    basis: tuple[StoryBasisRef, ...]
    message: str

    def __post_init__(self) -> None:
        template = _REGISTRY.get(self.template_id) if isinstance(self.template_id, str) else None
        if template is None:
            raise ValueError(f"unregistered template_id: {self.template_id!r}")
        if self.category != template.category:
            raise ValueError(f"category does not match template {self.template_id}")
        if not isinstance(self.basis, (list, tuple)) or not self.basis:
            raise ValueError("basis must be a non-empty collection")
        for ref in self.basis:
            if not isinstance(ref, StoryBasisRef):
                raise TypeError(f"basis entries must be StoryBasisRef, got {type(ref).__name__}")
        object.__setattr__(self, "basis", tuple(self.basis))
        if not isinstance(self.message, str) or not _PATTERNS[self.template_id].fullmatch(
            self.message
        ):
            raise ValueError(f"message does not match template {self.template_id}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "template_id": self.template_id,
            "category": self.category,
            "basis": [ref.to_dict() for ref in self.basis],
            "message": self.message,
        }


@dataclass(frozen=True)
class ExecutionStory:
    """Ordered statements explaining one validated trace-v2 projection."""

    root_task_id: str
    statements: tuple[StoryStatement, ...]
    story_version: int = EXECUTION_STORY_VERSION
    template_registry_version: int = EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION
    trace_version: int = TRACE_V2_CONTRACT_VERSION

    def __post_init__(self) -> None:
        if not isinstance(self.root_task_id, str) or not self.root_task_id.strip():
            raise ValueError("root_task_id must be a non-empty string")
        for name, want in (
            ("story_version", EXECUTION_STORY_VERSION),
            ("template_registry_version", EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION),
            ("trace_version", TRACE_V2_CONTRACT_VERSION),
        ):
            value = getattr(self, name)
            if type(value) is not int or value != want:
                raise ValueError(f"{name} must be {want}")
        if not isinstance(self.statements, (list, tuple)):
            raise TypeError("statements must be a tuple or list")
        for item in self.statements:
            if not isinstance(item, StoryStatement):
                raise TypeError(f"statements entries must be StoryStatement, got {type(item).__name__}")
        object.__setattr__(self, "statements", tuple(self.statements))

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "story_version": self.story_version,
            "template_registry_version": self.template_registry_version,
            "trace_version": self.trace_version,
            "root_task_id": self.root_task_id,
            "ordering": EXECUTION_STORY_ORDERING,
            "statements": [s.to_dict() for s in self.statements],
        }
        check_no_credential_bearing_keys(
            data, "ExecutionStory.to_dict", max_depth=TRACE_MAX_NESTING_DEPTH
        )
        reject_forbidden_trace_v2_fields(data, "ExecutionStory.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())


# --- Transformer ---------------------------------------------------------------


def _emit(
    template_id: str, basis: list[StoryBasisRef], **params: int | str
) -> StoryStatement:
    template = _REGISTRY[template_id]
    if set(params) != set(template.params):
        raise ValueError(f"parameters for {template_id} must be exactly {template.params}")
    rendered: dict[str, str] = {}
    for name, value in params.items():
        if name == _LIFECYCLE_PARAM:
            if value not in _LIFECYCLE_WORDS:
                raise ValueError(f"lifecycle word is not in the closed vocabulary: {value!r}")
            rendered[name] = _LIFECYCLE_WORDS[str(value)]
        else:
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a non-negative int")
            rendered[name] = str(value)
    return StoryStatement(
        template_id=template_id,
        category=template.category,
        basis=tuple(basis),
        message=template.message.format(**rendered),
    )


def _ref(field: str, task: str | None = None, turn: str | None = None) -> StoryBasisRef:
    return StoryBasisRef(field=field, task_id=task, assignment_id=turn)


def wave_pair_is_supported(wave: TraceWaveV2, root_lifecycle_status: str) -> bool:
    """ADR-0017 section 4: is this (resolution, parent status) pair allowed?"""
    allowed = TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION.get(wave.resolution)
    return allowed is not None and root_lifecycle_status in allowed


def build_execution_story(projection: TraceRootProjectionV2) -> ExecutionStory:
    """Explain a validated trace-v2 projection with closed templates only.

    Pure and deterministic: the same projection always yields the same story.
    Raises ``TypeError`` for anything but a :class:`TraceRootProjectionV2`.
    """
    if not isinstance(projection, TraceRootProjectionV2):
        raise TypeError(
            f"projection must be a TraceRootProjectionV2, got {type(projection).__name__}"
        )
    root = next(t for t in projection.tasks if t.parent_task_id is None)
    children = sorted(
        (t for t in projection.tasks if t.parent_task_id is not None), key=lambda t: t.task_id
    )
    out: list[StoryStatement] = []
    rid = root.task_id

    # scope
    scope = projection.projection_scope
    out.append(_emit(
        "es.scope.projection",
        [_ref("projection_scope"), _ref("max_depth"), _ref("max_waves"),
         _ref("min_children_per_wave"), _ref("max_children_per_wave")],
        max_depth=scope.max_depth, max_waves=scope.max_waves,
        min_children=scope.min_children_per_wave, max_children=scope.max_children_per_wave,
    ))

    # structure, always beside the root lifecycle (ADR-0017 section 4a)
    out.append(_emit(
        f"es.structure.{projection.structural_status}",
        [_ref("structural_status"), _ref("lifecycle_status", rid)],
        lifecycle=root.lifecycle_status,
    ))
    out.append(_emit("es.limits.recorded_status_only", [_ref("lifecycle_status", rid)]))

    # recorded lifecycle
    out.append(_emit(f"es.lifecycle.root.{root.lifecycle_status}", [_ref("lifecycle_status", rid)]))

    # delegation and wave
    wave = root.wave
    n_children = len(root.child_task_ids)
    child_refs = [_ref("child_task_ids", rid)]
    if wave is not None:
        out.append(_emit("es.delegation.wave", child_refs + [_ref("wave", rid)],
                         children=n_children))
        out.extend(_wave_statements(root, wave, n_children))
    elif n_children == 0:
        out.append(_emit("es.delegation.none", child_refs))
    elif n_children == 1:
        out.append(_emit("es.delegation.single", child_refs))
    else:
        out.append(_emit("es.delegation.unexplained", child_refs, children=n_children))

    # children lifecycle
    for child in children:
        status = child.lifecycle_status
        template = (
            "es.lifecycle.child.ended_barrier_resolved"
            if status == _RESIDUAL
            else f"es.lifecycle.child.{status}"
        )
        out.append(_emit(template, [_ref("lifecycle_status", child.task_id)]))

    # turns, routing, per-task telemetry (root first, then children by id)
    for task in (root, *children):
        out.extend(_task_statements(task))

    # root telemetry status, then the ordering caveat
    out.append(_emit(
        f"es.telemetry.root.{projection.telemetry_status}", [_ref("telemetry_status")]
    ))
    out.append(_emit("es.ordering.not_chronological", [_ref("version")]))

    return ExecutionStory(root_task_id=projection.root_task_id, statements=tuple(out))


def _wave_statements(
    root: TraceTaskProjectionV2, wave: TraceWaveV2, children: int
) -> list[StoryStatement]:
    rid = root.task_id
    policy_ref = _ref("barrier_policy", rid)
    resolution_ref = _ref("resolution", rid)
    status_ref = _ref("lifecycle_status", rid)
    out: list[StoryStatement] = []

    is_partial = wave.barrier_policy == BarrierPolicy.PARTIAL.value
    required = wave.required_success_count
    fraction = wave.required_success_fraction
    if is_partial and fraction is not None and required is not None:
        out.append(_emit(
            "es.wave.policy.partial",
            [policy_ref, _ref("required_success_fraction", rid)],
            numerator=fraction.numerator, denominator=fraction.denominator,
        ))
        out.append(_emit(
            "es.wave.threshold.partial",
            [policy_ref, _ref("required_success_fraction", rid),
             _ref("required_success_count", rid), _ref("child_task_ids", rid)],
            children=children, required=required,
        ))
    elif wave.barrier_policy == BarrierPolicy.WAIT_ALL.value:
        out.append(_emit("es.wave.policy.wait_all", [policy_ref]))

    # Barrier explanation only for a pair allowed by the section 4 table.
    if not wave_pair_is_supported(wave, root.lifecycle_status):
        out.append(_emit(
            "es.wave.resolution.unsupported_pair", [resolution_ref, status_ref]
        ))
        return out

    resolution = wave.resolution
    pair = [resolution_ref, policy_ref, status_ref]
    if resolution is None:
        out.append(_emit("es.wave.resolution.unresolved", [resolution_ref, status_ref]))
        return out
    if resolution == WaveResolution.CANCELLED.value:
        out.append(_emit("es.wave.resolution.cancelled", [resolution_ref, status_ref]))
        out.append(_emit("es.wave.resolution.cancelled_actor_unknown", [resolution_ref]))
        return out

    explained = True
    if resolution == WaveResolution.SATISFIED.value:
        if is_partial and required is not None:
            out.append(_emit(
                "es.wave.resolution.satisfied.partial",
                pair + [_ref("required_success_count", rid)],
                children=children, required=required,
            ))
        elif not is_partial:
            out.append(_emit("es.wave.resolution.satisfied.wait_all", pair))
        else:
            explained = False
    elif resolution == WaveResolution.UNSATISFIABLE.value:
        if is_partial and required is not None:
            out.append(_emit(
                "es.wave.resolution.unsatisfiable.partial",
                pair + [_ref("required_success_count", rid)],
                children=children, required=required,
            ))
        else:
            explained = False
    elif resolution == WaveResolution.TIMED_OUT.value:
        out.append(_emit("es.wave.resolution.timed_out", pair))
    else:
        explained = False
    if not explained:
        out.append(_emit("es.wave.resolution.unsupported_pair", [resolution_ref, policy_ref]))
        return out

    # The parent was released; state resumption only from a recorded resumed turn.
    out.append(_emit(
        "es.parent.released", [resolution_ref, status_ref], lifecycle=root.lifecycle_status
    ))
    if not any(turn.execution_kind == _RESUMED_KIND for turn in root.turns):
        if root.lifecycle_status == "resumable":
            out.append(_emit("es.parent.resumable_not_resumed",
                             [status_ref, _ref("turns", rid)]))
        else:
            out.append(_emit("es.parent.resumption_not_recorded",
                             [status_ref, _ref("turns", rid)]))
    return out


def _task_statements(task: TraceTaskProjectionV2) -> list[StoryStatement]:
    tid = task.task_id
    out: list[StoryStatement] = []
    if not task.turns:
        out.append(_emit("es.turn.none", [_ref("turns", tid)]))
    for turn in sorted(task.turns, key=lambda t: t.assignment_id):
        out.extend(_turn_statements(turn))
    if task.routing is not None:
        out.append(_emit("es.routing.recorded", [_ref("routing", tid)]))
    if task.unattached_telemetry:
        out.append(_emit(
            "es.telemetry.unattached", [_ref("unattached_telemetry", tid)],
            unattached=len(task.unattached_telemetry),
        ))
    return out


def _turn_statements(turn: TraceTurnProjection) -> list[StoryStatement]:
    tid, aid = turn.task_id, turn.assignment_id

    def ref(field: str) -> StoryBasisRef:
        return _ref(field, tid, aid)

    out: list[StoryStatement] = []
    if turn.execution_kind is not None:
        out.append(_emit(f"es.turn.kind.{turn.execution_kind}", [ref("execution_kind")]))
    else:
        out.append(_emit("es.turn.kind.unknown", [ref("assignment_id")]))
    if turn.turn_identity_status == "not_retained":
        out.append(_emit("es.turn.identity_not_retained", [ref("turn_identity_status")]))

    delegation = [ref(f) for f in ("proposal_id", "delegation_decision_id", "wave_id")
                  if getattr(turn, f) is not None]
    if turn.proposal_id is not None or turn.delegation_decision_id is not None:
        out.append(_emit("es.turn.delegation_recorded", delegation))

    if turn.terminal_status is not None:
        out.append(_emit(f"es.turn.outcome.{turn.terminal_status}", [ref("terminal_status")]))
        if turn.terminal_status == "failed" and turn.failure_code in ALLOWED_COMPLETION_FAILURE_CODES:
            out.append(_emit(
                f"es.turn.failure.{turn.failure_code.lower()}",
                [ref("terminal_status"), ref("failure_code")],
            ))
    else:
        out.append(_emit("es.turn.outcome.none", [ref("assignment_id")]))

    expired = [ref(f) for f in ("expired_assignment_id", "expired_claim_id", "expired_fencing_epoch")
               if getattr(turn, f) is not None]
    if expired:
        out.append(_emit("es.recovery.expired_claim", expired))
    if turn.recovery_decision_id is not None:
        decision = [ref("recovery_decision_id")]
        if turn.disposition is not None and turn.restored_status is not None:
            out.append(_emit(
                f"es.recovery.restored.{turn.restored_status}",
                decision + [ref("disposition"), ref("restored_status")],
            ))
        else:
            out.append(_emit("es.recovery.decision_incomplete", decision))
    elif expired:
        out.append(_emit("es.recovery.not_recorded", expired))

    if turn.telemetry is not None:
        out.append(_emit(
            f"es.telemetry.turn.{turn.telemetry.history_status}",
            [ref("telemetry")],
            attempts=len(turn.telemetry.attempts),
            transitions=len(turn.telemetry.fallback_transitions),
        ))
    return out
