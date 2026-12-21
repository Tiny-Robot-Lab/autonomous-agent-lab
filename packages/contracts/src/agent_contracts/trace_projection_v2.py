"""Versioned trace-v2 projection contract (Issue #321, ES-1B, ADR-0017).

Inert contract boundary for the Execution Story operator projection (C-min).
It adds to the trace-v1 shape exactly the fields ADR-0017 section 3 lists:

- ``lifecycle_status`` on the root task entry and every required child entry;
- ``wave`` on the root task entry (``barrier_policy``, ``resolution`` and,
  for PARTIAL only, ``required_success_fraction`` and ``required_success_count``);
- ``projection_scope`` on the envelope.

Design rules:

- Separate type family. trace-v1 modules, registries, serialization and
  behavior are not touched; v1 turn, routing and telemetry types are reused
  unchanged. v1 and v2 payloads reject each other: ``version`` is mandatory
  and exactly 2 here, and unknown fields are rejected on both sides.
- v2 registries are new objects (unions built from copies); nothing in the v1
  registries is mutated.
- Contract-level checks only: field shape, enums, status scope, fraction
  reduction, count arithmetic against the root's child set, and the
  resolution/parent-status pair table (ADR-0017 section 4). Cross-record
  checks (accepted versus resolved wave policy and threshold, snapshot
  validation) need the authoritative snapshot and belong to ES-2.
- Delivery selector, human decisions D2 and D7 (2026-12-20/21), recorded here
  without amending the accepted ADR text: the eventual route is the literal
  ``GET /api/tasks/{root_task_id}/trace/v2`` (other version paths get the
  router's 404), not the ADR's proposed ``trace/v{version}``. It is NOT
  implemented in ES-1B. PARTIAL carries the canonical reduced fraction plus the
  derived count; non-reduced fractions are rejected on the wire.
- No route, assembler, Redis access, explanation templates or statements.
  Nothing here asserts that any record was read from Redis.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .delegation_wave import (
    ALLOWED_BARRIER_POLICIES,
    ALLOWED_WAVE_RESOLUTIONS,
    MAX_WAVE_CHILDREN,
    MAX_WAVE_COUNT,
    MAX_WAVE_DEPTH,
    MIN_WAVE_CHILDREN,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    BarrierPolicy,
    RequiredSuccessFraction,
    WaveResolution,
)
from .lifecycle import ALL_TASK_LIFECYCLE_STATUSES, TaskLifecycleStatus
from .serialization import canonical_json_dumps, check_no_credential_bearing_keys
from .trace_projection import (
    TRACE_FIELD_SOURCES,
    TRACE_MAX_NESTING_DEPTH,
    TRACE_RESPONSE_ALLOWLIST,
    TRACE_RESPONSE_DENYLIST,
    TRACE_ROOT_ALLOWED_FIELDS,
    TRACE_TASK_ALLOWED_FIELDS,
    TRACE_VALIDATION_ONLY_SOURCES,
    TraceFieldSource,
    TraceRoutingSelection,
    TraceTaskProjection,
    TraceTurnProjection,
    TraceUnattachedTelemetry,
    normalize_trace_field_key,
    validate_structural_status,
    validate_telemetry_status,
)

TRACE_V2_CONTRACT_VERSION: int = 2
TRACE_V2_PROJECTION_SCOPE_VERSION: int = 1
TRACE_V2_STATUS_SCOPE: str = "root_and_required_children"

# --- lifecycle_status vocabulary (ADR-0017 section 3) ---------------------

# Closed: TaskLifecycleStatus plus the residual disposition, which is valid for
# required children only.
TRACE_V2_ROOT_LIFECYCLE_STATUSES: frozenset[str] = ALL_TASK_LIFECYCLE_STATUSES
TRACE_V2_CHILD_LIFECYCLE_STATUSES: frozenset[str] = ALL_TASK_LIFECYCLE_STATUSES | frozenset({
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
})

# --- Resolution and parent lifecycle pair table (ADR-0017 section 4) ------

_RELEASED_PARENT_STATUSES: frozenset[str] = frozenset({
    TaskLifecycleStatus.RESUMABLE.value,
    TaskLifecycleStatus.WORKING.value,
    TaskLifecycleStatus.RECOVERY_REQUIRED.value,
    TaskLifecycleStatus.COMPLETED.value,
    TaskLifecycleStatus.FAILED.value,
})

# Key ``None`` is the unresolved wave. Anything not listed fails closed.
TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION: Mapping[str | None, frozenset[str]] = {
    None: frozenset({TaskLifecycleStatus.WAITING_FOR_CHILDREN.value}),
    WaveResolution.SATISFIED.value: _RELEASED_PARENT_STATUSES,
    WaveResolution.UNSATISFIABLE.value: _RELEASED_PARENT_STATUSES,
    WaveResolution.TIMED_OUT.value: _RELEASED_PARENT_STATUSES,
    WaveResolution.CANCELLED.value: frozenset({TaskLifecycleStatus.CANCELLED.value}),
}

# --- Allowlists, denylist, field sources, validation-only (section 7a) ----

TRACE_V2_WAVE_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "barrier_policy",
    "resolution",
    "required_success_fraction",
    "required_success_count",
})
TRACE_V2_FRACTION_ALLOWED_FIELDS: frozenset[str] = frozenset({"numerator", "denominator"})
TRACE_V2_SCOPE_ALLOWED_FIELDS: frozenset[str] = frozenset({
    "version",
    "max_depth",
    "max_waves",
    "min_children_per_wave",
    "max_children_per_wave",
    "status_scope",
})
TRACE_V2_ROOT_ALLOWED_FIELDS: frozenset[str] = TRACE_ROOT_ALLOWED_FIELDS | frozenset({
    "projection_scope",
})
TRACE_V2_TASK_ALLOWED_FIELDS: frozenset[str] = TRACE_TASK_ALLOWED_FIELDS | frozenset({
    "lifecycle_status",
    "wave",
})
_V2_ADDED_FIELDS: frozenset[str] = (
    TRACE_V2_WAVE_ALLOWED_FIELDS
    | TRACE_V2_FRACTION_ALLOWED_FIELDS
    | TRACE_V2_SCOPE_ALLOWED_FIELDS
    | frozenset({"lifecycle_status", "wave", "projection_scope"})
)
TRACE_V2_RESPONSE_ALLOWLIST: frozenset[str] = TRACE_RESPONSE_ALLOWLIST | _V2_ADDED_FIELDS

# Denylist entries are stored normalized (see ``normalize_trace_field_key``).
# v2 adds the wave resolution evidence that stays validation-only
# (ADR-0017 section 7a); the v1 denylist is copied, never mutated.
TRACE_V2_RESPONSE_DENYLIST: frozenset[str] = TRACE_RESPONSE_DENYLIST | frozenset({
    "triggering_child_task_id",
    "triggering_assignment_id",
    "triggering_fencing_epoch",
})


def _source(
    name: str,
    meaning: str,
    preferred_source: str,
    activity: str,
    cardinality: str,
) -> TraceFieldSource:
    return TraceFieldSource(
        response_field=name,
        meaning=meaning,
        preferred_source=preferred_source,
        activity=activity,
        cardinality=cardinality,
        restricted=False,
    )


TRACE_V2_FIELD_SOURCES: dict[str, TraceFieldSource] = {
    **TRACE_FIELD_SOURCES,
    "version": _source(
        "version",
        "trace v2 envelope contract version (2)",
        "trace v2 projection envelope (TRACE_V2_CONTRACT_VERSION)",
        "projection",
        "required",
    ),
    "lifecycle_status": _source(
        "lifecycle_status",
        "recorded task lifecycle status (never evaluated against deadlines)",
        "task.status:{task} via get_stored_status",
        "projection",
        "required",
    ),
    "wave": _source(
        "wave",
        "barrier policy and resolution of the root's delegation wave "
        "(absent without a wave and for single v1 delegation)",
        "accepted and resolved wave records (projection)",
        "projection",
        "path_specific",
    ),
    "barrier_policy": _source(
        "barrier_policy",
        "wave barrier policy; discriminates the wave shape",
        "accepted wave record",
        "immutable",
        "required",
    ),
    "resolution": _source(
        "resolution",
        "wave resolution; null only while the wave is unresolved",
        "resolved wave record",
        "projection",
        "required",
    ),
    "required_success_fraction": _source(
        "required_success_fraction",
        "canonical GCD-reduced PARTIAL threshold (numerator and denominator)",
        "accepted wave record",
        "immutable",
        "path_specific",
    ),
    "required_success_count": _source(
        "required_success_count",
        "PARTIAL threshold count derived as ceil(children * numerator / denominator)",
        "accepted wave record",
        "immutable",
        "path_specific",
    ),
    "numerator": _source(
        "numerator",
        "required_success_fraction numerator",
        "accepted wave record",
        "immutable",
        "path_specific",
    ),
    "denominator": _source(
        "denominator",
        "required_success_fraction denominator",
        "accepted wave record",
        "immutable",
        "path_specific",
    ),
    "projection_scope": _source(
        "projection_scope",
        "contract bounds that limit what this projection covers",
        "trace v2 contract constants",
        "projection",
        "required",
    ),
    "max_depth": _source(
        "max_depth", "maximum delegation depth", "contract constants", "projection", "required"
    ),
    "max_waves": _source(
        "max_waves", "maximum waves per root", "contract constants", "projection", "required"
    ),
    "min_children_per_wave": _source(
        "min_children_per_wave",
        "minimum required children per wave",
        "contract constants",
        "projection",
        "required",
    ),
    "max_children_per_wave": _source(
        "max_children_per_wave",
        "maximum required children per wave",
        "contract constants",
        "projection",
        "required",
    ),
    "status_scope": _source(
        "status_scope",
        "which tasks carry lifecycle_status",
        "contract constants",
        "projection",
        "required",
    ),
}

# v1 list with the two entries ADR-0017 section 7a revises: stored status is
# now projected, and wave resolution and policy are projected for the section 3
# fields only. Everything else stays validation-only.
_V1_STATUS_ENTRY = "task.status:{task} (authoritative lifecycle state)"
_V1_WAVE_ENTRY = "accepted/resolved wave records and barrier state (membership, policy, resolution)"
TRACE_V2_VALIDATION_ONLY_SOURCES: tuple[str, ...] = tuple(
    entry
    for entry in TRACE_VALIDATION_ONLY_SOURCES
    if entry not in (_V1_STATUS_ENTRY, _V1_WAVE_ENTRY)
) + (
    (
        "accepted/resolved wave records beyond barrier_policy, resolution and the "
        "PARTIAL threshold (membership, counts, child outcomes, residual list, "
        "triggering_child_task_id, triggering_assignment_id, triggering_fencing_epoch)"
    ),
)


# --- Strict helpers --------------------------------------------------------


def _check_v2_denylist_key(key: str, context: str) -> None:
    if normalize_trace_field_key(key) in TRACE_V2_RESPONSE_DENYLIST:
        raise ValueError(f"Denylisted trace field '{key.strip()}' is forbidden in {context}")


def reject_forbidden_trace_v2_fields(value: Any, context: str, _depth: int = 0) -> None:
    """Recursively reject v2-denylisted keys at any nesting level.

    Same exact-normalized, key-only, depth-bounded discipline as the v1
    helper, against the v2 denylist (v1 entries plus the ``triggering_*``
    wave fields). Kept separate so the v1 helper is not modified.
    """
    if _depth > TRACE_MAX_NESTING_DEPTH:
        raise ValueError(
            f"{context} exceeds maximum structural nesting depth of {TRACE_MAX_NESTING_DEPTH}"
        )
    if isinstance(value, Mapping):
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"{context} key must be a string, got {type(k).__name__}")
            _check_v2_denylist_key(k, context)
            reject_forbidden_trace_v2_fields(v, context, _depth + 1)
    elif isinstance(value, (list, tuple)):
        for item in value:
            reject_forbidden_trace_v2_fields(item, context, _depth + 1)


def _require_exact_int(value: Any, name: str, *, minimum: int) -> int:
    if type(value) is not int:
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def validate_trace_v2_version(version: Any) -> int:
    """Validate the v2 contract version: an int, exactly 2, no coercion."""
    if type(version) is not int:
        raise TypeError(f"version must be an int, got {type(version).__name__}")
    if version != TRACE_V2_CONTRACT_VERSION:
        raise ValueError(f"Unsupported trace v2 contract version: {version}")
    return version


def _scan_payload(data: Any, label: str) -> None:
    check_no_credential_bearing_keys(data, label, max_depth=TRACE_MAX_NESTING_DEPTH)
    reject_forbidden_trace_v2_fields(data, label)


def _reject_unexpected(data: Mapping[str, Any], allowed: frozenset[str], label: str) -> None:
    unexpected = set(data.keys()) - allowed
    if unexpected:
        raise TypeError(f"unexpected {label} fields: {sorted(unexpected)}")


def _require_keys(data: Mapping[str, Any], required: tuple[str, ...]) -> None:
    for key in required:
        if key not in data:
            raise ValueError(f"{key} is required")


# --- Projection scope ------------------------------------------------------


@dataclass(frozen=True)
class TraceProjectionScopeV2:
    """Fixed contract bounds disclosed on the envelope (ADR-0017 section 3).

    The values are contract constants, not data: any other value is rejected.
    ``version`` here is the scope schema version (1), separate from the
    envelope ``version`` (2). The nested key shares the name ``version`` and is
    not described by the envelope's field-source entry.
    """

    version: int = TRACE_V2_PROJECTION_SCOPE_VERSION
    max_depth: int = MAX_WAVE_DEPTH
    max_waves: int = MAX_WAVE_COUNT
    min_children_per_wave: int = MIN_WAVE_CHILDREN
    max_children_per_wave: int = MAX_WAVE_CHILDREN
    status_scope: str = TRACE_V2_STATUS_SCOPE

    def __post_init__(self) -> None:
        expected = {
            "version": TRACE_V2_PROJECTION_SCOPE_VERSION,
            "max_depth": MAX_WAVE_DEPTH,
            "max_waves": MAX_WAVE_COUNT,
            "min_children_per_wave": MIN_WAVE_CHILDREN,
            "max_children_per_wave": MAX_WAVE_CHILDREN,
        }
        for name, want in expected.items():
            if _require_exact_int(getattr(self, name), name, minimum=1) != want:
                raise ValueError(f"projection_scope.{name} must be {want}")
        if self.status_scope != TRACE_V2_STATUS_SCOPE:
            raise ValueError(f"projection_scope.status_scope must be '{TRACE_V2_STATUS_SCOPE}'")

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "max_depth": self.max_depth,
            "max_waves": self.max_waves,
            "min_children_per_wave": self.min_children_per_wave,
            "max_children_per_wave": self.max_children_per_wave,
            "status_scope": self.status_scope,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceProjectionScopeV2:
        if not isinstance(data, dict):
            raise TypeError("projection_scope must be a dict")
        _scan_payload(data, "TraceProjectionScopeV2 payload")
        _reject_unexpected(data, TRACE_V2_SCOPE_ALLOWED_FIELDS, "TraceProjectionScopeV2")
        _require_keys(data, tuple(sorted(TRACE_V2_SCOPE_ALLOWED_FIELDS)))
        return cls(**{k: data[k] for k in TRACE_V2_SCOPE_ALLOWED_FIELDS})


# --- Wave ------------------------------------------------------------------


@dataclass(frozen=True)
class TraceWaveV2:
    """Discriminated barrier shape of the root's wave (ADR-0017 section 5).

    WAIT_ALL: ``{barrier_policy, resolution}`` only; the fraction and count
    keys are absent, never null. PARTIAL: also the canonical GCD-reduced
    fraction and the derived count. ``resolution`` is always present and is
    ``None`` only while the wave is unresolved. The count is checked against
    the root's child count by :class:`TraceRootProjectionV2`.
    """

    barrier_policy: str
    resolution: str | None
    required_success_fraction: RequiredSuccessFraction | None = None
    required_success_count: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.barrier_policy, str) or self.barrier_policy not in ALLOWED_BARRIER_POLICIES:
            raise ValueError(
                f"barrier_policy must be one of {sorted(ALLOWED_BARRIER_POLICIES)}, "
                f"got {self.barrier_policy!r}"
            )
        if self.resolution is not None and (
            not isinstance(self.resolution, str) or self.resolution not in ALLOWED_WAVE_RESOLUTIONS
        ):
            raise ValueError(
                f"resolution must be null or one of {sorted(ALLOWED_WAVE_RESOLUTIONS)}, "
                f"got {self.resolution!r}"
            )
        if self.barrier_policy == BarrierPolicy.WAIT_ALL.value:
            if self.required_success_fraction is not None or self.required_success_count is not None:
                raise ValueError("WAIT_ALL wave must not carry required_success_fraction or count")
            if self.resolution == WaveResolution.UNSATISFIABLE.value:
                raise ValueError("WAIT_ALL wave cannot resolve as UNSATISFIABLE")
            return
        if not isinstance(self.required_success_fraction, RequiredSuccessFraction):
            raise TypeError("PARTIAL wave requires a RequiredSuccessFraction")
        _require_exact_int(
            self.required_success_count, "required_success_count", minimum=1
        )
        if self.required_success_count > MAX_WAVE_CHILDREN:
            raise ValueError(
                f"required_success_count must be <= {MAX_WAVE_CHILDREN}, "
                f"got {self.required_success_count}"
            )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "barrier_policy": self.barrier_policy,
            "resolution": self.resolution,
        }
        if self.required_success_fraction is not None:
            data["required_success_fraction"] = {
                "numerator": self.required_success_fraction.numerator,
                "denominator": self.required_success_fraction.denominator,
            }
            data["required_success_count"] = self.required_success_count
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceWaveV2:
        if not isinstance(data, dict):
            raise TypeError("wave must be a dict")
        _scan_payload(data, "TraceWaveV2 payload")
        _reject_unexpected(data, TRACE_V2_WAVE_ALLOWED_FIELDS, "TraceWaveV2")
        _require_keys(data, ("barrier_policy", "resolution"))
        policy = data["barrier_policy"]
        if policy == BarrierPolicy.WAIT_ALL.value:
            for key in ("required_success_fraction", "required_success_count"):
                if key in data:
                    raise ValueError(f"WAIT_ALL wave must not carry {key}")
            return cls(barrier_policy=policy, resolution=data["resolution"])
        if policy != BarrierPolicy.PARTIAL.value:
            raise ValueError(
                f"barrier_policy must be one of {sorted(ALLOWED_BARRIER_POLICIES)}, got {policy!r}"
            )
        _require_keys(data, ("required_success_fraction", "required_success_count"))
        raw = data["required_success_fraction"]
        if not isinstance(raw, dict):
            raise TypeError("required_success_fraction must be a dict")
        _reject_unexpected(raw, TRACE_V2_FRACTION_ALLOWED_FIELDS, "required_success_fraction")
        _require_keys(raw, ("numerator", "denominator"))
        fraction = RequiredSuccessFraction.from_dict(raw)
        if (fraction.numerator, fraction.denominator) != (raw["numerator"], raw["denominator"]):
            raise ValueError(
                "required_success_fraction must be GCD-reduced on the v2 wire, "
                f"got {raw['numerator']}/{raw['denominator']}"
            )
        return cls(
            barrier_policy=policy,
            resolution=data["resolution"],
            required_success_fraction=fraction,
            required_success_count=data["required_success_count"],
        )


# --- Task ------------------------------------------------------------------


@dataclass(frozen=True)
class TraceTaskProjectionV2:
    """One traced task: the v1 task shape plus ``lifecycle_status`` and ``wave``.

    v1 field validation is delegated to an unmodified
    :class:`TraceTaskProjection` built from the same values, so lineage, turn,
    routing and telemetry rules stay identical to v1. ``wave`` is allowed on
    the root entry only.
    """

    task_id: str
    root_task_id: str
    lifecycle_status: str
    parent_task_id: str | None = None
    child_task_ids: tuple[str, ...] = ()
    turns: tuple[TraceTurnProjection, ...] = ()
    routing: TraceRoutingSelection | None = None
    unattached_telemetry: tuple[TraceUnattachedTelemetry, ...] = ()
    wave: TraceWaveV2 | None = None

    def __post_init__(self) -> None:
        v1 = TraceTaskProjection(
            task_id=self.task_id,
            root_task_id=self.root_task_id,
            parent_task_id=self.parent_task_id,
            child_task_ids=self.child_task_ids,
            turns=self.turns,
            routing=self.routing,
            unattached_telemetry=self.unattached_telemetry,
        )
        for name in (
            "task_id",
            "root_task_id",
            "parent_task_id",
            "child_task_ids",
            "turns",
            "routing",
            "unattached_telemetry",
        ):
            object.__setattr__(self, name, getattr(v1, name))
        is_root = self.parent_task_id is None
        if not isinstance(self.lifecycle_status, str):
            raise TypeError(
                f"lifecycle_status must be a str, got {type(self.lifecycle_status).__name__}"
            )
        allowed = (
            TRACE_V2_ROOT_LIFECYCLE_STATUSES if is_root else TRACE_V2_CHILD_LIFECYCLE_STATUSES
        )
        if self.lifecycle_status not in allowed:
            raise ValueError(
                f"lifecycle_status '{self.lifecycle_status}' is not allowed for a "
                f"{'root' if is_root else 'child'} entry"
            )
        if self.wave is not None:
            if not isinstance(self.wave, TraceWaveV2):
                raise TypeError(f"wave must be a TraceWaveV2 or None, got {type(self.wave).__name__}")
            if not is_root:
                raise ValueError("wave is allowed on the root task entry only")

    def to_dict(self) -> dict[str, Any]:
        base = TraceTaskProjection(
            task_id=self.task_id,
            root_task_id=self.root_task_id,
            parent_task_id=self.parent_task_id,
            child_task_ids=self.child_task_ids,
            turns=self.turns,
            routing=self.routing,
            unattached_telemetry=self.unattached_telemetry,
        ).to_dict()
        data: dict[str, Any] = {"task_id": base.pop("task_id"), "root_task_id": base.pop("root_task_id")}
        if "parent_task_id" in base:
            data["parent_task_id"] = base.pop("parent_task_id")
        data["lifecycle_status"] = self.lifecycle_status
        if self.wave is not None:
            data["wave"] = self.wave.to_dict()
        data.update(base)
        _scan_payload(data, "TraceTaskProjectionV2.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceTaskProjectionV2:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        _scan_payload(data, "TraceTaskProjectionV2 payload")
        _reject_unexpected(data, TRACE_V2_TASK_ALLOWED_FIELDS, "TraceTaskProjectionV2")
        _require_keys(data, ("task_id", "root_task_id", "lifecycle_status"))
        v1 = TraceTaskProjection.from_dict({k: v for k, v in data.items() if k in TRACE_TASK_ALLOWED_FIELDS})
        wave: TraceWaveV2 | None = None
        if "wave" in data:
            raw_wave = data["wave"]
            if raw_wave is None:
                raise ValueError("wave must be absent, not null, when there is no wave")
            wave = raw_wave if isinstance(raw_wave, TraceWaveV2) else TraceWaveV2.from_dict(raw_wave)
        return cls(
            task_id=v1.task_id,
            root_task_id=v1.root_task_id,
            lifecycle_status=data["lifecycle_status"],
            parent_task_id=v1.parent_task_id,
            child_task_ids=v1.child_task_ids,
            turns=v1.turns,
            routing=v1.routing,
            unattached_telemetry=v1.unattached_telemetry,
            wave=wave,
        )

    @classmethod
    def from_json(cls, value: str) -> TraceTaskProjectionV2:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))


# --- Root envelope ---------------------------------------------------------


@dataclass(frozen=True)
class TraceRootProjectionV2:
    """Versioned trace-v2 envelope for one root collaboration (inert).

    Contract-level checks across the entries (no store, no snapshot):

    - exactly one root entry; every other entry is a direct child of the root
      and the root's ``child_task_ids`` equals that set (depth 1, status scope
      is the root plus required children);
    - children carry no ``child_task_ids`` and no ``wave``;
    - a ``wave`` needs 2 to 4 children, and a PARTIAL ``required_success_count``
      must equal ``ceil(children * numerator / denominator)``;
    - the wave's resolution and the root's ``lifecycle_status`` must form an
      allowed pair (ADR-0017 section 4); any other pair fails closed.
    """

    root_task_id: str
    structural_status: str
    telemetry_status: str
    tasks: tuple[TraceTaskProjectionV2, ...]
    projection_scope: TraceProjectionScopeV2 = field(default_factory=TraceProjectionScopeV2)
    version: int = TRACE_V2_CONTRACT_VERSION

    def __post_init__(self) -> None:
        validate_trace_v2_version(self.version)
        if not isinstance(self.root_task_id, str) or not self.root_task_id.strip():
            raise ValueError("root_task_id must be a non-empty string")
        object.__setattr__(self, "root_task_id", self.root_task_id.strip())
        object.__setattr__(self, "structural_status", validate_structural_status(self.structural_status))
        object.__setattr__(self, "telemetry_status", validate_telemetry_status(self.telemetry_status))
        if not isinstance(self.projection_scope, TraceProjectionScopeV2):
            raise TypeError("projection_scope must be a TraceProjectionScopeV2")
        if not isinstance(self.tasks, (list, tuple)) or not self.tasks:
            raise ValueError("tasks must be a non-empty collection")
        for task in self.tasks:
            if not isinstance(task, TraceTaskProjectionV2):
                raise TypeError(
                    f"tasks entries must be TraceTaskProjectionV2, got {type(task).__name__}"
                )
            if task.root_task_id != self.root_task_id:
                raise ValueError("every task root_task_id must match the envelope root_task_id")
        object.__setattr__(self, "tasks", tuple(self.tasks))
        ids = [t.task_id for t in self.tasks]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate task_id in tasks")
        roots = [t for t in self.tasks if t.parent_task_id is None]
        if len(roots) != 1 or roots[0].task_id != self.root_task_id:
            raise ValueError("tasks must contain exactly the root entry for root_task_id")
        root = roots[0]
        children = [t for t in self.tasks if t.parent_task_id is not None]
        for child in children:
            if child.parent_task_id != root.task_id:
                raise ValueError("every child entry must be a direct child of the root (depth 1)")
            if child.child_task_ids or child.wave is not None:
                raise ValueError("child entries must not carry child_task_ids or a wave")
        if set(root.child_task_ids) != {c.task_id for c in children}:
            raise ValueError("root child_task_ids must equal the set of child entries")
        if root.wave is not None:
            self._validate_wave(root)

    @staticmethod
    def _validate_wave(root: TraceTaskProjectionV2) -> None:
        wave = root.wave
        assert wave is not None
        child_count = len(root.child_task_ids)
        if not MIN_WAVE_CHILDREN <= child_count <= MAX_WAVE_CHILDREN:
            raise ValueError(
                f"a wave requires {MIN_WAVE_CHILDREN} to {MAX_WAVE_CHILDREN} children, got {child_count}"
            )
        if wave.required_success_fraction is not None:
            derived = wave.required_success_fraction.required_success_count(child_count)
            if wave.required_success_count != derived:
                raise ValueError(
                    f"required_success_count ({wave.required_success_count}) does not match "
                    f"derived threshold ({derived}) for {child_count} children"
                )
        allowed = TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION[wave.resolution]
        if root.lifecycle_status not in allowed:
            raise ValueError(
                f"wave resolution {wave.resolution!r} is not allowed with root "
                f"lifecycle_status '{root.lifecycle_status}'"
            )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "version": self.version,
            "root_task_id": self.root_task_id,
            "structural_status": self.structural_status,
            "telemetry_status": self.telemetry_status,
            "projection_scope": self.projection_scope.to_dict(),
            "tasks": [task.to_dict() for task in self.tasks],
        }
        _scan_payload(data, "TraceRootProjectionV2.to_dict")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TraceRootProjectionV2:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        _scan_payload(data, "TraceRootProjectionV2 payload")
        _reject_unexpected(data, TRACE_V2_ROOT_ALLOWED_FIELDS, "TraceRootProjectionV2")
        _require_keys(data, ("version",))
        validate_trace_v2_version(data["version"])
        _require_keys(
            data,
            ("root_task_id", "structural_status", "telemetry_status", "tasks", "projection_scope"),
        )
        raw_tasks = data["tasks"]
        if not isinstance(raw_tasks, (list, tuple)):
            raise TypeError("tasks must be a list or tuple")
        raw_scope = data["projection_scope"]
        scope = (
            raw_scope
            if isinstance(raw_scope, TraceProjectionScopeV2)
            else TraceProjectionScopeV2.from_dict(raw_scope)
        )
        return cls(
            root_task_id=data["root_task_id"],
            structural_status=data["structural_status"],
            telemetry_status=data["telemetry_status"],
            tasks=tuple(
                t if isinstance(t, TraceTaskProjectionV2) else TraceTaskProjectionV2.from_dict(t)
                for t in raw_tasks
            ),
            projection_scope=scope,
            version=data["version"],
        )

    @classmethod
    def from_json(cls, value: str) -> TraceRootProjectionV2:
        if not isinstance(value, str):
            raise TypeError(f"value must be a string, got {type(value).__name__}")
        return cls.from_dict(json.loads(value))
