"""ES-1B: inert trace-v2 contract tests (Issue #321, ADR-0017).

Contract-level evidence only. Every object is built in memory: nothing here
reads a store, calls the assembler, or touches Redis, and nothing shows that a
real record produces these shapes. Cross-record accepted/resolved wave checks
and the snapshot seam are ES-2. Explanation templates are ES-1C.
"""

from __future__ import annotations

import ast
import copy
import hashlib
import itertools
import json
import math
from pathlib import Path
from typing import Any

import agent_contracts
import agent_contracts.trace_projection_v2 as v2_module
import pytest
from agent_contracts import (
    ALL_TASK_LIFECYCLE_STATUSES,
    TRACE_CONTRACT_VERSION,
    TRACE_FIELD_SOURCES,
    TRACE_RESPONSE_ALLOWLIST,
    TRACE_RESPONSE_DENYLIST,
    TRACE_ROOT_ALLOWED_FIELDS,
    TRACE_TASK_ALLOWED_FIELDS,
    TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION,
    TRACE_V2_CHILD_LIFECYCLE_STATUSES,
    TRACE_V2_CONTRACT_VERSION,
    TRACE_V2_FIELD_SOURCES,
    TRACE_V2_RESPONSE_ALLOWLIST,
    TRACE_V2_RESPONSE_DENYLIST,
    TRACE_V2_ROOT_ALLOWED_FIELDS,
    TRACE_V2_ROOT_LIFECYCLE_STATUSES,
    TRACE_V2_TASK_ALLOWED_FIELDS,
    TRACE_V2_VALIDATION_ONLY_SOURCES,
    TRACE_VALIDATION_ONLY_SOURCES,
    RequiredSuccessFraction,
    TraceFallbackTransition,
    TraceInferenceAttempt,
    TraceProjectionScopeV2,
    TraceRootProjection,
    TraceRootProjectionV2,
    TraceTaskProjectionV2,
    TraceTurnProjection,
    TraceTurnTelemetry,
    TraceWaveV2,
    reject_forbidden_trace_v2_fields,
    validate_trace_v2_version,
)

from tests.test_issue_36_increment_4_trace_endpoint import _make_app

ROOT = "root-1"
RESIDUAL = "ended / barrier_resolved"
RESOLUTIONS: tuple[str | None, ...] = (None, "SATISFIED", "UNSATISFIABLE", "TIMED_OUT", "CANCELLED")
RELEASED = {"resumable", "working", "recovery_required", "completed", "failed"}


# --- Builders ---------------------------------------------------------------


def _turn(task_id: str, assignment: str = "assign-1") -> TraceTurnProjection:
    return TraceTurnProjection(
        task_id=task_id, assignment_id=assignment, turn_identity_status="not_retained"
    )


def _child(task_id: str, status: str = "completed", **kw: Any) -> TraceTaskProjectionV2:
    return TraceTaskProjectionV2(
        task_id=task_id, root_task_id=ROOT, parent_task_id=ROOT, lifecycle_status=status, **kw
    )


def _wave(
    policy: str = "WAIT_ALL",
    resolution: str | None = "SATISFIED",
    fraction: tuple[int, int] | None = None,
    count: int | None = None,
) -> TraceWaveV2:
    return TraceWaveV2(
        barrier_policy=policy,
        resolution=resolution,
        required_success_fraction=RequiredSuccessFraction(*fraction) if fraction else None,
        required_success_count=count,
    )


def _root(
    status: str = "resumable",
    wave: TraceWaveV2 | None = None,
    n_children: int = 0,
    child_status: str = "completed",
    **kw: Any,
) -> TraceRootProjectionV2:
    ids = tuple(f"child-{i}" for i in range(1, n_children + 1))
    root_task = TraceTaskProjectionV2(
        task_id=ROOT,
        root_task_id=ROOT,
        lifecycle_status=status,
        child_task_ids=ids,
        wave=wave,
        turns=(_turn(ROOT),),
    )
    return TraceRootProjectionV2(
        root_task_id=ROOT,
        structural_status=kw.pop("structural_status", "complete"),
        telemetry_status=kw.pop("telemetry_status", "not_recorded"),
        tasks=(root_task, *(_child(c, child_status) for c in ids)),
        **kw,
    )


def _partial_root() -> TraceRootProjectionV2:
    return _root(
        status="resumable",
        wave=_wave("PARTIAL", "SATISFIED", (2, 3), 2),
        n_children=3,
    )


def _wire_partial() -> dict[str, Any]:
    return copy.deepcopy(_partial_root().to_dict())


def _wire_wait_all() -> dict[str, Any]:
    return copy.deepcopy(_root(wave=_wave("WAIT_ALL", "SATISFIED"), n_children=2).to_dict())


# --- Version ----------------------------------------------------------------


def test_v2_version_constant_and_v1_unchanged() -> None:
    assert TRACE_V2_CONTRACT_VERSION == 2
    assert TRACE_CONTRACT_VERSION == 1
    assert _partial_root().version == 2
    assert _partial_root().to_dict()["version"] == 2


@pytest.mark.parametrize("bad", [1, 0, 3, True, False, "2", 2.0, None])
def test_constructor_and_validator_reject_non_two_versions(bad: Any) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_trace_v2_version(bad)
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2(
            root_task_id=ROOT,
            structural_status="complete",
            telemetry_status="not_recorded",
            tasks=_root().tasks,
            version=bad,
        )


def test_parser_requires_version_to_be_present() -> None:
    data = _wire_partial()
    del data["version"]
    with pytest.raises(ValueError, match="version is required"):
        TraceRootProjectionV2.from_dict(data)


@pytest.mark.parametrize("bad", [1, 3, True, "2", 2.0, None])
def test_parser_rejects_every_version_other_than_int_two(bad: Any) -> None:
    data = _wire_partial()
    data["version"] = bad
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


def test_v2_parser_rejects_v1_payload_and_v1_parser_rejects_v2_payload() -> None:
    v1_payload = {
        "version": 1,
        "root_task_id": ROOT,
        "structural_status": "in_progress",
        "telemetry_status": "not_recorded",
        "tasks": [{"task_id": ROOT, "root_task_id": ROOT}],
    }
    assert TraceRootProjection.from_dict(v1_payload).version == 1
    with pytest.raises(ValueError, match="Unsupported trace v2"):
        TraceRootProjectionV2.from_dict(v1_payload)
    no_version = {k: v for k, v in v1_payload.items() if k != "version"}
    assert TraceRootProjection.from_dict(no_version).version == 1  # v1 defaults it
    with pytest.raises(ValueError, match="version is required"):
        TraceRootProjectionV2.from_dict(no_version)  # v2 must not
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjection.from_dict(_wire_partial())
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjection.from_dict(_wire_wait_all())


# --- Unknown fields and required fields ---------------------------------------


def _paths_for_unknown_field() -> list[tuple[str, Any]]:
    return [
        ("root", lambda d: d),
        ("scope", lambda d: d["projection_scope"]),
        ("root_task", lambda d: d["tasks"][0]),
        ("wave", lambda d: d["tasks"][0]["wave"]),
        ("fraction", lambda d: d["tasks"][0]["wave"]["required_success_fraction"]),
        ("child", lambda d: d["tasks"][1]),
        ("turn", lambda d: d["tasks"][0]["turns"][0]),
    ]


@pytest.mark.parametrize("where,pick", _paths_for_unknown_field())
@pytest.mark.parametrize("key", ["extra_field", "statements", "explanation", "message", "basis"])
def test_unknown_fields_are_rejected_at_every_level(where: str, pick: Any, key: str) -> None:
    data = _wire_partial()
    pick(data)[key] = 1
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda d: d.pop("projection_scope"),
        lambda d: d.pop("tasks"),
        lambda d: d.pop("structural_status"),
        lambda d: d["tasks"][0].pop("lifecycle_status"),
        lambda d: d["tasks"][1].pop("lifecycle_status"),
        lambda d: d["tasks"][0]["wave"].pop("resolution"),
        lambda d: d["tasks"][0]["wave"].pop("barrier_policy"),
        lambda d: d["tasks"][0]["wave"].pop("required_success_fraction"),
        lambda d: d["tasks"][0]["wave"].pop("required_success_count"),
        lambda d: d["tasks"][0]["wave"]["required_success_fraction"].pop("numerator"),
        lambda d: d["tasks"][0]["wave"]["required_success_fraction"].pop("denominator"),
        lambda d: d["projection_scope"].pop("max_depth"),
    ],
)
def test_missing_required_fields_are_rejected(mutate: Any) -> None:
    data = _wire_partial()
    mutate(data)
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


def test_every_task_entry_carries_lifecycle_status_on_the_wire() -> None:
    for task in _partial_root().to_dict()["tasks"]:
        assert task["lifecycle_status"] in ALL_TASK_LIFECYCLE_STATUSES | {RESIDUAL}


# --- lifecycle_status vocabulary ----------------------------------------------


def test_vocabulary_is_the_closed_enum_plus_child_only_residual() -> None:
    assert TRACE_V2_ROOT_LIFECYCLE_STATUSES == ALL_TASK_LIFECYCLE_STATUSES
    assert TRACE_V2_CHILD_LIFECYCLE_STATUSES == ALL_TASK_LIFECYCLE_STATUSES | {RESIDUAL}
    assert RESIDUAL not in TRACE_V2_ROOT_LIFECYCLE_STATUSES


@pytest.mark.parametrize("status", sorted(ALL_TASK_LIFECYCLE_STATUSES))
def test_every_enum_status_is_valid_for_a_child_entry(status: str) -> None:
    assert _child("child-1", status).lifecycle_status == status


def test_residual_is_valid_for_a_child_and_rejected_for_the_root() -> None:
    assert _child("child-1", RESIDUAL).lifecycle_status == RESIDUAL
    with pytest.raises(ValueError, match="not allowed for a root"):
        TraceTaskProjectionV2(task_id=ROOT, root_task_id=ROOT, lifecycle_status=RESIDUAL)


@pytest.mark.parametrize(
    "bad", ["", "Completed", " completed", "completed ", "done", "ended/barrier_resolved", "unknown"]
)
def test_unknown_or_malformed_status_strings_are_rejected(bad: str) -> None:
    with pytest.raises(ValueError):
        _child("child-1", bad)


@pytest.mark.parametrize("bad", [None, 1, True, b"completed", ["completed"]])
def test_non_string_status_is_rejected(bad: Any) -> None:
    with pytest.raises(TypeError):
        _child("child-1", bad)


# --- Wave shapes (WAIT_ALL / PARTIAL) ------------------------------------------


def test_wait_all_wave_omits_fraction_and_count_keys() -> None:
    wave = _wave("WAIT_ALL", "SATISFIED").to_dict()
    assert list(wave) == ["barrier_policy", "resolution"]
    assert "required_success_fraction" not in wave and "required_success_count" not in wave


def test_partial_wave_projects_canonical_fraction_and_count_in_order() -> None:
    wave = _wave("PARTIAL", "SATISFIED", (2, 3), 2).to_dict()
    assert list(wave) == [
        "barrier_policy",
        "resolution",
        "required_success_fraction",
        "required_success_count",
    ]
    assert wave["required_success_fraction"] == {"numerator": 2, "denominator": 3}
    assert list(wave["required_success_fraction"]) == ["numerator", "denominator"]
    assert wave["required_success_count"] == 2


def test_unresolved_wave_keeps_resolution_key_as_null() -> None:
    wave = _wave("WAIT_ALL", None).to_dict()
    assert wave == {"barrier_policy": "WAIT_ALL", "resolution": None}
    assert json.loads(json.dumps(wave))["resolution"] is None


@pytest.mark.parametrize("extra", [{"required_success_fraction": None}, {"required_success_count": None},
                                   {"required_success_count": 2},
                                   {"required_success_fraction": {"numerator": 1, "denominator": 2}}])
def test_wait_all_wire_rejects_fraction_or_count_even_when_null(extra: dict[str, Any]) -> None:
    data = _wire_wait_all()
    data["tasks"][0]["wave"].update(extra)
    with pytest.raises(ValueError, match="WAIT_ALL wave must not carry"):
        TraceRootProjectionV2.from_dict(data)


def test_wait_all_constructor_rejects_fraction_and_count() -> None:
    with pytest.raises(ValueError):
        _wave("WAIT_ALL", "SATISFIED", (1, 2), None)
    with pytest.raises(ValueError):
        _wave("WAIT_ALL", "SATISFIED", None, 1)


def test_partial_requires_fraction_and_count() -> None:
    with pytest.raises(TypeError):
        _wave("PARTIAL", "SATISFIED", None, 2)
    with pytest.raises(TypeError):
        _wave("PARTIAL", "SATISFIED", (2, 3), None)


@pytest.mark.parametrize("policy", ["wait_all", "Partial", "ALL", "", None, 1, True])
def test_barrier_policy_must_be_an_exact_enum_value(policy: Any) -> None:
    with pytest.raises(ValueError):
        TraceWaveV2(barrier_policy=policy, resolution=None)


@pytest.mark.parametrize("resolution", ["satisfied", "DONE", "", 1, True, "SATISFIED "])
def test_resolution_must_be_null_or_an_exact_enum_value(resolution: Any) -> None:
    with pytest.raises(ValueError):
        TraceWaveV2(barrier_policy="WAIT_ALL", resolution=resolution)


@pytest.mark.parametrize("count", [True, 2.0, "2", 0, -1, 5])
def test_partial_count_must_be_a_bounded_exact_int(count: Any) -> None:
    with pytest.raises((TypeError, ValueError)):
        TraceWaveV2(
            barrier_policy="PARTIAL",
            resolution=None,
            required_success_fraction=RequiredSuccessFraction(2, 3),
            required_success_count=count,
        )


# --- Fraction canonicalization -------------------------------------------------


@pytest.mark.parametrize("n,d", [(1, 1), (1, 2), (2, 3), (3, 4), (1, 3), (1, 4), (7, 10000)])
def test_reduced_fractions_are_accepted_on_the_wire(n: int, d: int) -> None:
    data = _wire_partial()
    data["tasks"][0]["wave"]["required_success_fraction"] = {"numerator": n, "denominator": d}
    data["tasks"][0]["wave"]["required_success_count"] = math.ceil(3 * n / d)
    parsed = TraceRootProjectionV2.from_dict(data)
    wave = parsed.tasks[0].wave
    assert wave is not None and wave.required_success_fraction is not None
    assert (wave.required_success_fraction.numerator, wave.required_success_fraction.denominator) == (n, d)


@pytest.mark.parametrize("n,d", [(2, 4), (4, 4), (2, 6), (3, 6), (6, 9), (10, 20)])
def test_non_reduced_fractions_are_rejected_not_canonicalized(n: int, d: int) -> None:
    data = _wire_partial()
    data["tasks"][0]["wave"]["required_success_fraction"] = {"numerator": n, "denominator": d}
    with pytest.raises(ValueError, match="GCD-reduced"):
        TraceRootProjectionV2.from_dict(data)


@pytest.mark.parametrize(
    "fraction",
    [
        {"numerator": 0, "denominator": 3},
        {"numerator": -1, "denominator": 3},
        {"numerator": 3, "denominator": 2},
        {"numerator": 1, "denominator": 0},
        {"numerator": True, "denominator": 3},
        {"numerator": 2, "denominator": True},
        {"numerator": 2.0, "denominator": 3},
        {"numerator": "2", "denominator": 3},
        {"numerator": 2, "denominator": None},
        {"numerator": 1, "denominator": 10001},
        {"numerator": 2, "denominator": 3, "extra": 1},
        [2, 3],
        "2/3",
        None,
    ],
)
def test_invalid_fraction_shapes_are_rejected(fraction: Any) -> None:
    data = _wire_partial()
    data["tasks"][0]["wave"]["required_success_fraction"] = fraction
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


def test_display_string_is_never_a_wire_input() -> None:
    data = _wire_partial()
    data["tasks"][0]["wave"]["required_success_fraction"] = "2 of 3"
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


def test_fraction_object_built_non_reduced_is_canonical_before_projection() -> None:
    # The contract object reduces on construction; only the wire parser is strict.
    wave = TraceWaveV2("PARTIAL", None, RequiredSuccessFraction(2, 4), 2)
    assert wave.to_dict()["required_success_fraction"] == {"numerator": 1, "denominator": 2}


# --- Count arithmetic against the root's child count ---------------------------

FRACTIONS = [(1, 1), (1, 2), (2, 3), (3, 4), (1, 3), (1, 4)]


@pytest.mark.parametrize("children,fraction", list(itertools.product((2, 3, 4), FRACTIONS)))
def test_count_must_equal_ceil_children_times_fraction(children: int, fraction: tuple[int, int]) -> None:
    n, d = fraction
    derived = -(-children * n // d)
    wave = _wave("PARTIAL", None, fraction, derived)
    root = _root(status="waiting_for_children", wave=wave, n_children=children)
    assert root.tasks[0].wave is not None
    assert root.tasks[0].wave.required_success_count == derived
    for wrong in {derived - 1, derived + 1} - {0}:
        if not 1 <= wrong <= 4:
            continue
        with pytest.raises(ValueError, match="does not match derived threshold"):
            _root(
                status="waiting_for_children",
                wave=_wave("PARTIAL", None, fraction, wrong),
                n_children=children,
            )


@pytest.mark.parametrize("children", [0, 1, 5])
def test_a_wave_needs_two_to_four_children(children: int) -> None:
    with pytest.raises(ValueError, match="requires 2 to 4 children"):
        _root(status="waiting_for_children", wave=_wave("WAIT_ALL", None), n_children=children)


def test_wave_free_roots_are_valid_with_zero_or_one_child() -> None:
    assert _root(status="pending", n_children=0).tasks[0].wave is None
    assert _root(status="resumable", n_children=1).tasks[0].wave is None


# --- Resolution / parent-status pair table -------------------------------------


def test_pair_table_matches_adr_0017_section_4() -> None:
    assert dict(TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION) == {
        None: {"waiting_for_children"},
        "SATISFIED": RELEASED,
        "UNSATISFIABLE": RELEASED,
        "TIMED_OUT": RELEASED,
        "CANCELLED": {"cancelled"},
    }


def _expected_pair(resolution: str | None, status: str) -> bool:
    if resolution is None:
        return status == "waiting_for_children"
    if resolution == "CANCELLED":
        return status == "cancelled"
    return status in RELEASED


@pytest.mark.parametrize(
    "resolution,status", list(itertools.product(RESOLUTIONS, sorted(ALL_TASK_LIFECYCLE_STATUSES)))
)
def test_every_pair_is_allowed_or_fails_closed_for_partial(resolution: str | None, status: str) -> None:
    wave = _wave("PARTIAL", resolution, (2, 3), 2)
    if _expected_pair(resolution, status):
        assert _root(status=status, wave=wave, n_children=3).tasks[0].lifecycle_status == status
    else:
        with pytest.raises(ValueError, match="not allowed with root lifecycle_status"):
            _root(status=status, wave=wave, n_children=3)


@pytest.mark.parametrize(
    "resolution,status",
    list(
        itertools.product(
            (None, "SATISFIED", "TIMED_OUT", "CANCELLED"), sorted(ALL_TASK_LIFECYCLE_STATUSES)
        )
    ),
)
def test_every_pair_is_allowed_or_fails_closed_for_wait_all(resolution: str | None, status: str) -> None:
    wave = _wave("WAIT_ALL", resolution)
    if _expected_pair(resolution, status):
        _root(status=status, wave=wave, n_children=2)
    else:
        with pytest.raises(ValueError, match="not allowed with root lifecycle_status"):
            _root(status=status, wave=wave, n_children=2)


@pytest.mark.parametrize("status", sorted(ALL_TASK_LIFECYCLE_STATUSES))
def test_wait_all_unsatisfiable_always_fails_closed(status: str) -> None:
    with pytest.raises(ValueError, match="WAIT_ALL wave cannot resolve as UNSATISFIABLE"):
        _wave("WAIT_ALL", "UNSATISFIABLE")
    data = _wire_wait_all()
    data["tasks"][0]["wave"]["resolution"] = "UNSATISFIABLE"
    data["tasks"][0]["lifecycle_status"] = status
    with pytest.raises(ValueError):
        TraceRootProjectionV2.from_dict(data)


def test_wire_level_disallowed_pair_is_rejected_by_the_parser() -> None:
    data = _wire_partial()
    data["tasks"][0]["lifecycle_status"] = "waiting_for_children"  # SATISFIED but still waiting
    with pytest.raises(ValueError, match="not allowed with root lifecycle_status"):
        TraceRootProjectionV2.from_dict(data)


def test_pair_check_applies_only_when_a_wave_is_present() -> None:
    # Single (v1) delegation has no wave: any recorded root status is a v2-valid shape.
    for status in ALL_TASK_LIFECYCLE_STATUSES:
        _root(status=status, n_children=1)


# --- Status scope and depth ------------------------------------------------------


def test_children_must_be_direct_children_of_the_root() -> None:
    root_task = TraceTaskProjectionV2(
        task_id=ROOT, root_task_id=ROOT, lifecycle_status="working", child_task_ids=("child-1",)
    )
    grandchild = TraceTaskProjectionV2(
        task_id="g-1", root_task_id=ROOT, parent_task_id="child-1", lifecycle_status="pending"
    )
    with pytest.raises(ValueError, match="direct child"):
        TraceRootProjectionV2(
            root_task_id=ROOT,
            structural_status="in_progress",
            telemetry_status="not_recorded",
            tasks=(root_task, _child("child-1", "working"), grandchild),
        )


def test_children_must_not_carry_child_ids_or_a_wave() -> None:
    nested = TraceTaskProjectionV2(
        task_id="child-1", root_task_id=ROOT, parent_task_id=ROOT,
        lifecycle_status="working", child_task_ids=("x-1",),
    )
    root_task = TraceTaskProjectionV2(
        task_id=ROOT, root_task_id=ROOT, lifecycle_status="working", child_task_ids=("child-1",)
    )
    with pytest.raises(ValueError, match="must not carry"):
        TraceRootProjectionV2(
            root_task_id=ROOT, structural_status="in_progress",
            telemetry_status="not_recorded", tasks=(root_task, nested),
        )
    with pytest.raises(ValueError, match="root task entry only"):
        _child("child-1", "working", wave=_wave("WAIT_ALL", None))


def test_root_child_ids_must_equal_the_child_entries() -> None:
    root_task = TraceTaskProjectionV2(
        task_id=ROOT, root_task_id=ROOT, lifecycle_status="working",
        child_task_ids=("child-1", "child-2"),
    )
    with pytest.raises(ValueError, match="equal the set of child entries"):
        TraceRootProjectionV2(
            root_task_id=ROOT, structural_status="in_progress",
            telemetry_status="not_recorded", tasks=(root_task, _child("child-1", "working")),
        )
    root_alone = TraceTaskProjectionV2(task_id=ROOT, root_task_id=ROOT, lifecycle_status="working")
    with pytest.raises(ValueError, match="equal the set of child entries"):
        TraceRootProjectionV2(
            root_task_id=ROOT, structural_status="in_progress",
            telemetry_status="not_recorded", tasks=(root_alone, _child("child-1", "working")),
        )


def test_entries_need_one_root_unique_ids_and_matching_root_id() -> None:
    root_task = TraceTaskProjectionV2(task_id=ROOT, root_task_id=ROOT, lifecycle_status="pending")
    common = {"root_task_id": ROOT, "structural_status": "in_progress", "telemetry_status": "not_recorded"}
    with pytest.raises(ValueError):
        TraceRootProjectionV2(tasks=(), **common)
    with pytest.raises(ValueError, match="duplicate task_id"):
        TraceRootProjectionV2(tasks=(root_task, root_task), **common)
    with pytest.raises(ValueError, match="exactly the root entry"):
        TraceRootProjectionV2(tasks=(_child("child-1", "working"),), **common)
    other = TraceTaskProjectionV2(task_id="r2", root_task_id="r2", lifecycle_status="pending")
    with pytest.raises(ValueError, match="match the envelope"):
        TraceRootProjectionV2(tasks=(root_task, other), **common)


def test_v1_task_entries_are_not_accepted_in_a_v2_envelope() -> None:
    from agent_contracts import TraceTaskProjection

    with pytest.raises(TypeError):
        TraceRootProjectionV2(
            root_task_id=ROOT, structural_status="in_progress", telemetry_status="not_recorded",
            tasks=(TraceTaskProjection(task_id=ROOT, root_task_id=ROOT),),  # type: ignore[arg-type]
        )


def test_projection_scope_is_a_constant_block() -> None:
    scope = TraceProjectionScopeV2().to_dict()
    assert scope == {
        "version": 1,
        "max_depth": 1,
        "max_waves": 1,
        "min_children_per_wave": 2,
        "max_children_per_wave": 4,
        "status_scope": "root_and_required_children",
    }
    assert _partial_root().to_dict()["projection_scope"] == scope


@pytest.mark.parametrize(
    "key,value",
    [("version", 2), ("max_depth", 2), ("max_waves", 2), ("min_children_per_wave", 1),
     ("max_children_per_wave", 5), ("max_depth", True), ("status_scope", "everything"),
     ("max_waves", "1")],
)
def test_projection_scope_rejects_any_non_constant_value(key: str, value: Any) -> None:
    data = _wire_partial()
    data["projection_scope"][key] = value
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


# --- Serialization --------------------------------------------------------------


def test_envelope_and_task_key_order_is_fixed() -> None:
    data = _partial_root().to_dict()
    assert list(data) == [
        "version", "root_task_id", "structural_status", "telemetry_status",
        "projection_scope", "tasks",
    ]
    assert list(data["tasks"][0]) == [
        "task_id", "root_task_id", "lifecycle_status", "wave", "child_task_ids", "turns",
    ]
    assert list(data["tasks"][1]) == ["task_id", "root_task_id", "parent_task_id", "lifecycle_status"]


@pytest.mark.parametrize("make", [_partial_root, lambda: _root(wave=_wave(), n_children=2),
                                  lambda: _root(status="pending")])
def test_round_trip_and_determinism(make: Any) -> None:
    original = make()
    assert TraceRootProjectionV2.from_dict(original.to_dict()) == original
    assert TraceRootProjectionV2.from_json(original.to_json()) == original
    assert original.to_json() == make().to_json()
    assert json.loads(original.to_json()) == original.to_dict()


def test_from_dict_does_not_mutate_its_input() -> None:
    data = _wire_partial()
    snapshot = copy.deepcopy(data)
    TraceRootProjectionV2.from_dict(data)
    assert data == snapshot


def test_wave_null_on_the_wire_is_rejected_as_absence_means_no_wave() -> None:
    data = _wire_partial()
    data["tasks"][0]["wave"] = None
    with pytest.raises(ValueError, match="wave must be absent"):
        TraceRootProjectionV2.from_dict(data)


def test_v1_turn_routing_and_telemetry_types_are_reused_unchanged() -> None:
    telemetry = TraceTurnTelemetry(
        attempts=(TraceInferenceAttempt(
            attempt_index=0, provider_name="gemini", status="succeeded", latency_ms=5.0),),
        fallback_transitions=(),
        history_status="complete",
    )
    turn = TraceTurnProjection(
        task_id=ROOT, assignment_id="assign-1", turn_identity_status="not_retained",
        execution_kind="resumed_continuation", telemetry=telemetry,
    )
    task = TraceTaskProjectionV2(
        task_id=ROOT, root_task_id=ROOT, lifecycle_status="completed", turns=(turn,)
    )
    assert task.to_dict()["turns"] == [turn.to_dict()]
    assert TraceTaskProjectionV2.from_dict(task.to_dict()).turns == (turn,)
    assert isinstance(task.turns[0], TraceTurnProjection)
    assert TraceFallbackTransition is not None


# --- Registries: v2 allowlist, field sources, validation-only, denylist -------------

NEW_NAMES = {
    "lifecycle_status", "wave", "barrier_policy", "resolution", "required_success_fraction",
    "required_success_count", "numerator", "denominator", "projection_scope", "max_depth",
    "max_waves", "min_children_per_wave", "max_children_per_wave", "status_scope",
}


def test_v2_allowlist_is_v1_plus_exactly_the_added_fields() -> None:
    assert TRACE_V2_RESPONSE_ALLOWLIST >= TRACE_RESPONSE_ALLOWLIST
    assert TRACE_V2_RESPONSE_ALLOWLIST - TRACE_RESPONSE_ALLOWLIST == NEW_NAMES
    assert TRACE_V2_ROOT_ALLOWED_FIELDS == TRACE_ROOT_ALLOWED_FIELDS | {"projection_scope"}
    assert TRACE_V2_TASK_ALLOWED_FIELDS == TRACE_TASK_ALLOWED_FIELDS | {"lifecycle_status", "wave"}
    assert not NEW_NAMES & TRACE_RESPONSE_ALLOWLIST


def test_every_v2_allowlisted_field_has_exactly_one_source() -> None:
    assert set(TRACE_V2_FIELD_SOURCES) == set(TRACE_V2_RESPONSE_ALLOWLIST)
    for name, source in TRACE_V2_FIELD_SOURCES.items():
        assert source.response_field == name
        assert source.meaning and source.preferred_source
        assert source.activity in {"active", "retired", "both", "projection", "immutable"}
        assert source.cardinality in {"required", "optional", "path_specific", "required_per_turn"}


def test_v2_field_sources_follow_the_adr_source_table() -> None:
    sources = TRACE_V2_FIELD_SOURCES
    assert sources["lifecycle_status"].preferred_source == "task.status:{task} via get_stored_status"
    assert sources["resolution"].preferred_source == "resolved wave record"
    for name in ("barrier_policy", "required_success_fraction", "required_success_count"):
        assert sources[name].preferred_source == "accepted wave record"
    assert sources["projection_scope"].preferred_source == "trace v2 contract constants"
    assert "TRACE_V2_CONTRACT_VERSION" in sources["version"].preferred_source
    assert TRACE_FIELD_SOURCES["version"].preferred_source != sources["version"].preferred_source


def test_v2_validation_only_list_projects_status_and_wave_fields_only() -> None:
    v1_status = "task.status:{task} (authoritative lifecycle state)"
    v1_wave = "accepted/resolved wave records and barrier state (membership, policy, resolution)"
    assert v1_status in TRACE_VALIDATION_ONLY_SOURCES and v1_wave in TRACE_VALIDATION_ONLY_SOURCES
    assert v1_status not in TRACE_V2_VALIDATION_ONLY_SOURCES
    assert v1_wave not in TRACE_V2_VALIDATION_ONLY_SOURCES
    joined = "\n".join(TRACE_V2_VALIDATION_ONLY_SOURCES)
    for kept in ("task.children:{root} (parent-to-child membership)", "contribution bundles"):
        assert kept in joined
    for hidden in ("triggering_child_task_id", "triggering_assignment_id", "triggering_fencing_epoch"):
        assert hidden in joined
    assert len(TRACE_V2_VALIDATION_ONLY_SOURCES) == len(TRACE_VALIDATION_ONLY_SOURCES) - 1


def test_v2_denylist_adds_exactly_the_triggering_fields() -> None:
    added = {"triggering_child_task_id", "triggering_assignment_id", "triggering_fencing_epoch"}
    assert TRACE_V2_RESPONSE_DENYLIST - TRACE_RESPONSE_DENYLIST == added
    assert TRACE_V2_RESPONSE_DENYLIST >= TRACE_RESPONSE_DENYLIST
    assert not added & TRACE_RESPONSE_DENYLIST


def test_no_v2_allowlisted_name_collides_with_the_v2_denylist() -> None:
    from agent_contracts import normalize_trace_field_key

    for name in TRACE_V2_RESPONSE_ALLOWLIST:
        assert normalize_trace_field_key(name) not in TRACE_V2_RESPONSE_DENYLIST, name


def _digest(value: Any) -> str:
    return hashlib.sha256(repr(value).encode()).hexdigest()


def test_v1_registries_are_unchanged_by_v2() -> None:
    # Digests captured from pristine origin/main source (trace_projection.py with
    # no v2 module present). A mutation of any shared v1 registry changes them.
    sources = sorted(
        (k, s.response_field, s.meaning, s.preferred_source, s.activity, s.cardinality, s.restricted)
        for k, s in TRACE_FIELD_SOURCES.items()
    )
    assert _digest(sorted(TRACE_RESPONSE_ALLOWLIST)) == (
        "a3dbf104e6ab610751a59586f5323e0ee89d6c1f2a8bdc1c1aff2cccbb97d408")
    assert _digest(sorted(TRACE_RESPONSE_DENYLIST)) == (
        "b318752c500661dc9539be123ee50bbae5830a999de44eb75b7c6bf5dd6fbeca")
    assert _digest(sources) == "17497e6a294ef5d40dbcaf96a0ff9717b1cee15d614c90663830e3c3b0c5182e"
    assert _digest(TRACE_VALIDATION_ONLY_SOURCES) == (
        "3bbd94e380ddf84bf33af1ff758d664ef4342f36c385deee05a94c6745b0f9d9")
    assert _digest(sorted(TRACE_ROOT_ALLOWED_FIELDS)) == (
        "390b70485dbb923d57953f93301cb2ccf395fff1f883350cb2b32bdc1c39bd51")
    assert _digest(sorted(TRACE_TASK_ALLOWED_FIELDS)) == (
        "91f6ed9fc01e0e64741738529f9106b18f98794fbc0d4949a01fcd5c0fa92733")
    assert TRACE_V2_FIELD_SOURCES is not TRACE_FIELD_SOURCES
    assert TRACE_V2_RESPONSE_ALLOWLIST is not TRACE_RESPONSE_ALLOWLIST


# --- Privacy ----------------------------------------------------------------------

TRIGGERING = ["triggering_child_task_id", "triggering_assignment_id", "triggering_fencing_epoch"]
FORBIDDEN_NESTED = TRIGGERING + [
    "principal_id", "operator_principal_id", "semantic_fingerprint", "proof", "text", "evidence",
    "provenance", "prompt", "output", "contributions", "source_url", "rationale", "error",
    "api_key", "authorization", "runtimePrincipalId", "Triggering-Child-Task-Id",
]


@pytest.mark.parametrize("key", FORBIDDEN_NESTED)
@pytest.mark.parametrize("where,pick", _paths_for_unknown_field())
def test_denylisted_and_triggering_keys_are_rejected_at_any_depth(key: str, where: str, pick: Any) -> None:
    data = _wire_partial()
    pick(data)[key] = "x"
    with pytest.raises((TypeError, ValueError)):
        TraceRootProjectionV2.from_dict(data)


@pytest.mark.parametrize("key", TRIGGERING)
def test_triggering_names_are_denied_by_v2_scan_and_not_by_the_v1_denylist(key: str) -> None:
    with pytest.raises(ValueError, match="Denylisted"):
        reject_forbidden_trace_v2_fields({"a": [{"b": {key: 1}}]}, "ctx")
    assert key not in TRACE_RESPONSE_DENYLIST


def test_v2_scan_is_depth_bounded_and_key_only() -> None:
    deep: Any = {"k": 1}
    for _ in range(12):
        deep = {"k": deep}
    with pytest.raises(ValueError, match="maximum structural nesting depth"):
        reject_forbidden_trace_v2_fields(deep, "ctx")
    reject_forbidden_trace_v2_fields({"safe": "triggering_child_task_id"}, "ctx")  # values are not scanned


def test_valid_v2_output_never_contains_a_denylisted_key() -> None:
    def keys(value: Any) -> set[str]:
        if isinstance(value, dict):
            return set(value) | {k for v in value.values() for k in keys(v)}
        if isinstance(value, list):
            return {k for v in value for k in keys(v)}
        return set()

    from agent_contracts import normalize_trace_field_key

    for root in (_partial_root(), _root(wave=_wave(), n_children=2), _root(status="pending")):
        for key in keys(root.to_dict()):
            assert normalize_trace_field_key(key) not in TRACE_V2_RESPONSE_DENYLIST


# --- Inertness ------------------------------------------------------------------------


def test_module_imports_only_contracts_and_stdlib() -> None:
    tree = ast.parse(Path(v2_module.__file__).read_text(encoding="utf-8"))
    allowed_stdlib = {"__future__", "json", "collections.abc", "dataclasses", "typing"}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            assert node.level == 1 or node.module in allowed_stdlib, node.module
        elif isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name in allowed_stdlib, alias.name


def test_module_has_no_io_template_or_statement_surface() -> None:
    source = Path(v2_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    names = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    names |= {n.attr for n in ast.walk(tree) if isinstance(n, ast.Attribute)}
    for forbidden in ("redis", "open", "requests", "httpx", "subprocess", "os", "asyncio", "await"):
        assert forbidden not in names, forbidden
    assert not any(isinstance(n, (ast.AsyncFunctionDef, ast.Await)) for n in ast.walk(tree))
    for forbidden_symbol in ("template", "Statement", "statement", "explain"):
        assert forbidden_symbol not in {n for n in dir(v2_module) if not n.startswith("_")}


def test_v2_symbols_are_exported_additively_from_the_package() -> None:
    for name in (
        "TraceRootProjectionV2", "TraceTaskProjectionV2", "TraceWaveV2", "TraceProjectionScopeV2",
        "TRACE_V2_CONTRACT_VERSION", "TRACE_V2_RESPONSE_ALLOWLIST", "TRACE_V2_RESPONSE_DENYLIST",
        "TRACE_V2_FIELD_SOURCES", "TRACE_V2_VALIDATION_ONLY_SOURCES", "validate_trace_v2_version",
    ):
        assert name in agent_contracts.__all__ and hasattr(agent_contracts, name)
    assert len(agent_contracts.__all__) == len(set(agent_contracts.__all__))


def test_only_the_literal_v2_routes_are_registered_and_the_v1_route_remains() -> None:
    # ES-1B kept the contract inert and asserted no v2 route. ES-3 activates
    # exactly the two literal paths of the ADR-0017 addendum (D2, D4). There is
    # still no version selector parameter and no other version-shaped path.
    app, _ = _make_app()
    paths = {getattr(route, "path", "") for route in app.routes}
    assert "/api/tasks/{root_task_id}/trace" in paths
    assert {p for p in paths if "/trace/" in p} == {"/api/tasks/{root_task_id}/trace/v2"}
    assert {p for p in paths if "execution-story" in p} == {
        "/api/tasks/{root_task_id}/execution-story/v1"
    }
    assert not any("{version}" in path or "{v}" in path for path in paths)
