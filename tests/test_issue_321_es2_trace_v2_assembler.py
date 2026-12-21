"""ES-2: structural trace-v2 assembler seam (Issue #321, ADR-0017 sections 4, 5, 5a).

Evidence class: in-memory authoritative store through the production
``AssembleAuthoritativeTrace`` and ``AssembleAuthoritativeTraceV2``. No route,
no Redis, no telemetry. Source-reading predictions about v1 behavior are
asserted here against the real v1 assembler.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from agent_contracts import (
    TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION,
    AcceptedDelegationWave,
    RequiredSuccessFraction,
    TaskLifecycleStatus,
    TraceRootProjection,
    TraceRootProjectionV2,
    build_execution_story,
)
from orchestrator.application.trace_assembly import (
    AssembleAuthoritativeTrace,
    TraceNotRootError,
    TraceV2Evidence,
)
from orchestrator.application.trace_assembly_v2 import (
    AssembleAuthoritativeTraceV2,
    project_trace_v2,
)
from orchestrator.domain.task import CorruptAuthoritativeRecordError

from tests.test_issue_36_increment_2_authoritative_assembler import (
    _deadline_derivation,
    _seed_child,
    _seed_root,
    _seed_v2_delegation,
)
from tests.test_issue_321_trace_v1_golden_bytes import (
    HISTORIES,
    GoldenStore,
    History,
    _seeded_store,
    _wave_satisfied_three_children,
    load_golden,
)

pytestmark = pytest.mark.anyio

READ_ORDER_FIXTURE = (
    Path(__file__).parent / "fixtures" / "trace_v1_read_order" / "read_sequences.json"
)
ALL_STATUSES = sorted(s.value for s in TaskLifecycleStatus)


class RecordingStore:
    """Wraps a store, records every awaited call, optionally yields per read."""

    def __init__(self, inner: Any, *, yield_each: bool = False) -> None:
        self._inner = inner
        self._yield = yield_each
        self.calls: list[list[str]] = []

    def __getattr__(self, name: str) -> Any:
        attr = getattr(self._inner, name)
        if not callable(attr):
            return attr

        async def wrapper(*args: Any, **kwargs: Any) -> Any:
            self.calls.append([name, *[repr(a) for a in args]])
            if self._yield:
                await asyncio.sleep(0)
            return await attr(*args, **kwargs)

        return wrapper


def _assemblers(store: Any) -> tuple[AssembleAuthoritativeTrace, AssembleAuthoritativeTraceV2]:
    v1 = AssembleAuthoritativeTrace(store, store)
    return v1, AssembleAuthoritativeTraceV2(v1)


# --- Histories for the adverse and pair tests --------------------------------


def _unresolved_wave(store: GoldenStore) -> None:
    children = ("child-1", "child-2", "child-3")
    _seed_root(store, "root-1")
    for child in children:
        _seed_child(store, "root-1", child)
    _seed_v2_delegation(store, "root-1", children)


def _accepted_partial_two_of_three(store: GoldenStore) -> None:
    old = store.accepted_waves[("root-1", "wave-1")]
    store.accepted_waves[("root-1", "wave-1")] = AcceptedDelegationWave(
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=old.required_child_task_ids,
        barrier_policy="PARTIAL",
        required_success_fraction=RequiredSuccessFraction(2, 3),
        deadline_derivation=_deadline_derivation(3),
        accepted_at=old.accepted_at,
    )


def _adverse_policy_mismatch(store: GoldenStore) -> None:
    """Accepted PARTIAL 2/3, resolved WAIT_ALL; each valid on its own."""
    _wave_satisfied_three_children(store)
    _accepted_partial_two_of_three(store)


def _adverse_satisfied_parent_waiting(store: GoldenStore) -> None:
    """SATISFIED wave whose parent is still recorded waiting_for_children."""
    _wave_satisfied_three_children(store)
    store.statuses["root-1"] = "waiting_for_children"


def _store_for(builder: Any, root: str = "root-1") -> GoldenStore:
    return _seeded_store(History(root, builder, "", ""))


async def _evidence(builder: Any) -> TraceV2Evidence:
    v1, _ = _assemblers(_store_for(builder))
    evidence = await v1.execute_v2_evidence("root-1")
    assert evidence is not None
    return evidence


# --- 1. v1 read order and evidence seam --------------------------------------


# Coverage note. The nine pinned histories cover every distinct reader path:
# no delegation (pending root, completed root), v1 single delegation, v2 waves
# (WAIT_ALL satisfied, PARTIAL with a residual child, timed out, cancelled with
# its cancellation record), a resolved recovery decision (the only history that
# reads a decision record), and a non-ASCII root ID. The five unpinned
# histories were each recorded and found to make the identical call sequence
# as a pinned one, so they add no distinct read-order path:
#   root_working_claimed, recovery_unresolved (no decision record)
#       == root_pending
#   root_failed, root_completed_telemetry_aged_out,
#   root_completed_telemetry_window_truncated == root_completed_telemetry_complete
# (aged_out and window_truncated differ only in wrapper-side telemetry, which
# the assembler never reads). Their output bytes remain pinned by the golden
# suite. Record again before relying on this if the seeded histories change.


def _pinned() -> dict[str, list[list[str]]]:
    return json.loads(READ_ORDER_FIXTURE.read_text(encoding="utf-8"))


@pytest.mark.parametrize("name", sorted(_pinned()))
async def test_v1_reader_call_sequence_matches_pre_change_pin(name: str) -> None:
    history = HISTORIES[name]
    rec = RecordingStore(_seeded_store(history))
    await AssembleAuthoritativeTrace(rec, rec).execute(history.root_task_id)  # type: ignore[arg-type]
    assert rec.calls == _pinned()[name]


@pytest.mark.parametrize("name", sorted(_pinned()))
async def test_v2_makes_exactly_the_v1_reads_in_the_same_order(name: str) -> None:
    history = HISTORIES[name]
    rec = RecordingStore(_seeded_store(history))
    v1 = AssembleAuthoritativeTrace(rec, rec)  # type: ignore[arg-type]
    await AssembleAuthoritativeTraceV2(v1).execute(history.root_task_id)
    assert rec.calls == _pinned()[name]


@pytest.mark.parametrize("name", sorted(HISTORIES))
async def test_v1_execute_unchanged_against_golden_bytes(name: str) -> None:
    history = HISTORIES[name]
    store = _seeded_store(history)
    projection = await AssembleAuthoritativeTrace(store, store).execute(history.root_task_id)
    assert isinstance(projection, TraceRootProjection)
    # Telemetry is attached only by the wrapper; the structural v1 candidate
    # must still equal the pinned bytes wherever the pin has no telemetry.
    pinned = load_golden(name, "canonical")
    if history.telemetry_status == "not_recorded":
        assert projection.to_json().encode("utf-8") == pinned


# --- 2. Mapping --------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(HISTORIES))
async def test_v2_projection_is_the_v1_candidate_plus_status_and_wave(name: str) -> None:
    history = HISTORIES[name]
    store = _seeded_store(history)
    v1, v2 = _assemblers(store)
    candidate = await v1.execute(history.root_task_id)
    projected = await v2.execute(history.root_task_id)
    assert candidate is not None and isinstance(projected, TraceRootProjectionV2)
    assert projected.structural_status == candidate.structural_status
    assert projected.telemetry_status == "not_recorded"
    assert projected.version == 2
    base = candidate.to_dict()
    out = projected.to_dict()
    assert out["projection_scope"]["status_scope"] == "root_and_required_children"
    for v1_task, v2_task in zip(base["tasks"], out["tasks"], strict=True):
        stripped = {k: v for k, v in v2_task.items() if k not in ("lifecycle_status", "wave")}
        assert stripped == v1_task
        assert v2_task["lifecycle_status"] == store.statuses[v1_task["task_id"]]
        for required in ("task_id", "root_task_id", "lifecycle_status"):
            assert required in v2_task
        # Empty collections are omitted on the wire exactly as in v1 (the
        # equality above pins that for turns). Structural-only: an empty
        # unattached_telemetry is never present as null or [].
        assert "unattached_telemetry" not in v2_task
    has_wave = [t["task_id"] for t in out["tasks"] if "wave" in t]
    delegating_wave = history.root_task_id if name.startswith("wave_") else None
    assert has_wave == ([delegating_wave] if delegating_wave else [])


async def test_wait_all_wave_has_no_threshold_keys_and_partial_has_canonical_ones() -> None:
    wait_all = await AssembleAuthoritativeTraceV2(
        AssembleAuthoritativeTrace(*[_seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"])] * 2)
    ).execute("root-1")
    assert wait_all is not None
    assert wait_all.tasks[0].wave is not None
    assert wait_all.tasks[0].to_dict()["wave"] == {
        "barrier_policy": "WAIT_ALL",
        "resolution": "SATISFIED",
    }
    store = _seeded_store(HISTORIES["wave_partial_two_of_three_satisfied_with_residual"])
    partial = await AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store)).execute(
        "root-1"
    )
    assert partial is not None
    assert partial.tasks[0].to_dict()["wave"] == {
        "barrier_policy": "PARTIAL",
        "resolution": "SATISFIED",
        "required_success_fraction": {"numerator": 2, "denominator": 3},
        "required_success_count": 2,
    }
    residual = [t for t in partial.tasks[1:] if t.lifecycle_status == "ended / barrier_resolved"]
    assert len(residual) == 1


async def test_unresolved_wave_has_null_resolution_and_waiting_parent() -> None:
    store = _store_for(_unresolved_wave)
    projected = await AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store)).execute(
        "root-1"
    )
    assert projected is not None
    root = projected.tasks[0].to_dict()
    assert root["lifecycle_status"] == "waiting_for_children"
    assert root["wave"] == {"barrier_policy": "WAIT_ALL", "resolution": None}


async def test_cancelled_wave_projects_cancelled_resolution() -> None:
    store = _seeded_store(HISTORIES["wave_cancelled"])
    projected = await AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store)).execute(
        "root-1"
    )
    assert projected is not None
    root = projected.tasks[0].to_dict()
    assert (root["lifecycle_status"], root["wave"]["resolution"]) == ("cancelled", "CANCELLED")


async def test_v1_single_delegation_has_statuses_and_no_wave() -> None:
    store = _seeded_store(HISTORIES["delegation_v1_single_child_complete"])
    projected = await AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store)).execute(
        "root-1"
    )
    assert projected is not None
    assert all(t.wave is None for t in projected.tasks)
    assert len(projected.tasks) == 2
    assert all(t.lifecycle_status for t in projected.tasks)


async def test_story_builds_from_real_v2_output_and_telemetry_is_not_read() -> None:
    rec = RecordingStore(_seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"]))
    v1 = AssembleAuthoritativeTrace(rec, rec)  # type: ignore[arg-type]
    projected = await AssembleAuthoritativeTraceV2(v1).execute("root-1")
    assert projected is not None
    assert projected.telemetry_status == "not_recorded"
    assert all(t.unattached_telemetry == () for t in projected.tasks)
    assert not any("telemetry" in call[0] for call in rec.calls)
    story = build_execution_story(projected)
    ids = {s.template_id for s in story.statements}
    assert "es.telemetry.root.not_recorded" in ids
    assert not ids & {"es.telemetry.root.complete", "es.telemetry.root.partial"}
    assert any(
        "does not show that none occurred" in s.message for s in story.statements
    )


# --- 3. ADR-0017 section 5a adverse fixtures ---------------------------------


async def test_adverse_policy_mismatch_v1_unchanged_and_v2_fails_closed() -> None:
    store = _store_for(_adverse_policy_mismatch)
    v1, v2 = _assemblers(store)
    # Each record is individually valid.
    assert store.accepted_waves[("root-1", "wave-1")].barrier_policy == "PARTIAL"
    assert store.resolved_waves[("root-1", "wave-1")].barrier_policy == "WAIT_ALL"
    candidate = await v1.execute("root-1")
    assert candidate is not None
    assert candidate.structural_status == "complete"
    # v1 never projected policy, so its structural bytes equal those of the
    # unmodified WAIT_ALL history (same ids, same records apart from the
    # accepted wave's policy).
    baseline_store = _store_for(_wave_satisfied_three_children)
    baseline = await AssembleAuthoritativeTrace(baseline_store, baseline_store).execute("root-1")
    assert baseline is not None
    assert candidate.to_json().encode("utf-8") == baseline.to_json().encode("utf-8")
    with pytest.raises(CorruptAuthoritativeRecordError):
        await v2.execute("root-1")


async def test_adverse_satisfied_wave_with_waiting_parent_v1_unchanged_v2_fails() -> None:
    store = _store_for(_adverse_satisfied_parent_waiting)
    v1, v2 = _assemblers(store)
    assert store.resolved_waves[("root-1", "wave-1")].resolution == "SATISFIED"
    candidate = await v1.execute("root-1")
    assert candidate is not None
    assert candidate.structural_status == "in_progress"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await v2.execute("root-1")


async def test_agreeing_partial_threshold_is_accepted() -> None:
    store = _seeded_store(HISTORIES["wave_partial_two_of_three_satisfied_with_residual"])
    accepted = store.accepted_waves[("root-1", "wave-1")]
    resolved = store.resolved_waves[("root-1", "wave-1")]
    assert (accepted.barrier_policy, accepted.required_success_count) == ("PARTIAL", 2)
    assert resolved.required_success_fraction == accepted.required_success_fraction
    projected = await AssembleAuthoritativeTraceV2(
        AssembleAuthoritativeTrace(store, store)
    ).execute("root-1")
    assert isinstance(projected, TraceRootProjectionV2)
    assert projected.tasks[0].to_dict()["wave"] == {
        "barrier_policy": "PARTIAL",
        "resolution": "SATISFIED",
        "required_success_fraction": {"numerator": 2, "denominator": 3},
        "required_success_count": 2,
    }


# --- 4. Pair table (imported) ------------------------------------------------


@pytest.mark.parametrize(
    ("label", "builder"),
    [
        ("unresolved", _unresolved_wave),
        ("SATISFIED", _wave_satisfied_three_children),
        ("TIMED_OUT", HISTORIES["wave_timed_out_with_residual_child"].build),
        ("CANCELLED", HISTORIES["wave_cancelled"].build),
    ],
)
async def test_every_resolution_status_pair_is_enforced_from_the_imported_table(
    label: str, builder: Any
) -> None:
    evidence = await _evidence(builder)
    resolution = None if evidence.resolved_wave is None else evidence.resolved_wave.resolution
    assert (label == "unresolved") == (resolution is None)
    allowed = TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION[resolution]
    for status in ALL_STATUSES:
        statuses = dict(evidence.lifecycle_status_by_task)
        statuses["root-1"] = status
        mutated = replace(evidence, lifecycle_status_by_task=statuses)
        if status in allowed:
            assert project_trace_v2(mutated).tasks[0].lifecycle_status == status
        else:
            with pytest.raises(CorruptAuthoritativeRecordError, match="not valid with recorded"):
                project_trace_v2(mutated)


async def test_unresolved_pair_allows_only_waiting_for_children() -> None:
    assert TRACE_V2_ALLOWED_PARENT_STATUSES_BY_RESOLUTION[None] == {"waiting_for_children"}


# --- 5. Error mapping --------------------------------------------------------


async def test_v2_constructor_value_error_is_corrupt_not_a_client_error() -> None:
    evidence = await _evidence(HISTORIES["wave_wait_all_satisfied_three_children"].build)
    statuses = dict(evidence.lifecycle_status_by_task)
    statuses["child-1"] = "not-a-status"
    try:
        project_trace_v2(replace(evidence, lifecycle_status_by_task=statuses))
    except CorruptAuthoritativeRecordError as exc:
        assert isinstance(exc.__cause__, ValueError)
        assert not isinstance(exc, (ValueError, TypeError))
    else:  # pragma: no cover
        pytest.fail("expected CorruptAuthoritativeRecordError")


async def test_missing_status_and_resolved_without_accepted_fail_closed() -> None:
    evidence = await _evidence(HISTORIES["wave_wait_all_satisfied_three_children"].build)
    statuses = dict(evidence.lifecycle_status_by_task)
    del statuses["child-2"]
    with pytest.raises(CorruptAuthoritativeRecordError):
        project_trace_v2(replace(evidence, lifecycle_status_by_task=statuses))
    with pytest.raises(CorruptAuthoritativeRecordError):
        project_trace_v2(replace(evidence, accepted_wave=None))


async def test_genuine_input_errors_are_preserved() -> None:
    store = _seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"])
    _, v2 = _assemblers(store)
    for bad in ("", "   "):
        with pytest.raises(ValueError, match="non-empty"):
            await v2.execute(bad)
    with pytest.raises(TraceNotRootError):
        await v2.execute("child-1")
    assert await v2.execute("no-such-root") is None
    with pytest.raises(ValueError):
        AssembleAuthoritativeTraceV2(None)  # type: ignore[arg-type]


# --- 6. Reread ---------------------------------------------------------------


class _FlipOnReread(RecordingStore):
    """Returns a different value for one read on its second occurrence."""

    def __init__(self, inner: Any, method: str, alternative: Any) -> None:
        super().__init__(inner)
        self._method = method
        self._alternative = alternative
        self._seen = 0

    def __getattr__(self, name: str) -> Any:
        if name != self._method:
            return super().__getattr__(name)

        async def wrapper(task_id: str, *args: Any) -> Any:
            if task_id == "root-1":
                self._seen += 1
                if self._seen == 2:
                    return self._alternative
            return await getattr(self._inner, name)(task_id, *args)

        return wrapper


@pytest.mark.parametrize(
    ("method", "alternative"),
    [
        ("get_stored_status", "waiting_for_children"),
    ],
)
async def test_reread_change_in_status_fails_closed_for_v1_and_v2(
    method: str, alternative: Any
) -> None:
    for use_v2 in (False, True):
        store = _seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"])
        flip = _FlipOnReread(store, method, alternative)
        v1 = AssembleAuthoritativeTrace(flip, flip)  # type: ignore[arg-type]
        runner = AssembleAuthoritativeTraceV2(v1) if use_v2 else v1
        with pytest.raises(CorruptAuthoritativeRecordError, match="changed during assembly"):
            await runner.execute("root-1")


@pytest.mark.parametrize("which", ["accepted", "resolved"])
async def test_reread_change_in_wave_record_fails_closed_for_v2(which: str) -> None:
    store = _seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"])
    if which == "resolved":
        method, alternative = "get_resolved_delegation_wave", None
    else:
        store2 = _store_for(_adverse_policy_mismatch)
        method = "get_accepted_delegation_wave"
        alternative = store2.accepted_waves[("root-1", "wave-1")]

    class Flip(_FlipOnReread):
        async def _wave(self, task_id: str, wave_id: str) -> Any:
            self._seen += 1
            if self._seen == 2 and task_id == "root-1":
                return self._alternative
            return await getattr(self._inner, self._method)(task_id, wave_id)

        def __getattr__(self, name: str) -> Any:
            if name == self._method:
                return self._wave
            return RecordingStore.__getattr__(self, name)

    flip = Flip(store, method, alternative)
    v1 = AssembleAuthoritativeTrace(flip, flip)  # type: ignore[arg-type]
    with pytest.raises(CorruptAuthoritativeRecordError, match="changed during assembly"):
        await AssembleAuthoritativeTraceV2(v1).execute("root-1")


# --- 7. Privacy --------------------------------------------------------------


@pytest.mark.parametrize("name", sorted(HISTORIES))
async def test_v2_output_carries_no_validation_only_or_credential_material(name: str) -> None:
    history = HISTORIES[name]
    store = _seeded_store(history)
    projected = await AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store)).execute(
        history.root_task_id
    )
    assert projected is not None
    text = projected.to_json()
    for forbidden in (
        "triggering",
        "fingerprint",
        "operator",
        "principal",
        "proof",
        "child_outcomes",
        "residual_child",
        "cancellation",
        "deadline",
    ):
        assert forbidden not in text, forbidden
    for sentinel in ("operator-1", "principal-1", "e" * 64, "f" * 64):
        assert sentinel not in text


async def test_privacy_sentinels_in_resolved_wave_do_not_reach_v2() -> None:
    store = _store_for(_wave_satisfied_three_children)
    resolved = store.resolved_waves[("root-1", "wave-1")]
    sentinel_resolved = replace(
        resolved,
        triggering_assignment_id="SENTINEL-ASSIGNMENT-ID",
        triggering_fencing_epoch=991,
    )
    store.resolved_waves[("root-1", "wave-1")] = sentinel_resolved
    projected = await AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store)).execute(
        "root-1"
    )
    assert projected is not None
    assert "SENTINEL-ASSIGNMENT-ID" not in projected.to_json()
    assert "991" not in projected.to_json()


# --- 8. Concurrency ----------------------------------------------------------


async def test_concurrent_v1_and_v2_on_one_assembler_match_sequential_results() -> None:
    names = [
        "wave_wait_all_satisfied_three_children",
        "wave_timed_out_with_residual_child",
        "wave_cancelled",
    ]
    results: dict[str, tuple[str, str]] = {}
    for name in names:
        store = _seeded_store(HISTORIES[name])
        v1, v2 = _assemblers(store)
        first, second = await v1.execute("root-1"), await v2.execute("root-1")
        assert first is not None and second is not None
        results[name] = (first.to_json(), second.to_json())
    for name in names:
        store = RecordingStore(_seeded_store(HISTORIES[name]), yield_each=True)
        v1 = AssembleAuthoritativeTrace(store, store)  # type: ignore[arg-type]
        v2 = AssembleAuthoritativeTraceV2(v1)
        out = await asyncio.gather(
            v1.execute("root-1"),
            v2.execute("root-1"),
            v2.execute("root-1"),
            v1.execute("root-1"),
        )
        assert all(item is not None for item in out)
        assert out[0].to_json() == out[3].to_json() == results[name][0]  # type: ignore[union-attr]
        assert out[1].to_json() == out[2].to_json() == results[name][1]  # type: ignore[union-attr]
    assert vars(AssembleAuthoritativeTrace(store, store)).keys() == {  # type: ignore[arg-type]
        "_reader",
        "_completion_store",
    }
    assert vars(AssembleAuthoritativeTraceV2(v1)).keys() == {"_assembler"}
