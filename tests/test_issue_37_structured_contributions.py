"""Focused Issue #37 tests: structured contribution presentation projection.

Proves the public, unauthenticated ``GET /api/tasks/{id}/collaboration``
read projection exposes the authoritative #35 aggregation honestly:

- successful contributions with exact membership order and task/capability
  attribution, ordered sources, and duplicate preservation;
- honest failed / claim_timed_out / dispatch_failed / residual display with
  no invented content;
- PARTIAL required-success metadata and SATISFIED / UNSATISFIABLE / TIMED_OUT
  resolution display;
- fail-closed behavior for resolved corrupt/missing/unsafe contribution
  data (HTTP 500, never ``contributions: null`` or silent omission);
- three-way membership consistency across accepted wave, resolved wave, and
  continuation (HTTP 500 on any divergence, sanitized, no partial response);
- required-success Mapping parity with the synthesis helper;
- CANCELLED waves stay lifecycle-only with no contributions;
- deterministic repeated reads; nested unsafe sources fail closed;
- the console contribution slice only fetches the public projection and
  escapes every server-controlled string;
- unresolved waves remain lifecycle-only; non-collaborative tasks unchanged;
- exact absence of runtime/principal/executor/proof/credential/prompt/
  exception/event/telemetry fields;
- no ``agent.events`` or ``/children`` reconstruction;
- presentation is read-only.

Nothing here modifies lifecycle, barrier, recovery, delegation, Redis/Lua,
tracing (#36), or artifact binding behavior.
"""

from __future__ import annotations

import hashlib
import json

import pytest
from agent_contracts import (
    CLAIM_TIMED_OUT_SAFE_SUMMARY,
    RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
    SAFE_COMPLETION_SUMMARIES,
    AcceptedDelegationWave,
    RequiredCapabilityRecord,
    ResolvedDelegationWave,
    TaskContinuationV2,
    TaskRequested,
    TaskResult,
    TerminalOutcome,
    derive_terminal_outcome_id,
    derive_wave_deadline,
)
from agent_contracts import (
    TaskInput as ContractTaskInput,
)
from fastapi import HTTPException
from orchestrator.config import Settings
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage
from orchestrator.presentation.api import create_app, task_collaboration
from starlette.requests import Request

from tests.test_application import FakeStateReader
from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

RESIDUAL = "ended / barrier_resolved"
ANALYSIS_AGENT = "analysis-agent-1"
ANALYSIS_PRINCIPAL = "principal-analysis-1"


def _outcome(
    task_id: str,
    status: str,
    created_at: str,
) -> TerminalOutcome:
    """Build a canonical TerminalOutcome honoring contract summary discipline."""
    fp = hashlib.sha256(f"{task_id}:{status}".encode()).hexdigest()
    if status == "completed":
        safe_summary: str = "Analysis task completed."
        failure_code = None
    elif status == "claim_timed_out":
        safe_summary = CLAIM_TIMED_OUT_SAFE_SUMMARY
        failure_code = None
    else:
        failure_code = "EXECUTION_FAILED"
        safe_summary = SAFE_COMPLETION_SUMMARIES["EXECUTION_FAILED"]
    return TerminalOutcome(
        outcome_id=derive_terminal_outcome_id(fp),
        task_id=task_id,
        assignment_id=f"asgn-{task_id}",
        completion_command_id=f"cmd-{task_id}",
        semantic_fingerprint=fp,
        runtime_principal_id=ANALYSIS_PRINCIPAL,
        bound_agent_id=ANALYSIS_AGENT,
        execution_kind="delegated_child",
        terminal_status=status,
        safe_summary=safe_summary,
        completed_at=created_at,
        failure_code=failure_code,
    )


def _deadline(count: int, accepted_at: str):
    return derive_wave_deadline(
        work_complexity="medium",
        uncertainty_level="low",
        required_child_count=count,
        planned_parallelism=count,
        min_duration_seconds=60,
        max_duration_seconds=600,
        accepted_at=accepted_at,
    )


def _accepted_wave(
    parent_id: str,
    wave_id: str,
    child_ids: tuple[str, ...],
    created_at: str,
    barrier_policy: str = "WAIT_ALL",
    fraction: dict[str, int] | None = None,
) -> AcceptedDelegationWave:
    deadline = _deadline(len(child_ids), created_at)
    kwargs: dict = {
        "wave_id": wave_id,
        "parent_task_id": parent_id,
        "required_child_task_ids": child_ids,
        "barrier_policy": barrier_policy,
        "deadline_derivation": deadline,
        "accepted_at": created_at,
        "wave_deadline": deadline.wave_deadline,
    }
    if fraction is not None:
        kwargs["required_success_fraction"] = fraction
    return AcceptedDelegationWave(**kwargs)


def _resolved_wave(
    parent_id: str,
    wave_id: str,
    entries: dict[str, tuple[str, str | None]],
    resolution: str,
    created_at: str,
    deadline_str: str,
    barrier_policy: str = "WAIT_ALL",
    fraction: dict[str, int] | None = None,
) -> ResolvedDelegationWave:
    """Build a production-realistic v2 resolved wave with child snapshot."""
    child_ids = tuple(entries.keys())
    completed = sum(1 for status, _ in entries.values() if status == "completed")
    terminal = sum(1 for status, _ in entries.values() if status != RESIDUAL)
    residual = tuple(cid for cid, (status, _) in entries.items() if status == RESIDUAL)
    first_terminal = next(cid for cid, (status, _) in entries.items() if status != RESIDUAL)
    kwargs: dict = {
        "version": RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        "wave_id": wave_id,
        "parent_task_id": parent_id,
        "required_child_task_ids": child_ids,
        "accepted_at": created_at,
        "accepted_wave_fingerprint": "a" * 64,
        "resolution": resolution,
        "resolved_at": created_at,
        "barrier_policy": barrier_policy,
        "completed_count": completed,
        "terminal_count": terminal,
        "unresolved_count": len(residual),
        "child_outcomes": {
            cid: {"status": status, "outcome_id": outcome_id}
            for cid, (status, outcome_id) in entries.items()
        },
        "residual_child_task_ids": residual,
        "wave_deadline": deadline_str,
        "deadline_policy_id": "deterministic_bounded_baseline_v1",
        "deadline_policy_version": 1,
    }
    if fraction is not None:
        kwargs["required_success_fraction"] = fraction
    if resolution in ("SATISFIED", "UNSATISFIABLE"):
        kwargs["triggering_child_task_id"] = first_terminal
        kwargs["triggering_assignment_id"] = f"asgn-{first_terminal}"
        kwargs["triggering_fencing_epoch"] = 1
    return ResolvedDelegationWave(**kwargs)


async def _seed_collaborative(
    store: InMemoryAuthoritativeTaskStore,
    *,
    root_prompt: str = "Root parent task",
    parent_status: str = "resumable",
    continuation_state: str = "released",
    wave_id: str = "wave-37",
    barrier_policy: str = "WAIT_ALL",
    fraction: dict[str, int] | None = None,
    wave_resolution: str | None = "SATISFIED",
    children: list[dict],
) -> tuple[str, tuple[str, ...]]:
    """Seed a collaborative parent with production-shaped canonical records.

    Each child spec supports: cid, intent, capability ("analysis" default),
    live_status, entry_status (defaults to live_status), outcome_status
    (terminal status or None for residual/dispatch_failed), result_output,
    sources, and entry_outcome_id override for dispatch_failed.
    """
    root = TaskRequested.create(root_prompt)
    await store.register_root_task(root)
    store.statuses[root.task_id] = parent_status

    child_ids = tuple(spec["cid"] for spec in children)
    entries: dict[str, tuple[str, str | None]] = {}
    for spec in children:
        cid = spec["cid"]
        live_status = spec["live_status"]
        entry_status = spec.get("entry_status", live_status)
        store.inputs[(cid, 1)] = ContractTaskInput(
            task_id=cid,
            prompt=spec.get("intent", f"Intent for {cid}"),
            created_at=root.created_at,
        )
        store.statuses[cid] = live_status
        store.lineages[cid] = TaskLineage(
            task_id=cid,
            root_task_id=root.task_id,
            parent_task_id=root.task_id,
        )
        store.required_capabilities[cid] = RequiredCapabilityRecord(
            task_id=cid,
            required_capability=spec.get("capability", "analysis"),
            created_at=root.created_at,
            version=1,
        )
        outcome_status = spec.get("outcome_status")
        if outcome_status is not None:
            outcome = _outcome(cid, outcome_status, root.created_at)
            store.terminal_outcomes[cid] = outcome
            entries[cid] = (entry_status, outcome.outcome_id)
            if outcome_status == "completed":
                store.canonical_results[cid] = TaskResult(
                    task_id=cid,
                    output=spec.get("result_output", f"Result for {cid}."),
                    status="completed",
                    acknowledged=True,
                    sources=spec.get("sources"),
                )
        elif entry_status == RESIDUAL:
            entries[cid] = (entry_status, None)
        else:  # dispatch_failed (or unresolved seeding): snapshot entry only
            entries[cid] = (entry_status, spec.get("entry_outcome_id"))

    continuation = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=child_ids,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state=continuation_state,
        wave_resolution=wave_resolution,
    )
    store.continuations[(root.task_id, 2)] = continuation
    store.latest_continuation[root.task_id] = 2

    deadline = _deadline(len(child_ids), root.created_at)
    store.accepted_waves[(root.task_id, wave_id)] = _accepted_wave(
        root.task_id,
        wave_id,
        child_ids,
        root.created_at,
        barrier_policy=barrier_policy,
        fraction=fraction,
    )
    if wave_resolution is not None:
        store.resolved_waves[(root.task_id, wave_id)] = _resolved_wave(
            root.task_id,
            wave_id,
            entries,
            wave_resolution,
            root.created_at,
            deadline.wave_deadline,
            barrier_policy=barrier_policy,
            fraction=fraction,
        )
    return root.task_id, child_ids


def _app(store: InMemoryAuthoritativeTaskStore, **kwargs):
    return create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=kwargs.get("state_reader", FakeStateReader()),
    )


def _req(app) -> Request:
    return Request({"type": "http", "app": app})


# --- Successful contributions -------------------------------------------------


@pytest.mark.anyio
async def test_successful_structured_contributions_rendered() -> None:
    store = InMemoryAuthoritativeTaskStore()
    sources = [
        {"title": "Security advisory", "url": "https://example.com/advisory"},
        {"title": "Security advisory", "url": "https://example.com/advisory"},
        {"note": "internal working note without link"},
    ]
    parent_id, _child_ids = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-sec",
                "intent": "Security analysis",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Security findings.",
                "sources": sources,
            },
            {
                "cid": "child-rel",
                "intent": "Reliability analysis",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Reliability findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))

    assert res["wave_resolution"] == "SATISFIED"
    assert res["required_success"] is None
    contribs = res["contributions"]
    assert len(contribs) == 2
    # Canonical membership order is the contract's sorted required order
    first, second = contribs
    assert first["child_task_id"] == "child-rel"
    assert first["result_output"] == "Reliability findings."
    assert "sources" not in first
    assert second["child_task_id"] == "child-sec"
    assert second["required_capability"] == "analysis"
    assert second["status"] == "completed"
    assert second["outcome_id"] == store.terminal_outcomes["child-sec"].outcome_id
    assert second["result_output"] == "Security findings."
    # Ordered sources with duplicates preserved
    assert second["sources"] == sources
    assert "failure_summary" not in second


@pytest.mark.anyio
async def test_contributions_follow_immutable_membership_order() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-b-second",
                "intent": "Second intent",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second result.",
            },
            {
                "cid": "child-a-first",
                "intent": "First intent",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First result.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    # Canonical membership order is the contract's sorted required order,
    # identical for lifecycle rows and structured contributions
    assert [c["child_task_id"] for c in res["contributions"]] == [
        "child-a-first",
        "child-b-second",
    ]
    assert [c["task_id"] for c in res["children"]] == [
        "child-a-first",
        "child-b-second",
    ]


# --- Adverse and residual display ---------------------------------------------


@pytest.mark.anyio
async def test_mixed_timed_out_wave_honest_adverse_display() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                "cid": "child-fail",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                "cid": "child-timeout",
                "intent": "Timed out work",
                "live_status": "claim_timed_out",
                "outcome_status": "claim_timed_out",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    assert res["wave_resolution"] == "TIMED_OUT"
    contribs = {c["child_task_id"]: c for c in res["contributions"]}
    # Canonical sorted membership order, every required child exactly once
    assert [c["child_task_id"] for c in res["contributions"]] == sorted(contribs)
    assert sorted(contribs) == ["child-fail", "child-ok", "child-res", "child-timeout"]

    failed = contribs["child-fail"]
    assert failed["status"] == "failed"
    assert failed["failure_summary"] == "Task execution failed."
    assert failed["outcome_id"] == store.terminal_outcomes["child-fail"].outcome_id
    assert "result_output" not in failed
    assert "sources" not in failed

    timed_out = contribs["child-timeout"]
    assert timed_out["status"] == "claim_timed_out"
    assert timed_out["failure_summary"] == CLAIM_TIMED_OUT_SAFE_SUMMARY
    assert "result_output" not in timed_out

    residual = contribs["child-res"]
    assert residual["status"] == RESIDUAL
    assert "outcome_id" not in residual
    assert "result_output" not in residual
    assert "sources" not in residual
    assert "failure_summary" not in residual


@pytest.mark.anyio
async def test_dispatch_failed_and_unsatisfiable_display() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        fraction={"numerator": 2, "denominator": 3},
        children=[
            {
                "cid": "child-fail",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                "cid": "child-dispatch",
                "intent": "Dispatch failed work",
                "live_status": "dispatch_failed",
                "entry_status": "dispatch_failed",
                "outcome_status": None,
                "entry_outcome_id": "outcome-dispatch-child-dispatch",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    assert res["wave_resolution"] == "UNSATISFIABLE"
    assert res["barrier_policy"] == "PARTIAL"
    assert res["required_success"] == "2/3"
    contribs = {c["child_task_id"]: c for c in res["contributions"]}

    dispatch = contribs["child-dispatch"]
    assert dispatch["status"] == "dispatch_failed"
    assert dispatch["outcome_id"] == "outcome-dispatch-child-dispatch"
    assert "result_output" not in dispatch
    assert "sources" not in dispatch
    assert "failure_summary" not in dispatch


@pytest.mark.anyio
async def test_partial_satisfied_required_success_display() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        barrier_policy="PARTIAL",
        fraction={"numerator": 2, "denominator": 3},
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    assert res["wave_resolution"] == "SATISFIED"
    assert res["required_success"] == "2/3"
    assert len(res["contributions"]) == 3


# --- Fail-closed behavior ------------------------------------------------------


@pytest.mark.anyio
async def test_resolved_missing_child_snapshot_fails_closed() -> None:
    from agent_contracts import (
        AcceptedDelegationWave,
        ResolvedDelegationWave,
        TaskContinuationV2,
    )

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root with legacy v1 wave")
    await store.register_root_task(root)
    store.statuses[root.task_id] = "resumable"
    wave_id = "wave-legacy"
    children_tuple = ("child-1", "child-2")
    for cid in children_tuple:
        store.inputs[(cid, 1)] = ContractTaskInput(
            task_id=cid, prompt=f"Intent for {cid}", created_at=root.created_at
        )
        store.statuses[cid] = "completed"
    store.continuations[(root.task_id, 2)] = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="released",
        wave_resolution="SATISFIED",
    )
    store.latest_continuation[root.task_id] = 2
    deadline = _deadline(2, root.created_at)
    store.accepted_waves[(root.task_id, wave_id)] = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline,
        accepted_at=root.created_at,
        wave_deadline=deadline.wave_deadline,
    )
    # v1 resolved wave carries no child_outcomes snapshot
    store.resolved_waves[(root.task_id, wave_id)] = ResolvedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        resolution="SATISFIED",
        resolved_at=root.created_at,
        wave_deadline=deadline.wave_deadline,
    )

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_resolved_missing_terminal_outcome_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-broken",
                "intent": "Broken work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
        ],
    )
    del store.terminal_outcomes["child-broken"]
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500


@pytest.mark.anyio
async def test_resolved_outcome_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-other",
                "intent": "Other work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
        ],
    )
    # Swap outcome bindings so the snapshot no longer matches canonical records
    store.terminal_outcomes["child-ok"], store.terminal_outcomes["child-other"] = (
        store.terminal_outcomes["child-other"],
        store.terminal_outcomes["child-ok"],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500


@pytest.mark.anyio
async def test_resolved_unsafe_sources_fail_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [{"url": "https://example.com/x", "api_key": "secret"}],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500


@pytest.mark.anyio
async def test_resolved_adverse_child_with_result_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-bad",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    # A persisted TaskResult for an adverse child is corruption, not content
    store.canonical_results["child-bad"] = TaskResult(
        task_id="child-bad",
        output="Fabricated content.",
        status="completed",
        acknowledged=True,
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500


@pytest.mark.anyio
async def test_resolved_missing_capability_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-nocap",
                "intent": "Capability-less work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
        ],
    )
    del store.required_capabilities["child-nocap"]
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500


# --- Unresolved, non-collaborative, and lifecycle stability --------------------


@pytest.mark.anyio
async def test_unresolved_wave_stays_lifecycle_only() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        parent_status="waiting_for_children",
        continuation_state="active",
        wave_resolution=None,
        wave_id="wave-active",
        children=[
            {"cid": "child-a", "intent": "A", "live_status": "completed"},
            {"cid": "child-b", "intent": "B", "live_status": "pending"},
        ],
    )
    # Unresolved seeding creates no resolved wave and no outcomes; the
    # projection path is never entered and capabilities/lineage records are
    # harmless lifecycle leftovers
    assert (parent_id, "wave-active") not in store.resolved_waves
    assert not store.terminal_outcomes
    assert not store.canonical_results

    res = await task_collaboration(parent_id, request=_req(_app(store)))
    assert res["has_collaboration"] is True
    assert res["wave_resolution"] is None
    assert res["contributions"] == []
    assert res["required_success"] is None
    assert len(res["children"]) == 2


@pytest.mark.anyio
async def test_non_collaborative_task_unchanged() -> None:
    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root non-collaborative task")
    await store.register_root_task(root)

    res = await task_collaboration(root.task_id, request=_req(_app(store)))
    assert res == {
        "parent_task_id": root.task_id,
        "parent_status": "pending_dispatch",
        "has_collaboration": False,
        "continuation_version": None,
        "continuation_state": None,
        "wave_id": None,
        "barrier_policy": None,
        "wave_resolution": None,
        "children": [],
        "contributions": [],
        "required_success": None,
    }


# --- Data minimization and no-reconstruction -----------------------------------


FORBIDDEN_KEY_NAMES = {
    "principal_id",
    "runtime_principal_id",
    "target_principal",
    "target_agent_id",
    "bound_agent_id",
    "executor_agent_id",
    "replica_id",
    "replica_agent_id",
    "agent_id",
    "proof",
    "proof_digest",
    "claim_proof",
    "fence",
    "fencing_epoch",
    "agent_event",
    "occurred_at",
    "routing_decision",
    "fallback_transition",
    "inference_telemetry",
    "tool_execution_telemetry",
    "turn_id",
    "assignment_id",
    "execution_kind",
    "error",
    "error_detail",
    "prompt",
    "credentials",
    "assignment_proof",
    "bearer_token",
    "semantic_fingerprint",
    "safe_summary",
}


def _walk_keys(value, seen: set[str]) -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            assert isinstance(key, str)
            seen.add(key)
            _walk_keys(item, seen)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _walk_keys(item, seen)


@pytest.mark.anyio
async def test_public_projection_exposes_no_runtime_fields() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
                "sources": [{"url": "https://example.com/evidence"}],
            },
            {
                "cid": "child-fail",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))

    seen: set[str] = set()
    _walk_keys(res, seen)
    leaked_keys = seen & FORBIDDEN_KEY_NAMES
    assert not leaked_keys, f"Forbidden keys leaked: {sorted(leaked_keys)}"
    assert "contributions" in res
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-ok"]["outcome_id"] == (store.terminal_outcomes["child-ok"].outcome_id)

    res_str = json.dumps(res)
    for secret in (ANALYSIS_AGENT, ANALYSIS_PRINCIPAL):
        assert secret not in res_str


@pytest.mark.anyio
async def test_projection_does_not_reconstruct_from_events_or_children() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-b-second",
                "intent": "Second intent",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second result.",
            },
            {
                "cid": "child-a-first",
                "intent": "First intent",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First result.",
            },
        ],
    )
    # Misleading operational telemetry must not influence the projection
    reader = FakeStateReader(
        events_data=[
            {
                "event_id": "evt-1",
                "task_id": "child-a-first",
                "state": "completed",
                "occurred_at": "2026-11-29T00:00:00Z",
            },
            {
                "event_id": "evt-2",
                "task_id": "child-b-second",
                "state": "completed",
                "occurred_at": "2026-11-29T00:00:01Z",
            },
        ]
    )
    res = await task_collaboration(parent_id, request=_req(_app(store, state_reader=reader)))
    assert [c["child_task_id"] for c in res["contributions"]] == [
        "child-a-first",
        "child-b-second",
    ]
    assert all("occurred_at" not in c for c in res["contributions"])


@pytest.mark.anyio
async def test_projection_is_read_only() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    before_statuses = dict(store.statuses)
    before_outcomes = dict(store.terminal_outcomes)
    before_results = dict(store.canonical_results)

    await task_collaboration(parent_id, request=_req(_app(store)))

    assert dict(store.statuses) == before_statuses
    assert dict(store.terminal_outcomes) == before_outcomes
    assert dict(store.canonical_results) == before_results


# --- HTTP surface and console copy ----------------------------------------------


@pytest.mark.anyio
async def test_asgi_resolved_collaboration_returns_contributions() -> None:
    import httpx

    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    app = _app(store)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        resp = await client.get(f"/api/tasks/{parent_id}/collaboration")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["contributions"]) == 2
    assert data["contributions"][0]["required_capability"] == "analysis"
    assert data["contributions"][0]["result_output"] == "First findings."
    assert data["required_success"] is None


def test_console_copy_and_contribution_helpers() -> None:
    from pathlib import Path

    content = Path("services/orchestrator/src/orchestrator/presentation/index.html").read_text(
        encoding="utf-8"
    )

    # Current copy describes lifecycle plus specialist contributions
    assert "Authoritative delegation lifecycle and specialist contributions." in content
    assert "remain deferred to Issue #35" not in content

    # Structured contribution rendering exists and stays read-only
    assert "capability=" in content
    assert "<details" in content
    assert "renderContributionDetail" in content
    assert "No child result was produced (dispatch_failed)." in content
    assert "Closed at barrier resolution without contribution." in content
    assert "Required success:" in content

    # The browser only uses the public projection; authenticated runtime
    # endpoints stay out of console JavaScript
    assert "continuation-context" not in content
    assert "X-Assignment-Proof" not in content
    # No Bearer credential handling in the console
    assert "Bearer " not in content


# --- Correction coverage: membership consistency, parity, CANCELLED ---------
# --- determinism, nested-source fail-closed, and console slice safety ------


def _rebuild_resolved_wave_subset(store, parent_id, wave_id, keep_cids):
    """Rebuild the stored resolved wave keeping only the given children.

    Produces a canonically valid snapshot (v2 waves require 2-4 children)
    so the test isolates the cross-record membership check rather than
    tripping snapshot self-consistency first.
    """
    from agent_contracts import ResolvedDelegationWave

    old = store.resolved_waves[(parent_id, wave_id)]
    child_outcomes = {
        cid: {
            "status": "completed",
            "outcome_id": store.terminal_outcomes[cid].outcome_id,
        }
        for cid in keep_cids
    }
    first = keep_cids[0]
    store.resolved_waves[(parent_id, wave_id)] = ResolvedDelegationWave(
        version=old.version,
        wave_id=wave_id,
        parent_task_id=parent_id,
        required_child_task_ids=tuple(keep_cids),
        accepted_at=old.accepted_at,
        accepted_wave_fingerprint=old.accepted_wave_fingerprint,
        barrier_policy=old.barrier_policy,
        resolution=old.resolution,
        resolved_at=old.resolved_at,
        wave_deadline=old.wave_deadline,
        deadline_policy_id=old.deadline_policy_id,
        deadline_policy_version=old.deadline_policy_version,
        completed_count=len(keep_cids),
        terminal_count=len(keep_cids),
        unresolved_count=0,
        child_outcomes=child_outcomes,
        residual_child_task_ids=(),
        triggering_child_task_id=first,
        triggering_assignment_id=f"asgn-{first}",
        triggering_fencing_epoch=1,
    )


def _rebuild_continuation_subset(store, parent_id, wave_id, keep_cids):
    """Rebuild the stored v2 continuation keeping only the given children."""
    old = store.continuations[(parent_id, 2)]
    store.continuations[(parent_id, 2)] = TaskContinuationV2(
        parent_task_id=parent_id,
        wave_id=wave_id,
        required_child_task_ids=tuple(keep_cids),
        created_at=old.created_at,
        updated_at=old.updated_at,
        continuation_version=2,
        state=old.state,
        wave_resolution=old.wave_resolution,
    )


def _three_completed_children():
    return [
        {
            "cid": "child-one",
            "intent": "First work",
            "live_status": "completed",
            "outcome_status": "completed",
            "result_output": "First findings.",
        },
        {
            "cid": "child-two",
            "intent": "Second work",
            "live_status": "completed",
            "outcome_status": "completed",
            "result_output": "Second findings.",
        },
        {
            "cid": "child-three",
            "intent": "Third work",
            "live_status": "completed",
            "outcome_status": "completed",
            "result_output": "Third findings.",
        },
    ]


@pytest.mark.anyio
async def test_accepted_wave_membership_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=_three_completed_children(),
    )
    keep = ["child-one", "child-two"]
    # Only the resolved snapshot and continuation shrink; the accepted wave
    # still requires all three children, isolating the accepted-vs-resolved
    # check.
    _rebuild_resolved_wave_subset(store, parent_id, "wave-37", keep)
    _rebuild_continuation_subset(store, parent_id, "wave-37", keep)

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"
    assert "child-one" not in exc_info.value.detail
    assert "child-three" not in exc_info.value.detail


@pytest.mark.anyio
async def test_continuation_membership_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=_three_completed_children(),
    )
    # Only the continuation shrinks; accepted and resolved waves still agree,
    # isolating the continuation-vs-resolved check.
    _rebuild_continuation_subset(store, parent_id, "wave-37", ["child-one", "child-two"])

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"
    assert "child-one" not in exc_info.value.detail
    assert "child-three" not in exc_info.value.detail


def test_required_success_mapping_parity() -> None:
    """Mapping fractions render exactly like the synthesis helper's forms."""
    from types import SimpleNamespace

    from orchestrator.application.contribution_projection import (
        render_required_success,
    )

    assert (
        render_required_success(
            SimpleNamespace(
                required_success_fraction={"numerator": 2, "denominator": 3},
                required_success_count=None,
            )
        )
        == "2/3"
    )
    assert (
        render_required_success(
            SimpleNamespace(
                required_success_fraction=None,
                required_success_count=2,
            )
        )
        == "2"
    )
    assert (
        render_required_success(
            SimpleNamespace(
                required_success_fraction=None,
                required_success_count=None,
            )
        )
        is None
    )


@pytest.mark.anyio
async def test_cancelled_wave_stays_lifecycle_only() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        parent_status="cancelled",
        continuation_state="closed",
        wave_resolution=None,
        wave_id="wave-cancelled",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    # Canonically cancelled waves resolve CANCELLED; the seed helper leaves
    # the fixture resolution unset, so resolve it here like barrier timeout
    # cancellation would.
    old = store.resolved_waves.get((parent_id, "wave-cancelled"))
    assert old is None
    created_at = store.continuations[(parent_id, 2)].created_at
    deadline = _deadline(2, created_at)
    store.resolved_waves[(parent_id, "wave-cancelled")] = _resolved_wave(
        parent_id,
        "wave-cancelled",
        {
            "child-ok": ("completed", store.terminal_outcomes["child-ok"].outcome_id),
            "child-res": (RESIDUAL, None),
        },
        "CANCELLED",
        created_at,
        deadline.wave_deadline,
    )

    res = await task_collaboration(parent_id, request=_req(_app(store)))
    assert res["has_collaboration"] is True
    assert res["wave_resolution"] == "CANCELLED"
    # Authoritative lifecycle display is retained ...
    assert [c["task_id"] for c in res["children"]] == ["child-ok", "child-res"]
    # ... with no structured contributions and no synthesized threshold text.
    assert res["contributions"] == []
    assert res["required_success"] is None


@pytest.mark.anyio
async def test_resolved_nested_unsafe_sources_fail_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-nested",
                "intent": "Nested tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [
                    {
                        "title": "Evidence",
                        "meta": {"api_key": "secret-should-fail"},
                    }
                ],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_duplicate_sources_preserved_in_order() -> None:
    store = InMemoryAuthoritativeTaskStore()
    first = {"url": "https://example.com/first"}
    second = {"url": "http://example.com/second"}
    sources = [first, second, first]
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-sourced",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Sourced findings.",
                "sources": sources,
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-a-sourced"]["sources"] == sources


@pytest.mark.anyio
async def test_repeated_collaboration_reads_are_deterministic() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
                "sources": [{"url": "https://example.com/evidence"}],
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    app = _app(store)
    first = await task_collaboration(parent_id, request=_req(app))
    second = await task_collaboration(parent_id, request=_req(app))
    assert json.dumps(first, sort_keys=True) == json.dumps(second, sort_keys=True)


def _contribution_js_slice(content: str) -> str:
    """Return the resolution badge mapping, the Issue #37 console section,
    and its fetch integration."""
    start = content.index("function mapWaveResolutionBadge")
    end = content.index("function stopResultPolling")
    return content[start:end]


def test_console_contribution_slice_uses_only_public_projection() -> None:
    from pathlib import Path

    content = Path("services/orchestrator/src/orchestrator/presentation/index.html").read_text(
        encoding="utf-8"
    )
    sliced = _contribution_js_slice(content)

    # The only fetch in the contribution slice is the public projection.
    import re

    template_fetches = re.findall(r"fetch\(\s*`([^`]+)`", sliced)
    assert template_fetches == [
        "/api/tasks/${encodeURIComponent(taskId)}/collaboration"
    ]
    assert re.findall(r'fetch\(\s*["\']', sliced) == []
    assert "/api/events" not in sliced
    assert "agent.events" not in sliced
    assert "child-input" not in sliced

    # Authenticated runtime behavior stays out of the contribution slice.
    assert "continuation-context" not in sliced
    assert "X-Assignment-Proof" not in sliced
    assert "Bearer " not in sliced

    # CANCELLED stays lifecycle-only: resolution badge covers it while the
    # detail join tolerates waves with no contributions.
    assert "'CANCELLED'" in sliced
    assert "Array.isArray(data.contributions)" in sliced
    assert "contribById[child.task_id] || null" in sliced


def test_console_contribution_escaping_discipline() -> None:
    from pathlib import Path

    content = Path("services/orchestrator/src/orchestrator/presentation/index.html").read_text(
        encoding="utf-8"
    )
    sliced = _contribution_js_slice(content)

    # STATIC (no JS runtime in this environment): source links require parsed
    # URL validation — prefix-only recognition is gone from the slice.
    assert "isSafeWebUrl(value)" in sliced
    assert "/^https?:\\/\\//" not in sliced
    assert "javascript:" not in sliced
    assert 'rel="noopener noreferrer"' in sliced
    assert "<code>${esc(text)}" in sliced
    assert "esc(String(entry" in sliced

    # Full outcome IDs are safely escaped in the title attribute while the
    # shortened visible display cannot create markup.
    assert 'title="${esc(outcomeId)}"' in sliced

    # Failure summaries and capability/threshold metadata are escaped.
    assert "esc(contrib.failure_summary" in sliced
    assert "esc(contrib.required_capability" in sliced
    assert "esc(String(data.required_success))" in sliced
    # Valid direct link plus preserved descriptive metadata.
    assert "collab-source-meta" in sliced


# --- Fusion correction coverage: source URLs, root binding, residual ------
# --- consistency, and executable frontend-policy proof ----------------------


def _assert_sanitized(exc_info, *absent_terms: str) -> None:
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"
    for term in absent_terms:
        assert term not in exc_info.value.detail


@pytest.mark.anyio
async def test_safe_https_and_http_sources_pass_verbatim() -> None:
    store = InMemoryAuthoritativeTaskStore()
    sources = [
        {"title": "Secure evidence", "url": "https://example.com/secure"},
        {"url": "http://example.com/plain"},
        {"url": "https://example.com/secure"},
        {"note": "internal working note without link"},
        {"title": "Evidence with query", "url": "https://example.com/x?q=1&page=2"},
    ]
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-src",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Sourced findings.",
                "sources": sources,
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    # Order and duplicates preserved verbatim for the console to render.
    assert by_id["child-a-src"]["sources"] == sources


@pytest.mark.anyio
async def test_userinfo_source_url_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [{"url": "https://user:password@example.com/path"}],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "password", "user", "child-evil")


@pytest.mark.anyio
async def test_credential_query_param_source_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [{"url": "https://example.com/?api_key=secret"}],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "secret", "api_key", "child-evil")


@pytest.mark.anyio
async def test_mixed_case_and_encoded_credential_query_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [
                    {"url": "https://example.com/?Api-Key=s1&api%5Ftoken=s2"}
                ],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "secret", "s1", "s2", "child-evil")


@pytest.mark.anyio
@pytest.mark.parametrize("bad_url", ["http:///path", "https://"])
async def test_malformed_url_no_hostname_fails_closed(bad_url: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [{"url": bad_url}],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil")


@pytest.mark.anyio
async def test_protocol_relative_source_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [{"url": "//evil.example.com/x"}],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "evil", "child-evil")


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_url",
    [
        "javascript:alert(1)",
        "data:text/html,<b>x</b>",
        "file:///etc/passwd",
        "ftp://example.com/x",
    ],
)
async def test_non_http_schemes_fail_closed(bad_url: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [{"note": "see attachment", "link": bad_url}],
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil")


def test_executable_source_url_policy_matrix() -> None:
    """EXECUTABLE policy proof: the real projection validator over the matrix.

    Allow verdicts mirror the browser predicate rule-for-rule (http/https,
    hostname, no user-info); query-parameter credential discipline is enforced
    here at the boundary. Static assertions below tie the browser code to the
    same rules; no JS runtime exists in this environment.
    """
    from orchestrator.application.contribution_projection import (
        validate_source_urls,
    )

    allowed = [
        "https://example.com/x",
        "http://example.com/x",
        "https://example.com:8443/x?q=1&page=2",
        "http://127.0.0.1/x",
    ]
    for url in allowed:
        validate_source_urls([{"url": url}], child_task_id="c")
        validate_source_urls([{"note": "plain text, no link"}], child_task_id="c")
    denied = [
        "https://user:password@example.com/path",
        "https://user@example.com/path",
        "https://example.com/?api_key=secret",
        "https://example.com/?API_KEY=x",
        "https://example.com/?Api-Key=x",
        "https://example.com/?api%5Fkey=x",
        "https://example.com/?%61pi_key=x",
        "https://example.com/?token=x",
        "http:///path",
        "https://",
        "//evil.example.com/x",
        "javascript:alert(1)",
        "data:text/html,x",
        "file:///etc/passwd",
        "ftp://example.com/x",
        "notaurl",
    ]
    for url in denied:
        with pytest.raises(CorruptAuthoritativeRecordError):
            validate_source_urls([{"url": url}], child_task_id="c")
    # Non-URL descriptive text without embedded http(s) URLs is never
    # rejected — inert schemes render as escaped text and never become links.
    validate_source_urls([{"note": "javascript:alert(1)"}], child_task_id="c")
    validate_source_urls([{"note": "see //evil.example.com/x today"}], child_task_id="c")
    validate_source_urls([{"note": "a:b"}], child_task_id="c")
    # Embedded absolute http(s) URLs anywhere in descriptive text are
    # validated exactly like direct values.
    with pytest.raises(CorruptAuthoritativeRecordError):
        validate_source_urls(
            [{"note": "see https://user:pw@example.com/x for details"}],
            child_task_id="c",
        )
    with pytest.raises(CorruptAuthoritativeRecordError):
        validate_source_urls(
            [{"title": "read https://example.com/?token=abc first"}],
            child_task_id="c",
        )
    validate_source_urls(
        [{"note": "see https://example.com/docs for details"}],
        child_task_id="c",
    )
    # Nested URL values are inspected; ordering/duplicates are untouched.
    ordered = [
        {"url": "https://example.com/a"},
        {"url": "https://example.com/a"},
        {"meta": {"link": "http://example.com/b"}},
    ]
    validate_source_urls(ordered, child_task_id="c")
    assert ordered[0] == {"url": "https://example.com/a"}
    with pytest.raises(CorruptAuthoritativeRecordError):
        validate_source_urls(
            [{"meta": {"link": "https://user:pw@example.com/"}}],
            child_task_id="c",
        )


def _oracle_is_safe_web_url(value) -> bool:
    """TEST-ONLY transliteration of the browser isSafeWebUrl predicate.

    Intent oracle: runs the Fusion URL matrix executably where no JS runtime
    exists. It is cross-checked against the real backend validator below and
    tied to the browser implementation by static correspondence assertions.
    """
    from urllib.parse import urlsplit

    if not isinstance(value, str):
        return False
    try:
        parsed = urlsplit(value.strip())
    except ValueError:
        return False
    if parsed.scheme.lower() not in ("http", "https"):
        return False
    if not parsed.hostname:
        return False
    return parsed.username is None and parsed.password is None


def test_executable_url_intent_oracle_matches_backend() -> None:
    """EXECUTABLE: oracle and real validator agree on the render matrix."""
    from orchestrator.application.contribution_projection import (
        validate_source_urls,
    )

    link_cases = [
        "https://example.com/evidence",
        "http://example.com/evidence",
        "https://example.com:8443/x",
    ]
    non_link_cases = [
        "https://user:password@example.com/path",
        "http:///path",
        "https://",
        "//evil.example.com/x",
        "javascript:alert(1)",
        "data:text/html,x",
        "file:///etc/passwd",
        "ftp://example.com/x",
        "internal working note",
        "",
    ]
    # Credential-bearing query names are a backend-boundary rejection the
    # render predicate does not duplicate: the oracle would link these, but
    # the projection fails closed first so they never reach the browser.
    credential_query_cases = [
        "https://example.com/?api_key=secret",
        "https://example.com/?API_KEY=x",
    ]
    for url in link_cases:
        assert _oracle_is_safe_web_url(url) is True
        validate_source_urls([{"url": url}], child_task_id="c")
    for url in non_link_cases:
        assert _oracle_is_safe_web_url(url) is False
        if url in ("internal working note", ""):
            # Plain text: never a link, and never a strict-URL candidate
            # under non-URL keys.
            continue
        with pytest.raises(CorruptAuthoritativeRecordError):
            validate_source_urls([{"url": url}], child_task_id="c")
    for url in credential_query_cases:
        assert _oracle_is_safe_web_url(url) is True
        with pytest.raises(CorruptAuthoritativeRecordError):
            validate_source_urls([{"url": url}], child_task_id="c")


def test_static_console_parsed_url_logic() -> None:
    """STATIC (no JS runtime): browser carries the parsed-URL rules."""
    from pathlib import Path

    content = Path("services/orchestrator/src/orchestrator/presentation/index.html").read_text(
        encoding="utf-8"
    )
    sliced = _contribution_js_slice(content)

    assert "function isSafeWebUrl(value)" in sliced
    assert "new URL(value)" in sliced
    assert "parsed.protocol !== 'http:'" in sliced
    assert "parsed.protocol !== 'https:'" in sliced
    assert "!parsed.hostname" in sliced
    assert "parsed.username || parsed.password" in sliced
    assert "if (isSafeWebUrl(value))" in sliced
    # Valid URL plus descriptive metadata: link kept, safe title preserved.
    assert "collab-source-meta" in sliced
    assert "${esc(value)}</span>" in sliced
    # Result-text links are gated by the same predicate.
    assert "if (!isSafeWebUrl(url)) return match;" in content


@pytest.mark.anyio
async def test_matching_root_lineage_succeeds() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    assert len(res["contributions"]) == 2
    assert [c["child_task_id"] for c in res["contributions"]] == [
        "child-one",
        "child-two",
    ]


@pytest.mark.anyio
async def test_child_root_mismatch_fails_closed() -> None:
    from orchestrator.domain.task import TaskLineage

    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-stray",
                "intent": "Stray work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
        ],
    )
    stray = store.lineages["child-stray"]
    store.lineages["child-stray"] = TaskLineage(
        task_id=stray.task_id,
        root_task_id="foreign-root",
        parent_task_id=stray.parent_task_id,
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "foreign-root", "child-stray", parent_id)


@pytest.mark.anyio
async def test_missing_parent_lineage_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    del store.lineages[parent_id]
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, parent_id)


@pytest.mark.anyio
async def test_valid_residual_closure_succeeds() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-res"]["status"] == RESIDUAL
    assert "outcome_id" not in by_id["child-res"]
    assert "result_output" not in by_id["child-res"]


@pytest.mark.anyio
async def test_snapshot_residual_with_live_completed_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                # The frozen snapshot closed this child as residual; the live
                # row later completed. The wave contract forbids residual
                # entries carrying outcome_ids, so the late records are added
                # post-seed to simulate post-resolution arrival.
                "cid": "child-late",
                "intent": "Late work",
                "live_status": "completed",
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    created_at = store.continuations[(parent_id, 2)].created_at
    store.terminal_outcomes["child-late"] = _outcome(
        "child-late", "completed", created_at
    )
    store.canonical_results["child-late"] = TaskResult(
        task_id="child-late",
        output="Late findings.",
        status="completed",
        acknowledged=True,
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    # No partial lifecycle-only response: the raise precedes any return.
    _assert_sanitized(exc_info, "child-late")


@pytest.mark.anyio
async def test_snapshot_residual_with_terminal_outcome_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    created_at = store.continuations[(parent_id, 2)].created_at
    store.terminal_outcomes["child-res"] = _outcome(
        "child-res", "completed", created_at
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-res")


@pytest.mark.anyio
async def test_snapshot_residual_with_canonical_result_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    store.canonical_results["child-res"] = TaskResult(
        task_id="child-res",
        output="Fabricated residual content.",
        status="completed",
        acknowledged=True,
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-res")


@pytest.mark.anyio
async def test_failed_entry_with_completed_outcome_fails_closed() -> None:
    # Live lifecycle rows are outcome-derived in every faithful store, so a
    # frozen "failed" entry carrying a "completed" outcome is a lifecycle
    # contradiction: the live row reads completed against a failed snapshot.
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-drift",
                "intent": "Drifted work",
                "live_status": "completed",
                "entry_status": "failed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-drift")


@pytest.mark.anyio
async def test_dispatch_failed_live_mismatch_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        fraction={"numerator": 1, "denominator": 2},
        children=[
            {
                "cid": "child-fail",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                # No outcome or result is stored: the raw live row alone
                # contradicts the frozen dispatch_failed snapshot.
                "cid": "child-dispatch",
                "intent": "Dispatch failed work",
                "live_status": "completed",
                "entry_status": "dispatch_failed",
                "outcome_status": None,
                "entry_outcome_id": "outcome-dispatch-child-dispatch",
            },
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-dispatch")


@pytest.mark.anyio
async def test_dispatch_failed_with_persisted_outcome_fails_closed() -> None:
    # Canonical dispatch_failed state defines no TerminalOutcome. The faithful
    # stores derive the live row from the outcome, so the persisted outcome
    # first contradicts the frozen snapshot through the live row.
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        fraction={"numerator": 1, "denominator": 2},
        children=[
            {
                "cid": "child-fail",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                "cid": "child-dispatch",
                "intent": "Dispatch failed work",
                "live_status": "dispatch_failed",
                "entry_status": "dispatch_failed",
                "outcome_status": None,
                "entry_outcome_id": "outcome-dispatch-child-dispatch",
            },
        ],
    )
    created_at = store.continuations[(parent_id, 2)].created_at
    store.terminal_outcomes["child-dispatch"] = _outcome(
        "child-dispatch", "failed", created_at
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-dispatch")


@pytest.mark.anyio
async def test_dispatch_failed_with_persisted_result_fails_closed() -> None:
    # A persisted TaskResult with no outcome leaves the live row consistent,
    # isolating the projection's result-absence check for dispatch_failed.
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        fraction={"numerator": 1, "denominator": 2},
        children=[
            {
                "cid": "child-fail",
                "intent": "Failed work",
                "live_status": "failed",
                "outcome_status": "failed",
            },
            {
                "cid": "child-dispatch",
                "intent": "Dispatch failed work",
                "live_status": "dispatch_failed",
                "entry_status": "dispatch_failed",
                "outcome_status": None,
                "entry_outcome_id": "outcome-dispatch-child-dispatch",
            },
        ],
    )
    store.canonical_results["child-dispatch"] = TaskResult(
        task_id="child-dispatch",
        output="Fabricated dispatch content.",
        status="completed",
        acknowledged=True,
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-dispatch")


@pytest.mark.anyio
async def test_valid_url_with_descriptive_metadata_preserved() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-meta",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": [
                    {
                        "title": "Security advisory notes",
                        "url": "https://example.com/advisory",
                    }
                ],
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    # Both the link and the safe descriptive title reach the console intact;
    # the browser renders the link and preserves the title nearby.
    assert by_id["child-a-meta"]["sources"] == [
        {"title": "Security advisory notes", "url": "https://example.com/advisory"}
    ]


@pytest.mark.anyio
async def test_markup_bearing_values_pass_through_verbatim() -> None:
    """Backend preserves authoritative text verbatim; the console escapes it.

    Executable data-integrity proof: markup in result output and source notes
    is returned unchanged (escaping is the browser's job, covered by static
    esc() assertions). No link is fabricated from markup text.
    """
    store = InMemoryAuthoritativeTaskStore()
    markup_output = "<script>alert('output')</script>"
    markup_note = '<b>Bold note</b> & "quoted"'
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-mark",
                "intent": "Marked work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": markup_output,
                "sources": [{"note": markup_note}],
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-a-mark"]["result_output"] == markup_output
    assert by_id["child-a-mark"]["sources"] == [{"note": markup_note}]


# --- Fusion re-review: fragments, embedded URLs, mandatory reader, --------
# --- and request-local single-read snapshots --------------------------------


async def _seed_with_evil_source(
    store, *, sources: list[dict], wave_resolution: str = "SATISFIED"
) -> str:
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution=wave_resolution,
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
            },
            {
                "cid": "child-evil",
                "intent": "Tainted work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Findings.",
                "sources": sources,
            },
        ],
    )
    return parent_id


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_url",
    [
        "https://example.com/#access_token=synthetic-secret",
        "https://example.com/#api_key=synthetic-secret",
        "https://example.com/#API_KEY=synthetic-secret",
        "https://example.com/#Api-Token=synthetic-secret",
        "https://example.com/#api%5Fkey=synthetic-secret",
        "https://example.com/#token=synthetic-secret",
    ],
)
async def test_credential_fragment_source_fails_closed(bad_url: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_embedded_credential_query_in_note_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[
            {
                "note": (
                    "background reading: "
                    "https://example.com/?api_key=synthetic-secret for context"
                )
            }
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_embedded_userinfo_url_in_title_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[{"title": "mirror at https://user:pw@example.com/x"}],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil", parent_id)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_url",
    [
        "https://exam%zzple.com/",
        "https://exam%20ple.com/",
        "https://exam ple.com/",
    ],
)
async def test_malformed_hostname_source_fails_closed(bad_url: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil", parent_id)


@pytest.mark.anyio
async def test_safe_fragment_query_and_embedded_text_pass_verbatim() -> None:
    store = InMemoryAuthoritativeTaskStore()
    sources = [
        {"title": "Changelog", "url": "https://example.com/news#section-2"},
        {"url": "https://example.com/search?q=report&page=3"},
        {
            "note": (
                "background reading: https://example.com/docs for context; "
                "no credentials here"
            )
        },
        {"url": "https://example.com/docs"},
        {"url": "https://example.com/docs"},
    ]
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-src",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Sourced findings.",
                "sources": sources,
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    # Safe material — including benign fragments, queries, embedded prose
    # URLs, and duplicates — is preserved verbatim, ordered, and unchanged.
    assert by_id["child-a-src"]["sources"] == sources


def test_executable_fragment_and_host_matrix() -> None:
    """EXECUTABLE: fragment discipline and hostname strictness on the real validator."""
    from orchestrator.application.contribution_projection import (
        validate_source_urls,
    )

    # Credential names in fragments: case, delimiter, and encoded variants.
    for bad in [
        "https://example.com/#access_token=x",
        "https://example.com/#ACCESS_TOKEN=x",
        "https://example.com/#api-key=x",
        "https://example.com/#api%5Fkey=x",
        "https://example.com/#%61pi_key=x",
        "https://example.com/#%2561pi_key=x",
        "https://example.com/#a=1&secret=x",
        "https://example.com/?q=1#token=x",
    ]:
        with pytest.raises(CorruptAuthoritativeRecordError):
            validate_source_urls([{"url": bad}], child_task_id="c")
    # Malformed hostnames: bad percent triplets, encoded/raw whitespace.
    for bad in [
        "https://exam%zzple.com/",
        "https://exam%2Gple.com/",
        "https://exam%20ple.com/",
        "https://exam ple.com/",
        "https://%40example.com/",
    ]:
        with pytest.raises(CorruptAuthoritativeRecordError):
            validate_source_urls([{"url": bad}], child_task_id="c")
    # Benign fragments, queries, and prose survive untouched.
    benign = [
        {"url": "https://example.com/news#section-2"},
        {"url": "https://example.com/search?q=report&page=3"},
        {"note": "see https://example.com/docs (mirrored) for details."},
        {"note": "no url here, just words: a:b"},
    ]
    validate_source_urls(benign, child_task_id="c")
    assert benign[0] == {"url": "https://example.com/news#section-2"}


@pytest.mark.anyio
async def test_resolved_projection_without_completion_reader_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    app = _app(store)
    # Simulate an unconfigured completion reader: the projection must not run
    # without canonical outcome/result visibility.
    app.state.get_task_collaboration._completion_store = None
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(app))
    # No partial lifecycle payload escapes; the response is sanitized.
    _assert_sanitized(exc_info, parent_id, "child-one", "child-two")


@pytest.mark.anyio
async def test_projection_function_requires_completion_reader() -> None:
    from orchestrator.application.contribution_projection import (
        build_child_state_snapshot,
        project_contributions,
    )

    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    wave = store.resolved_waves[(parent_id, "wave-37")]
    snapshots = await build_child_state_snapshot(
        task_store=store,
        completion_store=store,
        required_ids=tuple(wave.required_child_task_ids),
        include_results=True,
    )
    with pytest.raises(CorruptAuthoritativeRecordError):
        await project_contributions(
            task_store=store,
            completion_store=None,
            parent_task_id=parent_id,
            resolved_wave=wave,
            snapshots=snapshots,
        )


class CountingStatusStore(InMemoryAuthoritativeTaskStore):
    """Store double counting canonical status reads per child task."""

    def __init__(self) -> None:
        super().__init__()
        self.status_reads: dict[str, int] = {}
        self.scripted_statuses: dict[str, list[str]] = {}

    async def get_status(self, task_id: str, now: str = "") -> str | None:
        self.status_reads[task_id] = self.status_reads.get(task_id, 0) + 1
        scripted = self.scripted_statuses.get(task_id)
        if scripted:
            idx = min(self.status_reads[task_id] - 1, len(scripted) - 1)
            return scripted[idx]
        return await super().get_status(task_id, now)


@pytest.mark.anyio
async def test_each_child_status_read_exactly_once() -> None:
    store = CountingStatusStore()
    parent_id, child_ids = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    before = (dict(store.statuses), dict(store.terminal_outcomes), dict(store.canonical_results))
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    for cid in child_ids:
        assert store.status_reads.get(cid) == 1
    # Lifecycle and contribution rows share the single observation.
    assert [c["task_id"] for c in res["children"]] == [c["child_task_id"] for c in res["contributions"]]
    for child, contrib in zip(res["children"], res["contributions"]):
        assert child["status"] == contrib["status"] == "completed"
        assert contrib["result_output"] in ("First findings.", "Second findings.")
    # Read-only: no writes occurred.
    assert dict(store.statuses) == before[0]
    assert dict(store.terminal_outcomes) == before[1]
    assert dict(store.canonical_results) == before[2]


@pytest.mark.anyio
async def test_changing_store_yields_single_observation() -> None:
    """A store double that changes answers still produces one observation.

    The double would answer completed/failed/working on successive reads; the
    fixed single-read design consumes only the first, so lifecycle and
    contribution rows agree and the projection validates against it.
    """
    store = CountingStatusStore()
    parent_id, child_ids = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    for cid in child_ids:
        store.scripted_statuses[cid] = ["completed", "failed", "working"]
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    for cid in child_ids:
        assert store.status_reads.get(cid) == 1
    assert [c["status"] for c in res["children"]] == ["completed", "completed"]
    assert [c["status"] for c in res["contributions"]] == ["completed", "completed"]


@pytest.mark.anyio
async def test_changing_store_contradiction_fails_closed() -> None:
    """The single observation contradicting the frozen wave fails closed."""
    store = CountingStatusStore()
    parent_id, child_ids = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-one",
                "intent": "First work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "First findings.",
            },
            {
                "cid": "child-two",
                "intent": "Second work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Second findings.",
            },
        ],
    )
    for cid in child_ids:
        store.scripted_statuses[cid] = ["working"]
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, parent_id)
    for cid in child_ids:
        assert store.status_reads.get(cid) == 1


@pytest.mark.anyio
async def test_no_working_lifecycle_with_residual_contribution() -> None:
    """Swapped observations against a residual wave fail closed, not mixed."""
    store = CountingStatusStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="TIMED_OUT",
        children=[
            {
                "cid": "child-ok",
                "intent": "Completed work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Completed findings.",
            },
            {
                "cid": "child-res",
                "intent": "Residual work",
                "live_status": RESIDUAL,
                "entry_status": RESIDUAL,
                "outcome_status": None,
            },
        ],
    )
    # The double reports each child as the other's status; either way the
    # single observation contradicts the frozen snapshot and nothing mixing
    # working lifecycle rows with residual contributions is returned.
    store.scripted_statuses["child-ok"] = [RESIDUAL]
    store.scripted_statuses["child-res"] = ["working"]
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, parent_id, "child-ok", "child-res")


# --- Fusion B1: whole-URL encoding, controls, name normalization, ---------
# --- and case-insensitive greedy embedded extraction -----------------------


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_url",
    [
        "https://example.com/%zz",
        "https://example.com/a%2",
        "https://example.com/?q=%zz",
        "https://example.com/?%zz=1",
        "https://example.com/#%zz",
        "https://example.com/#a=%zz",
        "https://%zzexample.com/",
    ],
)
async def test_malformed_percent_encoding_fails_closed(bad_url: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil", parent_id)


@pytest.mark.anyio
async def test_malformed_percent_encoding_in_embedded_text_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[{"note": "see https://example.com/a%zz for details"}],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil", parent_id)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "bad_url",
    [
        "https://exam\tple.com/",
        "https://example.com/a\tb",
        "https://example.com/?q=a\tb",
        "https://example.com/#a\tb",
        "https://example.com/a\nb",
        "https://example.com/?q=a\nb",
        "https://example.com/\x00",
    ],
)
async def test_control_whitespace_in_url_positions_fails_closed(bad_url: str) -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil", parent_id)


@pytest.mark.anyio
async def test_control_terminated_embedded_credential_fails_closed() -> None:
    # The tab terminates the embedded candidate, but the candidate itself
    # still carries the credential-bearing query name and must reject.
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[{"note": "see https://example.com/?api_key=x\tmore text"}],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "child-evil", parent_id)


CREDENTIAL_PARAM_NAMES = [
    "api_key",
    "API_KEY",
    "Api-Key",
    "api key",
    "api+key",
    "api.key",
    "api%5Fkey",
    "%61pi_key",
    "%2561pi_key",
    "access_token",
    "access token",
    "access+token",
    "bearer_token",
    "auth_token",
    "password",
    "secret",
    "proof",
    "credential",
]


def test_credential_name_normalization_matrix() -> None:
    """EXECUTABLE: name normalization catches every listed variant.

    Isolates the parameter-name gate from whole-URL controls/whitespace
    rejection by calling the name check directly with both query (plus-aware)
    and fragment decoding.
    """
    from orchestrator.application.contribution_projection import (
        _check_no_credential_params,
    )

    for name in CREDENTIAL_PARAM_NAMES:
        for plus in (True, False):
            with pytest.raises(CorruptAuthoritativeRecordError):
                _check_no_credential_params(
                    f"{name}=synthetic-secret",
                    plus=plus,
                    section="query",
                    child_task_id="c",
                )
    for benign in ("q", "page", "ref", "section-2", "utm_source", "id"):
        _check_no_credential_params(
            f"{benign}=1", plus=True, section="query", child_task_id="c"
        )
        _check_no_credential_params(
            f"{benign}=1", plus=False, section="fragment", child_task_id="c"
        )


@pytest.mark.anyio
@pytest.mark.parametrize("name", CREDENTIAL_PARAM_NAMES)
@pytest.mark.parametrize("section", ["query", "fragment"])
async def test_credential_param_matrix_endpoint(name: str, section: str) -> None:
    """EXECUTABLE endpoint proof: every listed name rejects in query/fragment."""
    store = InMemoryAuthoritativeTaskStore()
    if section == "query":
        bad_url = f"https://example.com/?{name}=synthetic-secret"
    else:
        bad_url = f"https://example.com/#{name}=synthetic-secret"
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_uppercase_scheme_direct_url_passes() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-src",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Sourced findings.",
                "sources": [
                    {"url": "HTTP://example.com/"},
                    {"url": "HTTPS://EXAMPLE.COM/Upper"},
                ],
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-a-src"]["sources"] == [
        {"url": "HTTP://example.com/"},
        {"url": "HTTPS://EXAMPLE.COM/Upper"},
    ]


@pytest.mark.anyio
async def test_uppercase_scheme_credential_query_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[{"url": "HTTPS://example.com/?api_key=synthetic-secret"}],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_embedded_url_after_parenthesized_path_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[
            {"note": "See https://example.com/(path)?api_key=synthetic-secret"}
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_embedded_url_with_fragment_credential_fails_closed() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[
            {"note": "See https://example.com/docs#access_token=synthetic-secret"}
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_two_embedded_urls_either_unsafe_rejects() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent_id = await _seed_with_evil_source(
        store,
        sources=[
            {
                "note": (
                    "see https://example.com/a and "
                    "https://example.com/?token=synthetic-secret today"
                )
            }
        ],
    )
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(exc_info, "synthetic-secret", "child-evil", parent_id)


@pytest.mark.anyio
async def test_safe_embedded_url_with_parens_and_punct_passes() -> None:
    store = InMemoryAuthoritativeTaskStore()
    sources = [
        {"note": "see https://example.com/wiki/X_(disambig) for info."},
        {"note": "docs at https://example.com/docs, then more prose."},
    ]
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-src",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Sourced findings.",
                "sources": sources,
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-a-src"]["sources"] == sources


def test_executable_embedded_extraction_matrix() -> None:
    """EXECUTABLE: greedy case-insensitive extraction on the real validator."""
    from orchestrator.application.contribution_projection import (
        validate_source_urls,
    )

    # Uppercase schemes validate exactly like lowercase ones.
    validate_source_urls([{"url": "HTTP://example.com/"}], child_task_id="c")
    with pytest.raises(CorruptAuthoritativeRecordError):
        validate_source_urls(
            [{"url": "HTTPS://example.com/?api_key=x"}], child_task_id="c"
        )
    # Credential material after parenthesized paths and inside fragments.
    for text in [
        "See HTTP://example.com/(path)?api_key=x",
        "See https://example.com/docs#access_token=x",
        "see https://example.com/a and https://example.com/?token=x",
    ]:
        with pytest.raises(CorruptAuthoritativeRecordError):
            validate_source_urls([{"note": text}], child_task_id="c")
    # Safe embedded URLs — parens, trailing punctuation, mixed prose — pass
    # verbatim and unchanged.
    benign = [
        {"note": "see https://example.com/wiki/X_(disambig) for info."},
        {"note": "docs at HTTP://example.com/docs, then more."},
        {"note": "two links https://example.com/a and http://example.com/b ok"},
        {"note": "ordinary prose, no url, quoted 'text' (parens) fine."},
    ]
    validate_source_urls(benign, child_task_id="c")
    assert benign[0] == {
        "note": "see https://example.com/wiki/X_(disambig) for info."
    }


# --- Residual-encoding correction: bounded decode never fails open --------
# --- on deeply nested percent-encoding --------------------------------------


@pytest.mark.anyio
@pytest.mark.parametrize("section", ["query", "fragment"])
async def test_four_layer_encoded_credential_name_fails_closed(section: str) -> None:
    """Four-layer percent-encoding cannot smuggle a credential name past gate."""
    store = InMemoryAuthoritativeTaskStore()
    if section == "query":
        bad_url = "https://example.com/?%25252561pi_key=synthetic-secret"
    else:
        bad_url = "https://example.com/#%25252561pi_key=synthetic-secret"
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(
        exc_info, "synthetic-secret", "example.com", "child-evil", parent_id
    )


@pytest.mark.anyio
@pytest.mark.parametrize("section", ["query", "fragment"])
async def test_four_layer_encoded_proof_name_fails_closed(section: str) -> None:
    """Residual encoding fails closed for proof-material names already gated."""
    store = InMemoryAuthoritativeTaskStore()
    if section == "query":
        bad_url = "https://example.com/?%25252570roof=synthetic-secret"
    else:
        bad_url = "https://example.com/#%25252570roof=synthetic-secret"
    parent_id = await _seed_with_evil_source(store, sources=[{"url": bad_url}])
    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(parent_id, request=_req(_app(store)))
    _assert_sanitized(
        exc_info, "synthetic-secret", "example.com", "child-evil", parent_id
    )


@pytest.mark.anyio
async def test_ordinary_params_without_residual_encoding_pass() -> None:
    """Safe control: ordinary non-credential params are unchanged by the gate."""
    store = InMemoryAuthoritativeTaskStore()
    sources = [
        {"url": "https://example.com/search?q=report&page=3"},
        {"url": "https://example.com/news#section-2"},
    ]
    parent_id, _ = await _seed_collaborative(
        store,
        wave_resolution="SATISFIED",
        children=[
            {
                "cid": "child-a-src",
                "intent": "Sourced work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Sourced findings.",
                "sources": sources,
            },
            {
                "cid": "child-b-plain",
                "intent": "Plain work",
                "live_status": "completed",
                "outcome_status": "completed",
                "result_output": "Plain findings.",
            },
        ],
    )
    res = await task_collaboration(parent_id, request=_req(_app(store)))
    by_id = {c["child_task_id"]: c for c in res["contributions"]}
    assert by_id["child-a-src"]["sources"] == sources
