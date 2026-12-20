"""ES-1A: trace-v1 golden-byte baseline (Issue #321, ADR-0017).

Pins the exact bytes of the trace-v1 response so later Execution Story work
(ES-1B v2 types, ES-2 assembler seam) can prove it did not change v1.

Two byte streams are pinned per history, because production produces two:

- ``<name>.canonical.json``: ``TraceRootProjection.to_json()``
  encoded as UTF-8 (``agent_contracts.serialization.canonical_json_dumps``:
  sorted keys, compact separators, ``ensure_ascii=False``).
- ``<name>.http.json``: the body bytes of the real
  ``GET /api/tasks/{root_task_id}/trace`` response. The route returns
  ``projection.to_dict()`` and FastAPI serializes it, so these bytes keep
  ``to_dict`` insertion order and are NOT the canonical (sorted) form.

Each fixture file stores the pinned bytes followed by exactly one ``\\n``
(repository whitespace rules require a final newline); the loader strips
that one byte.

Evidence class: the histories are seeded into the in-memory authoritative
store and flow through the production ``create_app`` auto-composition
(``GetTaskTrace`` -> ``AssembleTraceWithTelemetry`` ->
``AssembleAuthoritativeTrace``) and the real FastAPI route. This proves
serialization and assembler-output identity. It is not Redis evidence and
does not show that a real Redis produces the same records.

Fixtures were generated once from the unmodified baseline (see
``tests/fixtures/trace_v1_golden/README.md``) and must never be regenerated
to make a v1 change pass.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from agent_contracts import (
    RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
    AcceptedDelegationWave,
    DelegationWaveProposalRecord,
    RequiredSuccessFraction,
    ResolvedDelegationWave,
    TaskContinuationV2,
    TraceRootProjection,
)
from orchestrator.application.ports import TraceTelemetryRead
from orchestrator.application.trace_assembly import AssembleAuthoritativeTrace
from orchestrator.application.trace_telemetry import TraceTelemetryObservation
from orchestrator.application.trace_with_telemetry import AssembleTraceWithTelemetry

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore
from tests.test_issue_36_increment_2_authoritative_assembler import (
    TS,
    TS_LATER,
    _deadline_derivation,
    _resolve_wave,
    _seed_cancelled_wave,
    _seed_child,
    _seed_claim,
    _seed_complete_v1,
    _seed_completion,
    _seed_expiry,
    _seed_recovery,
    _seed_root,
    _seed_routing,
    _seed_v2_delegation,
)
from tests.test_issue_36_increment_3b_telemetry_attachment import _obs, _telem, _trans
from tests.test_issue_36_increment_4_trace_endpoint import (
    TRACE_TOKEN,
    _bearer,
    _client,
    _make_app,
)

pytestmark = pytest.mark.anyio

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "trace_v1_golden"
TRACE_V1_TOP_LEVEL_KEYS = {
    "version",
    "root_task_id",
    "structural_status",
    "telemetry_status",
    "tasks",
}


class GoldenStore(InMemoryAuthoritativeTaskStore):
    """In-memory store that also serves fixed telemetry observations.

    Structurally satisfies the three production trace seams so that
    ``create_app`` auto-composes the real trace use case around it.
    """

    def __init__(self) -> None:
        super().__init__()
        self.observations: tuple[TraceTelemetryObservation, ...] = ()
        self.window_truncated = False

    async def read_trace_telemetry(self, task_ids: Any) -> TraceTelemetryRead:
        scope = set(task_ids)
        return TraceTelemetryRead(
            observations=tuple(o for o in self.observations if o.task_id in scope),
            window_truncated=self.window_truncated,
        )


@dataclass(frozen=True)
class History:
    root_task_id: str
    build: Callable[[GoldenStore], None]
    structural_status: str
    telemetry_status: str
    observations: tuple[TraceTelemetryObservation, ...] = field(default=())
    window_truncated: bool = False


# --- History builders: every identifier and timestamp is synthetic and fixed ---


def _root_pending(store: GoldenStore) -> None:
    _seed_root(store, "root-1")


def _root_working_claimed(store: GoldenStore) -> None:
    _seed_root(store, "root-1", status="working")
    _seed_claim(store, "root-1")


def _root_completed(store: GoldenStore) -> None:
    _seed_root(store, "root-1")
    _seed_routing(store, "root-1")
    _seed_completion(store, "root-1")


def _root_failed(store: GoldenStore) -> None:
    _seed_root(store, "root-1")
    _seed_completion(store, "root-1", terminal="failed", failure_code="EXECUTION_FAILED")


def _wave_satisfied_three_children(store: GoldenStore) -> None:
    _seed_root(store, "root-1")
    children = ("child-1", "child-2", "child-3")
    for child in children:
        _seed_child(store, "root-1", child)
    _seed_v2_delegation(store, "root-1", children)
    for child in children:
        _seed_completion(store, child)
    _resolve_wave(
        store, "root-1", "wave-1", "SATISFIED", dict.fromkeys(children, "completed")
    )


def _wave_partial_two_of_three_satisfied(store: GoldenStore) -> None:
    """PARTIAL 2-of-3 wave, SATISFIED by two completed children.

    Follows the writer-shape pattern of the assembler test
    ``test_cancelled_with_unsatisfiable_resolution_fails``: seed a v2 wave,
    reissue the accepted wave and proposal under PARTIAL, then record the
    resolution. ``_resolve_wave`` hardcodes WAIT_ALL, so it is not used.
    """
    children = ("child-1", "child-2", "child-3")
    fraction = RequiredSuccessFraction(2, 3)
    _seed_root(store, "root-1")
    for child in children:
        _seed_child(store, "root-1", child)
    _seed_v2_delegation(store, "root-1", children)
    old_accepted = store.accepted_waves[("root-1", "wave-1")]
    accepted = AcceptedDelegationWave(
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=children,
        barrier_policy="PARTIAL",
        required_success_fraction=fraction,
        deadline_derivation=_deadline_derivation(3),
        accepted_at=old_accepted.accepted_at,
    )
    store.accepted_waves[("root-1", "wave-1")] = accepted
    old = store.wave_proposals[("root-1", "prop-w1")]
    store.wave_proposals[("root-1", "prop-w1")] = DelegationWaveProposalRecord(
        parent_task_id="root-1",
        proposal_id=old.proposal_id,
        wave_id="wave-1",
        delegation_decision_id=old.delegation_decision_id,
        assignment_id=old.assignment_id,
        runtime_principal_id=old.runtime_principal_id,
        bound_agent_id=old.bound_agent_id,
        fencing_epoch=old.fencing_epoch,
        proof_digest=old.proof_digest,
        proposal_fingerprint=old.proposal_fingerprint,
        delegation_grant_id=old.delegation_grant_id,
        required_child_task_ids=children,
        barrier_policy="PARTIAL",
        required_success_fraction=fraction,
        accepted_at=old.accepted_at,
        wave_deadline=old.wave_deadline,
        child_claim_deadline=old.child_claim_deadline,
    )
    _seed_completion(store, "child-1")
    _seed_completion(store, "child-2")
    store.statuses["child-3"] = "ended / barrier_resolved"
    store.resolved_waves[("root-1", "wave-1")] = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id="wave-1",
        parent_task_id="root-1",
        required_child_task_ids=children,
        accepted_at=accepted.accepted_at,
        accepted_wave_fingerprint=accepted.semantic_fingerprint(),
        resolution="SATISFIED",
        resolved_at=TS_LATER,
        barrier_policy="PARTIAL",
        required_success_fraction=fraction,
        completed_count=2,
        terminal_count=2,
        unresolved_count=1,
        child_outcomes={
            "child-1": {
                "outcome_id": store.terminal_outcomes["child-1"].outcome_id,
                "status": "completed",
            },
            "child-2": {
                "outcome_id": store.terminal_outcomes["child-2"].outcome_id,
                "status": "completed",
            },
            "child-3": {"outcome_id": None, "status": "ended / barrier_resolved"},
        },
        residual_child_task_ids=("child-3",),
        triggering_child_task_id="child-1",
        triggering_assignment_id=None,
        triggering_fencing_epoch=None,
        wave_deadline=accepted.deadline_derivation.wave_deadline,
        deadline_policy_id=accepted.deadline_derivation.policy_id,
        deadline_policy_version=accepted.deadline_derivation.policy_version,
    )
    store.continuations[("root-1", 2)] = TaskContinuationV2(
        parent_task_id="root-1",
        wave_id="wave-1",
        required_child_task_ids=children,
        created_at=TS,
        updated_at=TS_LATER,
        continuation_version=2,
        state="released",
        wave_resolution="SATISFIED",
    )
    store.statuses["root-1"] = "resumable"


def _wave_timed_out_with_residual(store: GoldenStore) -> None:
    _seed_root(store, "root-1")
    _seed_child(store, "root-1", "child-1")
    _seed_child(store, "root-1", "child-2")
    _seed_v2_delegation(store, "root-1", ("child-1", "child-2"))
    _seed_completion(store, "child-1")
    store.statuses["child-2"] = "ended / barrier_resolved"
    _resolve_wave(
        store,
        "root-1",
        "wave-1",
        "TIMED_OUT",
        {"child-1": "completed", "child-2": "ended / barrier_resolved"},
    )


def _recovery_unresolved(store: GoldenStore) -> None:
    _seed_root(store, "root-1", status="recovery_required")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    store.statuses["root-1"] = "recovery_required"


def _recovery_resolved(store: GoldenStore) -> None:
    _seed_root(store, "root-1", status="pending")
    store.fences["root-1"] = 1
    _seed_expiry(store, "root-1")
    _seed_recovery(store, "root-1", "rec-1")


def _unicode_root(store: GoldenStore) -> None:
    _seed_root(store, "root-é-日本")


_FULL_TELEMETRY = (
    _obs(
        "root-1",
        envelope_assignment="assign-1",
        attempt=_telem(0, "cloudflare", "fallback_eligible_failure"),
        transition=_trans(0),
        order=0,
        position=(1000, 0),
        event_id="1000-0",
    ),
    _obs(
        "root-1",
        envelope_assignment="assign-1",
        attempt=_telem(1, "gemini"),
        order=1,
        position=(1000, 1),
        event_id="1000-1",
    ),
)

HISTORIES: dict[str, History] = {
    "root_pending": History("root-1", _root_pending, "in_progress", "not_recorded"),
    "root_working_claimed": History(
        "root-1", _root_working_claimed, "in_progress", "not_recorded"
    ),
    "root_completed_telemetry_aged_out": History(
        "root-1", _root_completed, "complete", "aged_out"
    ),
    "root_completed_telemetry_complete": History(
        "root-1", _root_completed, "complete", "complete", _FULL_TELEMETRY
    ),
    "root_completed_telemetry_window_truncated": History(
        "root-1", _root_completed, "complete", "partial", _FULL_TELEMETRY[:1], True
    ),
    "root_failed": History("root-1", _root_failed, "complete", "aged_out"),
    "delegation_v1_single_child_complete": History(
        "root-1", _seed_complete_v1, "complete", "aged_out"
    ),
    "wave_wait_all_satisfied_three_children": History(
        "root-1", _wave_satisfied_three_children, "complete", "aged_out"
    ),
    "wave_partial_two_of_three_satisfied_with_residual": History(
        "root-1", _wave_partial_two_of_three_satisfied, "complete", "aged_out"
    ),
    "wave_timed_out_with_residual_child": History(
        "root-1", _wave_timed_out_with_residual, "complete", "aged_out"
    ),
    "wave_cancelled": History("root-1", _seed_cancelled_wave, "complete", "not_recorded"),
    "recovery_unresolved": History(
        "root-1", _recovery_unresolved, "in_progress", "not_recorded"
    ),
    "recovery_resolved_retired_turn": History(
        "root-1", _recovery_resolved, "in_progress", "not_recorded"
    ),
    "unicode_root_id": History("root-é-日本", _unicode_root, "in_progress", "not_recorded"),
}


def _seeded_store(history: History) -> GoldenStore:
    store = GoldenStore()
    history.build(store)
    store.observations = history.observations
    store.window_truncated = history.window_truncated
    return store


async def render_canonical_bytes(history: History) -> bytes:
    store = _seeded_store(history)
    wrapper = AssembleTraceWithTelemetry(AssembleAuthoritativeTrace(store, store), store)
    projection = await wrapper.execute(history.root_task_id)
    assert isinstance(projection, TraceRootProjection)
    return projection.to_json().encode("utf-8")


async def render_http_bytes(history: History) -> bytes:
    app, _ = _make_app(store=_seeded_store(history))
    assert app.state.get_task_trace is not None
    async with _client(app) as client:
        res = await client.get(
            f"/api/tasks/{history.root_task_id}/trace", headers=_bearer(TRACE_TOKEN)
        )
    assert res.status_code == 200
    assert res.headers["content-type"] == "application/json"
    return res.content


def load_golden(name: str, kind: str) -> bytes:
    raw = (FIXTURE_DIR / f"{name}.{kind}.json").read_bytes()
    assert raw.endswith(b"\n") and not raw.endswith(b"\n\n"), name
    return raw[:-1]


NAMES = sorted(HISTORIES)


# --- Byte identity against the pinned baseline ---


@pytest.mark.parametrize("name", NAMES)
async def test_canonical_bytes_match_golden(name: str) -> None:
    assert await render_canonical_bytes(HISTORIES[name]) == load_golden(name, "canonical")


@pytest.mark.parametrize("name", NAMES)
async def test_http_body_bytes_match_golden(name: str) -> None:
    assert await render_http_bytes(HISTORIES[name]) == load_golden(name, "http")


# --- Reproducibility ---


@pytest.mark.parametrize("name", NAMES)
async def test_rendering_is_deterministic_across_fresh_stores(name: str) -> None:
    history = HISTORIES[name]
    assert await render_canonical_bytes(history) == await render_canonical_bytes(history)
    assert await render_http_bytes(history) == await render_http_bytes(history)


# --- What each pinned history means, so a wrong capture is visible ---


@pytest.mark.parametrize("name", NAMES)
def test_golden_content_is_the_intended_trace_v1_shape(name: str) -> None:
    history = HISTORIES[name]
    for kind in ("canonical", "http"):
        document = json.loads(load_golden(name, kind))
        assert set(document) == TRACE_V1_TOP_LEVEL_KEYS
        assert document["version"] == 1
        assert document["root_task_id"] == history.root_task_id
        assert document["structural_status"] == history.structural_status
        assert document["telemetry_status"] == history.telemetry_status


@pytest.mark.parametrize("name", NAMES)
def test_canonical_and_http_goldens_carry_the_same_document(name: str) -> None:
    canonical = json.loads(load_golden(name, "canonical"))
    http = json.loads(load_golden(name, "http"))
    assert canonical == http


def test_http_bytes_are_not_the_canonical_form() -> None:
    # The route serializes to_dict() through FastAPI; ordering differs from
    # the sorted canonical form. Both are pinned separately because of this.
    name = "delegation_v1_single_child_complete"
    assert load_golden(name, "http") != load_golden(name, "canonical")
    assert load_golden(name, "http").startswith(b'{"version":1,"root_task_id"')
    assert load_golden(name, "canonical").startswith(b'{"root_task_id"')


def test_non_ascii_identifier_is_pinned_unescaped() -> None:
    for kind in ("canonical", "http"):
        raw = load_golden("unicode_root_id", kind)
        assert "root-é-日本".encode() in raw
        assert b"\\u" not in raw


def test_history_coverage_matches_the_intended_states() -> None:
    assert {
        "root_pending",
        "root_completed_telemetry_complete",
        "root_completed_telemetry_window_truncated",
        "root_completed_telemetry_aged_out",
        "delegation_v1_single_child_complete",
        "wave_wait_all_satisfied_three_children",
        "wave_partial_two_of_three_satisfied_with_residual",
        "wave_timed_out_with_residual_child",
        "wave_cancelled",
        "recovery_unresolved",
        "recovery_resolved_retired_turn",
    } <= set(HISTORIES)


def test_recovery_and_retired_turn_identity_are_pinned() -> None:
    text = load_golden("recovery_resolved_retired_turn", "canonical").decode("utf-8")
    assert '"recovery_decision_id":"rec-1"' in text
    assert '"disposition":"restore_claimable"' in text
    assert '"turn_identity_status":"not_retained"' in text


def test_partial_history_is_partial_satisfied_from_seeded_authoritative_records() -> None:
    store = _seeded_store(HISTORIES["wave_partial_two_of_three_satisfied_with_residual"])
    accepted = store.accepted_waves[("root-1", "wave-1")]
    resolved = store.resolved_waves[("root-1", "wave-1")]
    assert accepted.barrier_policy == resolved.barrier_policy == "PARTIAL"
    assert (accepted.required_success_fraction.numerator,
            accepted.required_success_fraction.denominator) == (2, 3)
    assert accepted.required_success_fraction == resolved.required_success_fraction
    assert resolved.resolution == "SATISFIED"
    assert (resolved.completed_count, resolved.terminal_count) == (2, 2)
    assert resolved.residual_child_task_ids == ("child-3",)
    assert resolved.child_outcomes["child-3"]["status"] == "ended / barrier_resolved"
    assert {c: resolved.child_outcomes[c]["status"] for c in ("child-1", "child-2")} == {
        "child-1": "completed",
        "child-2": "completed",
    }
    assert store.statuses["root-1"] == "resumable"
    assert store.continuations[("root-1", 2)].wave_resolution == "SATISFIED"


def test_partial_history_v1_bytes_do_not_project_policy_or_resolution() -> None:
    # v1 cannot tell this PARTIAL/SATISFIED wave from other waves; ES-1B/ES-2
    # must keep it that way. Only child membership is visible.
    name = "wave_partial_two_of_three_satisfied_with_residual"
    for kind in ("canonical", "http"):
        text = load_golden(name, kind).decode("utf-8")
        for absent in ("PARTIAL", "SATISFIED", "required_success", "resumable", "resolution"):
            assert absent not in text
        assert '"child-3"' in text


def test_cancelled_wave_has_no_residual_or_resolution_fields() -> None:
    # v1 does not project wave resolution, policy or lifecycle status; the
    # ES-1B/ES-2 work must not make a cancelled wave look different in v1.
    text = load_golden("wave_cancelled", "canonical").decode("utf-8")
    for absent in ("resolution", "CANCELLED", "barrier_policy", "lifecycle_status"):
        assert absent not in text


# --- The comparison is byte-level, not parsed-JSON equality ---


def test_reordered_but_equal_json_would_fail_the_byte_comparison() -> None:
    golden = load_golden("delegation_v1_single_child_complete", "http")
    reordered = json.dumps(
        json.loads(golden), sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    assert json.loads(reordered) == json.loads(golden)
    assert reordered != golden


def test_whitespace_changed_json_would_fail_the_byte_comparison() -> None:
    golden = load_golden("root_pending", "canonical")
    spaced = json.dumps(json.loads(golden), sort_keys=True, ensure_ascii=False).encode()
    assert json.loads(spaced) == json.loads(golden)
    assert spaced != golden


# --- Fixture inventory and hygiene ---


def test_fixture_directory_holds_exactly_the_expected_files() -> None:
    expected = {"README.md"} | {
        f"{name}.{kind}.json" for name in HISTORIES for kind in ("canonical", "http")
    }
    assert {p.name for p in FIXTURE_DIR.iterdir()} == expected


@pytest.mark.parametrize("name", NAMES)
def test_fixture_files_are_single_line_lf_without_trailing_spaces(name: str) -> None:
    for kind in ("canonical", "http"):
        raw = (FIXTURE_DIR / f"{name}.{kind}.json").read_bytes()
        assert raw.count(b"\n") == 1 and raw.endswith(b"\n")
        assert b"\r" not in raw and not raw[:-1].endswith(b" ")
