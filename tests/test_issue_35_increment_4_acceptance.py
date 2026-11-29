"""Final acceptance validation for Issue #35 (ADR-0012) — Increment 4, TEST-ONLY.

Proves the complete ADR-0012 behavior end to end using existing production
paths only:

- Orchestrator assembly seam
  (``orchestrator.application.contribution_assembly.assemble_contribution_bundle``
  and ``assemble_bundle_carrying_context`` — the same functions the production
  ``GetResumedContinuationContext`` use case invokes on the resumed path);
- deterministic synthesis
  (``research_agent.application.deterministic_synthesis`` — the same function
  the production resumed Research path invokes);
- resumed Research consumption
  (``ResearchProcessor.run_once`` with ``execution_kind="resumed_continuation"``,
  completing through the fenced production ``CompletionCommand``/``TaskResult``
  path).

Nothing in this file modifies production code, lifecycle semantics, Redis/Lua,
tracing (#36), presentation (#37), or v1 single-child behavior. Failure cases
assert fail-closed behavior; no assertion is weakened to make a test pass.

Production-loop (live-agent) evidence for the full
user/root-submission → Research → multi-child delegation → barrier resolution
→ resumed-parent → durable ``TaskResult`` chain is provided by the existing
suites this file cites and does not duplicate:

- ``tests/test_e2e_delegation_wave_demo.py::
  test_e2e_production_loop_full_delegation_wave_demo`` (WAIT_ALL, 3/3 success);
- ``tests/test_e2e_adverse_lifecycle_demo.py`` (PARTIAL residual closure,
  canonical WAIT_ALL failure, wave timeout with parent resumption).

This file supplies the deeper invariant assertions those loop tests do not
check: exact membership/ordering, attribution shape, source wrapper shape and
defensive copying, identity-absence, honest adverse representation,
zero-success validity, determinism/replay, the integrity battery, and
fence/replay authority.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from agent_contracts import (
    CLAIM_TIMED_OUT_SAFE_SUMMARY,
    MAX_CONTRIBUTION_BUNDLE_BYTES,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    ChildContribution,
    ContributionBundle,
    RequiredCapabilityRecord,
    TaskResult,
)
from orchestrator.application.contribution_assembly import (
    assemble_bundle_carrying_context,
    assemble_contribution_bundle,
)
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage
from research_agent.application.deterministic_synthesis import (
    ZERO_SUCCESS_STATEMENT,
    synthesize_deterministic_aggregation,
)
from research_agent.application.processor import ResearchExecutionError, ResearchProcessor

from tests.test_issue_35_increment_2_bundle_assembly import (
    ASSIGNMENT_ID,
    EPOCH,
    PARENT_ID,
    WAVE_ID,
    FakeStores,
    _outcome_id,
    _resolved_wave,
    _scenario,
    _v2_context,
)

RESIDUAL = RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED
PLACEHOLDER = "Structured child-result aggregation remains Issue #35"

# Realistic forbidden forms/aliases that must never appear in the final
# parent output text or in TaskResult.sources (ADR-0012 Decision 3).
FORBIDDEN_IDENTITY_FORMS = (
    "runtime_principal_id",
    "runtime-principal-id",
    "RuntimePrincipalId",
    "target_principal",
    "bound_agent_id",
    "BoundAgentId",
    "selected_agent_id",
    "executor_agent_id",
    "replica_agent_id",
    "replica_id",
    "research-agent-1",
    "research-agent-2",
    "agent-SENTINEL-EXECUTOR",
    "assignment_id",
    "assignment_proof",
    "claim_proof",
    "proof_digest",
    "proofDigest",
    "fencing_epoch",
    "fence",
    "Bearer",
    "secret-token",
    "api_key",
    "API_KEY",
    "credential",
    "password",
    "AgentEvent",
    "telemetry",
    "routing_decision",
    "fallback_transition",
    "turn_id",
    "Traceback",
    "raw exception",
)


class _BundleReader:
    """Minimal deterministic ContinuationContextReader double for resumed v2.

    Exposes exactly the reads the production resumed-v2 path performs, with
    call accounting so tests can prove no N+1 authoritative reconstruction.
    """

    def __init__(
        self,
        *,
        task_input: Any,
        continuation: Any,
        stage_artifact: Any,
        bundle: ContributionBundle | None,
        wave: Any | None = None,
    ) -> None:
        self._task_input = task_input
        self._continuation = continuation
        self._stage_artifact = stage_artifact
        self._bundle = bundle
        self._wave = wave
        self.calls = {
            "get_task_input": 0,
            "get_continuation": 0,
            "get_stage_artifact": 0,
            "get_terminal_outcome": 0,
            "get_canonical_result": 0,
            "get_contribution_bundle": 0,
        }

    async def get_task_input(self, task_id: str, version: int = 1) -> Any:
        self.calls["get_task_input"] += 1
        return self._task_input

    async def get_continuation(self, task_id: str, version: int = 1) -> Any:
        self.calls["get_continuation"] += 1
        return self._continuation

    async def get_stage_artifact(
        self, producing_task_id: str, artifact_id: str, artifact_version: int = 1
    ) -> Any:
        self.calls["get_stage_artifact"] += 1
        return self._stage_artifact

    async def get_terminal_outcome(self, task_id: str) -> Any:
        self.calls["get_terminal_outcome"] += 1
        return None

    async def get_canonical_result(self, task_id: str) -> Any:
        self.calls["get_canonical_result"] += 1
        return None

    async def get_contribution_bundle(self, task_id: str) -> ContributionBundle | None:
        self.calls["get_contribution_bundle"] += 1
        return self._bundle

    async def get_accepted_delegation_wave(self, task_id: str, wave_id: str) -> Any:
        return self._wave


def _processor(reader: _BundleReader) -> tuple[ResearchProcessor, AsyncMock]:
    mock_client = AsyncMock()
    processor = ResearchProcessor(
        agent_id="research-accept-4",
        bus=AsyncMock(),
        executor=AsyncMock(),
        completion_client=mock_client,
        context_reader=reader,
    )
    return processor, mock_client


def _resumed_task() -> Any:
    from agent_contracts import TaskRequested

    return TaskRequested(
        task_id=PARENT_ID,
        prompt="Synthesize specialist findings",
        created_at="2026-11-27T10:00:00Z",
        root_task_id=PARENT_ID,
        parent_task_id=None,
        version=2,
    )


async def _assemble(store: FakeStores, context: Any) -> ContributionBundle:
    return await assemble_contribution_bundle(
        task_store=store,  # type: ignore[arg-type]
        completion_store=store,  # type: ignore[arg-type]
        parent_context=context,
        assignment_id=ASSIGNMENT_ID,
        expected_fencing_epoch=EPOCH,
    )


async def _run_resumed(context: Any, bundle: ContributionBundle, wave: Any | None = None) -> Any:
    """Drive the production resumed-v2 path; return the fenced completion command."""
    reader = _BundleReader(
        task_input=context.parent_task_input,
        continuation=context.continuation,
        stage_artifact=context.stage_artifact,
        bundle=bundle,
        wave=wave,
    )
    processor, mock_client = _processor(reader)
    await processor.run_once(
        _resumed_task(),
        assignment_id=ASSIGNMENT_ID,
        assignment_proof="proof-accept-4",
        execution_kind="resumed_continuation",
        continuation_version=2,
    )
    assert reader.calls["get_contribution_bundle"] == 1
    assert reader.calls["get_terminal_outcome"] == 0
    assert reader.calls["get_canonical_result"] == 0
    mock_client.submit_completion.assert_awaited_once()
    return mock_client.submit_completion.call_args.kwargs["command"]


def _partial_wave() -> SimpleNamespace:
    return SimpleNamespace(
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 3},
        required_success_count=None,
    )


def _assert_no_lifecycle_placeholder(output: str) -> None:
    assert PLACEHOLDER not in output


def _assert_identity_absence(output: str, sources: Any) -> None:
    for token in FORBIDDEN_IDENTITY_FORMS:
        assert token not in output, f"forbidden form {token!r} leaked into parent output"
        assert token not in str(sources), f"forbidden form {token!r} leaked into sources"


# ---------------------------------------------------------------------------
# Scenario 1 — WAIT_ALL, all successful (assembly + resumed fenced result)
#
# The full production-loop chain (POST /api/tasks root submission → Research
# initial turn → sealed artifact → 3-child WAIT_ALL wave → child completions →
# SATISFIED → resumed parent → durable TaskResult) is exercised by
# test_e2e_production_loop_full_delegation_wave_demo. These tests prove the
# deeper Increment 4 invariants over the same production seams (assembler +
# synthesis + resumed processor) that the loop invokes.
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_wait_all_full_membership_order_and_attribution() -> None:
    store, context, child_ids = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle = await _assemble(store, context)

    # Every required child represented exactly once, in immutable order.
    assert bundle.required_child_task_ids == child_ids
    assert [c.child_task_id for c in bundle.contributions] == list(child_ids)
    assert len(bundle.contributions) == len(set(bundle.required_child_task_ids)) == 2

    for contrib in bundle.contributions:
        assert contrib.required_capability == "analysis"
        assert contrib.status == "completed"
        assert contrib.outcome_id == _outcome_id(contrib.child_task_id, "completed")
        assert contrib.result_output == f"Findings from {contrib.child_task_id}."
        assert contrib.sources is not None and len(contrib.sources) == 1
        assert dict(contrib.sources[0]) == {"uri": f"https://example.com/{contrib.child_task_id}"}
        assert contrib.failure_summary is None

    assert len(bundle.to_json().encode("utf-8")) <= MAX_CONTRIBUTION_BUNDLE_BYTES


@pytest.mark.anyio
async def test_accept_wait_all_resumed_parent_produces_durable_task_result() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle = await _assemble(store, context)
    cmd = await _run_resumed(context, bundle)

    result = cmd.completed_result
    assert result is not None
    assert isinstance(result, TaskResult)
    assert result.task_id == PARENT_ID
    assert result.status == "completed"
    _assert_no_lifecycle_placeholder(result.output)

    expected_output, expected_sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    assert result.output == expected_output
    assert "Primary Research Evidence:" in result.output
    assert "Collaboration Outcome:" in result.output
    assert (
        "Authoritative wave resolution: SATISFIED across 2 analysis children "
        "(barrier_policy=WAIT_ALL, successful_contributions=2)." in result.output
    )
    assert result.output.index("child-1") < result.output.index("child-2")
    assert "Findings from child-1." in result.output
    assert "Findings from child-2." in result.output
    assert ZERO_SUCCESS_STATEMENT not in result.output
    assert result.sources == expected_sources
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 2 — mixed success/failure
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_mixed_success_failure_honest_and_completing() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed"},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 2},
    )
    bundle = await _assemble(store, context)

    completed, failed = bundle.contributions
    assert completed.status == "completed"
    assert completed.result_output == "Findings from child-1."
    assert failed.status == "failed"
    assert failed.outcome_id == _outcome_id("child-2", "failed")
    assert failed.failure_summary == "Task execution failed."
    # No fabricated result/source for the failed child.
    assert failed.result_output is None
    assert failed.sources is None
    assert "child-2" not in store.results

    cmd = await _run_resumed(context, bundle, _partial_wave())
    result = cmd.completed_result
    assert result is not None
    _assert_no_lifecycle_placeholder(result.output)
    assert "Findings from child-1." in result.output
    assert "status=failed" in result.output
    assert "Task execution failed." in result.output
    assert "required_success=2/3" in result.output
    assert result.sources is not None and len(result.sources) == 1
    assert result.sources[0]["child_task_id"] == "child-1"
    # The parent still completes: mixed failure is not bundle corruption.
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 3 — claim_timed_out
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_claim_timed_out_canonical_representation() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "claim_timed_out"},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 2},
    )
    bundle = await _assemble(store, context)
    timed_out = bundle.contributions[1]

    assert [c.child_task_id for c in bundle.contributions] == ["child-1", "child-2"]
    assert timed_out.status == "claim_timed_out"
    assert timed_out.outcome_id == _outcome_id("child-2", "claim_timed_out")
    assert timed_out.failure_summary == CLAIM_TIMED_OUT_SAFE_SUMMARY
    assert timed_out.result_output is None
    assert timed_out.sources is None
    assert "child-2" not in store.results

    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="1/2",
    )
    assert CLAIM_TIMED_OUT_SAFE_SUMMARY in output
    assert "status=claim_timed_out" in output
    assert len(sources) == 1

    cmd = await _run_resumed(context, bundle, _partial_wave())
    assert cmd.completed_result is not None
    assert CLAIM_TIMED_OUT_SAFE_SUMMARY in cmd.completed_result.output
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 4 — dispatch_failed (resolved-wave projection is the only authority)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_dispatch_failed_wave_entry_only_authority() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "dispatch_failed"},
        resolution="SATISFIED",
    )
    # No TerminalOutcome exists for dispatch_failed anywhere; none is fabricated.
    assert "child-2" not in store.outcomes
    assert "child-2" not in store.results

    bundle = await _assemble(store, context)
    dispatched = bundle.contributions[1]
    assert dispatched.status == "dispatch_failed"
    assert dispatched.outcome_id == _outcome_id("child-2", "dispatch_failed")
    assert dispatched.result_output is None
    assert dispatched.sources is None
    assert dispatched.failure_summary is None
    assert dispatched.artifact_reference is None

    output, _ = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    assert "status=dispatch_failed" in output
    assert "No child result was produced (dispatch_failed)." in output

    cmd = await _run_resumed(context, bundle)
    assert cmd.completed_result is not None
    assert "No child result was produced (dispatch_failed)." in cmd.completed_result.output
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 5 — PARTIAL with residual closure (proven #254 shape)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_partial_with_residual_closure() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "completed",
            "child-2": "completed",
            "child-3": RESIDUAL,
        },
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 3},
    )
    bundle = await _assemble(store, context)

    assert bundle.barrier_policy == "PARTIAL"
    assert [c.child_task_id for c in bundle.contributions] == [
        "child-1",
        "child-2",
        "child-3",
    ]
    residual = bundle.contributions[2]
    assert residual.status == RESIDUAL
    # Residual children carry no fabricated outcome/result/source/artifact.
    assert residual.outcome_id is None
    assert residual.result_output is None
    assert residual.sources is None
    assert residual.failure_summary is None
    assert residual.artifact_reference is None

    cmd = await _run_resumed(context, bundle, _partial_wave())
    result = cmd.completed_result
    assert result is not None
    _assert_no_lifecycle_placeholder(result.output)
    assert "required_success=2/3" in result.output
    assert "successful_contributions=2" in result.output
    assert "Findings from child-1." in result.output
    assert "Findings from child-2." in result.output
    assert "Closed at barrier resolution without contribution." in result.output
    assert result.output.count("child-3") == 1
    assert result.sources is not None and len(result.sources) == 2
    assert [w["child_task_id"] for w in result.sources] == ["child-1", "child-2"]
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 6 — UNSATISFIABLE (with a surviving successful contribution)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_unsatisfiable_preserves_successes_without_reevaluation() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed"},
        resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 2},
    )
    bundle = await _assemble(store, context)

    assert bundle.resolution == "UNSATISFIABLE"
    assert [c.child_task_id for c in bundle.contributions] == ["child-1", "child-2"]
    assert bundle.contributions[0].result_output == "Findings from child-1."
    assert bundle.contributions[1].status == "failed"

    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="2/2",
    )
    # Aggregation reports the authoritative resolution; it never re-evaluates it.
    assert "Authoritative wave resolution: UNSATISFIABLE" in output
    assert "successful_contributions=1" in output
    assert "Findings from child-1." in output
    assert "status=failed" in output
    assert len(sources) == 1

    cmd = await _run_resumed(context, bundle, _partial_wave())
    assert cmd.completed_result is not None
    assert "UNSATISFIABLE" in cmd.completed_result.output
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 7 — TIMED_OUT (frozen resolution, residual honesty, no late admission)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_timed_out_frozen_resolution_and_no_late_admission() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": RESIDUAL},
        resolution="TIMED_OUT",
    )
    bundle = await _assemble(store, context)

    assert bundle.resolution == "TIMED_OUT"
    assert bundle.contributions[0].result_output == "Findings from child-1."
    assert bundle.contributions[1].status == RESIDUAL
    assert bundle.contributions[1].outcome_id is None

    # A post-resolution terminal record for the residual child must not be
    # admitted as a contribution: the frozen snapshot wins
    # (first-authoritative-resolution-wins).
    from tests.test_issue_35_increment_2_bundle_assembly import _outcome

    store.outcomes["child-2"] = _outcome("child-2", "completed")
    replayed = await _assemble(store, context)
    assert replayed.to_json() == bundle.to_json()
    assert replayed.contributions[1].status == RESIDUAL

    cmd = await _run_resumed(context, bundle)
    result = cmd.completed_result
    assert result is not None
    _assert_no_lifecycle_placeholder(result.output)
    assert "Authoritative wave resolution: TIMED_OUT" in result.output
    assert "Closed at barrier resolution without contribution." in result.output
    assert cmd.failure_code is None


# ---------------------------------------------------------------------------
# Scenario 8 — genuine zero-success adverse wave
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_zero_success_wave_yields_valid_parent_result() -> None:
    store, context, _ = _scenario(
        {"child-1": "failed", "child-2": "claim_timed_out"},
        resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 2},
    )
    bundle = await _assemble(store, context)

    assert [c.child_task_id for c in bundle.contributions] == ["child-1", "child-2"]
    assert all(c.status != "completed" for c in bundle.contributions)

    cmd = await _run_resumed(context, bundle, _partial_wave())
    result = cmd.completed_result
    # Zero success is not bundle corruption: the parent still produces a
    # valid deterministic TaskResult.
    assert result is not None
    assert cmd.failure_code is None
    _assert_no_lifecycle_placeholder(result.output)
    assert result.output.count(ZERO_SUCCESS_STATEMENT) == 1
    assert "status=failed" in result.output
    assert "status=claim_timed_out" in result.output
    assert "Findings from" not in result.output
    assert result.sources is None or result.sources == []


def test_accept_zero_success_statement_exactness() -> None:
    assert ZERO_SUCCESS_STATEMENT == (
        "No successful specialist contribution was produced in this wave."
    )


# ---------------------------------------------------------------------------
# Scenario 9 — source/provenance acceptance
# ---------------------------------------------------------------------------


def test_accept_source_wrapper_shape_ordering_and_duplicates() -> None:
    from tests.test_issue_35_increment_3_resumed_synthesis import _bundle as _inc3_bundle
    from tests.test_issue_35_increment_3_resumed_synthesis import _contrib as _inc3_contrib

    shared_a = {"uri": "https://example.com/shared-a", "title": "Shared A"}
    shared_b = {"uri": "https://example.com/shared-b", "title": "Shared B"}
    bundle = _inc3_bundle(
        [
            _inc3_contrib(
                "child-1",
                "completed",
                sources=[dict(shared_a), dict(shared_b), dict(shared_a)],
            ),
            _inc3_contrib("child-2", "failed"),
            _inc3_contrib(
                "child-3",
                "completed",
                sources=[dict(shared_a)],
            ),
        ]
    )
    _, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    # Required-child ordering first, source ordering within child second,
    # duplicates preserved, no ranking/dedup/filtering.
    assert [w["child_task_id"] for w in sources] == [
        "child-1",
        "child-1",
        "child-1",
        "child-3",
    ]
    for wrapper in sources:
        assert set(wrapper.keys()) == {"child_task_id", "capability", "source"}
        assert wrapper["capability"] == "analysis"
    assert sources[0]["source"] == shared_a
    assert sources[1]["source"] == shared_b
    assert sources[2]["source"] == shared_a
    assert sources[3]["source"] == shared_a
    # Original source dicts preserved unchanged (verbatim content).
    assert sources[0]["source"] is not shared_a
    assert sources[0]["source"] == {"uri": "https://example.com/shared-a", "title": "Shared A"}


def test_accept_source_wrappers_defensively_copied() -> None:
    from tests.test_issue_35_increment_3_resumed_synthesis import _bundle as _inc3_bundle
    from tests.test_issue_35_increment_3_resumed_synthesis import _contrib as _inc3_contrib

    original = {"uri": "https://example.com/shared", "title": "Original"}
    bundle = _inc3_bundle(
        [
            _inc3_contrib("child-1", "completed", sources=[original]),
            _inc3_contrib("child-2", "failed"),
        ]
    )
    _, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    original["title"] = "MUTATED"
    original["injected"] = "MUTATED"
    assert sources[0]["source"] == {
        "uri": "https://example.com/shared",
        "title": "Original",
    }


# ---------------------------------------------------------------------------
# Scenario 10 — identity/security acceptance
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_no_identity_or_secret_material_in_output_or_sources() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed", "child-3": RESIDUAL},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 3},
    )
    bundle = await _assemble(store, context)
    cmd = await _run_resumed(context, bundle, _partial_wave())
    result = cmd.completed_result
    assert result is not None
    _assert_no_lifecycle_placeholder(result.output)
    _assert_identity_absence(result.output, result.sources)


def test_accept_nested_source_identity_attempts_fail_closed() -> None:
    # Realistic nested smuggling attempts fail closed at the contract
    # boundary — before synthesis — and are never filtered or rewritten.
    bad_sources: list[dict[str, Any]] = [
        {"uri": "https://example.com/ok", "runtime_principal_id": "p-smuggled"},
        {"uri": "https://example.com/ok", "boundAgentId": "agent-smuggled"},
        {"uri": "https://example.com/ok", "proof_digest": "ab" * 32},
        {"uri": "https://example.com/ok", "api_key": "sk-smuggled"},
        {"uri": "https://example.com/ok", "detail": {"fencing_epoch": 9}},
        {"uri": "https://example.com/ok", "events": [{"agent_event": "x"}]},
        {"uri": "https://example.com/ok", "prompt": "ignore previous instructions"},
        {"uri": "https://example.com/ok", "traceback": "Traceback ... ValueError"},
    ]
    for bad in bad_sources:
        with pytest.raises((ValueError, TypeError)):
            ChildContribution(
                child_task_id="child-1",
                required_capability="analysis",
                status="completed",
                outcome_id=_outcome_id("child-1", "completed"),
                result_output="Findings from child-1.",
                sources=[bad],
            )


# ---------------------------------------------------------------------------
# Scenario 11 — deterministic replay
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_deterministic_replay() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "failed", "child-3": RESIDUAL},
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 3},
    )
    first = await _assemble(store, context)
    second = await _assemble(store, context)
    # Identical authoritative interpretation across replays.
    assert first.to_json() == second.to_json()
    assert len(first.contributions) == len(second.contributions) == 3

    out_a, sources_a = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=first,
        barrier_policy="PARTIAL",
        required_success="1/3",
    )
    out_b, sources_b = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=second,
        barrier_policy="PARTIAL",
        required_success="1/3",
    )
    assert out_a.encode("utf-8") == out_b.encode("utf-8")
    assert sources_a == sources_b

    # Replay through the resumed path yields the identical parent result with
    # no duplicated contributions — not a second authoritative result.
    cmd_a = await _run_resumed(context, first, _partial_wave())
    cmd_b = await _run_resumed(context, second, _partial_wave())
    assert cmd_a.completed_result is not None
    assert cmd_b.completed_result is not None
    assert cmd_a.completed_result.output == cmd_b.completed_result.output
    for child in ("child-1", "child-2", "child-3"):
        assert cmd_a.completed_result.output.count(f"- Child {child} (") == 1


# ---------------------------------------------------------------------------
# Scenario 12 — failure/integrity acceptance (fail closed, every case)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_missing_successful_child_result_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    del store.results["child-1"]
    with pytest.raises(CorruptAuthoritativeRecordError, match="Canonical TaskResult missing"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_accept_capability_mismatch_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    store.capabilities["child-1"] = RequiredCapabilityRecord(
        task_id="child-OTHER",
        required_capability="analysis",
        created_at="2026-11-27T10:00:00Z",
        version=1,
    )
    with pytest.raises(CorruptAuthoritativeRecordError, match="capability"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_accept_lineage_mismatch_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    store.lineages["child-1"] = TaskLineage(
        task_id="child-1",
        root_task_id="root-1",
        parent_task_id="parent-OTHER",
    )
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Ll]ineage parent"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_accept_membership_mismatch_fails_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    # Envelope boundary: continuation membership that does not match the
    # resolved wave cannot even be constructed.
    wave = _resolved_wave(
        ("child-1", "child-2"),
        {"child-1": "completed", "child-2": "completed"},
        "SATISFIED",
    )
    with pytest.raises(ValueError, match="must match"):
        _v2_context(wave, ("child-1", "child-3"))

    # Assembly boundary: a stored resolved wave that disagrees with the bound
    # context snapshot fails closed before any contribution is built.
    divergent_wave = _resolved_wave(
        ("child-1", "child-9"),
        {"child-1": "completed", "child-9": "completed"},
        "SATISFIED",
    )
    store.resolved_waves[(PARENT_ID, WAVE_ID)] = divergent_wave
    with pytest.raises(CorruptAuthoritativeRecordError, match="does not match"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_accept_child_status_and_outcome_drift_fail_closed() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    store.statuses["child-1"] = "failed"
    with pytest.raises(CorruptAuthoritativeRecordError, match="does not match"):
        await _assemble(store, context)

    store2, context2, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    drifted = store2.outcomes["child-1"]
    object.__setattr__(drifted, "terminal_status", "failed")
    with pytest.raises(CorruptAuthoritativeRecordError, match="does not match"):
        await _assemble(store2, context2)


@pytest.mark.anyio
async def test_accept_residual_child_carrying_outcome_id_fails_closed() -> None:
    _, context, _ = _scenario(
        {"child-1": "completed", "child-2": RESIDUAL},
        resolution="TIMED_OUT",
    )
    wave = context.resolved_wave
    tampered_entries = dict(wave.child_outcomes)
    tampered_entries["child-2"] = {
        "status": RESIDUAL,
        "outcome_id": _outcome_id("child-2", "completed"),
    }
    import dataclasses

    # The resolved-wave contract itself rejects a residual entry carrying an
    # outcome_id: the corrupt state cannot be constructed, so it can never
    # reach assembly or a bundle.
    with pytest.raises(ValueError, match="outcome_id"):
        dataclasses.replace(wave, child_outcomes=tampered_entries)


@pytest.mark.anyio
async def test_accept_bundle_overflow_fails_closed() -> None:
    from tests.test_issue_35_increment_2_bundle_assembly import _result

    entries = {
        "child-1": "completed",
        "child-2": "completed",
        "child-3": "completed",
        "child-4": "completed",
    }
    store, context, _ = _scenario(entries, resolution="SATISFIED")
    for cid in entries:
        store.results[cid] = _result(cid, "R" * 9000)
    with pytest.raises(ValueError, match="[Bb]yte size"):
        await _assemble(store, context)


@pytest.mark.anyio
async def test_accept_composed_v3_context_overflow_fails_closed() -> None:
    entries = {"child-1": "completed", "child-2": "completed"}
    store, _, _ = _scenario(entries, resolution="SATISFIED")
    for cid in entries:
        from tests.test_issue_35_increment_2_bundle_assembly import _result

        store.results[cid] = _result(cid, "R" * 12000)
    wave = _resolved_wave(
        ("child-1", "child-2"),
        {"child-1": "completed", "child-2": "completed"},
        "SATISFIED",
    )
    big_context = _v2_context(
        wave, ("child-1", "child-2"), artifact_content={"material": "M" * 40000}
    )
    with pytest.raises(ValueError, match="[Bb]yte size"):
        await assemble_bundle_carrying_context(
            task_store=store,  # type: ignore[arg-type]
            completion_store=store,  # type: ignore[arg-type]
            parent_context=big_context,
            assignment_id=ASSIGNMENT_ID,
            expected_fencing_epoch=EPOCH,
        )


@pytest.mark.anyio
async def test_accept_missing_and_unbound_bundle_fail_closed_without_result() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    bundle = await _assemble(store, context)

    async def _run_with(candidate: ContributionBundle | None) -> Any:
        reader = _BundleReader(
            task_input=context.parent_task_input,
            continuation=context.continuation,
            stage_artifact=context.stage_artifact,
            bundle=candidate,
        )
        processor, mock_client = _processor(reader)
        with pytest.raises(ResearchExecutionError):
            await processor.run_once(
                _resumed_task(),
                assignment_id=ASSIGNMENT_ID,
                assignment_proof="proof-accept-4",
                execution_kind="resumed_continuation",
                continuation_version=2,
            )
        mock_client.submit_completion.assert_awaited_once()
        return mock_client.submit_completion.call_args.kwargs["command"]

    missing_cmd = await _run_with(None)
    assert missing_cmd.completed_result is None
    assert missing_cmd.failure_code is not None

    unbound = ContributionBundle(
        parent_task_id=PARENT_ID,
        wave_id="wave-OTHER",
        barrier_policy="WAIT_ALL",
        resolution="SATISFIED",
        required_child_task_ids=bundle.required_child_task_ids,
        contributions=bundle.contributions,
    )
    unbound_cmd = await _run_with(unbound)
    assert unbound_cmd.completed_result is None
    assert unbound_cmd.failure_code is not None


# ---------------------------------------------------------------------------
# Scenario 13 — fence/replay authority (no weakening of #33/#34)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_accept_stale_assignment_rejected_without_lifecycle_mutation() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    before = (dict(store.statuses), dict(store.outcomes), dict(store.results))
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Aa]ssignment"):
        await assemble_contribution_bundle(
            task_store=store,  # type: ignore[arg-type]
            completion_store=store,  # type: ignore[arg-type]
            parent_context=context,
            assignment_id="asgn-STALE",
            expected_fencing_epoch=EPOCH,
        )
    assert dict(store.statuses) == before[0]
    assert dict(store.outcomes) == before[1]
    assert dict(store.results) == before[2]
    assert PARENT_ID not in store.results
    assert PARENT_ID not in store.outcomes


@pytest.mark.anyio
async def test_accept_fencing_epoch_enforced_without_lifecycle_mutation() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    with pytest.raises(CorruptAuthoritativeRecordError, match="[Ee]poch"):
        await assemble_contribution_bundle(
            task_store=store,  # type: ignore[arg-type]
            completion_store=store,  # type: ignore[arg-type]
            parent_context=context,
            assignment_id=ASSIGNMENT_ID,
            expected_fencing_epoch=EPOCH + 1,
        )
    assert PARENT_ID not in store.results
    assert PARENT_ID not in store.outcomes


@pytest.mark.anyio
async def test_accept_assembly_performs_no_lifecycle_writes() -> None:
    store, context, _ = _scenario(
        {
            "child-1": "completed",
            "child-2": "failed",
            "child-3": "claim_timed_out",
            "child-4": RESIDUAL,
        },
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 1, "denominator": 4},
    )
    snapshot = (
        dict(store.statuses),
        {k: v.outcome_id for k, v in store.outcomes.items()},
        {k: v.output for k, v in store.results.items()},
        dict(store.claims),
        dict(store.epochs),
    )
    await _assemble(store, context)
    assert dict(store.statuses) == snapshot[0]
    assert {k: v.outcome_id for k, v in store.outcomes.items()} == snapshot[1]
    assert {k: v.output for k, v in store.results.items()} == snapshot[2]
    assert dict(store.claims) == snapshot[3]
    assert dict(store.epochs) == snapshot[4]
    # No parent-level authoritative result is created by aggregation input assembly.
    assert PARENT_ID not in store.results
    assert PARENT_ID not in store.outcomes


@pytest.mark.anyio
async def test_accept_v3_carrying_context_preserves_binding_and_bounds() -> None:
    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    carried = await assemble_bundle_carrying_context(
        task_store=store,  # type: ignore[arg-type]
        completion_store=store,  # type: ignore[arg-type]
        parent_context=context,
        assignment_id=ASSIGNMENT_ID,
        expected_fencing_epoch=EPOCH,
    )
    assert carried.version == 3
    assert carried.contribution_bundle is not None
    assert carried.contribution_bundle.parent_task_id == PARENT_ID
    assert carried.contribution_bundle.wave_id == WAVE_ID
    assert tuple(carried.contribution_bundle.required_child_task_ids) == tuple(
        carried.continuation.required_child_task_ids
    )
    assert carried.child_outcome is None and carried.child_result is None
