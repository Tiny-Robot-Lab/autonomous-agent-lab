"""Focused tests for Issue #35 Increment 3 (ADR-0012): activated resumed synthesis.

Covers the dormant-to-active transition:
- deterministic synthesis unit behavior (all states, ordering, attribution,
  sources, zero-success, replay, leakage);
- ResearchProcessor v3 consumption (bundle from cache, no N+1 reads,
  fail-closed paths, fenced completion content);
- GetResumedContinuationContext activation (eligible turns return v3,
  never silent v2).

Nothing here touches Redis/Lua, lifecycle/barrier authority, tracing (#36),
or presentation (#37).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from agent_contracts import (
    CLAIM_TIMED_OUT_SAFE_SUMMARY,
    CONTINUATION_V2_STATE_RELEASED,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    ArtifactReference,
    ChildContribution,
    ContributionBundle,
    StageArtifact,
    TaskContinuationV2,
    TaskInput,
    TaskRequested,
    derive_terminal_outcome_id,
)
from research_agent.application.deterministic_synthesis import (
    ZERO_SUCCESS_STATEMENT,
    synthesize_deterministic_aggregation,
)
from research_agent.application.processor import ResearchExecutionError, ResearchProcessor

TS = "2026-11-27T10:00:00Z"
TS_RES = "2026-11-27T00:00:10Z"
PARENT_ID = "parent-3"
WAVE_ID = "wave-3"

FORBIDDEN_TOKENS = (
    "SENTINEL",
    "Bearer",
    "proof_digest",
    "fencing_epoch",
    "assignment_id",
    "continuation_version",
    "turn_id",
    "telemetry",
    "AgentEvent",
    "prompt",
    "raw exception",
)


def _outcome_id(child_id: str, status: str) -> str:
    import hashlib

    fingerprint = hashlib.sha256(f"{child_id}:{status}".encode()).hexdigest()
    return derive_terminal_outcome_id(fingerprint)


def _contrib(
    child_id: str,
    status: str,
    *,
    output: str | None = None,
    summary: str | None = None,
    sources: list[dict[str, Any]] | None = None,
) -> ChildContribution:
    kwargs: dict[str, Any] = {
        "child_task_id": child_id,
        "required_capability": "analysis",
        "status": status,
    }
    if status in ("completed", "failed", "claim_timed_out", "dispatch_failed"):
        kwargs["outcome_id"] = _outcome_id(child_id, status)
    if status == "completed":
        kwargs["result_output"] = output if output is not None else f"Findings from {child_id}."
        kwargs["sources"] = (
            sources if sources is not None else [{"uri": f"https://example.com/{child_id}"}]
        )
    elif status in ("failed", "claim_timed_out"):
        kwargs["failure_summary"] = (
            summary
            if summary is not None
            else (
                CLAIM_TIMED_OUT_SAFE_SUMMARY
                if status == "claim_timed_out"
                else "Task execution failed."
            )
        )
    return ChildContribution(**kwargs)


def _bundle(
    entries: list[ChildContribution],
    *,
    resolution: str = "SATISFIED",
    barrier_policy: str = "WAIT_ALL",
) -> ContributionBundle:
    return ContributionBundle(
        parent_task_id=PARENT_ID,
        wave_id=WAVE_ID,
        barrier_policy=barrier_policy,
        resolution=resolution,
        required_child_task_ids=tuple(c.child_task_id for c in entries),
        contributions=tuple(entries),
    )


def _continuation(child_ids: tuple[str, ...], resolution: str = "SATISFIED") -> TaskContinuationV2:
    return TaskContinuationV2(
        parent_task_id=PARENT_ID,
        wave_id=WAVE_ID,
        continuation_version=2,
        state=CONTINUATION_V2_STATE_RELEASED,
        required_child_task_ids=child_ids,
        wave_resolution=resolution,  # type: ignore[arg-type]
        artifact_references=(
            ArtifactReference(
                artifact_id="art-primary-1",
                producing_task_id=PARENT_ID,
                artifact_version=1,
            ),
        ),
        input_version=1,
        created_at=TS,
        updated_at=TS_RES,
        version=2,
    )


def _artifact(content: dict[str, Any] | None = None) -> StageArtifact:
    return StageArtifact(
        producing_task_id=PARENT_ID,
        artifact_id="art-primary-1",
        artifact_type="research_material",
        content=content or {"material": "Sealed primary evidence"},
        created_at=TS,
        producing_turn_id="turn-parent-3",
        artifact_version=1,
        payload_schema_version=1,
        sealed=True,
    )


def _task_input() -> TaskInput:
    return TaskInput(
        task_id=PARENT_ID,
        prompt="Synthesize specialist findings",
        created_at=TS,
        input_version=1,
        artifact_references=(),
        metadata={},
        version=1,
    )


class FakeBundleReader:
    """Deterministic ContinuationContextReader double with call accounting."""

    def __init__(
        self,
        *,
        task_input: TaskInput,
        continuation: TaskContinuationV2,
        stage_artifact: StageArtifact,
        bundle: ContributionBundle | None,
    ) -> None:
        self._task_input = task_input
        self._continuation = continuation
        self._stage_artifact = stage_artifact
        self._bundle = bundle
        self.calls: dict[str, int] = {
            "get_task_input": 0,
            "get_continuation": 0,
            "get_stage_artifact": 0,
            "get_terminal_outcome": 0,
            "get_canonical_result": 0,
            "get_contribution_bundle": 0,
        }

    async def get_task_input(self, task_id: str, version: int = 1) -> TaskInput | None:
        self.calls["get_task_input"] += 1
        return self._task_input

    async def get_continuation(self, task_id: str, version: int = 1) -> Any:
        self.calls["get_continuation"] += 1
        return self._continuation

    async def get_stage_artifact(
        self, producing_task_id: str, artifact_id: str, artifact_version: int = 1
    ) -> StageArtifact | None:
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


def _processor(
    reader: FakeBundleReader,
) -> tuple[ResearchProcessor, AsyncMock]:
    mock_bus = AsyncMock()
    mock_executor = AsyncMock()
    mock_client = AsyncMock()
    processor = ResearchProcessor(
        agent_id="research-test-3",
        bus=mock_bus,
        executor=mock_executor,
        completion_client=mock_client,
        context_reader=reader,
    )
    return processor, mock_client


def _task() -> TaskRequested:
    return TaskRequested(
        task_id=PARENT_ID,
        prompt="Synthesize specialist findings",
        created_at=TS,
        root_task_id=PARENT_ID,
        parent_task_id=None,
        version=2,
    )


# ---------------------------------------------------------------------------
# Deterministic synthesis unit behavior
# ---------------------------------------------------------------------------


def test_all_success_synthesis_shape() -> None:
    bundle = _bundle([_contrib("child-1", "completed"), _contrib("child-2", "completed")])
    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    assert "Primary Research Evidence:" in output
    assert "Sealed primary evidence" in output
    assert "Collaboration Outcome:" in output
    assert (
        "Authoritative wave resolution: SATISFIED across 2 analysis children "
        "(barrier_policy=WAIT_ALL, successful_contributions=2)." in output
    )
    assert output.index("child-1") < output.index("child-2")
    assert "capability=analysis" in output
    assert "status=completed" in output
    assert f"outcome={_outcome_id('child-1', 'completed')}" in output
    assert "Findings from child-1." in output
    assert "Findings from child-2." in output
    assert ZERO_SUCCESS_STATEMENT not in output
    assert sources == [
        {
            "child_task_id": "child-1",
            "capability": "analysis",
            "source": {"uri": "https://example.com/child-1"},
        },
        {
            "child_task_id": "child-2",
            "capability": "analysis",
            "source": {"uri": "https://example.com/child-2"},
        },
    ]


def test_mixed_failure_synthesis_is_honest() -> None:
    bundle = _bundle(
        [_contrib("child-1", "completed"), _contrib("child-2", "failed")],
        barrier_policy="PARTIAL",
    )
    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="1/2",
    )
    assert "required_success=1/2" in output
    assert "successful_contributions=1" in output
    assert "status=failed" in output
    assert "Task execution failed." in output
    assert len(sources) == 1
    assert sources[0]["child_task_id"] == "child-1"


def test_claim_timed_out_dispatch_failed_residual_synthesis() -> None:
    bundle = _bundle(
        [
            _contrib("child-1", "completed"),
            _contrib("child-2", "claim_timed_out"),
            _contrib("child-3", "dispatch_failed"),
            _contrib("child-4", RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED),
        ],
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
    )
    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="1/4",
    )
    assert CLAIM_TIMED_OUT_SAFE_SUMMARY in output
    assert "status=dispatch_failed" in output
    assert f"outcome={_outcome_id('child-3', 'dispatch_failed')}" in output
    assert "No child result was produced (dispatch_failed)." in output
    assert "status=ended / barrier_resolved" in output
    assert "outcome=none" in output
    assert "Closed at barrier resolution without contribution." in output
    assert len(sources) == 1


def test_unsatisfiable_zero_success_synthesis() -> None:
    bundle = _bundle(
        [_contrib("child-1", "failed"), _contrib("child-2", "failed")],
        resolution="UNSATISFIABLE",
        barrier_policy="PARTIAL",
    )
    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="2/2",
    )
    assert "Authoritative wave resolution: UNSATISFIABLE" in output
    assert "successful_contributions=0" in output
    assert ZERO_SUCCESS_STATEMENT in output
    assert output.count(ZERO_SUCCESS_STATEMENT) == 1
    assert sources == []
    assert "Findings from" not in output


def test_timed_out_zero_success_synthesis() -> None:
    bundle = _bundle(
        [
            _contrib("child-1", "claim_timed_out"),
            _contrib("child-2", RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED),
        ],
        resolution="TIMED_OUT",
    )
    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    assert "Authoritative wave resolution: TIMED_OUT" in output
    assert ZERO_SUCCESS_STATEMENT in output
    assert sources == []


def test_duplicate_sources_preserved_verbatim() -> None:
    shared = {"uri": "https://example.com/shared", "title": "Shared"}
    bundle = _bundle(
        [
            _contrib("child-1", "completed", sources=[dict(shared)]),
            _contrib("child-2", "completed", sources=[dict(shared)]),
        ]
    )
    _, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    assert len(sources) == 2
    assert sources[0] == {
        "child_task_id": "child-1",
        "capability": "analysis",
        "source": {"uri": "https://example.com/shared", "title": "Shared"},
    }
    assert sources[1]["child_task_id"] == "child-2"
    assert sources[1]["source"] == dict(shared)


def test_synthesis_replay_is_deterministic() -> None:
    bundle = _bundle(
        [
            _contrib("child-1", "completed"),
            _contrib("child-2", "failed"),
            _contrib("child-3", RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED),
        ],
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
    )
    first = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="1/3",
    )
    second = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="1/3",
    )
    assert first == second


def test_synthesis_rejects_empty_primary_evidence() -> None:
    bundle = _bundle([_contrib("child-1", "completed"), _contrib("child-2", "completed")])
    with pytest.raises(ValueError, match="primary_evidence_text"):
        synthesize_deterministic_aggregation(
            primary_evidence_text="   ",
            bundle=bundle,
            barrier_policy="WAIT_ALL",
        )


def test_synthesis_output_carries_no_identity_or_secret_material() -> None:
    bundle = _bundle(
        [_contrib("child-1", "completed"), _contrib("child-2", "failed")],
        resolution="SATISFIED",
        barrier_policy="PARTIAL",
    )
    output, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="PARTIAL",
        required_success="1/2",
    )
    assert "SENTINEL" not in output
    for token in FORBIDDEN_TOKENS:
        assert token not in output, f"leaked token {token!r} in synthesis output"
        for wrapper in sources:
            assert token not in str(wrapper), f"leaked token {token!r} in sources"


# ---------------------------------------------------------------------------
# Processor v3 consumption
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_processor_consumes_bundle_without_n_plus_one_reads() -> None:
    child_ids = ("child-1", "child-2")
    bundle = _bundle([_contrib("child-1", "completed"), _contrib("child-2", "completed")])
    reader = FakeBundleReader(
        task_input=_task_input(),
        continuation=_continuation(child_ids),
        stage_artifact=_artifact(),
        bundle=bundle,
    )
    processor, mock_client = _processor(reader)
    await processor.run_once(
        _task(),
        assignment_id="asgn-3",
        assignment_proof="proof-3",
        execution_kind="resumed_continuation",
        continuation_version=2,
    )
    assert reader.calls["get_contribution_bundle"] == 1
    assert reader.calls["get_terminal_outcome"] == 0
    assert reader.calls["get_canonical_result"] == 0
    assert reader.calls["get_task_input"] == 1
    assert reader.calls["get_continuation"] == 1
    assert reader.calls["get_stage_artifact"] == 1
    mock_client.submit_completion.assert_awaited_once()
    cmd = mock_client.submit_completion.call_args.kwargs["command"]
    assert cmd.execution_kind == "resumed_continuation"
    assert cmd.continuation_version == 2
    assert cmd.completed_result is not None
    assert cmd.completed_result.task_id == PARENT_ID
    assert "Primary Research Evidence:" in cmd.completed_result.output
    assert "Findings from child-1." in cmd.completed_result.output
    assert cmd.completed_result.sources is not None
    assert len(cmd.completed_result.sources) == 2
    assert cmd.completed_result.sources[0]["child_task_id"] == "child-1"


@pytest.mark.anyio
async def test_processor_missing_bundle_fails_closed_without_parent_result() -> None:
    child_ids = ("child-1", "child-2")
    reader = FakeBundleReader(
        task_input=_task_input(),
        continuation=_continuation(child_ids),
        stage_artifact=_artifact(),
        bundle=None,
    )
    processor, mock_client = _processor(reader)
    with pytest.raises(ResearchExecutionError):
        await processor.run_once(
            _task(),
            assignment_id="asgn-3",
            assignment_proof="proof-3",
            execution_kind="resumed_continuation",
            continuation_version=2,
        )
    mock_client.submit_completion.assert_awaited_once()
    cmd = mock_client.submit_completion.call_args.kwargs["command"]
    assert cmd.completed_result is None
    assert cmd.failure_code is not None


@pytest.mark.anyio
async def test_processor_unbound_bundle_fails_closed_without_parent_result() -> None:
    child_ids = ("child-1", "child-2")
    other = _bundle([_contrib("child-1", "completed"), _contrib("child-2", "completed")])
    object.__setattr__(other, "wave_id", "wave-other")
    reader = FakeBundleReader(
        task_input=_task_input(),
        continuation=_continuation(child_ids),
        stage_artifact=_artifact(),
        bundle=other,
    )
    processor, mock_client = _processor(reader)
    with pytest.raises(ResearchExecutionError):
        await processor.run_once(
            _task(),
            assignment_id="asgn-3",
            assignment_proof="proof-3",
            execution_kind="resumed_continuation",
            continuation_version=2,
        )
    cmd = mock_client.submit_completion.call_args.kwargs["command"]
    assert cmd.completed_result is None
    assert cmd.failure_code is not None


# ---------------------------------------------------------------------------
# Activation: eligible turns return v3, never silent v2
# ---------------------------------------------------------------------------


def _acceptance_helpers() -> dict[str, Any]:
    from tests.test_issue_34_increment_4_timeout_cancellation_recovery import (
        PEPPER,
        AcknowledgeAssignment,
        ClaimTask,
        EvaluateWaveTimeout,
        _accept_wave,
        _principal,
    )

    return {
        "PEPPER": PEPPER,
        "AcknowledgeAssignment": AcknowledgeAssignment,
        "ClaimTask": ClaimTask,
        "EvaluateWaveTimeout": EvaluateWaveTimeout,
        "accept_wave": _accept_wave,
        "principal": _principal,
    }


@pytest.mark.anyio
async def test_assembler_failure_propagates_without_silent_v2_fallback(monkeypatch: Any) -> None:
    """Assembler failure after the v2 read must propagate, never fall back to v2."""
    import orchestrator.application.use_cases as use_cases_module
    from orchestrator.application.use_cases import GetResumedContinuationContext
    from orchestrator.domain.task import CorruptAuthoritativeRecordError

    from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

    helpers = _acceptance_helpers()
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    ctx = await helpers["accept_wave"](store, parent_id="root-inc3-nofallback", max_children=2, now_dt=dt)
    parent_id = ctx["parent_id"]
    wave_id = ctx["wave_id"]
    assert ctx["response"] is not None

    rec_op = helpers["principal"]("prin-rec-op", "agent-rec-op", ("recovery_operator",))
    await helpers["EvaluateWaveTimeout"](store).execute(
        rec_op, parent_id, wave_id, now=ctx["response"].wave_deadline
    )

    res_p = helpers["principal"]("prin-res-3", "agent-res-3", ("research",))
    res_claim = await helpers["ClaimTask"](
        store, helpers["PEPPER"], clock=lambda: dt + timedelta(seconds=900)
    ).execute(
        res_p,
        parent_id,
        "req-res-3",
        "research",
        "resumed_continuation",
        expected_continuation_version=2,
    )
    await helpers["AcknowledgeAssignment"](
        store, helpers["PEPPER"], clock=lambda: dt + timedelta(seconds=901)
    ).execute(res_p, parent_id, res_claim.assignment.assignment_id, res_claim.assignment_proof)

    calls: list[dict[str, Any]] = []

    async def _failing_assembler(**kwargs: Any) -> Any:
        calls.append(kwargs)
        raise CorruptAuthoritativeRecordError("injected assembly failure")

    monkeypatch.setattr(
        use_cases_module, "assemble_bundle_carrying_context", _failing_assembler
    )
    with pytest.raises(CorruptAuthoritativeRecordError, match="injected assembly failure"):
        await GetResumedContinuationContext(
            store, helpers["PEPPER"], clock=lambda: dt + timedelta(seconds=902)
        ).execute(
            res_p, parent_id, res_claim.assignment.assignment_id, res_claim.assignment_proof
        )
    # The assembler ran after the authenticated v2 read; its error propagated
    # unwrapped, so no v2 envelope, v3 envelope, or partial context was returned.
    assert len(calls) == 1
    # No lifecycle mutation or completion was recorded for the parent turn.
    assert parent_id not in store.canonical_results
    assert parent_id not in store.terminal_outcomes


@pytest.mark.anyio
async def test_activated_turn_returns_v3_bundle_envelope() -> None:
    from orchestrator.application.use_cases import GetResumedContinuationContext

    from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

    helpers = _acceptance_helpers()
    store = InMemoryAuthoritativeTaskStore()
    dt = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
    ctx = await helpers["accept_wave"](store, parent_id="root-inc3-act", max_children=2, now_dt=dt)
    parent_id = ctx["parent_id"]
    wave_id = ctx["wave_id"]
    assert ctx["response"] is not None

    rec_op = helpers["principal"]("prin-rec-op", "agent-rec-op", ("recovery_operator",))
    await helpers["EvaluateWaveTimeout"](store).execute(
        rec_op, parent_id, wave_id, now=ctx["response"].wave_deadline
    )

    res_p = helpers["principal"]("prin-res-3", "agent-res-3", ("research",))
    res_claim = await helpers["ClaimTask"](
        store, helpers["PEPPER"], clock=lambda: dt + timedelta(seconds=900)
    ).execute(
        res_p,
        parent_id,
        "req-res-3",
        "research",
        "resumed_continuation",
        expected_continuation_version=2,
    )
    await helpers["AcknowledgeAssignment"](
        store, helpers["PEPPER"], clock=lambda: dt + timedelta(seconds=901)
    ).execute(res_p, parent_id, res_claim.assignment.assignment_id, res_claim.assignment_proof)

    activated = await GetResumedContinuationContext(
        store, helpers["PEPPER"], clock=lambda: dt + timedelta(seconds=902)
    ).execute(res_p, parent_id, res_claim.assignment.assignment_id, res_claim.assignment_proof)
    assert activated.version == 3
    assert activated.contribution_bundle is not None
    assert activated.contribution_bundle.parent_task_id == parent_id
    assert activated.contribution_bundle.wave_id == wave_id
    assert tuple(activated.contribution_bundle.required_child_task_ids) == tuple(
        activated.continuation.required_child_task_ids
    )
    assert tuple(activated.contribution_bundle.required_child_task_ids) == tuple(
        activated.resolved_wave.required_child_task_ids
    )
    assert len(activated.to_json().encode("utf-8")) <= 65536
    assert activated.child_outcome is None and activated.child_result is None


# ---------------------------------------------------------------------------
# Hardening: activation-boundary proofs (review follow-ups, no prod changes)
# ---------------------------------------------------------------------------


@pytest.mark.anyio
async def test_synthesis_exception_submits_failure_without_task_result(
    monkeypatch: Any,
) -> None:
    """A synthesis raise after bundle retrieval must yield failure-only completion."""
    import research_agent.application.processor as processor_module

    child_ids = ("child-1", "child-2")
    bundle = _bundle([_contrib("child-1", "completed"), _contrib("child-2", "completed")])
    reader = FakeBundleReader(
        task_input=_task_input(),
        continuation=_continuation(child_ids),
        stage_artifact=_artifact(),
        bundle=bundle,
    )
    mock_bus = AsyncMock()
    mock_executor = AsyncMock()
    mock_client = AsyncMock()
    processor = ResearchProcessor(
        agent_id="research-test-3",
        bus=mock_bus,
        executor=mock_executor,
        completion_client=mock_client,
        context_reader=reader,
    )

    def _failing_synthesis(**kwargs: Any) -> Any:
        raise ValueError("injected synthesis failure")

    monkeypatch.setattr(
        processor_module, "synthesize_deterministic_aggregation", _failing_synthesis
    )
    with pytest.raises(ResearchExecutionError):
        await processor.run_once(
            _task(),
            assignment_id="asgn-3",
            assignment_proof="proof-3",
            execution_kind="resumed_continuation",
            continuation_version=2,
        )
    # The bundle still came through the existing cached seam only.
    assert reader.calls["get_contribution_bundle"] == 1
    assert reader.calls["get_terminal_outcome"] == 0
    assert reader.calls["get_canonical_result"] == 0
    # Exactly one safe failure completion: failure code present, no TaskResult,
    # and the injected exception text is not carried into the completion.
    mock_client.submit_completion.assert_awaited_once()
    cmd = mock_client.submit_completion.call_args.kwargs["command"]
    assert cmd.completed_result is None
    assert cmd.failure_code == "EXECUTION_FAILED"
    assert "injected synthesis failure" not in str(cmd.failure_code)


@pytest.mark.anyio
async def test_two_task_cache_isolation(monkeypatch: Any) -> None:
    """A cached v3 bundle for task A must never leak to task B, with no HTTP."""
    import httpx
    from agent_infrastructure.orchestrator_client import OrchestratorClient
    from orchestrator.application.contribution_assembly import (
        assemble_bundle_carrying_context,
    )

    from tests.test_issue_35_increment_2_bundle_assembly import ASSIGNMENT_ID as SEED_ASSIGNMENT
    from tests.test_issue_35_increment_2_bundle_assembly import EPOCH as SEED_EPOCH
    from tests.test_issue_35_increment_2_bundle_assembly import PARENT_ID as TASK_A
    from tests.test_issue_35_increment_2_bundle_assembly import _scenario

    store, context, _ = _scenario(
        {"child-1": "completed", "child-2": "completed"},
        resolution="SATISFIED",
    )
    v3 = await assemble_bundle_carrying_context(
        task_store=store,  # type: ignore[arg-type]
        completion_store=store,  # type: ignore[arg-type]
        parent_context=context,
        assignment_id=SEED_ASSIGNMENT,
        expected_fencing_epoch=SEED_EPOCH,
    )
    client = OrchestratorClient(base_url="http://localhost:1", runtime_token="token")
    client._cached_contexts[TASK_A] = v3

    def _forbid_http(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("no HTTP request expected from cached bundle accessor")

    monkeypatch.setattr(httpx, "AsyncClient", _forbid_http)
    served = await client.get_contribution_bundle(TASK_A)
    assert served == v3.contribution_bundle
    assert served is not None
    assert served.parent_task_id == TASK_A
    assert await client.get_contribution_bundle("task-B-never-cached") is None


def test_source_wrapper_defensive_copy() -> None:
    """Mutating the input source dict must not alter the emitted wrapper."""
    original = {"uri": "https://example.com/shared", "title": "Original"}
    bundle = _bundle(
        [
            _contrib("child-1", "completed", sources=[original]),
            _contrib("child-2", "completed", sources=[original]),
        ]
    )
    _, sources = synthesize_deterministic_aggregation(
        primary_evidence_text="Sealed primary evidence",
        bundle=bundle,
        barrier_policy="WAIT_ALL",
    )
    original["title"] = "MUTATED"
    original["injected"] = "MUTATED"
    # Duplicates preserved, immutable required-wave order unchanged.
    assert [wrapper["child_task_id"] for wrapper in sources] == ["child-1", "child-2"]
    assert len(sources) == 2
    for wrapper in sources:
        assert set(wrapper.keys()) == {"child_task_id", "capability", "source"}
        assert wrapper["capability"] == "analysis"
        assert wrapper["source"] == {
            "uri": "https://example.com/shared",
            "title": "Original",
        }
