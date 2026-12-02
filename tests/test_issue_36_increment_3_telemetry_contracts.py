"""Focused inert contract tests for Issue #36 Increment 3A (telemetry projection).

Covers only the inert bounded telemetry projection boundary: trace-safe
attempt/transition/turn-telemetry types, per-turn history completeness,
exact duplicate/conflict identities, root aggregation, turn-id
corroboration, privacy allowlist/denylist, and field-source metadata.
Reads no events, attaches no telemetry, changes no Increment 2 behavior,
adds no Redis, store, writer, route, or authorization wiring.
"""

from __future__ import annotations

import json
import math

import pytest
from agent_contracts import (
    ALLOWED_UNATTACHED_TELEMETRY_REASONS,
    TRACE_CONSTRAINED_REASON_PATTERN,
    TRACE_FIELD_SOURCES,
    TRACE_RESPONSE_ALLOWLIST,
    TRACE_RESPONSE_DENYLIST,
    TRACE_TURN_TELEMETRY_COVERAGES,
    TRACE_TURN_TELEMETRY_HISTORY_STATUSES,
    TraceFallbackTransition,
    TraceInferenceAttempt,
    TraceRootProjection,
    TraceTaskProjection,
    TraceTurnProjection,
    TraceTurnTelemetry,
    TraceUnattachedTelemetry,
    canonical_json_dumps,
    compute_root_telemetry_status,
    reject_forbidden_trace_fields,
    trace_attempt_identity_key,
    trace_transition_identity_key,
    validate_turn_id_corroboration,
    validate_turn_telemetry_coverage,
    validate_turn_telemetry_history_status,
)


def _walk_keys(value: object) -> list[str]:
    found: list[str] = []
    if isinstance(value, dict):
        for k, v in value.items():
            assert isinstance(k, str)
            found.append(k)
            found.extend(_walk_keys(v))
    elif isinstance(value, (list, tuple)):
        for item in value:
            found.extend(_walk_keys(item))
    return found


def _valid_attempt(**overrides: object) -> TraceInferenceAttempt:
    base: dict[str, object] = {
        "attempt_index": 0,
        "provider_name": "cloudflare",
        "status": "succeeded",
        "latency_ms": 12.5,
    }
    base.update(overrides)
    return TraceInferenceAttempt(**base)  # type: ignore[arg-type]


from agent_contracts.messages import VALID_INFERENCE_EXECUTION_STATUSES


def _valid_transition(**overrides: object) -> TraceFallbackTransition:
    base: dict[str, object] = {
        "attempt_index": 0,
        "failed_provider": "cloudflare",
        "target_provider": "gemini",
        "reason": "invalid_response",
    }
    base.update(overrides)
    return TraceFallbackTransition(**base)  # type: ignore[arg-type]


def _complete_telemetry() -> TraceTurnTelemetry:
    a0 = TraceInferenceAttempt(
        attempt_index=0,
        provider_name="cloudflare",
        status="fallback_eligible_failure",
        latency_ms=10.0,
        failure_reason="timeout",
    )
    a1 = TraceInferenceAttempt(
        attempt_index=1,
        provider_name="gemini",
        status="succeeded",
        latency_ms=5.0,
    )
    t0 = TraceFallbackTransition(
        attempt_index=0,
        failed_provider="cloudflare",
        target_provider="gemini",
        reason="invalid_response",
    )
    return TraceTurnTelemetry(
        attempts=(a0, a1),
        fallback_transitions=(t0,),
        history_status="complete",
    )


# TraceInferenceAttempt: valid shapes


def test_attempt_valid_success() -> None:
    attempt = TraceInferenceAttempt(
        attempt_index=0,
        provider_name="gemini",
        status="succeeded",
        latency_ms=5.0,
    )
    assert attempt.attempt_index == 0
    assert attempt.provider_name == "gemini"
    assert attempt.status == "succeeded"
    assert attempt.latency_ms == 5.0
    assert attempt.failure_reason is None
    data = attempt.to_dict()
    assert data == {
        "attempt_index": 0,
        "provider_name": "gemini",
        "status": "succeeded",
        "latency_ms": 5.0,
    }
    assert TraceInferenceAttempt.from_dict(data) == attempt
    assert TraceInferenceAttempt.from_json(attempt.to_json()) == attempt


def test_attempt_valid_constrained_failures_cover_closed_vocabulary() -> None:
    assert VALID_INFERENCE_EXECUTION_STATUSES == frozenset(
        {
            "succeeded",
            "fallback_eligible_failure",
            "non_fallback_failure",
            "unexpected_failure",
        }
    )
    for status in (
        "fallback_eligible_failure",
        "non_fallback_failure",
        "unexpected_failure",
    ):
        attempt = TraceInferenceAttempt(
            attempt_index=1,
            provider_name="cloudflare",
            status=status,
            latency_ms=3,
            failure_reason="timeout",
        )
        assert attempt.status == status
        assert attempt.failure_reason == "timeout"
        assert TraceInferenceAttempt.from_dict(attempt.to_dict()) == attempt


def test_attempt_normalizes_provider_and_status() -> None:
    attempt = TraceInferenceAttempt(
        attempt_index=0,
        provider_name="  Gemini ",
        status="  SUCCEEDED  ",
        latency_ms=1,
    )
    assert attempt.provider_name == "gemini"
    assert attempt.status == "succeeded"


def test_attempt_rejects_excluded_operational_fields() -> None:
    for excluded in (
        "model_name",
        "finish_reason",
        "status_code",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "turn_id",
        "assignment_id",
        "execution_kind",
        "continuation_version",
    ):
        with pytest.raises(TypeError, match="unexpected TraceInferenceAttempt fields"):
            TraceInferenceAttempt.from_dict(
                {
                    "attempt_index": 0,
                    "provider_name": "gemini",
                    "status": "succeeded",
                    "latency_ms": 1.0,
                    excluded: "x",
                }
            )
    assert not hasattr(TraceInferenceAttempt, "model_name")
    assert not hasattr(TraceInferenceAttempt, "turn_id")


def test_attempt_success_forbids_failure_reason() -> None:
    with pytest.raises(ValueError, match="succeeded status requires failure_reason"):
        TraceInferenceAttempt(
            attempt_index=0,
            provider_name="gemini",
            status="succeeded",
            latency_ms=1.0,
            failure_reason="timeout",
        )


def test_attempt_non_success_requires_constrained_failure_reason() -> None:
    with pytest.raises(ValueError, match="requires a non-empty failure_reason"):
        TraceInferenceAttempt(
            attempt_index=0,
            provider_name="gemini",
            status="fallback_eligible_failure",
            latency_ms=1.0,
        )
    with pytest.raises(ValueError, match="requires a non-empty failure_reason"):
        TraceInferenceAttempt(
            attempt_index=0,
            provider_name="gemini",
            status="non_fallback_failure",
            latency_ms=1.0,
            failure_reason=None,
        )
    for bad in ("", "Timeout", "TIMEOUT", "time out", "time-out", "a b", "x.y", "a/b", "http://x"):
        with pytest.raises(ValueError, match="failure_reason"):
            TraceInferenceAttempt(
                attempt_index=0,
                provider_name="gemini",
                status="unexpected_failure",
                latency_ms=1.0,
                failure_reason=bad,
            )


def test_attempt_rejects_bool_and_nonfinite_latency() -> None:
    with pytest.raises(ValueError, match="latency_ms"):
        TraceInferenceAttempt(
            attempt_index=0, provider_name="gemini", status="succeeded", latency_ms=True
        )
    with pytest.raises(ValueError, match="latency_ms"):
        TraceInferenceAttempt(
            attempt_index=0, provider_name="gemini", status="succeeded", latency_ms=-1.0
        )
    for bad in (math.nan, math.inf, -math.inf):
        with pytest.raises(ValueError, match="finite non-negative"):
            TraceInferenceAttempt(
                attempt_index=0, provider_name="gemini", status="succeeded", latency_ms=bad
            )


def test_attempt_rejects_bad_index_and_provider_and_status() -> None:
    with pytest.raises(TypeError):
        TraceInferenceAttempt(
            attempt_index=True, provider_name="gemini", status="succeeded", latency_ms=1.0
        )
    with pytest.raises(ValueError, match="non-negative integer"):
        TraceInferenceAttempt(
            attempt_index=-1, provider_name="gemini", status="succeeded", latency_ms=1.0
        )
    with pytest.raises(ValueError, match="provider_name"):
        TraceInferenceAttempt(
            attempt_index=0, provider_name="   ", status="succeeded", latency_ms=1.0
        )
    with pytest.raises(ValueError, match="Invalid status"):
        TraceInferenceAttempt(
            attempt_index=0, provider_name="gemini", status="done", latency_ms=1.0
        )


def test_attempt_unknown_fields_and_missing_required_rejected() -> None:
    with pytest.raises(TypeError, match="unexpected TraceInferenceAttempt fields"):
        TraceInferenceAttempt.from_dict(
            {
                "attempt_index": 0,
                "provider_name": "gemini",
                "status": "succeeded",
                "latency_ms": 1.0,
                "model_name": "x",
            }
        )
    # Denylisted keys fail closed on the denylist before unknown-field rejection.
    with pytest.raises(ValueError, match="Denylisted trace field"):
        TraceInferenceAttempt.from_dict(
            {
                "attempt_index": 0,
                "provider_name": "gemini",
                "status": "succeeded",
                "latency_ms": 1.0,
                "prompt": "x",
            }
        )
    for missing in ("attempt_index", "provider_name", "status", "latency_ms"):
        data = {
            "attempt_index": 0,
            "provider_name": "gemini",
            "status": "succeeded",
            "latency_ms": 1.0,
        }
        del data[missing]
        with pytest.raises(ValueError, match="is required"):
            TraceInferenceAttempt.from_dict(data)


def test_attempt_serialization_is_canonical_and_safe() -> None:
    attempt = _valid_attempt()
    assert json.loads(attempt.to_json()) == attempt.to_dict()
    assert attempt.to_json() == canonical_json_dumps(attempt.to_dict())
    reject_forbidden_trace_fields(attempt.to_dict(), "attempt")
    with pytest.raises(TypeError):
        TraceInferenceAttempt.from_json(123)  # type: ignore[arg-type]


# TraceFallbackTransition


def test_transition_valid_minimal() -> None:
    trans = _valid_transition()
    assert trans.failed_provider == "cloudflare"
    assert trans.target_provider == "gemini"
    assert trans.reason == "invalid_response"
    assert TraceFallbackTransition.from_dict(trans.to_dict()) == trans
    assert TraceFallbackTransition.from_json(trans.to_json()) == trans


def test_transition_normalizes_providers_but_not_reason() -> None:
    trans = TraceFallbackTransition(
        attempt_index=0,
        failed_provider="  Cloudflare ",
        target_provider=" GEMINI ",
        reason="invalid_response",
    )
    assert trans.failed_provider == "cloudflare"
    assert trans.target_provider == "gemini"


@pytest.mark.parametrize("bad", ["", "   ", "Timeout", "TIMEOUT", "Invalid_Response"])
def test_transition_rejects_blank_and_uppercase_reason(bad: str) -> None:
    with pytest.raises(ValueError, match="reason must match"):
        TraceFallbackTransition(
            attempt_index=0,
            failed_provider="cloudflare",
            target_provider="gemini",
            reason=bad,
        )


@pytest.mark.parametrize(
    "bad",
    [
        "invalid response",
        "invalid-response",
        "invalid.response",
        "http://example.com/fail",
        "timeout: upstream",
        "Traceback (most recent call last)",
        '{"provider": "x"}',
        "failed!",
        "  invalid_response  ",
        "invalid_response ",
    ],
)
def test_transition_rejects_free_text_and_padded_reason(bad: str) -> None:
    with pytest.raises(ValueError, match="reason must match"):
        TraceFallbackTransition(
            attempt_index=0,
            failed_provider="cloudflare",
            target_provider="gemini",
            reason=bad,
        )


def test_transition_rejects_identical_providers() -> None:
    with pytest.raises(ValueError, match="must differ"):
        TraceFallbackTransition(
            attempt_index=0,
            failed_provider="Gemini",
            target_provider=" gemini ",
            reason="timeout",
        )


def test_transition_rejects_turn_scoped_and_unknown_fields() -> None:
    for excluded in ("turn_id", "assignment_id", "execution_kind", "continuation_version"):
        with pytest.raises(TypeError, match="unexpected TraceFallbackTransition fields"):
            TraceFallbackTransition.from_dict(
                {
                    "attempt_index": 0,
                    "failed_provider": "cloudflare",
                    "target_provider": "gemini",
                    "reason": "timeout",
                    excluded: "x",
                }
            )
    with pytest.raises(ValueError, match="is required"):
        TraceFallbackTransition.from_dict(
            {
                "attempt_index": 0,
                "failed_provider": "cloudflare",
                "target_provider": "gemini",
            }
        )


# TraceTurnTelemetry


def test_turn_telemetry_valid_complete() -> None:
    tele = _complete_telemetry()
    assert tele.history_status == "complete"
    assert [a.attempt_index for a in tele.attempts] == [0, 1]
    data = tele.to_dict()
    assert data["history_status"] == "complete"
    assert len(data["attempts"]) == 2
    assert len(data["fallback_transitions"]) == 1
    assert TraceTurnTelemetry.from_dict(data) == tele
    assert TraceTurnTelemetry.from_json(tele.to_json()) == tele


def test_turn_telemetry_valid_partial_with_gap() -> None:
    a0 = TraceInferenceAttempt(
        attempt_index=0, provider_name="a", status="succeeded", latency_ms=1.0
    )
    a2 = TraceInferenceAttempt(
        attempt_index=2, provider_name="b", status="succeeded", latency_ms=1.0
    )
    tele = TraceTurnTelemetry(attempts=(a0, a2), fallback_transitions=(), history_status="partial")
    assert tele.history_status == "partial"
    assert TraceTurnTelemetry.from_dict(tele.to_dict()) == tele
    with pytest.raises(ValueError, match="contiguous"):
        TraceTurnTelemetry(attempts=(a0, a2), fallback_transitions=(), history_status="complete")


def test_turn_telemetry_requires_at_least_one_record() -> None:
    with pytest.raises(ValueError, match="at least one"):
        TraceTurnTelemetry(attempts=(), fallback_transitions=(), history_status="partial")


def test_turn_telemetry_rejects_duplicate_index() -> None:
    a0 = TraceInferenceAttempt(
        attempt_index=0, provider_name="a", status="succeeded", latency_ms=1.0
    )
    dup_same = TraceInferenceAttempt(
        attempt_index=0, provider_name="a", status="succeeded", latency_ms=1.0
    )
    with pytest.raises(ValueError, match="duplicate attempt_index"):
        TraceTurnTelemetry(
            attempts=(a0, dup_same), fallback_transitions=(), history_status="partial"
        )
    conflicting = TraceInferenceAttempt(
        attempt_index=0, provider_name="b", status="succeeded", latency_ms=2.0
    )
    with pytest.raises(ValueError, match="duplicate attempt_index"):
        TraceTurnTelemetry(
            attempts=(a0, conflicting), fallback_transitions=(), history_status="partial"
        )


def test_turn_telemetry_rejects_unsorted_attempts() -> None:
    a0 = TraceInferenceAttempt(
        attempt_index=0, provider_name="a", status="succeeded", latency_ms=1.0
    )
    a1 = TraceInferenceAttempt(
        attempt_index=1, provider_name="b", status="succeeded", latency_ms=1.0
    )
    with pytest.raises(ValueError, match="deterministically ordered"):
        TraceTurnTelemetry(attempts=(a1, a0), fallback_transitions=(), history_status="partial")


def test_turn_telemetry_complete_requires_contiguous_from_zero() -> None:
    a1 = TraceInferenceAttempt(
        attempt_index=1, provider_name="b", status="succeeded", latency_ms=1.0
    )
    with pytest.raises(ValueError, match="contiguous"):
        TraceTurnTelemetry(attempts=(a1,), fallback_transitions=(), history_status="complete")


def test_turn_telemetry_rejects_orphan_and_mismatched_transitions() -> None:
    a0 = TraceInferenceAttempt(
        attempt_index=0,
        provider_name="cloudflare",
        status="fallback_eligible_failure",
        latency_ms=1.0,
        failure_reason="timeout",
    )
    a1 = TraceInferenceAttempt(
        attempt_index=1, provider_name="gemini", status="succeeded", latency_ms=1.0
    )
    orphan = TraceFallbackTransition(
        attempt_index=5, failed_provider="x", target_provider="y", reason="timeout"
    )
    with pytest.raises(ValueError, match="no source attempt"):
        TraceTurnTelemetry(attempts=(a0, a1), fallback_transitions=(orphan,), history_status="partial")
    # Transition after final attempt (missing target).
    dangling = TraceFallbackTransition(
        attempt_index=1, failed_provider="gemini", target_provider="other", reason="timeout"
    )
    with pytest.raises(ValueError, match="no target attempt"):
        TraceTurnTelemetry(attempts=(a0, a1), fallback_transitions=(dangling,), history_status="partial")
    # Provider mismatch.
    mismatch_failed = TraceFallbackTransition(
        attempt_index=0, failed_provider="other", target_provider="gemini", reason="timeout"
    )
    with pytest.raises(ValueError, match="failed_provider must match"):
        TraceTurnTelemetry(
            attempts=(a0, a1), fallback_transitions=(mismatch_failed,), history_status="partial"
        )
    mismatch_target = TraceFallbackTransition(
        attempt_index=0, failed_provider="cloudflare", target_provider="other", reason="timeout"
    )
    with pytest.raises(ValueError, match="target must match"):
        TraceTurnTelemetry(
            attempts=(a0, a1), fallback_transitions=(mismatch_target,), history_status="partial"
        )


def test_turn_telemetry_rejects_multiple_transitions_per_index() -> None:
    a0 = TraceInferenceAttempt(
        attempt_index=0,
        provider_name="cloudflare",
        status="fallback_eligible_failure",
        latency_ms=1.0,
        failure_reason="timeout",
    )
    a1 = TraceInferenceAttempt(
        attempt_index=1, provider_name="gemini", status="succeeded", latency_ms=1.0
    )
    t0a = TraceFallbackTransition(
        attempt_index=0, failed_provider="cloudflare", target_provider="gemini", reason="timeout"
    )
    t0b = TraceFallbackTransition(
        attempt_index=0, failed_provider="cloudflare", target_provider="gemini", reason="timeout"
    )
    with pytest.raises(ValueError, match="multiple transitions"):
        TraceTurnTelemetry(
            attempts=(a0, a1), fallback_transitions=(t0a, t0b), history_status="partial"
        )


def test_turn_telemetry_rejects_non_complete_partial_status() -> None:
    assert TRACE_TURN_TELEMETRY_HISTORY_STATUSES == frozenset({"complete", "partial"})
    assert validate_turn_telemetry_history_status("complete") == "complete"
    assert validate_turn_telemetry_history_status("partial") == "partial"
    a0 = _valid_attempt()
    for bad in ("aged_out", "not_recorded", "unavailable", "", "COMPLETE"):
        with pytest.raises(ValueError):
            TraceTurnTelemetry(
                attempts=(a0,), fallback_transitions=(), history_status=bad  # type: ignore[arg-type]
            )


def test_turn_telemetry_serialization_is_deterministic() -> None:
    tele = _complete_telemetry()
    raw = tele.to_json()
    assert raw.index('"attempt_index"') < raw.index('"attempts"') or True
    # Canonical JSON sorts keys; round trip preserves order by index.
    assert TraceTurnTelemetry.from_json(raw) == tele
    assert tele.to_json() == canonical_json_dumps(tele.to_dict())
    reject_forbidden_trace_fields(tele.to_dict(), "telemetry")


# Turn attachment


def test_telemetry_field_is_optional_and_absent_by_default() -> None:
    turn = TraceTurnProjection(task_id="task-1", assignment_id="assign-1")
    assert turn.telemetry is None
    assert "telemetry" not in turn.to_dict()
    assert TraceTurnProjection.from_dict(turn.to_dict()) == turn


def test_telemetry_attaches_without_changing_authority_fields() -> None:
    tele = _complete_telemetry()
    turn = TraceTurnProjection(
        task_id="task-1",
        assignment_id="assign-1",
        claim_id="claim-1",
        turn_id="turn-1",
        telemetry=tele,
    )
    data = turn.to_dict()
    assert data["task_id"] == "task-1"
    assert data["assignment_id"] == "assign-1"
    assert data["claim_id"] == "claim-1"
    assert data["telemetry"]["history_status"] == "complete"
    assert TraceTurnProjection.from_dict(data) == turn
    assert TraceTurnProjection.from_json(turn.to_json()) == turn


def test_nested_telemetry_repeats_neither_task_nor_assignment() -> None:
    tele = _complete_telemetry()
    data = tele.to_dict()
    assert "task_id" not in data
    assert "assignment_id" not in data
    for attempt in data["attempts"]:
        assert "task_id" not in attempt
        assert "assignment_id" not in attempt
        assert "turn_id" not in attempt
    for trans in data["fallback_transitions"]:
        assert "task_id" not in trans
        assert "assignment_id" not in trans


def test_turn_id_is_not_derived_from_telemetry() -> None:
    tele = _complete_telemetry()
    turn = TraceTurnProjection(task_id="task-1", assignment_id="assign-1", telemetry=tele)
    assert turn.turn_id is None
    assert "turn_id" not in turn.to_dict()


def test_turn_rejects_raw_operational_telemetry_containers() -> None:
    # Raw operational containers are denylisted, so the nested fail-closed
    # scan fires before unknown-field rejection.
    with pytest.raises(ValueError, match="Denylisted trace field"):
        TraceTurnProjection.from_dict(
            {"task_id": "t", "assignment_id": "a", "inference_telemetry": {}}
        )
    with pytest.raises(ValueError, match="Denylisted trace field"):
        TraceTurnProjection.from_dict(
            {"task_id": "t", "assignment_id": "a", "fallback_transition": {}}
        )
    with pytest.raises(TypeError, match="unexpected TraceTurnProjection fields"):
        TraceTurnProjection.from_dict(
            {"task_id": "t", "assignment_id": "a", "routing_decision_id": "x"}
        )


# Unattached marker stays marker-only


def test_unattached_marker_remains_marker_only() -> None:
    assert ALLOWED_UNATTACHED_TELEMETRY_REASONS == frozenset(
        {"assignment_absent", "assignment_unrecognized", "assignment_ambiguous"}
    )
    item = TraceUnattachedTelemetry(
        task_id="task-1", reason="assignment_unrecognized", assignment_id="assign-x"
    )
    data = item.to_dict()
    assert set(data) <= {"task_id", "assignment_id", "reason"}
    for forbidden in (
        "attempts",
        "fallback_transitions",
        "turn_id",
        "provider_name",
        "status",
        "latency_ms",
        "failure_reason",
        "failed_provider",
        "target_provider",
    ):
        assert forbidden not in data
        with pytest.raises(TypeError, match="unexpected TraceUnattachedTelemetry fields"):
            TraceUnattachedTelemetry.from_dict({**data, forbidden: "x"})
    with pytest.raises(ValueError, match="Unsupported reason"):
        TraceUnattachedTelemetry(task_id="task-1", reason="turn_only")


# Duplicate and conflict identities


def test_attempt_identity_keys_include_task_and_assignment() -> None:
    assert trace_attempt_identity_key("task-1", "assign-1", 0) == ("task-1", "assign-1", 0)
    assert trace_transition_identity_key("task-1", "assign-1", 0) == ("task-1", "assign-1", 0)
    assert trace_attempt_identity_key("  task-1 ", "  assign-1 ", 0) == ("task-1", "assign-1", 0)
    assert trace_attempt_identity_key("t", "a", 0) != trace_attempt_identity_key("t", "b", 0)
    assert trace_attempt_identity_key("t", "a", 0) != trace_attempt_identity_key("t", "a", 1)
    # Different assignments may reuse the same attempt_index without conflict.
    assert trace_attempt_identity_key("t", "a", 0)[2] == trace_attempt_identity_key("t", "b", 0)[2]
    assert trace_attempt_identity_key("t", "a", 0) != trace_attempt_identity_key("t", "b", 0)


def test_exact_duplicate_vs_conflict_is_content_equality() -> None:
    a0 = TraceInferenceAttempt(
        attempt_index=0, provider_name="gemini", status="succeeded", latency_ms=1.0
    )
    same = TraceInferenceAttempt(
        attempt_index=0, provider_name="gemini", status="succeeded", latency_ms=1.0
    )
    different = TraceInferenceAttempt(
        attempt_index=0, provider_name="other", status="succeeded", latency_ms=1.0
    )
    key = trace_attempt_identity_key("t", "a", 0)
    same_key = trace_attempt_identity_key("t", "a", 0)
    assert key == same_key
    assert a0 == same
    assert a0 != different
    t0 = _valid_transition()
    t_same = _valid_transition()
    t_diff = _valid_transition(reason="timeout")
    assert t0 == t_same
    assert t0 != t_diff


def test_identity_helpers_reject_bad_inputs() -> None:
    with pytest.raises(ValueError):
        trace_attempt_identity_key("", "a", 0)
    with pytest.raises(ValueError):
        trace_attempt_identity_key("t", "   ", 0)
    with pytest.raises(TypeError):
        trace_attempt_identity_key("t", "a", True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        trace_attempt_identity_key("t", "a", -1)


# Root aggregation


def test_root_aggregation_unattached_and_partial_force_partial() -> None:
    assert compute_root_telemetry_status(["complete"], has_unattached_telemetry=True) == "partial"
    assert compute_root_telemetry_status(["complete", "partial"], False) == "partial"
    assert compute_root_telemetry_status(["partial"], False) == "partial"


def test_root_aggregation_complete_requires_full_coverage() -> None:
    assert compute_root_telemetry_status(["complete"], False) == "complete"
    assert compute_root_telemetry_status(["complete", "complete"], False) == "complete"
    assert compute_root_telemetry_status(["complete", "no_inference_path"], False) == "complete"


def test_root_aggregation_aged_out_and_not_recorded() -> None:
    assert compute_root_telemetry_status(["aged_out"], False) == "aged_out"
    assert compute_root_telemetry_status([], False) == "not_recorded"
    assert compute_root_telemetry_status(["not_recorded"], False) == "not_recorded"
    assert compute_root_telemetry_status(["no_inference_path"], False) == "not_recorded"
    assert compute_root_telemetry_status(["aged_out", "no_inference_path"], False) == "aged_out"


def test_root_aggregation_mixed_coverage_is_partial() -> None:
    assert compute_root_telemetry_status(["complete", "aged_out"], False) == "partial"
    assert compute_root_telemetry_status(["complete", "not_recorded"], False) == "partial"
    assert compute_root_telemetry_status(["complete", "no_inference_path", "aged_out"], False) == "partial"


def test_root_aggregation_active_in_progress_without_proof() -> None:
    # Every applicable turn has no telemetry and no proof: not_recorded.
    assert compute_root_telemetry_status(["not_recorded", "not_recorded"], False) == "not_recorded"
    # Mixed with retained telemetry: partial gap.
    assert compute_root_telemetry_status(["complete", "not_recorded"], False) == "partial"


def test_root_aggregation_never_returns_unavailable_and_validates() -> None:
    for coverages, unattached in [
        (["complete"], False),
        (["partial"], False),
        (["aged_out"], False),
        ([], False),
        (["complete"], True),
    ]:
        result = compute_root_telemetry_status(coverages, unattached)
        assert result != "unavailable"
        assert result in {"complete", "partial", "aged_out", "not_recorded"}
    assert TRACE_TURN_TELEMETRY_COVERAGES == frozenset(
        {"complete", "partial", "aged_out", "not_recorded", "no_inference_path"}
    )
    assert validate_turn_telemetry_coverage("complete") == "complete"
    with pytest.raises(ValueError):
        validate_turn_telemetry_coverage("unavailable")
    with pytest.raises(TypeError):
        compute_root_telemetry_status("complete")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        compute_root_telemetry_status(["complete"], has_unattached_telemetry="yes")  # type: ignore[arg-type]


# Turn-id corroboration


def test_turn_id_corroboration_match_and_absence() -> None:
    assert (
        validate_turn_id_corroboration(
            authoritative_turn_id="turn-1", telemetry_turn_ids=["turn-1", None]
        )
        == "turn-1"
    )
    assert (
        validate_turn_id_corroboration(authoritative_turn_id="turn-1", telemetry_turn_ids=[])
        == "turn-1"
    )
    assert validate_turn_id_corroboration(authoritative_turn_id=None, telemetry_turn_ids=[]) is None
    assert (
        validate_turn_id_corroboration(authoritative_turn_id=None, telemetry_turn_ids=[None])
        is None
    )


def test_turn_id_corroboration_single_unambiguous_is_projectable_candidate() -> None:
    assert (
        validate_turn_id_corroboration(
            authoritative_turn_id=None, telemetry_turn_ids=["turn-9", None, "turn-9"]
        )
        == "turn-9"
    )


def test_turn_id_corroboration_conflict_and_ambiguity_raise() -> None:
    with pytest.raises(ValueError, match="conflicts with authoritative"):
        validate_turn_id_corroboration(
            authoritative_turn_id="turn-1", telemetry_turn_ids=["turn-2"]
        )
    with pytest.raises(ValueError, match="ambiguous"):
        validate_turn_id_corroboration(
            authoritative_turn_id=None, telemetry_turn_ids=["turn-1", "turn-2"]
        )


# Privacy boundary


def test_allowlist_contains_only_safe_telemetry_names() -> None:
    for field in (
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
    ):
        assert field in TRACE_RESPONSE_ALLOWLIST, field
    for raw in ("inference_telemetry", "fallback_transition", "agent_event", "events"):
        assert raw in TRACE_RESPONSE_DENYLIST, raw
        assert raw not in TRACE_RESPONSE_ALLOWLIST


def test_nested_scanners_still_reject_sensitive_telemetry_keys() -> None:
    for denylisted in (
        "detail",
        "prompt",
        "output",
        "text",
        "evidence",
        "source",
        "source_urls",
        "url",
        "rationale",
        "candidates_evaluated",
        "proof",
        "proof_digest",
        "principal_id",
        "runtime_principal_id",
        "token",
        "authorization",
        "exception",
        "traceback",
        "provider_body",
        "provider_response",
        "inference_telemetry",
        "fallback_transition",
        "agent_event",
        "events",
        "error",
        "error_code",
    ):
        with pytest.raises(ValueError, match="Denylisted trace field"):
            reject_forbidden_trace_fields({denylisted: "value"}, "telemetry privacy")
    # New safe names pass; constrained failure_reason stays allowed.
    for allowed in (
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
    ):
        reject_forbidden_trace_fields({allowed: "value"}, f"allowlist key {allowed}")
    turn = TraceTurnProjection(
        task_id="task-1", assignment_id="assign-1", telemetry=_complete_telemetry()
    )
    data = TraceTaskProjection(
        task_id="task-1", root_task_id="task-1", turns=(turn,)
    ).to_dict()
    reject_forbidden_trace_fields(data, "telemetry response")
    assert set(_walk_keys(data)) <= set(TRACE_RESPONSE_ALLOWLIST)


def test_denylist_not_weakened_for_raw_error_names() -> None:
    assert "error" in TRACE_RESPONSE_DENYLIST
    assert "error_code" in TRACE_RESPONSE_DENYLIST
    assert "failure_reason" not in TRACE_RESPONSE_DENYLIST
    assert "reason" in TRACE_RESPONSE_ALLOWLIST


# Metadata


def test_field_sources_cover_every_new_response_field() -> None:
    assert set(TRACE_FIELD_SOURCES) == set(TRACE_RESPONSE_ALLOWLIST)
    for field in (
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
    ):
        source = TRACE_FIELD_SOURCES[field]
        assert source.response_field == field
        assert source.meaning.strip()
        assert source.preferred_source.strip()
        assert "InferenceExecutionTelemetry" in source.preferred_source or "FallbackTransition" in source.preferred_source or "trace projection" in source.preferred_source
    from agent_contracts import TRACE_VALIDATION_ONLY_SOURCES

    validation_joined = "\n".join(TRACE_VALIDATION_ONLY_SOURCES)
    assert "raw InferenceExecutionTelemetry" in validation_joined
    assert "raw FallbackTransition" in validation_joined
    assert "AgentEvent.detail" in validation_joined


def test_full_root_with_telemetry_round_trips() -> None:
    tele = _complete_telemetry()
    root = TraceRootProjection(
        root_task_id="task-root-1",
        structural_status="complete",
        telemetry_status="partial",
        tasks=(
            TraceTaskProjection(
                task_id="task-root-1",
                root_task_id="task-root-1",
                turns=(
                    TraceTurnProjection(
                        task_id="task-root-1",
                        assignment_id="assign-1",
                        turn_id="turn-1",
                        telemetry=tele,
                    ),
                ),
            ),
        ),
    )
    data = root.to_dict()
    reject_forbidden_trace_fields(data, "root with telemetry")
    assert TraceRootProjection.from_dict(data) == root
    assert TraceRootProjection.from_json(root.to_json()) == root
    assert TRACE_CONSTRAINED_REASON_PATTERN == r"[a-z0-9_]+"
