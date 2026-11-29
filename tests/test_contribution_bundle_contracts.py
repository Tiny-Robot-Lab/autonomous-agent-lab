"""Pure contract tests for the Issue #35 contribution bundle (ADR-0012)."""

from __future__ import annotations

import pytest
from agent_contracts import (
    MAX_CONTRIBUTION_BUNDLE_BYTES,
    ArtifactReference,
    ChildContribution,
    ContributionBundle,
)


def _success_contribution(
    child_id: str,
    capability: str = "analysis",
    outcome_id: str | None = None,
    output: str = "synthesized evidence",
    sources: list[dict[str, object]] | None = None,
) -> ChildContribution:
    return ChildContribution(
        child_task_id=child_id,
        required_capability=capability,
        status="completed",
        outcome_id=outcome_id or f"outcome-{child_id}",
        result_output=output,
        sources=sources if sources is not None else [{"uri": f"https://example.com/{child_id}"}],
    )


def _adverse_contribution(child_id: str, status: str) -> ChildContribution:
    kwargs: dict[str, object] = {
        "child_task_id": child_id,
        "required_capability": "analysis",
        "status": status,
    }
    if status in ("completed", "failed", "claim_timed_out", "dispatch_failed"):
        kwargs["outcome_id"] = f"outcome-{child_id}"
    if status in ("failed", "claim_timed_out", "dispatch_failed"):
        kwargs["failure_summary"] = f"canonical {status} summary"
    return ChildContribution(**kwargs)  # type: ignore[arg-type]


def _bundle(
    contributions: list[ChildContribution],
    ids: list[str],
    resolution: str = "SATISFIED",
    barrier_policy: str = "WAIT_ALL",
) -> ContributionBundle:
    return ContributionBundle(
        parent_task_id="parent-1",
        wave_id="wave-1",
        barrier_policy=barrier_policy,
        resolution=resolution,
        required_child_task_ids=tuple(ids),
        contributions=tuple(contributions),
    )


def test_all_success_contributions_with_output_and_ordered_sources() -> None:
    contributions = [
        _success_contribution(
            "child-1",
            output="alpha findings",
            sources=[{"uri": "https://example.com/1"}, {"uri": "https://example.com/2"}],
        ),
        _success_contribution("child-2", output="beta findings"),
    ]
    bundle = _bundle(contributions, ["child-1", "child-2"])
    assert [c.child_task_id for c in bundle.contributions] == ["child-1", "child-2"]
    assert bundle.contributions[0].result_output == "alpha findings"
    assert [s["uri"] for s in bundle.contributions[0].sources or []] == [
        "https://example.com/1",
        "https://example.com/2",
    ]
    assert bundle.version == 1


def test_adverse_states_represented_without_fabricated_content() -> None:
    contributions = [
        _success_contribution("child-1"),
        _adverse_contribution("child-2", "failed"),
        _adverse_contribution("child-3", "claim_timed_out"),
    ]
    bundle = _bundle(contributions, ["child-1", "child-2", "child-3"])
    failed = bundle.contributions[1]
    assert failed.result_output is None
    assert failed.sources is None
    assert failed.failure_summary == "canonical failed summary"
    assert failed.outcome_id == "outcome-child-2"
    timed_out = bundle.contributions[2]
    assert timed_out.result_output is None
    assert timed_out.sources is None


def test_residual_closed_child_has_no_outcome_or_result() -> None:
    contrib = _adverse_contribution("child-1", "ended / barrier_resolved")
    assert contrib.outcome_id is None
    assert contrib.result_output is None
    assert contrib.sources is None
    bundle = _bundle(
        [contrib, _success_contribution("child-2")],
        ["child-1", "child-2"],
        resolution="TIMED_OUT",
    )
    assert bundle.resolution == "TIMED_OUT"


def test_zero_success_bundle_is_valid() -> None:
    contributions = [
        _adverse_contribution("child-1", "failed"),
        _adverse_contribution("child-2", "claim_timed_out"),
    ]
    bundle = _bundle(contributions, ["child-1", "child-2"], resolution="UNSATISFIABLE")
    assert bundle.resolution == "UNSATISFIABLE"
    assert all(c.result_output is None for c in bundle.contributions)


def test_legitimate_absent_artifact_reference_is_valid() -> None:
    contrib = _success_contribution("child-1")
    assert contrib.artifact_reference is None
    bundle = _bundle([contrib, _success_contribution("child-2")], ["child-1", "child-2"])
    assert bundle.contributions[0].artifact_reference is None


def test_bound_artifact_reference_provenance_shape() -> None:
    ref = ArtifactReference(
        producing_task_id="child-1", artifact_id="art-1", artifact_version=2
    )
    contrib = ChildContribution(
        child_task_id="child-1",
        required_capability="analysis",
        status="completed",
        outcome_id="outcome-child-1",
        result_output="evidence",
        artifact_reference=ref,
    )
    assert contrib.artifact_reference is not None
    assert contrib.artifact_reference.artifact_id == "art-1"
    assert contrib.artifact_reference.artifact_version == 2
    restored = ChildContribution.from_dict(contrib.to_dict())
    assert restored.artifact_reference == ref


def test_membership_ordering_is_immutable_wave_order() -> None:
    first = _success_contribution("child-b")
    second = _success_contribution("child-a")
    bundle = _bundle([first, second], ["child-b", "child-a"])
    assert [c.child_task_id for c in bundle.contributions] == ["child-b", "child-a"]


def test_duplicate_membership_rejected() -> None:
    with pytest.raises(ValueError, match="Duplicate required_child_task_ids"):
        _bundle(
            [_success_contribution("child-1"), _success_contribution("child-1")],
            ["child-1", "child-1"],
        )


def test_missing_member_rejected() -> None:
    with pytest.raises(ValueError, match="exactly once"):
        _bundle(
            [_success_contribution("child-1")],
            ["child-1", "child-2"],
        )


def test_reordered_contributions_rejected() -> None:
    with pytest.raises(ValueError, match="membership order"):
        _bundle(
            [_success_contribution("child-2"), _success_contribution("child-1")],
            ["child-1", "child-2"],
        )


def test_inconsistent_extra_member_rejected() -> None:
    with pytest.raises(ValueError, match="exactly once"):
        _bundle(
            [
                _success_contribution("child-1"),
                _success_contribution("child-2"),
                _success_contribution("child-3"),
            ],
            ["child-1", "child-2"],
        )


def test_membership_count_bounds_rejected() -> None:
    with pytest.raises(ValueError, match="must contain 2 to 4"):
        _bundle([_success_contribution("only")], ["only"])
    many = [_success_contribution(f"child-{i}") for i in range(5)]
    with pytest.raises(ValueError, match="must contain 2 to 4"):
        _bundle(many, [f"child-{i}" for i in range(5)])


def test_identity_and_credential_keys_rejected() -> None:
    with pytest.raises(TypeError, match="unexpected ChildContribution fields"):
        ChildContribution.from_dict(
            {
                "child_task_id": "child-1",
                "required_capability": "analysis",
                "status": "completed",
                "outcome_id": "outcome-child-1",
                "result_output": "evidence",
                "runtime_principal_id": "principal-research-1",
            }
        )
    with pytest.raises(ValueError, match="Credential-bearing key"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="completed",
            outcome_id="outcome-child-1",
            result_output="evidence",
            sources=[{"uri": "https://example.com/1", "api_token": "secret"}],
        ).to_dict()
    with pytest.raises(TypeError, match="unexpected ContributionBundle fields"):
        ContributionBundle.from_dict(
            {
                "version": 1,
                "parent_task_id": "parent-1",
                "wave_id": "wave-1",
                "barrier_policy": "WAIT_ALL",
                "resolution": "SATISFIED",
                "required_child_task_ids": ["child-1", "child-2"],
                "contributions": [
                    _success_contribution("child-1").to_dict(),
                    _success_contribution("child-2").to_dict(),
                ],
                "executor_agent_id": "research-agent-1",
            }
        )


def test_canonical_round_trip_and_exact_replay() -> None:
    bundle = _bundle(
        [_success_contribution("child-1"), _adverse_contribution("child-2", "failed")],
        ["child-1", "child-2"],
    )
    first = bundle.to_json()
    second = ContributionBundle.from_json(first).to_json()
    assert first == second
    assert ContributionBundle.from_dict(bundle.to_dict()) == bundle
    assert ChildContribution.from_json(bundle.contributions[0].to_json()) == bundle.contributions[0]


def _bundle_at_exact_byte_limit() -> ContributionBundle:
    # Distribute padding across all four children so every per-field text
    # bound (64 KiB) still holds while the bundle total hits the cap exactly.
    ids = [f"child-{i}" for i in range(1, 5)]
    base = _bundle(
        [_success_contribution(cid, output="x") for cid in ids],
        ids,
    )
    padding = MAX_CONTRIBUTION_BUNDLE_BYTES - len(base.to_json().encode("utf-8"))
    assert padding > 0
    per_child, remainder = divmod(padding, 4)
    # Exact distribution: first output absorbs the remainder.
    outputs = ["x" * (1 + per_child + remainder)] + ["x" * (1 + per_child)] * 3
    for output in outputs:
        assert len(output.encode("utf-8")) <= 65_536
    return _bundle(
        [_success_contribution(cid, output=output) for cid, output in zip(ids, outputs)],
        ids,
    )


def test_complete_valid_bundle_at_byte_limit_accepted() -> None:
    bundle = _bundle_at_exact_byte_limit()
    assert len(bundle.to_json().encode("utf-8")) == MAX_CONTRIBUTION_BUNDLE_BYTES


def test_byte_limit_overflow_rejected_without_truncation() -> None:
    # Four per-field-max outputs exceed the bundle cap while every field
    # stays individually valid: the bundle-level gate must fail closed.
    ids = [f"child-{i}" for i in range(1, 5)]
    with pytest.raises(
        ValueError, match=f"exceeds maximum bound of {MAX_CONTRIBUTION_BUNDLE_BYTES} bytes"
    ):
        _bundle(
            [_success_contribution(cid, output="x" * 65_536) for cid in ids],
            ids,
        )


def test_unsupported_version_and_malformed_payloads_rejected() -> None:
    bundle = _bundle(
        [_success_contribution("child-1"), _success_contribution("child-2")],
        ["child-1", "child-2"],
    )
    tampered_version = dict(bundle.to_dict())
    tampered_version["version"] = 2
    with pytest.raises(ValueError, match="Unsupported contract version"):
        ContributionBundle.from_dict(tampered_version)

    with pytest.raises(TypeError, match="must be a dict"):
        ContributionBundle.from_dict(["not", "a", "dict"])  # type: ignore[arg-type]

    with pytest.raises(ValueError, match="is required"):
        ContributionBundle.from_dict({"version": 1})


def test_invalid_resolution_policy_and_capability_rejected() -> None:
    with pytest.raises(ValueError, match="Unsupported bundle resolution"):
        _bundle(
            [_success_contribution("child-1"), _success_contribution("child-2")],
            ["child-1", "child-2"],
            resolution="CANCELLED",
        )
    with pytest.raises(ValueError, match="Unsupported barrier_policy"):
        _bundle(
            [_success_contribution("child-1"), _success_contribution("child-2")],
            ["child-1", "child-2"],
            barrier_policy="MAJORITY",
        )
    with pytest.raises(ValueError, match="Unsupported required_capability"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="quantum",
            status="completed",
            outcome_id="outcome-child-1",
            result_output="evidence",
        )


def test_result_content_rules_rejected() -> None:
    with pytest.raises(ValueError, match="result_output is required"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="completed",
            outcome_id="outcome-child-1",
        )
    with pytest.raises(ValueError, match="must be absent for 'failed'"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="failed",
            outcome_id="outcome-child-1",
            result_output="fabricated",
        )
    with pytest.raises(ValueError, match="must be absent for 'failed'"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="failed",
            outcome_id="outcome-child-1",
            sources=[{"uri": "https://example.com/1"}],
        )
    with pytest.raises(ValueError, match="failure_summary must be absent"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="completed",
            outcome_id="outcome-child-1",
            result_output="evidence",
            failure_summary="not a failure",
        )
    with pytest.raises(ValueError, match="outcome_id is required"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="failed",
        )


def test_dispatch_failed_represented_without_content() -> None:
    contrib = _adverse_contribution("child-1", "dispatch_failed")
    assert contrib.outcome_id == "outcome-child-1"
    assert contrib.result_output is None
    assert contrib.sources is None
    assert contrib.failure_summary == "canonical dispatch_failed summary"
    bundle = _bundle(
        [contrib, _success_contribution("child-2")],
        ["child-1", "child-2"],
        resolution="SATISFIED",
    )
    assert bundle.contributions[0].status == "dispatch_failed"
    assert ContributionBundle.from_json(bundle.to_json()) == bundle


def test_dispatch_failed_content_rules_rejected() -> None:
    with pytest.raises(ValueError, match="must be absent for 'dispatch_failed'"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="dispatch_failed",
            outcome_id="outcome-child-1",
            result_output="fabricated",
        )
    with pytest.raises(ValueError, match="must be absent for 'dispatch_failed'"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="dispatch_failed",
            outcome_id="outcome-child-1",
            sources=[{"uri": "https://example.com/1"}],
        )
    with pytest.raises(ValueError, match="outcome_id is required"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="dispatch_failed",
        )


def test_residual_failure_summary_rejected() -> None:
    with pytest.raises(ValueError, match="failure_summary must be absent for residual"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="ended / barrier_resolved",
            failure_summary="stale residual text",
        )


def test_residual_artifact_reference_rejected() -> None:
    ref = ArtifactReference(
        producing_task_id="child-1", artifact_id="art-1", artifact_version=1
    )
    with pytest.raises(ValueError, match="artifact_reference must be absent for residual"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="ended / barrier_resolved",
            artifact_reference=ref,
        )


def test_terminal_adverse_artifact_reference_permitted() -> None:
    ref = ArtifactReference(
        producing_task_id="child-1", artifact_id="art-1", artifact_version=1
    )
    contrib = ChildContribution(
        child_task_id="child-1",
        required_capability="analysis",
        status="failed",
        outcome_id="outcome-child-1",
        failure_summary="canonical failed summary",
        artifact_reference=ref,
    )
    assert contrib.artifact_reference == ref
    assert ChildContribution.from_dict(contrib.to_dict()) == contrib


def test_malformed_string_membership_rejected() -> None:
    bundle = _bundle(
        [_success_contribution("child-1"), _success_contribution("child-2")],
        ["child-1", "child-2"],
    )
    payload = bundle.to_dict()
    payload["required_child_task_ids"] = "child-1,child-2"  # type: ignore[assignment]
    with pytest.raises(TypeError, match="must be a list or tuple"):
        ContributionBundle.from_dict(payload)


def test_empty_whitespace_and_nonstring_ids_rejected() -> None:
    for bad in ("", "   "):
        with pytest.raises(ValueError, match="must not be empty"):
            _success_contribution(bad)
        with pytest.raises(ValueError, match="must not be empty"):
            ContributionBundle(
                parent_task_id=bad,
                wave_id="wave-1",
                barrier_policy="WAIT_ALL",
                resolution="SATISFIED",
                required_child_task_ids=("child-1", "child-2"),
                contributions=(
                    _success_contribution("child-1"),
                    _success_contribution("child-2"),
                ),
            )
    for bad in (123, None, True):
        with pytest.raises(TypeError, match="must be a str"):
            ChildContribution(
                child_task_id=bad,  # type: ignore[arg-type]
                required_capability="analysis",
                status="completed",
                outcome_id="outcome-child-1",
                result_output="evidence",
            )
    with pytest.raises(ValueError, match="must not be empty"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="failed",
            outcome_id="   ",
        )


def test_single_field_oversize_rejected() -> None:
    with pytest.raises(ValueError, match="exceeds maximum bound of 65536 bytes"):
        _success_contribution("child-1", output="x" * (65_536 + 1))
    with pytest.raises(ValueError, match="exceeds maximum UTF-8 length of 256 bytes"):
        _success_contribution("c" * 257)
    with pytest.raises(ValueError, match="exceeds maximum bound of 65536 bytes"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="failed",
            outcome_id="outcome-child-1",
            failure_summary="f" * (65_536 + 1),
        )


def test_multibyte_id_boundary() -> None:
    ok_id = "é" * 128
    assert len(ok_id.encode("utf-8")) == 256
    assert _success_contribution(ok_id, outcome_id="outcome-ok").child_task_id == ok_id
    with pytest.raises(ValueError, match="exceeds maximum UTF-8 length"):
        _success_contribution("é" * 129, outcome_id="outcome-too-long")


def test_bool_and_nonint_version_rejected() -> None:
    bundle = _bundle(
        [_success_contribution("child-1"), _success_contribution("child-2")],
        ["child-1", "child-2"],
    )
    for bad_version in (True, False, "1", 1.0, None):
        payload = dict(bundle.to_dict())
        payload["version"] = bad_version
        with pytest.raises(TypeError, match="must be an int"):
            ContributionBundle.from_dict(payload)


@pytest.mark.parametrize(
    "key",
    [
        "runtime_principal_id",
        "principal_id",
        "bound_agent_id",
        "executor_agent_id",
        "proof_digest",
        "claim_proof",
        "proof",
        "prompt",
        "raw_exception",
        "traceback",
        "agent_event",
        "inference_telemetry",
        "assignment_id",
        "occurred_at",
        # delimiter/case aliases of canonical forbidden names
        "agentId",
        "proofDigest",
        "principalId",
        "boundAgentId",
    ],
)
def test_nested_forbidden_keys_rejected_at_construction(key: str) -> None:
    with pytest.raises(ValueError, match="[Ff]orbidden|Credential-bearing"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="completed",
            outcome_id="outcome-child-1",
            result_output="evidence",
            sources=[{"uri": "https://example.com/1", key: "leak"}],
        )


def test_nested_forbidden_keys_rejected_at_depth_and_parse() -> None:
    with pytest.raises(ValueError, match="orbidden nested field"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="completed",
            outcome_id="outcome-child-1",
            result_output="evidence",
            sources=[{"uri": "https://example.com/1", "meta": {"agent_id": "x"}}],
        )
    payload = _success_contribution("child-1").to_dict()
    payload["sources"] = [{"uri": "https://example.com/1", "proof_digest": "abc"}]
    with pytest.raises(ValueError, match="orbidden nested field"):
        ChildContribution.from_dict(payload)
    bundle = _bundle(
        [_success_contribution("child-1"), _success_contribution("child-2")],
        ["child-1", "child-2"],
    )
    bundle_payload = bundle.to_dict()
    bundle_payload["contributions"][1]["sources"] = [
        {"uri": "https://example.com/2", "routing_decision": {"route": "y"}}
    ]
    with pytest.raises(ValueError, match="orbidden nested field"):
        ContributionBundle.from_dict(bundle_payload)


def test_credential_bearing_sources_rejected_at_construction() -> None:
    with pytest.raises(ValueError, match="Credential-bearing key"):
        ChildContribution(
            child_task_id="child-1",
            required_capability="analysis",
            status="completed",
            outcome_id="outcome-child-1",
            result_output="evidence",
            sources=[{"uri": "https://example.com/1", "api_token": "secret"}],
        )
