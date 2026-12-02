"""Focused inert contract tests for Issue #36 Increment 1 (ADR-0013).

Covers versioned trace-v1 projection contracts, completeness
vocabularies, correlation/absence invariants, the deterministic
telemetry join boundary, the response allowlist/hard denylist, the
one-preferred-source map, and the ``trace_reader`` capability contract.
No routes, assemblers, Redis, or telemetry attachment behavior is
exercised here by design.
"""

from __future__ import annotations

import json

import pytest
from agent_contracts import (
    ALLOWED_TURN_IDENTITY_STATUSES,
    ALLOWED_UNATTACHED_TELEMETRY_REASONS,
    INFERENCE_HISTORY_NO_RECORD_STATUS,
    TELEMETRY_STATUS_FOR_UNATTACHED_TELEMETRY,
    TRACE_CONTRACT_VERSION,
    TRACE_FIELD_SOURCES,
    TRACE_RESPONSE_ALLOWLIST,
    TRACE_RESPONSE_DENYLIST,
    TRACE_STRUCTURAL_STATUSES,
    TRACE_TELEMETRY_STATUSES,
    TRACE_VALIDATION_ONLY_SOURCES,
    TURN_IDENTITY_NOT_RETAINED,
    TraceFieldSource,
    TraceRootProjection,
    TraceRoutingSelection,
    TraceTaskProjection,
    TraceTurnProjection,
    TraceUnattachedTelemetry,
    can_attach_telemetry_to_turn,
    canonical_json_dumps,
    normalize_trace_field_key,
    reject_forbidden_trace_fields,
    trace_telemetry_to_history_status,
    validate_structural_status,
    validate_telemetry_status,
    validate_trace_version,
)
from orchestrator.domain.principal import (
    RECOGNIZED_CAPABILITIES,
    RuntimePrincipal,
    validate_principal_config_registry,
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


def _make_root() -> TraceRootProjection:
    return TraceRootProjection(
        root_task_id="task-root-1",
        structural_status="in_progress",
        telemetry_status="partial",
        tasks=(
            TraceTaskProjection(
                task_id="task-root-1",
                root_task_id="task-root-1",
                child_task_ids=("task-child-1",),
                turns=(
                    TraceTurnProjection(
                        task_id="task-root-1",
                        assignment_id="assign-live-1",
                        claim_id="claim-live-1",
                        turn_id="turn-live-1",
                        fencing_epoch=1,
                        execution_kind="initial",
                        bound_agent_id="agent-1",
                    ),
                ),
                routing=TraceRoutingSelection(
                    prompt_classification="research",
                    required_capabilities=("general",),
                    selected_agent_id="agent-1",
                    dispatch_target="agent-1",
                ),
                unattached_telemetry=(
                    TraceUnattachedTelemetry(
                        task_id="task-root-1",
                        reason="assignment_unrecognized",
                        assignment_id="assign-stale-9",
                    ),
                ),
            ),
            TraceTaskProjection(
                task_id="task-child-1",
                root_task_id="task-root-1",
                parent_task_id="task-root-1",
                turns=(
                    TraceTurnProjection(
                        task_id="task-child-1",
                        assignment_id="assign-retired-2",
                        expired_claim_id="claim-expired-2",
                        expired_assignment_id="assign-expired-2",
                        expired_fencing_epoch=3,
                        turn_identity_status="not_retained",
                        execution_kind="delegated_child",
                        outcome_id="outcome-abc",
                        terminal_status="completed",
                        proposal_id="proposal-1",
                        delegation_decision_id="decision-1",
                        wave_id="wave-1",
                    ),
                ),
            ),
        ),
    )


# 1. exact structural-status vocabulary
def test_structural_status_vocabulary_exact() -> None:
    assert TRACE_STRUCTURAL_STATUSES == frozenset({"complete", "in_progress", "unavailable"})
    for status in ("complete", "in_progress", "unavailable"):
        assert validate_structural_status(status) == status
        assert validate_structural_status(f"  {status}  ") == status


def test_structural_status_rejects_telemetry_terms() -> None:
    for bad in ("partial", "aged_out", "not_recorded", "unknown", "", "COMPLETE"):
        with pytest.raises(ValueError):
            validate_structural_status(bad)


# 2. exact telemetry-status vocabulary
def test_telemetry_status_vocabulary_exact() -> None:
    assert TRACE_TELEMETRY_STATUSES == frozenset(
        {"complete", "partial", "aged_out", "not_recorded"}
    )
    for status in ("complete", "partial", "aged_out", "not_recorded"):
        assert validate_telemetry_status(status) == status


def test_telemetry_status_rejects_structural_and_history_terms() -> None:
    for bad in ("unavailable", "in_progress", "no_inference_recorded", "unknown", ""):
        with pytest.raises(ValueError):
            validate_telemetry_status(bad)
    assert trace_telemetry_to_history_status("not_recorded") == "no_inference_recorded"
    assert INFERENCE_HISTORY_NO_RECORD_STATUS == "no_inference_recorded"
    assert trace_telemetry_to_history_status("complete") is None
    assert trace_telemetry_to_history_status("partial") is None
    assert trace_telemetry_to_history_status("aged_out") is None


# 3. trace contract version validation
def test_trace_contract_version_exact() -> None:
    assert TRACE_CONTRACT_VERSION == 1
    assert validate_trace_version(1) == 1
    with pytest.raises(ValueError, match="Unsupported trace contract version"):
        validate_trace_version(2)
    with pytest.raises(TypeError):
        validate_trace_version(True)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        validate_trace_version("1")  # type: ignore[arg-type]


def test_root_projection_rejects_unsupported_version() -> None:
    root = _make_root()
    with pytest.raises(ValueError, match="Unsupported trace contract version"):
        TraceRootProjection.from_dict({**root.to_dict(), "version": 2})


def test_root_projection_defaults_missing_version() -> None:
    root = _make_root()
    data = root.to_dict()
    del data["version"]
    assert TraceRootProjection.from_dict(data) == root


# 4. valid minimal root trace representation
def test_valid_minimal_root_trace() -> None:
    root = TraceRootProjection(
        root_task_id="task-root-1",
        structural_status="complete",
        telemetry_status="not_recorded",
        tasks=(TraceTaskProjection(task_id="task-root-1", root_task_id="task-root-1"),),
    )
    data = root.to_dict()
    assert data == {
        "version": 1,
        "root_task_id": "task-root-1",
        "structural_status": "complete",
        "telemetry_status": "not_recorded",
        "tasks": [{"task_id": "task-root-1", "root_task_id": "task-root-1"}],
    }
    reject_forbidden_trace_fields(data, "minimal root trace")
    assert TraceRootProjection.from_dict(data) == root


def test_root_requires_root_entry_and_matching_lineage() -> None:
    child = TraceTaskProjection(
        task_id="task-child-1",
        root_task_id="task-root-1",
        parent_task_id="task-root-1",
    )
    with pytest.raises(ValueError, match="exactly the root entry"):
        TraceRootProjection(
            root_task_id="task-root-1",
            structural_status="complete",
            telemetry_status="complete",
            tasks=(child,),
        )
    with pytest.raises(ValueError, match="must match the envelope"):
        TraceRootProjection(
            root_task_id="task-other",
            structural_status="complete",
            telemetry_status="complete",
            tasks=(TraceTaskProjection(task_id="task-root-1", root_task_id="task-root-1"),),
        )


# 5. valid root-plus-child representation
def test_valid_root_plus_child_trace() -> None:
    root = TraceRootProjection(
        root_task_id="task-root-1",
        structural_status="in_progress",
        telemetry_status="partial",
        tasks=(
            TraceTaskProjection(
                task_id="task-root-1",
                root_task_id="task-root-1",
                child_task_ids=("task-child-1",),
            ),
            TraceTaskProjection(
                task_id="task-child-1",
                root_task_id="task-root-1",
                parent_task_id="task-root-1",
            ),
        ),
    )
    data = root.to_dict()
    assert data["tasks"][0]["child_task_ids"] == ["task-child-1"]
    assert "parent_task_id" not in data["tasks"][0]
    assert data["tasks"][1]["parent_task_id"] == "task-root-1"
    assert TraceRootProjection.from_dict(data) == root


def test_child_lineage_invariants() -> None:
    with pytest.raises(ValueError, match="root tasks must have root_task_id equal to task_id"):
        TraceTaskProjection(task_id="task-root-1", root_task_id="task-other")
    with pytest.raises(ValueError, match="must not equal task_id"):
        TraceTaskProjection(
            task_id="task-child-1",
            root_task_id="task-root-1",
            parent_task_id="task-child-1",
        )
    with pytest.raises(ValueError, match="Duplicate child task ID"):
        TraceTaskProjection(
            task_id="task-root-1",
            root_task_id="task-root-1",
            child_task_ids=("task-child-1", "task-child-1"),
        )


# 6. active-turn correlation
def test_active_turn_correlation() -> None:
    turn = TraceTurnProjection(
        task_id="task-root-1",
        assignment_id="assign-live-1",
        claim_id="claim-live-1",
        turn_id="turn-live-1",
        fencing_epoch=1,
        continuation_version=None,
        execution_kind="initial",
        bound_agent_id="agent-1",
    )
    data = turn.to_dict()
    assert data["assignment_id"] == "assign-live-1"
    assert data["claim_id"] == "claim-live-1"
    assert data["turn_id"] == "turn-live-1"
    assert data["fencing_epoch"] == 1
    assert "turn_identity_status" not in data
    assert "expired_assignment_id" not in data
    assert TraceTurnProjection.from_dict(data) == turn


# 7. retired-turn correlation using assignment_id
def test_retired_turn_correlation_uses_assignment_id() -> None:
    turn = TraceTurnProjection(
        task_id="task-child-1",
        assignment_id="assign-retired-2",
        expired_assignment_id="assign-expired-2",
        expired_claim_id="claim-expired-2",
        expired_fencing_epoch=3,
        outcome_id="outcome-abc",
        completion_command_id="cmd-1",
        terminal_status="failed",
        failure_code="EXECUTION_FAILED",
        safe_summary="Task execution failed.",
        turn_identity_status="not_retained",
    )
    data = turn.to_dict()
    assert data["assignment_id"] == "assign-retired-2"
    assert "turn_id" not in data
    assert data["turn_identity_status"] == "not_retained"
    assert TraceTurnProjection.from_dict(data) == turn


def test_retired_turn_may_retain_turn_id_from_telemetry() -> None:
    turn = TraceTurnProjection(
        task_id="task-child-1",
        assignment_id="assign-retired-2",
        turn_id="turn-old-7",
    )
    assert turn.to_dict()["turn_id"] == "turn-old-7"
    assert "turn_identity_status" not in turn.to_dict()


# 8. optional turn_id
def test_turn_id_optional_and_absent_when_unknown() -> None:
    without = TraceTurnProjection(task_id="task-1", assignment_id="assign-1")
    assert "turn_id" not in without.to_dict()
    assert "turn_identity_status" not in without.to_dict()
    assert TraceTurnProjection.from_dict(without.to_dict()) == without


# 9. turn_identity_status = "not_retained" semantics
def test_not_retained_marker_semantics() -> None:
    assert TURN_IDENTITY_NOT_RETAINED == "not_retained"
    assert ALLOWED_TURN_IDENTITY_STATUSES == frozenset({"not_retained"})
    turn = TraceTurnProjection(
        task_id="task-1", assignment_id="assign-1", turn_identity_status="not_retained"
    )
    assert turn.to_dict() == {
        "task_id": "task-1",
        "assignment_id": "assign-1",
        "turn_identity_status": "not_retained",
    }
    with pytest.raises(ValueError, match="mutually exclusive"):
        TraceTurnProjection(
            task_id="task-1",
            assignment_id="assign-1",
            turn_id="turn-1",
            turn_identity_status="not_retained",
        )
    with pytest.raises(ValueError, match="Unsupported turn_identity_status"):
        TraceTurnProjection(
            task_id="task-1", assignment_id="assign-1", turn_identity_status="lost"
        )


# 10. legitimate complete absence for a pre-assignment timeout path
def test_pre_assignment_timeout_path_carries_no_turn_identifiers() -> None:
    task = TraceTaskProjection(task_id="task-child-9", root_task_id="task-root-1",
                               parent_task_id="task-root-1")
    data = task.to_dict()
    assert data == {
        "task_id": "task-child-9",
        "root_task_id": "task-root-1",
        "parent_task_id": "task-root-1",
    }
    for absent in (
        "turns",
        "assignment_id",
        "claim_id",
        "turn_id",
        "fencing_epoch",
        "expired_assignment_id",
        "expired_claim_id",
        "expired_fencing_epoch",
    ):
        assert absent not in data
        assert absent not in _walk_keys(data)
    assert TraceTaskProjection.from_dict(data) == task


# 11. preservation of each expired_* field without normalization
def test_expired_fields_preserved_without_normalization() -> None:
    turn = TraceTurnProjection(
        task_id="task-1",
        assignment_id="assign-new-1",
        expired_assignment_id="assign-old-1",
        claim_id="claim-new-1",
        expired_claim_id="claim-old-1",
        fencing_epoch=5,
        expired_fencing_epoch=4,
    )
    data = turn.to_dict()
    assert data["assignment_id"] == "assign-new-1"
    assert data["expired_assignment_id"] == "assign-old-1"
    assert data["claim_id"] == "claim-new-1"
    assert data["expired_claim_id"] == "claim-old-1"
    assert data["fencing_epoch"] == 5
    assert data["expired_fencing_epoch"] == 4
    assert TraceTurnProjection.from_dict(data) == turn


def test_claim_expiry_keeps_claim_id_name_distinct_from_expired_claim_id() -> None:
    turn = TraceTurnProjection(
        task_id="task-1", assignment_id="assign-1", expired_claim_id="claim-old-1"
    )
    data = turn.to_dict()
    assert "claim_id" not in data
    assert data["expired_claim_id"] == "claim-old-1"


# 12. rejection of fabricated or unsupported identifiers
@pytest.mark.parametrize(
    "fabricated",
    (
        "routing_decision_id",
        "contribution_bundle_id",
        "barrier_resolution_id",
        "wave_resolution_id",
        "rejected_proposal_id",
    ),
)
def test_fabricated_identifiers_rejected_at_every_level(fabricated: str) -> None:
    with pytest.raises(TypeError, match="unexpected TraceTurnProjection fields"):
        TraceTurnProjection.from_dict(
            {"task_id": "task-1", "assignment_id": "assign-1", fabricated: "x"}
        )
    with pytest.raises(TypeError, match="unexpected TraceTaskProjection fields"):
        TraceTaskProjection.from_dict(
            {"task_id": "task-1", "root_task_id": "task-1", fabricated: "x"}
        )
    with pytest.raises(TypeError, match="unexpected TraceRootProjection fields"):
        TraceRootProjection.from_dict(
            {
                "root_task_id": "task-1",
                "structural_status": "complete",
                "telemetry_status": "complete",
                "tasks": [{"task_id": "task-1", "root_task_id": "task-1"}],
                fabricated: "x",
            }
        )


def test_routing_rejects_rationale_and_candidates() -> None:
    # Both keys are denylisted, so the nested fail-closed scan fires
    # before unknown-field rejection.
    with pytest.raises(ValueError, match="Denylisted trace field"):
        TraceRoutingSelection.from_dict(
            {
                "prompt_classification": "research",
                "required_capabilities": ["general"],
                "rationale": "because",
                "candidates_evaluated": [],
            }
        )
    with pytest.raises(TypeError, match="unexpected TraceRoutingSelection fields"):
        TraceRoutingSelection.from_dict(
            {
                "prompt_classification": "research",
                "required_capabilities": ["general"],
                "routing_decision_id": "fabricated",
            }
        )


# 13. exact telemetry join-key semantics
def test_join_requires_exact_task_and_assignment_agreement() -> None:
    authoritative = {"assign-live-1", "assign-retired-2"}
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-1",
            telemetry_task_id="task-1",
            telemetry_assignment_id="assign-live-1",
            authoritative_assignment_ids=authoritative,
        )
        is True
    )
    assert (
        can_attach_telemetry_to_turn(
            task_id="  task-1  ",
            telemetry_task_id="task-1",
            telemetry_assignment_id="  assign-live-1 ",
            authoritative_assignment_ids=authoritative,
        )
        is True
    )
    # Unknown, stale, or absent assignment_id never attaches.
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-1",
            telemetry_task_id="task-1",
            telemetry_assignment_id="assign-unknown-9",
            authoritative_assignment_ids=authoritative,
        )
        is False
    )
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-1",
            telemetry_task_id="task-1",
            telemetry_assignment_id=None,
            authoritative_assignment_ids=authoritative,
        )
        is False
    )
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-1",
            telemetry_task_id="task-1",
            telemetry_assignment_id="   ",
            authoritative_assignment_ids=authoritative,
        )
        is False
    )
    # Cross-task misattribution is prohibited even when the assignment
    # is authoritative for a different task.
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-2",
            telemetry_task_id="task-2",
            telemetry_assignment_id="assign-live-1",
            authoritative_assignment_ids={"assign-other-3"},
        )
        is False
    )
    # Mapping evidence is accepted; ambiguous (multi-task) joins stay scoped.
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-1",
            telemetry_task_id="task-1",
            telemetry_assignment_id="assign-live-1",
            authoritative_assignment_ids={"assign-live-1": "task-1"},
        )
        is True
    )


# 14. rejection of task-only or turn-only attachment authority
def test_task_only_join_is_prohibited() -> None:
    assert (
        can_attach_telemetry_to_turn(
            task_id="task-1",
            telemetry_task_id="task-1",
            telemetry_assignment_id=None,
            authoritative_assignment_ids={"assign-live-1"},
        )
        is False
    )


def test_turn_only_join_is_prohibited_and_turn_id_never_authorizes() -> None:
    without_turn = can_attach_telemetry_to_turn(
        task_id="task-1",
        telemetry_task_id="task-mismatch",
        telemetry_assignment_id="assign-live-1",
        authoritative_assignment_ids={"assign-live-1"},
    )
    with_turn = can_attach_telemetry_to_turn(
        task_id="task-1",
        telemetry_task_id="task-mismatch",
        telemetry_assignment_id="assign-live-1",
        authoritative_assignment_ids={"assign-live-1"},
        turn_id="turn-live-1",
    )
    assert without_turn is False
    assert with_turn is False
    assert with_turn == without_turn
    # turn_id corroboration never changes the authorized decision either way.
    authorized_without = can_attach_telemetry_to_turn(
        task_id="task-1",
        telemetry_task_id="task-1",
        telemetry_assignment_id="assign-live-1",
        authoritative_assignment_ids={"assign-live-1"},
    )
    authorized_with = can_attach_telemetry_to_turn(
        task_id="task-1",
        telemetry_task_id="task-1",
        telemetry_assignment_id="assign-live-1",
        authoritative_assignment_ids={"assign-live-1"},
        turn_id="turn-live-1",
    )
    assert authorized_without is True
    assert authorized_with is True


# 15. preservation of safe unmatched telemetry at task level
def test_unmatched_telemetry_stays_task_level_with_partial_status() -> None:
    assert TELEMETRY_STATUS_FOR_UNATTACHED_TELEMETRY == "partial"
    assert ALLOWED_UNATTACHED_TELEMETRY_REASONS == frozenset(
        {"assignment_absent", "assignment_unrecognized", "assignment_ambiguous"}
    )
    item = TraceUnattachedTelemetry(
        task_id="task-1", reason="assignment_unrecognized", assignment_id="assign-stale-9"
    )
    assert item.to_dict() == {
        "task_id": "task-1",
        "reason": "assignment_unrecognized",
        "assignment_id": "assign-stale-9",
    }
    assert not hasattr(item, "turn_id")
    assert not hasattr(item, "turn_identity_status")
    absent_reason = TraceUnattachedTelemetry(task_id="task-1", reason="assignment_absent")
    assert "assignment_id" not in absent_reason.to_dict()
    with pytest.raises(ValueError, match="Unsupported reason"):
        TraceUnattachedTelemetry(task_id="task-1", reason="fabricated")
    # Unmatched telemetry never fabricates a turn and never moves structural status.
    task = TraceTaskProjection(
        task_id="task-1",
        root_task_id="task-1",
        unattached_telemetry=(item,),
    )
    task_data = task.to_dict()
    assert "turns" not in task_data
    assert task_data["unattached_telemetry"][0]["reason"] == "assignment_unrecognized"
    root = TraceRootProjection(
        root_task_id="task-1",
        structural_status="complete",
        telemetry_status=TELEMETRY_STATUS_FOR_UNATTACHED_TELEMETRY,
        tasks=(task,),
    )
    assert root.structural_status == "complete"
    assert root.telemetry_status == "partial"


# 16. allowlisted response keys
def test_allowlisted_response_keys_pass_nested_scan() -> None:
    for key in TRACE_RESPONSE_ALLOWLIST:
        reject_forbidden_trace_fields({key: "value"}, f"allowlist key {key}")
    data = _make_root().to_dict()
    reject_forbidden_trace_fields(data, "representative trace-v1 response")
    assert set(_walk_keys(data)) <= set(TRACE_RESPONSE_ALLOWLIST)


# 17. every denylisted exact field/alias
def test_every_denylisted_field_rejected() -> None:
    assert len(TRACE_RESPONSE_DENYLIST) > 0
    for field in TRACE_RESPONSE_DENYLIST:
        assert normalize_trace_field_key(field) == field
        with pytest.raises(ValueError, match="Denylisted trace field"):
            reject_forbidden_trace_fields({field: "value"}, "denylist coverage")


def test_denylist_aliases_normalize_across_delimiter_and_case() -> None:
    for alias in (
        "runtimePrincipalId",
        "runtime-principal-id",
        "runtime_principal_id",
        "Runtime_Principal_ID",
        "  detail  ",
        "PROMPT",
        "candidatesEvaluated",
        "assignmentProof",
        "proofDigest",
        "finalSelectionReason",
    ):
        with pytest.raises(ValueError, match="Denylisted trace field"):
            reject_forbidden_trace_fields({alias: "value"}, "alias coverage")


def test_minimum_adr_denylist_rows_covered() -> None:
    required = {
        "detail": "AgentEvent.detail",
        "prompt": "task-input content",
        "output": "specialist/task output",
        "evidence": "evidence",
        "sources": "source content",
        "source_urls": "source URLs",
        "artifact_references": "artifact references",
        "continuation_context": "continuation context",
        "control_fields": "continuation control payloads",
        "routing_decision": "unrestricted routing dictionaries",
        "candidates_evaluated": "candidates_evaluated",
        "rationale": "routing rationale",
        "final_selection_reason": "free-text provenance",
        "assignment_proof": "assignment_proof",
        "proof_digest": "proof_digest",
        "token": "tokens",
        "authorization": "authorization headers",
        "credentials": "credential configuration",
        "runtime_principal_id": "principal identity",
        "operator_principal_id": "operator principal",
        "principal_id": "bare principal_id",
        "issued_to_principal_id": "grant principal",
        "credential_subjects": "credential subjects",
        "authentication_subjects": "authentication subjects",
        "principal_digests": "principal digests",
        "authentication_claims": "raw authentication claims",
        "traceback": "tracebacks",
        "provider_response": "provider response bodies",
    }
    for field in required:
        assert field in TRACE_RESPONSE_DENYLIST, field
        with pytest.raises(ValueError, match="Denylisted trace field"):
            reject_forbidden_trace_fields({field: "value"}, "ADR minimum coverage")


# 18. nested forbidden-field rejection
def test_nested_forbidden_field_rejection() -> None:
    nested = {"tasks": [{"turns": [{"runtime_principal_id": "principal-1"}]}]}
    with pytest.raises(ValueError, match="Denylisted trace field"):
        reject_forbidden_trace_fields(nested, "nested trace response")
    deep = {"tasks": [{"routing": {"candidates_evaluated": []}}]}
    with pytest.raises(ValueError, match="Denylisted trace field"):
        reject_forbidden_trace_fields(deep, "nested routing")
    in_list = [{"detail": "raw event text"}]
    with pytest.raises(ValueError, match="Denylisted trace field"):
        reject_forbidden_trace_fields(in_list, "telemetry list")
    # Increment 3A raises the bounded depth to 8 for per-turn telemetry
    # nesting (tasks -> turns -> telemetry -> attempts -> leaf); depth must
    # still fail closed beyond that bound.
    with pytest.raises(ValueError, match="maximum structural nesting depth"):
        reject_forbidden_trace_fields(
            {"a": {"b": {"c": {"d": {"e": {"f": {"g": {"h": {"i": {"detail": 1}}}}}}}}}},
            "depth",
        )


def test_denylist_scans_values_not_just_top_level() -> None:
    data = _make_root().to_dict()
    poisoned = json.loads(json.dumps(data))
    poisoned["tasks"][0]["turns"][0]["proof_digest"] = "f" * 64
    with pytest.raises(ValueError, match="Denylisted trace field"):
        TraceRootProjection.from_dict(poisoned)


# 19. broad substring matching is not used
def test_no_broad_substring_matching_over_principal_actor_subject() -> None:
    for allowed in ("bound_agent_id", "selected_agent_id", "dispatch_target", "agent_id"):
        reject_forbidden_trace_fields({allowed: "agent-1"}, "allowed executor identifier")
    assert "bound_agent_id" not in TRACE_RESPONSE_DENYLIST
    assert "selected_agent_id" not in TRACE_RESPONSE_DENYLIST
    assert "dispatch_target" not in TRACE_RESPONSE_DENYLIST
    assert "agent_id" not in TRACE_RESPONSE_DENYLIST
    # Exact enumeration still catches the real principal spellings.
    for denied in (
        "principal_id",
        "runtime_principal_id",
        "operator_principal_id",
        "issued_to_principal_id",
        "credential_subjects",
        "authentication_subjects",
        "subject",
        "subjects",
        "actor",
        "actors",
        "principal",
    ):
        assert denied in TRACE_RESPONSE_DENYLIST, denied


# 20. no raw principal identity or proof material is serializable
def test_no_denylisted_key_serializes_through_trace_response() -> None:
    data = _make_root().to_dict()
    for key in _walk_keys(data):
        assert normalize_trace_field_key(key) not in TRACE_RESPONSE_DENYLIST, key
    serialized = json.dumps(data)
    for forbidden_value_marker in (
        "runtime_principal_id",
        "operator_principal_id",
        "issued_to_principal_id",
        "assignment_proof",
        "proof_digest",
        "candidates_evaluated",
        "rationale",
        "detail",
    ):
        assert f'"{forbidden_value_marker}"' not in serialized


def test_routing_selection_holds_identifiers_only() -> None:
    routing = TraceRoutingSelection(
        prompt_classification="research",
        required_capabilities=("general", "research"),
        selected_agent_id="agent-7",
        dispatch_target="agent-7",
    )
    data = routing.to_dict()
    assert set(data) <= {"prompt_classification", "required_capabilities",
                         "selected_agent_id", "dispatch_target"}
    assert TraceRoutingSelection.from_json(routing.to_json()) == routing


# 21. complete one-preferred-source coverage
def test_one_preferred_source_for_every_projected_field() -> None:
    assert set(TRACE_FIELD_SOURCES) == set(TRACE_RESPONSE_ALLOWLIST)
    assert len(TRACE_FIELD_SOURCES) == len(TRACE_RESPONSE_ALLOWLIST)
    allowed_activities = {"active", "retired", "both", "projection", "immutable"}
    for field, source in TRACE_FIELD_SOURCES.items():
        assert isinstance(source, TraceFieldSource)
        assert source.response_field == field
        assert source.meaning.strip(), field
        assert source.preferred_source.strip(), field
        assert source.activity in allowed_activities, field
        assert source.cardinality.strip(), field
        assert type(source.restricted) is bool


def test_structural_fields_distinguished_from_operator_correlation() -> None:
    unrestricted = {
        "version",
        "root_task_id",
        "structural_status",
        "telemetry_status",
        "tasks",
        "task_id",
        "parent_task_id",
        "child_task_ids",
        "turns",
        "turn_identity_status",
        "execution_kind",
        "reason",
    }
    for field, source in TRACE_FIELD_SOURCES.items():
        if field in unrestricted:
            assert source.restricted is False, field
        else:
            assert source.restricted is True, field
    assert TRACE_FIELD_SOURCES["assignment_id"].activity == "both"
    assert TRACE_FIELD_SOURCES["assignment_id"].cardinality == "required_per_turn"
    assert TRACE_FIELD_SOURCES["expired_assignment_id"].activity == "retired"
    assert TRACE_FIELD_SOURCES["claim_id"].cardinality == "optional"


# 22. separation of validation-only records from projected fields
def test_validation_only_records_kept_separate() -> None:
    assert len(TRACE_VALIDATION_ONLY_SOURCES) > 0
    for entry in TRACE_VALIDATION_ONLY_SOURCES:
        assert isinstance(entry, str) and entry.strip()
    joined = "\n".join(TRACE_VALIDATION_ONLY_SOURCES)
    assert "task.routing" in joined
    assert "task.claim_expiry" in joined
    assert "task.recovery_decision" in joined
    assert "barrier" in joined
    assert "Contribution" in joined or "contribution" in joined
    # Validation-only material never overlaps the projected response keys.
    for key in TRACE_RESPONSE_ALLOWLIST:
        assert key not in TRACE_VALIDATION_ONLY_SOURCES
    turn_fields = set(TraceTurnProjection(task_id="t", assignment_id="a").to_dict())
    assert "proof_digest" not in turn_fields
    assert "principal_id" not in turn_fields
    assert not hasattr(TraceTurnProjection, "proof_digest")


# 23. explicit acceptance of trace_reader in principal capability validation
def _principal_config(*capabilities: str) -> dict[str, dict[str, object]]:
    return {
        "operator-reader-1": {
            "bound_agent_id": "agent-operator-reader-1",
            "token_digest": "a" * 64,
            "authorized_capabilities": list(capabilities),
            "active": True,
        }
    }


def test_trace_reader_recognized_when_explicitly_configured() -> None:
    assert "trace_reader" in RECOGNIZED_CAPABILITIES
    validated = validate_principal_config_registry(_principal_config("trace_reader"))
    assert validated["operator-reader-1"]["authorized_capabilities"] == ("trace_reader",)
    principal = RuntimePrincipal(
        principal_id="operator-reader-1",
        bound_agent_id="agent-operator-reader-1",
        authorized_capabilities=("trace_reader",),
    )
    assert principal.has_capability("trace_reader") is True


def test_trace_reader_distinct_from_execution_and_mutation_capabilities() -> None:
    for capability in ("general", "research", "analysis"):
        validated = validate_principal_config_registry(_principal_config(capability))
        principal = RuntimePrincipal(
            principal_id="operator-reader-1",
            bound_agent_id="agent-operator-reader-1",
            authorized_capabilities=validated["operator-reader-1"]["authorized_capabilities"],
        )
        assert principal.has_capability(capability) is True
        assert principal.has_capability("trace_reader") is False
    for capability in ("recovery_operator", "wave_cancel_operator"):
        principal = RuntimePrincipal(
            principal_id="operator-1",
            bound_agent_id="agent-operator-1",
            authorized_capabilities=(capability,),
        )
        assert principal.has_capability(capability) is True
        assert principal.has_capability("trace_reader") is False


# 24. no implicit grant of trace_reader
def test_no_implicit_grant_of_trace_reader() -> None:
    validated = validate_principal_config_registry(
        {
            "worker-1": {
                "bound_agent_id": "agent-worker-1",
                "token_digest": "b" * 64,
                "authorized_capabilities": ["general"],
                "active": True,
            },
            "research-1": {
                "bound_agent_id": "agent-research-1",
                "token_digest": "c" * 64,
                "authorized_capabilities": ["research"],
                "active": True,
            },
            "analysis-1": {
                "bound_agent_id": "agent-analysis-1",
                "token_digest": "d" * 64,
                "authorized_capabilities": ["analysis"],
                "active": True,
            },
        }
    )
    for principal_id, cfg in validated.items():
        assert "trace_reader" not in cfg["authorized_capabilities"], principal_id
    worker = RuntimePrincipal(
        principal_id="worker-1",
        bound_agent_id="agent-worker-1",
        authorized_capabilities=("general",),
    )
    assert worker.has_capability("trace_reader") is False
    # Possession of correlation identifiers grants no authority: the
    # capability check depends only on configured capabilities.
    assert worker.has_capability("assignment_id") is False


# 25. serialization round-trip behavior
def test_serialization_round_trip_consistent_with_conventions() -> None:
    root = _make_root()
    data = root.to_dict()
    assert json.loads(root.to_json()) == data
    assert root.to_json() == canonical_json_dumps(data)
    assert TraceRootProjection.from_json(root.to_json()) == root
    assert TraceRootProjection.from_dict(json.loads(json.dumps(data))) == root
    for task in root.tasks:
        assert TraceTaskProjection.from_json(task.to_json()) == task
        for turn in task.turns:
            assert TraceTurnProjection.from_json(turn.to_json()) == turn
        if task.routing is not None:
            assert TraceRoutingSelection.from_json(task.routing.to_json()) == task.routing
        for item in task.unattached_telemetry:
            assert TraceUnattachedTelemetry.from_json(item.to_json()) == item
    # Canonical JSON uses sorted keys with compact separators.
    raw = root.to_json()
    assert raw.index('"root_task_id"') < raw.index('"structural_status"')
    assert raw.index('"structural_status"') < raw.index('"tasks"')

