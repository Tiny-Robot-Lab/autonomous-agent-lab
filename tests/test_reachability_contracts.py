from dataclasses import FrozenInstanceError

import pytest
from agent_contracts import (
    MAX_CLAIMED_UNACKNOWLEDGED_DELIVERY_BYTES,
    MAX_PENDING_DISPATCH_INTENT_BYTES,
    MAX_REACHABILITY_READ_LIMIT,
    REACHABILITY_CONTRACT_VERSION,
    ClaimedUnacknowledgedDelivery,
    PendingDispatchIntent,
    timestamp_to_epoch_microseconds,
    validate_reachability_read_limit,
)
from orchestrator.infrastructure.redis_keys import (
    delivery_expiry_index_key,
    delivery_expiry_record_key,
    pending_dispatch_index_key,
    pending_dispatch_record_key,
)


def _pending(**overrides: object) -> PendingDispatchIntent:
    values: dict[str, object] = {
        "version": REACHABILITY_CONTRACT_VERSION,
        "task_id": "task-1",
        "required_capability": "general",
    }
    values.update(overrides)
    return PendingDispatchIntent(**values)  # type: ignore[arg-type]


def _delivery(**overrides: object) -> ClaimedUnacknowledgedDelivery:
    values: dict[str, object] = {
        "version": REACHABILITY_CONTRACT_VERSION,
        "task_id": "task-1",
        "assignment_id": "assign-1",
        "fencing_epoch": 4,
        "delivery_expires_at": "2026-12-03T20:00:00Z",
        "prior_claimable_status": "pending",
        "required_capability": "research",
        "continuation_version": None,
    }
    values.update(overrides)
    return ClaimedUnacknowledgedDelivery(**values)  # type: ignore[arg-type]


def test_pending_dispatch_contract_is_canonical_bounded_and_immutable() -> None:
    intent = _pending(task_id=" task-1 ", required_capability=" general ")

    assert intent.task_id == "task-1"
    assert intent.required_capability == "general"
    assert PendingDispatchIntent.from_json(intent.to_json()) == intent
    assert intent.to_json() == PendingDispatchIntent.from_dict(intent.to_dict()).to_json()
    assert set(intent.to_dict()) == {"version", "task_id", "required_capability"}
    with pytest.raises(FrozenInstanceError):
        intent.task_id = "task-2"  # type: ignore[misc]


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"version": True}, TypeError),
        ({"version": 2}, ValueError),
        ({"task_id": " "}, ValueError),
        ({"required_capability": "general:*"}, ValueError),
    ],
)
def test_pending_dispatch_contract_rejects_invalid_fields(
    changes: dict[str, object], error: type[Exception]
) -> None:
    values = _pending().to_dict()
    values.update(changes)
    with pytest.raises(error):
        PendingDispatchIntent.from_dict(values)


def test_pending_dispatch_contract_rejects_missing_extra_duplicate_and_oversized_fields() -> None:
    values = _pending().to_dict()
    with pytest.raises(ValueError, match="missing"):
        PendingDispatchIntent.from_dict({key: value for key, value in values.items() if key != "version"})
    with pytest.raises(TypeError, match="unexpected"):
        PendingDispatchIntent.from_dict({**values, "prompt": "not permitted"})
    with pytest.raises(ValueError, match="duplicate"):
        PendingDispatchIntent.from_json(
            '{"version":1,"task_id":"task-1","task_id":"task-2",'
            '"required_capability":"general"}'
        )
    with pytest.raises(ValueError, match="byte bound"):
        PendingDispatchIntent.from_json(" " * (MAX_PENDING_DISPATCH_INTENT_BYTES + 1))


def test_delivery_expiry_contract_binds_claim_and_canonicalizes_deadline() -> None:
    delivery = _delivery(
        delivery_expires_at="2026-12-03T12:00:00-08:00",
    )

    assert delivery.delivery_expires_at == "2026-12-03T20:00:00.000000Z"
    assert ClaimedUnacknowledgedDelivery.from_json(delivery.to_json()) == delivery
    assert set(delivery.to_dict()) == {
        "version",
        "task_id",
        "assignment_id",
        "fencing_epoch",
        "delivery_expires_at",
        "prior_claimable_status",
        "required_capability",
        "continuation_version",
    }
    assert "proof" not in delivery.to_json().lower()
    assert "credential" not in delivery.to_json().lower()
    assert "prompt" not in delivery.to_json().lower()


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        ({"version": 0}, ValueError),
        ({"assignment_id": " "}, ValueError),
        ({"fencing_epoch": True}, TypeError),
        ({"fencing_epoch": 0}, ValueError),
        ({"prior_claimable_status": "working"}, ValueError),
        ({"required_capability": "analysis:*"}, ValueError),
        ({"delivery_expires_at": "2026-12-03T20:00:00"}, ValueError),
        ({"continuation_version": 1}, ValueError),
    ],
)
def test_delivery_expiry_contract_rejects_invalid_binding(
    changes: dict[str, object], error: type[Exception]
) -> None:
    values = _delivery().to_dict()
    values.update(changes)
    with pytest.raises(error):
        ClaimedUnacknowledgedDelivery.from_dict(values)


def test_delivery_expiry_contract_requires_continuation_version_for_resumable() -> None:
    with pytest.raises(ValueError, match="required for resumable"):
        _delivery(prior_claimable_status="resumable")

    continuation = _delivery(
        prior_claimable_status="resumable",
        continuation_version=2,
    )
    assert continuation.continuation_version == 2


def test_delivery_expiry_contract_rejects_unknown_missing_and_oversized_data() -> None:
    values = _delivery().to_dict()
    with pytest.raises(ValueError, match="missing"):
        ClaimedUnacknowledgedDelivery.from_dict(
            {key: value for key, value in values.items() if key != "version"}
        )
    with pytest.raises(TypeError, match="unexpected"):
        ClaimedUnacknowledgedDelivery.from_dict({**values, "proof_digest": "forbidden"})
    with pytest.raises(ValueError, match="byte bound"):
        ClaimedUnacknowledgedDelivery.from_json(
            " " * (MAX_CLAIMED_UNACKNOWLEDGED_DELIVERY_BYTES + 1)
        )


@pytest.mark.parametrize("limit", [0, -1, MAX_REACHABILITY_READ_LIMIT + 1, True, 1.5])
def test_reachability_read_limit_rejects_unbounded_or_invalid_values(limit: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_reachability_read_limit(limit)  # type: ignore[arg-type]


def test_reachability_read_limit_and_timestamp_scores_have_exact_boundaries() -> None:
    assert validate_reachability_read_limit(MAX_REACHABILITY_READ_LIMIT) == (
        MAX_REACHABILITY_READ_LIMIT
    )
    assert timestamp_to_epoch_microseconds("1970-01-01T00:00:00.000001Z") == 1
    with pytest.raises(ValueError, match="exact Redis sorted-set score range"):
        timestamp_to_epoch_microseconds("1969-12-31T23:59:59Z")


def test_reachability_keys_are_versioned_partitioned_and_escape_task_ids() -> None:
    assert pending_dispatch_index_key("general") == "task.pending_dispatch_v1:general"
    assert delivery_expiry_index_key("research") == "task.delivery_expiry_v1:research"
    assert "*" not in pending_dispatch_record_key("task:*")
    assert "*" not in delivery_expiry_record_key("task:*", "assignment-1", 1)
    assert pending_dispatch_record_key("task-1") != pending_dispatch_record_key("task-2")
    assert delivery_expiry_record_key("task-1", "assignment-1", 1) != (
        delivery_expiry_record_key("task-2", "assignment-1", 1)
    )
    assert delivery_expiry_record_key("task-1", "assignment-1", 1) != (
        delivery_expiry_record_key("task-1", "assignment-2", 1)
    )
    assert delivery_expiry_record_key("task-1", "assignment-1", 1) != (
        delivery_expiry_record_key("task-1", "assignment-1", 2)
    )


@pytest.mark.parametrize("capability", ["", "GENERAL", "research:*", "unknown"])
def test_reachability_key_builders_reject_invalid_capabilities(capability: str) -> None:
    with pytest.raises(ValueError):
        pending_dispatch_index_key(capability)
    with pytest.raises(ValueError):
        delivery_expiry_index_key(capability)
