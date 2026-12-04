from dataclasses import FrozenInstanceError

import pytest
from agent_contracts import (
    ALLOWED_REQUIRED_CAPABILITIES,
    CLAIMABLE_WORK_CONTRACT_VERSION,
    MAX_CLAIMABLE_READ_LIMIT,
    MAX_CLAIMABLE_SEQUENCE,
    MAX_CLAIMABLE_TASK_ID_BYTES,
    ClaimableWorkCandidate,
    normalize_required_capability,
    validate_claimable_read_limit,
    validate_claimable_task_id,
)
from orchestrator.infrastructure.redis_keys import (
    claimable_work_index_key,
    claimable_work_sequence_key,
)


@pytest.mark.parametrize("capability", sorted(ALLOWED_REQUIRED_CAPABILITIES))
def test_candidate_round_trip_is_versioned_immutable_and_bounded(
    capability: str,
) -> None:
    candidate = ClaimableWorkCandidate(
        version=CLAIMABLE_WORK_CONTRACT_VERSION,
        capability=f" {capability} ",
        task_id=" task-1 ",
        sequence=1,
    )

    assert candidate.capability == capability
    assert candidate.task_id == "task-1"
    assert ClaimableWorkCandidate.from_dict(candidate.to_dict()) == candidate
    with pytest.raises(FrozenInstanceError):
        candidate.sequence = 2  # type: ignore[misc]


@pytest.mark.parametrize(
    ("value", "error"),
    [
        ("", ValueError),
        ("  ", ValueError),
        ("General", ValueError),
        ("general:*", ValueError),
        ("other", ValueError),
        (None, ValueError),
    ],
)
def test_capability_validation_fails_closed(value: object, error: type[Exception]) -> None:
    with pytest.raises(error):
        normalize_required_capability(value)  # type: ignore[arg-type]


def test_candidate_rejects_missing_extra_and_unsupported_fields() -> None:
    record = {
        "version": 1,
        "capability": "general",
        "task_id": "task-1",
        "sequence": 1,
    }

    with pytest.raises(ValueError, match="missing"):
        ClaimableWorkCandidate.from_dict(
            {key: value for key, value in record.items() if key != "version"}
        )
    with pytest.raises(TypeError, match="unexpected"):
        ClaimableWorkCandidate.from_dict({**record, "prompt": "not permitted"})
    with pytest.raises(ValueError, match="Unsupported contract version"):
        ClaimableWorkCandidate.from_dict({**record, "version": 2})
    with pytest.raises(TypeError, match="version must be an int"):
        ClaimableWorkCandidate.from_dict({**record, "version": True})


def test_task_id_limit_counts_utf8_bytes_and_rejects_invalid_values() -> None:
    exact_limit = "é" * (MAX_CLAIMABLE_TASK_ID_BYTES // 2)
    assert validate_claimable_task_id(exact_limit) == exact_limit

    with pytest.raises(ValueError, match="UTF-8 byte bound"):
        validate_claimable_task_id(f"{exact_limit}é")
    with pytest.raises(ValueError, match="must not be empty"):
        validate_claimable_task_id("  ")
    with pytest.raises(ValueError, match="valid UTF-8"):
        validate_claimable_task_id("\ud800")


@pytest.mark.parametrize("sequence", [0, -1, MAX_CLAIMABLE_SEQUENCE + 1, True])
def test_candidate_rejects_invalid_sequences(sequence: int) -> None:
    with pytest.raises((TypeError, ValueError)):
        ClaimableWorkCandidate(1, "general", "task-1", sequence)


def test_candidate_accepts_maximum_exact_sequence() -> None:
    candidate = ClaimableWorkCandidate(
        CLAIMABLE_WORK_CONTRACT_VERSION,
        "general",
        "task-1",
        MAX_CLAIMABLE_SEQUENCE,
    )
    assert candidate.sequence == MAX_CLAIMABLE_SEQUENCE


@pytest.mark.parametrize("limit", [0, -1, MAX_CLAIMABLE_READ_LIMIT + 1, True, 1.5])
def test_read_limit_rejects_values_outside_the_contract(limit: object) -> None:
    with pytest.raises((TypeError, ValueError)):
        validate_claimable_read_limit(limit)  # type: ignore[arg-type]


@pytest.mark.parametrize("limit", [1, MAX_CLAIMABLE_READ_LIMIT])
def test_read_limit_accepts_contract_boundaries(limit: int) -> None:
    assert validate_claimable_read_limit(limit) == limit


@pytest.mark.parametrize("capability", sorted(ALLOWED_REQUIRED_CAPABILITIES))
def test_key_builders_are_versioned_partitioned_and_deterministic(
    capability: str,
) -> None:
    index_key = claimable_work_index_key(f" {capability} ")
    sequence_key = claimable_work_sequence_key(capability)

    assert index_key == f"task.claimable_v{CLAIMABLE_WORK_CONTRACT_VERSION}:{capability}"
    assert sequence_key == (
        f"task.claimable_sequence_v{CLAIMABLE_WORK_CONTRACT_VERSION}:{capability}"
    )
    assert index_key != sequence_key
    assert claimable_work_index_key(capability) == index_key


@pytest.mark.parametrize("capability", ["", "GENERAL", "research:*", "general:other", "🧪"])
def test_key_builders_reject_unrecognized_capabilities(capability: str) -> None:
    with pytest.raises(ValueError):
        claimable_work_index_key(capability)
    with pytest.raises(ValueError):
        claimable_work_sequence_key(capability)
