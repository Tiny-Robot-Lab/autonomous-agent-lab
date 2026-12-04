from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .required_capability import (
    normalize_required_capability,
)

CLAIMABLE_WORK_CONTRACT_VERSION = 1
MAX_CLAIMABLE_TASK_ID_BYTES = 256
MAX_CLAIMABLE_SEQUENCE = 2**53 - 1
MAX_CLAIMABLE_READ_LIMIT = 32


def validate_claimable_task_id(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"task_id must be a str, got {type(value).__name__}")
    task_id = value.strip()
    if not task_id:
        raise ValueError("task_id must not be empty")
    try:
        task_id_bytes = task_id.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError("task_id must be valid UTF-8") from exc
    if len(task_id_bytes) > MAX_CLAIMABLE_TASK_ID_BYTES:
        raise ValueError(
            f"task_id exceeds maximum UTF-8 byte bound of {MAX_CLAIMABLE_TASK_ID_BYTES} bytes"
        )
    return task_id


def validate_claimable_read_limit(value: int) -> int:
    if type(value) is bool or not isinstance(value, int):
        raise TypeError(f"limit must be an int, got {type(value).__name__}")
    if not 1 <= value <= MAX_CLAIMABLE_READ_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_CLAIMABLE_READ_LIMIT}, got {value}")
    return value


@dataclass(frozen=True)
class ClaimableWorkCandidate:
    """A bounded, non-authoritative candidate from a capability work index."""

    version: int
    capability: str
    task_id: str
    sequence: int

    def __post_init__(self) -> None:
        if type(self.version) is bool or not isinstance(self.version, int):
            raise TypeError(f"version must be an int, got {type(self.version).__name__}")
        if self.version != CLAIMABLE_WORK_CONTRACT_VERSION:
            raise ValueError(f"Unsupported contract version: {self.version}")

        object.__setattr__(self, "capability", normalize_required_capability(self.capability))
        object.__setattr__(self, "task_id", validate_claimable_task_id(self.task_id))

        if type(self.sequence) is bool or not isinstance(self.sequence, int):
            raise TypeError(f"sequence must be an int, got {type(self.sequence).__name__}")
        if not 1 <= self.sequence <= MAX_CLAIMABLE_SEQUENCE:
            raise ValueError(
                f"sequence must be between 1 and {MAX_CLAIMABLE_SEQUENCE}, got {self.sequence}"
            )

    def to_dict(self) -> dict[str, int | str]:
        return {
            "version": self.version,
            "capability": self.capability,
            "task_id": self.task_id,
            "sequence": self.sequence,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ClaimableWorkCandidate:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        allowed_fields = {"version", "capability", "task_id", "sequence"}
        unexpected = data.keys() - allowed_fields
        if unexpected:
            raise TypeError(f"unexpected ClaimableWorkCandidate fields: {sorted(unexpected)}")
        required = ("version", "capability", "task_id", "sequence")
        missing = [field for field in required if field not in data]
        if missing:
            raise ValueError(f"missing ClaimableWorkCandidate fields: {missing}")
        return cls(
            version=data["version"],
            capability=data["capability"],
            task_id=data["task_id"],
            sequence=data["sequence"],
        )
