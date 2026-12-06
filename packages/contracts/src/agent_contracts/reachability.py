from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from .active_claim import ALLOWED_PRIOR_CLAIMABLE_STATUSES
from .claimable_work import MAX_CLAIMABLE_SEQUENCE, validate_claimable_task_id
from .required_capability import normalize_required_capability
from .serialization import (
    canonical_json_dumps,
    check_no_credential_bearing_keys,
    normalize_canonical_utc_timestamp,
)

REACHABILITY_CONTRACT_VERSION = 1
MAX_REACHABILITY_IDENTIFIER_BYTES = 256
MAX_PENDING_DISPATCH_INTENT_BYTES = 1024
MAX_CLAIMED_UNACKNOWLEDGED_DELIVERY_BYTES = 2048
MAX_REACHABILITY_READ_LIMIT = 32
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def validate_reachability_identifier(value: str, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a str, got {type(value).__name__}")
    clean = value.strip()
    if not clean:
        raise ValueError(f"{field_name} must not be empty")
    try:
        encoded = clean.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"{field_name} must be valid UTF-8") from exc
    if len(encoded) > MAX_REACHABILITY_IDENTIFIER_BYTES:
        raise ValueError(
            f"{field_name} exceeds maximum UTF-8 byte bound of "
            f"{MAX_REACHABILITY_IDENTIFIER_BYTES} bytes"
        )
    if any(ord(character) < 32 or ord(character) == 127 for character in clean):
        raise ValueError(f"{field_name} must not contain control characters")
    return clean


def _validate_version(value: int) -> int:
    if type(value) is bool or not isinstance(value, int):
        raise TypeError(f"version must be an int, got {type(value).__name__}")
    if value != REACHABILITY_CONTRACT_VERSION:
        raise ValueError(f"Unsupported contract version: {value}")
    return value


def _decode_json_object(value: str, max_bytes: int, record_name: str) -> dict[str, Any]:
    if not isinstance(value, str):
        raise TypeError(f"value must be a string, got {type(value).__name__}")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise ValueError(f"{record_name} JSON must be valid UTF-8") from exc
    if len(encoded) > max_bytes:
        raise ValueError(f"{record_name} exceeds maximum UTF-8 byte bound of {max_bytes} bytes")

    def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, item in pairs:
            if key in result:
                raise ValueError(f"{record_name} JSON contains a duplicate field")
            result[key] = item
        return result

    data = json.loads(value, object_pairs_hook=reject_duplicate_keys)
    if not isinstance(data, dict):
        raise TypeError(f"{record_name} JSON must contain an object")
    return data


def _check_json_byte_bound(value: str, max_bytes: int, record_name: str) -> str:
    try:
        byte_length = len(value.encode("utf-8"))
    except UnicodeEncodeError as exc:
        raise ValueError(f"{record_name} JSON must be valid UTF-8") from exc
    if byte_length > max_bytes:
        raise ValueError(f"{record_name} exceeds maximum UTF-8 byte bound of {max_bytes} bytes")
    return value


def validate_reachability_read_limit(value: int) -> int:
    if type(value) is bool or not isinstance(value, int):
        raise TypeError(f"limit must be an int, got {type(value).__name__}")
    if not 1 <= value <= MAX_REACHABILITY_READ_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_REACHABILITY_READ_LIMIT}, got {value}")
    return value


def timestamp_to_epoch_microseconds(value: str) -> int:
    canonical = normalize_canonical_utc_timestamp(value)
    timestamp = datetime.fromisoformat(canonical)
    delta = timestamp - _EPOCH
    epoch_microseconds = (
        (delta.days * 86_400 + delta.seconds) * 1_000_000
        + delta.microseconds
    )
    if not 1 <= epoch_microseconds <= MAX_CLAIMABLE_SEQUENCE:
        raise ValueError("timestamp is outside the exact Redis sorted-set score range")
    return epoch_microseconds


@dataclass(frozen=True)
class PendingDispatchIntent:
    """Non-authoritative reachability metadata for accepted pending-dispatch work."""

    version: int
    task_id: str
    required_capability: str

    def __post_init__(self) -> None:
        _validate_version(self.version)
        object.__setattr__(self, "task_id", validate_claimable_task_id(self.task_id))
        object.__setattr__(
            self,
            "required_capability",
            normalize_required_capability(self.required_capability),
        )

    def to_dict(self) -> dict[str, int | str]:
        data: dict[str, int | str] = {
            "version": self.version,
            "task_id": self.task_id,
            "required_capability": self.required_capability,
        }
        check_no_credential_bearing_keys(data, "PendingDispatchIntent")
        return data

    def to_json(self) -> str:
        return _check_json_byte_bound(
            canonical_json_dumps(self.to_dict()),
            MAX_PENDING_DISPATCH_INTENT_BYTES,
            "PendingDispatchIntent",
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PendingDispatchIntent:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        allowed = {"version", "task_id", "required_capability"}
        unexpected = data.keys() - allowed
        if unexpected:
            raise TypeError(f"unexpected PendingDispatchIntent fields: {sorted(unexpected)}")
        required = ("version", "task_id", "required_capability")
        missing = [field for field in required if field not in data]
        if missing:
            raise ValueError(f"missing PendingDispatchIntent fields: {missing}")
        check_no_credential_bearing_keys(data, "PendingDispatchIntent payload")
        return cls(
            version=data["version"],
            task_id=data["task_id"],
            required_capability=data["required_capability"],
        )

    @classmethod
    def from_json(cls, value: str) -> PendingDispatchIntent:
        return cls.from_dict(
            _decode_json_object(value, MAX_PENDING_DISPATCH_INTENT_BYTES, "PendingDispatchIntent")
        )


@dataclass(frozen=True)
class ClaimedUnacknowledgedDelivery:
    """Non-authoritative expiry metadata bound to one unacknowledged claim."""

    version: int
    task_id: str
    assignment_id: str
    fencing_epoch: int
    delivery_expires_at: str
    prior_claimable_status: str
    required_capability: str
    continuation_version: int | None = None

    def __post_init__(self) -> None:
        _validate_version(self.version)
        object.__setattr__(self, "task_id", validate_claimable_task_id(self.task_id))
        object.__setattr__(
            self,
            "assignment_id",
            validate_reachability_identifier(self.assignment_id, "assignment_id"),
        )
        if type(self.fencing_epoch) is bool or not isinstance(self.fencing_epoch, int):
            raise TypeError(
                f"fencing_epoch must be an int, got {type(self.fencing_epoch).__name__}"
            )
        if not 1 <= self.fencing_epoch <= MAX_CLAIMABLE_SEQUENCE:
            raise ValueError(
                f"fencing_epoch must be between 1 and {MAX_CLAIMABLE_SEQUENCE}, "
                f"got {self.fencing_epoch}"
            )
        object.__setattr__(
            self,
            "delivery_expires_at",
            normalize_canonical_utc_timestamp(self.delivery_expires_at),
        )
        if self.prior_claimable_status not in ALLOWED_PRIOR_CLAIMABLE_STATUSES:
            raise ValueError(
                "prior_claimable_status must be 'pending' or 'resumable'"
            )
        object.__setattr__(
            self,
            "required_capability",
            normalize_required_capability(self.required_capability),
        )
        if self.continuation_version is not None:
            if (
                type(self.continuation_version) is bool
                or not isinstance(self.continuation_version, int)
            ):
                raise TypeError("continuation_version must be an int or None")
            if not 1 <= self.continuation_version <= MAX_CLAIMABLE_SEQUENCE:
                raise ValueError(
                    "continuation_version must be between 1 and "
                    f"{MAX_CLAIMABLE_SEQUENCE}, got {self.continuation_version}"
                )
        if self.prior_claimable_status == "resumable" and self.continuation_version is None:
            raise ValueError("continuation_version is required for resumable work")
        if self.prior_claimable_status == "pending" and self.continuation_version is not None:
            raise ValueError("continuation_version must be None for pending work")

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "version": self.version,
            "task_id": self.task_id,
            "assignment_id": self.assignment_id,
            "fencing_epoch": self.fencing_epoch,
            "delivery_expires_at": self.delivery_expires_at,
            "prior_claimable_status": self.prior_claimable_status,
            "required_capability": self.required_capability,
            "continuation_version": self.continuation_version,
        }
        check_no_credential_bearing_keys(data, "ClaimedUnacknowledgedDelivery")
        return data

    def to_json(self) -> str:
        return _check_json_byte_bound(
            canonical_json_dumps(self.to_dict()),
            MAX_CLAIMED_UNACKNOWLEDGED_DELIVERY_BYTES,
            "ClaimedUnacknowledgedDelivery",
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ClaimedUnacknowledgedDelivery:
        if not isinstance(data, dict):
            raise TypeError("data must be a dict")
        allowed = {
            "version",
            "task_id",
            "assignment_id",
            "fencing_epoch",
            "delivery_expires_at",
            "prior_claimable_status",
            "required_capability",
            "continuation_version",
        }
        unexpected = data.keys() - allowed
        if unexpected:
            raise TypeError(
                f"unexpected ClaimedUnacknowledgedDelivery fields: {sorted(unexpected)}"
            )
        required = (
            "version",
            "task_id",
            "assignment_id",
            "fencing_epoch",
            "delivery_expires_at",
            "prior_claimable_status",
            "required_capability",
            "continuation_version",
        )
        missing = [field for field in required if field not in data]
        if missing:
            raise ValueError(
                f"missing ClaimedUnacknowledgedDelivery fields: {missing}"
            )
        check_no_credential_bearing_keys(data, "ClaimedUnacknowledgedDelivery payload")
        return cls(
            version=data["version"],
            task_id=data["task_id"],
            assignment_id=data["assignment_id"],
            fencing_epoch=data["fencing_epoch"],
            delivery_expires_at=data["delivery_expires_at"],
            prior_claimable_status=data["prior_claimable_status"],
            required_capability=data["required_capability"],
            continuation_version=data["continuation_version"],
        )

    @classmethod
    def from_json(cls, value: str) -> ClaimedUnacknowledgedDelivery:
        return cls.from_dict(
            _decode_json_object(
                value,
                MAX_CLAIMED_UNACKNOWLEDGED_DELIVERY_BYTES,
                "ClaimedUnacknowledgedDelivery",
            )
        )
