import base64

from agent_contracts import (
    CLAIMABLE_WORK_CONTRACT_VERSION,
    MAX_CLAIMABLE_SEQUENCE,
    REACHABILITY_CONTRACT_VERSION,
    normalize_required_capability,
    validate_claimable_task_id,
    validate_reachability_identifier,
)


def claimable_work_index_key(capability: str) -> str:
    clean_capability = normalize_required_capability(capability)
    return f"task.claimable_v{CLAIMABLE_WORK_CONTRACT_VERSION}:{clean_capability}"


def claimable_work_sequence_key(capability: str) -> str:
    clean_capability = normalize_required_capability(capability)
    return f"task.claimable_sequence_v{CLAIMABLE_WORK_CONTRACT_VERSION}:{clean_capability}"


def pending_dispatch_index_key(capability: str) -> str:
    clean_capability = normalize_required_capability(capability)
    return f"task.pending_dispatch_v{REACHABILITY_CONTRACT_VERSION}:{clean_capability}"


def _encoded_task_id(task_id: str) -> str:
    clean_task_id = validate_claimable_task_id(task_id)
    return (
        base64.urlsafe_b64encode(clean_task_id.encode("utf-8"))
        .decode("ascii")
        .rstrip("=")
    )


def pending_dispatch_record_key(task_id: str) -> str:
    return (
        f"task.pending_dispatch_record_v{REACHABILITY_CONTRACT_VERSION}:"
        f"{_encoded_task_id(task_id)}"
    )


def delivery_expiry_index_key(capability: str) -> str:
    clean_capability = normalize_required_capability(capability)
    return f"task.delivery_expiry_v{REACHABILITY_CONTRACT_VERSION}:{clean_capability}"


def delivery_expiry_member(task_id: str, assignment_id: str, fencing_epoch: int) -> str:
    clean_task_id = validate_claimable_task_id(task_id)
    clean_assignment_id = validate_reachability_identifier(
        assignment_id, "assignment_id"
    )
    if type(fencing_epoch) is bool or not isinstance(fencing_epoch, int):
        raise TypeError("fencing_epoch must be an int")
    if not 1 <= fencing_epoch <= MAX_CLAIMABLE_SEQUENCE:
        raise ValueError("fencing_epoch is outside the supported positive integer range")
    return ".".join(
        (
            _encoded_task_id(clean_task_id),
            _encoded_task_id(clean_assignment_id),
            str(fencing_epoch),
        )
    )


def decode_delivery_expiry_member(value: str) -> tuple[str, str, int]:
    if not isinstance(value, str):
        raise TypeError("delivery expiry member must be a str")
    parts = value.split(".")
    if len(parts) != 3 or not parts[2].isdigit():
        raise ValueError("delivery expiry member is malformed")

    def decode_identifier(encoded: str, field_name: str) -> str:
        try:
            padded = encoded + "=" * (-len(encoded) % 4)
            decoded = base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")
        except (UnicodeDecodeError, ValueError) as exc:
            raise ValueError(f"{field_name} in delivery expiry member is malformed") from exc
        if _encoded_task_id(decoded) != encoded:
            raise ValueError(f"{field_name} in delivery expiry member is non-canonical")
        return decoded

    task_id = validate_claimable_task_id(decode_identifier(parts[0], "task_id"))
    assignment_id = validate_reachability_identifier(
        decode_identifier(parts[1], "assignment_id"), "assignment_id"
    )
    fencing_epoch = int(parts[2])
    if not 1 <= fencing_epoch <= MAX_CLAIMABLE_SEQUENCE or str(fencing_epoch) != parts[2]:
        raise ValueError("fencing_epoch in delivery expiry member is invalid")
    return task_id, assignment_id, fencing_epoch


def delivery_expiry_record_key(
    task_id: str, assignment_id: str, fencing_epoch: int
) -> str:
    return (
        f"task.delivery_expiry_record_v{REACHABILITY_CONTRACT_VERSION}:"
        f"{delivery_expiry_member(task_id, assignment_id, fencing_epoch)}"
    )
