from agent_contracts import (
    CLAIMABLE_WORK_CONTRACT_VERSION,
    normalize_required_capability,
)


def claimable_work_index_key(capability: str) -> str:
    clean_capability = normalize_required_capability(capability)
    return f"task.claimable_v{CLAIMABLE_WORK_CONTRACT_VERSION}:{clean_capability}"


def claimable_work_sequence_key(capability: str) -> str:
    clean_capability = normalize_required_capability(capability)
    return f"task.claimable_sequence_v{CLAIMABLE_WORK_CONTRACT_VERSION}:{clean_capability}"
