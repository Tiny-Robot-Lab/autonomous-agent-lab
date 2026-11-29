import json
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from .artifact_reference import ArtifactReference
from .continuation_context import (
    ALLOWED_V2_CONTEXT_WAVE_RESOLUTIONS,
    MAX_CONTINUATION_CONTEXT_V2_BYTES,
)
from .delegation_wave import (
    ALLOWED_BARRIER_POLICIES,
    ALLOWED_RESOLVED_CHILD_OUTCOME_STATUSES,
    MAX_WAVE_CHILDREN,
    MAX_WAVE_IDENTIFIER_BYTES,
    MIN_WAVE_CHILDREN,
    RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED,
    TERMINAL_RESOLVED_CHILD_STATUSES,
)
from .required_capability import ALLOWED_REQUIRED_CAPABILITIES
from .serialization import (
    canonical_json_dumps,
    check_no_credential_bearing_keys,
    is_credential_bearing_key,
)
from .terminal_completion import (
    MAX_COMPLETION_RESULT_BYTES,
    NESTED_FORBIDDEN_RESULT_FIELDS,
)

CONTRIBUTION_BUNDLE_CONTRACT_VERSION: int = 1

# Delivery-seam bound: the bundle is delivered inside an authenticated
# ResumedContinuationContext envelope (dormant version=3 in Increment 2; the
# version=2 envelope never carries a bundle), whose canonical envelope is
# MAX_CONTINUATION_CONTEXT_V2_BYTES. The bundle alone must never exceed the
# envelope it rides in, so it is capped at half that envelope: half for the
# bundle (contribution records, result/failure text, sources, provenance, and
# bound artifact references — artifact payloads are never embedded) and half
# for parent input, the released continuation, the sealed artifact reference,
# resolved wave state, and membership framing. Increment 2 MUST validate the
# complete serialized continuation context against
# MAX_CONTINUATION_CONTEXT_V3_BYTES and fail closed when context + bundle
# exceed it. Required members, sources, provenance, and contribution records
# must never be truncated, summarized, dropped, reordered, or selectively
# omitted to fit.
MAX_CONTRIBUTION_BUNDLE_BYTES: int = MAX_CONTINUATION_CONTEXT_V2_BYTES // 2


def _require_bounded_id(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a str, got {type(value).__name__}")
    clean = value.strip()
    if not clean:
        raise ValueError(f"{field_name} must not be empty")
    if len(clean.encode("utf-8")) > MAX_WAVE_IDENTIFIER_BYTES:
        raise ValueError(
            f"{field_name} exceeds maximum UTF-8 length of {MAX_WAVE_IDENTIFIER_BYTES} bytes"
        )
    return clean


def _require_bounded_text(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field_name} must be a str, got {type(value).__name__}")
    if not value.strip():
        raise ValueError(f"{field_name} must not be empty or whitespace-only")
    if len(value.encode("utf-8")) > MAX_COMPLETION_RESULT_BYTES:
        raise ValueError(
            f"{field_name} exceeds maximum bound of {MAX_COMPLETION_RESULT_BYTES} bytes"
        )
    return value


# Projection-boundary discipline (ADR-0012 Decision 3): nested keys that must
# never appear inside contribution payloads — notably inside free-form
# `sources` entries, which are preserved structurally and therefore cannot
# rely on an allowlist. Canonical raw-failure/secret/prompt/proof names are
# reused from NESTED_FORBIDDEN_RESULT_FIELDS; the names below cover the
# remaining forbidden categories: runtime-principal and executor/agent
# identity, assignment/claim proofs and proof digests, fencing material, and
# AgentEvent and other operational detail (telemetry, routing,
# assignment/execution correlation). Generic evidence-metadata names
# (`detail`, `state`, `task_id`, `status`) are deliberately NOT listed:
# exact-match discipline keeps them usable for legitimate source references.
FORBIDDEN_CONTRIBUTION_NESTED_KEYS: frozenset[str] = frozenset({
    "principal_id",
    "runtime_principal_id",
    "target_principal",
    "target_agent_id",
    "bound_agent_id",
    "executor_agent_id",
    "replica_id",
    "replica_agent_id",
    "agent_id",
    "proof",
    "proof_digest",
    "claim_proof",
    "fence",
    "fencing_epoch",
    "agent_event",
    "occurred_at",
    "routing_decision",
    "fallback_transition",
    "inference_telemetry",
    "tool_execution_telemetry",
    "turn_id",
    "assignment_id",
    "execution_kind",
    "continuation_version",
})

_FORBIDDEN_NESTED_KEY_UNION: frozenset[str] = (
    NESTED_FORBIDDEN_RESULT_FIELDS | FORBIDDEN_CONTRIBUTION_NESTED_KEYS
)


def _flatten_key_name(key: str) -> str:
    """Normalize a key for delimiter/case-alias comparison.

    `agentId`, `AGENT_ID`, and `agent-id` all flatten to `agentid`, so
    delimiter/case aliases of a forbidden name are rejected without
    substring matching (which would false-positive on names like
    `user_agent`).
    """
    flat = key.strip().lower()
    for sep in ("_", "-", ".", " "):
        flat = flat.replace(sep, "")
    return flat


_FLATTENED_FORBIDDEN_NESTED_KEYS: frozenset[str] = frozenset(
    _flatten_key_name(key) for key in _FORBIDDEN_NESTED_KEY_UNION
)


def _reject_forbidden_projection_keys(value: Any, context: str, _depth: int = 0) -> None:
    """Recursively reject non-projectable nested keys at any depth.

    Mirrors the canonical `_reject_forbidden_nested_fields` discipline from
    terminal_completion (exact-match rejection, mappings and sequences
    traversed, depth-bounded fail-closed) and additionally rejects
    delimiter/case aliases via flattened comparison. Credential-bearing keys
    are rejected via the shared segment scan. Raises TypeError for non-string
    mapping keys and ValueError for forbidden keys or excessive depth; never
    filters or rewrites the inspected structure.
    """
    if _depth > 5:
        raise ValueError(f"{context} exceeds maximum structural nesting depth of 5")
    if isinstance(value, (Mapping, MappingProxyType)):
        for nested_key, nested_value in value.items():
            if not isinstance(nested_key, str):
                raise TypeError(
                    f"{context} key must be a string, got {type(nested_key).__name__}"
                )
            clean = nested_key.strip()
            if (
                clean in _FORBIDDEN_NESTED_KEY_UNION
                or _flatten_key_name(clean) in _FLATTENED_FORBIDDEN_NESTED_KEYS
            ):
                raise ValueError(f"Forbidden nested field '{clean}' in {context}")
            if is_credential_bearing_key(clean):
                raise ValueError(
                    f"Credential-bearing key '{clean}' is forbidden in {context}"
                )
            _reject_forbidden_projection_keys(nested_value, context, _depth + 1)
    elif isinstance(value, (list, tuple)):
        for item in value:
            _reject_forbidden_projection_keys(item, context, _depth + 1)


def _freeze_sources(raw: Any) -> tuple[MappingProxyType[str, Any], ...] | None:
    if raw is None:
        return None
    if not isinstance(raw, (list, tuple)):
        raise TypeError(f"sources must be a list or tuple, got {type(raw).__name__}")
    for idx, entry in enumerate(raw):
        if not isinstance(entry, Mapping):
            raise TypeError(f"sources[{idx}] must be a mapping, got {type(entry).__name__}")
        for key in entry:
            if not isinstance(key, str):
                raise TypeError(f"sources[{idx}] keys must be strings")
    _reject_forbidden_projection_keys(raw, "ChildContribution.sources")
    frozen: list[MappingProxyType[str, Any]] = [MappingProxyType(dict(entry)) for entry in raw]
    return tuple(frozen)


@dataclass(frozen=True)
class ChildContribution:
    """Provider-neutral projection of one required wave child's contribution.

    Governed by ADR-0012: carries only the accepted contribution fields —
    child identity, required capability, canonical status, outcome
    reference, successful result content/sources, sanitized failure
    metadata, and an optional bound artifact reference. Never carries
    runtime-principal, executor-agent, assignment, proof, credential,
    prompt, or operational-event data; the authoritative records those
    values live in are referenced, not embedded. Nested `sources` entries
    are scanned for credential-bearing, identity, proof, prompt, exception,
    and operational keys at construction and parse time and rejected
    fail-closed (never filtered). Residual `ended / barrier_resolved`
    contributions carry neither outcome reference, result content, sources,
    failure metadata, nor artifact reference: canonical residual state
    defines none.
    """

    child_task_id: str
    required_capability: str
    status: str
    outcome_id: str | None = None
    result_output: str | None = None
    sources: tuple[MappingProxyType[str, Any], ...] | None = None
    failure_summary: str | None = None
    artifact_reference: ArtifactReference | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "child_task_id", _require_bounded_id(self.child_task_id, "child_task_id"))

        if not isinstance(self.required_capability, str):
            raise TypeError(
                f"required_capability must be a str, got {type(self.required_capability).__name__}"
            )
        clean_cap = self.required_capability.strip()
        if clean_cap not in ALLOWED_REQUIRED_CAPABILITIES:
            raise ValueError(
                f"Unsupported required_capability '{clean_cap}'. "
                f"Allowed: {sorted(ALLOWED_REQUIRED_CAPABILITIES)}"
            )
        object.__setattr__(self, "required_capability", clean_cap)

        if not isinstance(self.status, str):
            raise TypeError(f"status must be a str, got {type(self.status).__name__}")
        clean_status = self.status.strip()
        if clean_status not in ALLOWED_RESOLVED_CHILD_OUTCOME_STATUSES:
            raise ValueError(
                f"Unsupported status '{clean_status}'. "
                f"Allowed: {sorted(ALLOWED_RESOLVED_CHILD_OUTCOME_STATUSES)}"
            )
        object.__setattr__(self, "status", clean_status)
        is_residual = clean_status == RESIDUAL_DISPOSITION_ENDED_BARRIER_RESOLVED

        is_terminal = clean_status in TERMINAL_RESOLVED_CHILD_STATUSES
        if is_terminal:
            if self.outcome_id is None:
                raise ValueError(f"outcome_id is required for terminal status '{clean_status}'")
            object.__setattr__(
                self, "outcome_id", _require_bounded_id(self.outcome_id, "outcome_id")
            )
        elif self.outcome_id is not None:
            raise ValueError(
                f"outcome_id must be absent for non-terminal status '{clean_status}'"
            )

        if clean_status == "completed":
            if self.result_output is None:
                raise ValueError("result_output is required for completed contributions")
            object.__setattr__(
                self, "result_output", _require_bounded_text(self.result_output, "result_output")
            )
            object.__setattr__(self, "sources", _freeze_sources(self.sources))
            if self.failure_summary is not None:
                raise ValueError("failure_summary must be absent for completed contributions")
        else:
            if self.result_output is not None:
                raise ValueError(
                    f"result_output must be absent for '{clean_status}' contributions"
                )
            if self.sources is not None:
                raise ValueError(
                    f"sources must be absent for '{clean_status}' contributions"
                )
            if is_residual:
                if self.failure_summary is not None:
                    raise ValueError(
                        "failure_summary must be absent for residual "
                        "'ended / barrier_resolved' contributions: canonical "
                        "residual state defines none"
                    )
            elif self.failure_summary is not None:
                object.__setattr__(
                    self,
                    "failure_summary",
                    _require_bounded_text(self.failure_summary, "failure_summary"),
                )

        if self.artifact_reference is not None:
            if not isinstance(self.artifact_reference, ArtifactReference):
                raise TypeError(
                    "artifact_reference must be an ArtifactReference, "
                    f"got {type(self.artifact_reference).__name__}"
                )
            if is_residual:
                raise ValueError(
                    "artifact_reference must be absent for residual "
                    "'ended / barrier_resolved' contributions: no outcome "
                    "exists to bind it to"
                )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "child_task_id": self.child_task_id,
            "required_capability": self.required_capability,
            "status": self.status,
        }
        if self.outcome_id is not None:
            data["outcome_id"] = self.outcome_id
        if self.result_output is not None:
            data["result_output"] = self.result_output
        if self.sources is not None:
            data["sources"] = [dict(entry) for entry in self.sources]
        if self.failure_summary is not None:
            data["failure_summary"] = self.failure_summary
        if self.artifact_reference is not None:
            data["artifact_reference"] = self.artifact_reference.to_dict()
        check_no_credential_bearing_keys(data, "ChildContribution")
        _reject_forbidden_projection_keys(data, "ChildContribution")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ChildContribution":
        if not isinstance(data, Mapping):
            raise TypeError(f"data must be a dict, got {type(data).__name__}")

        allowed = {
            "child_task_id",
            "required_capability",
            "status",
            "outcome_id",
            "result_output",
            "sources",
            "failure_summary",
            "artifact_reference",
        }
        unexpected = set(data.keys()) - allowed
        if unexpected:
            raise TypeError(f"unexpected ChildContribution fields: {sorted(unexpected)}")
        for req in ("child_task_id", "required_capability", "status"):
            if req not in data:
                raise ValueError(f"{req} is required")

        raw_ref = data.get("artifact_reference")
        artifact_reference = (
            raw_ref
            if raw_ref is None or isinstance(raw_ref, ArtifactReference)
            else ArtifactReference.from_dict(raw_ref)
        )
        return cls(
            child_task_id=data["child_task_id"],
            required_capability=data["required_capability"],
            status=data["status"],
            outcome_id=data.get("outcome_id"),
            result_output=data.get("result_output"),
            sources=data.get("sources"),
            failure_summary=data.get("failure_summary"),
            artifact_reference=artifact_reference,
        )

    @classmethod
    def from_json(cls, value: str) -> "ChildContribution":
        if not isinstance(value, str):
            raise TypeError("value must be a JSON string")
        return cls.from_dict(json.loads(value))


@dataclass(frozen=True)
class ContributionBundle:
    """Authoritative input to resumed parent execution for one resolved wave.

    Governed by ADR-0012: the Orchestrator assembles exactly the immutable
    required wave membership in membership order from canonical records
    (TerminalOutcome, TaskResult, capability records, lineage, artifacts,
    continuation, resolved wave). The bundle carries no timestamps so that
    exact replay of the same wave yields byte-identical serialization.
    It is not a second aggregate-result authority: the fenced parent
    completion remains the single commit point for the parent TaskResult.
    Delivery seam: the bundle travels inside the dormant authenticated
    ResumedContinuationContext version=3 envelope and is therefore bounded by
    half that context envelope (see MAX_CONTRIBUTION_BUNDLE_BYTES).
    """

    version: int = CONTRIBUTION_BUNDLE_CONTRACT_VERSION
    parent_task_id: str = ""
    wave_id: str = ""
    barrier_policy: str = ""
    resolution: str = ""
    required_child_task_ids: tuple[str, ...] = ()
    contributions: tuple[ChildContribution, ...] = ()

    def __post_init__(self) -> None:
        if type(self.version) is bool or not isinstance(self.version, int):
            raise TypeError(f"version must be an int, got {type(self.version).__name__}")
        if self.version != CONTRIBUTION_BUNDLE_CONTRACT_VERSION:
            raise ValueError(f"Unsupported contract version: {self.version}")

        object.__setattr__(
            self, "parent_task_id", _require_bounded_id(self.parent_task_id, "parent_task_id")
        )
        object.__setattr__(self, "wave_id", _require_bounded_id(self.wave_id, "wave_id"))

        if not isinstance(self.barrier_policy, str):
            raise TypeError(
                f"barrier_policy must be a str, got {type(self.barrier_policy).__name__}"
            )
        clean_policy = self.barrier_policy.strip()
        if clean_policy not in ALLOWED_BARRIER_POLICIES:
            raise ValueError(
                f"Unsupported barrier_policy '{clean_policy}'. "
                f"Allowed: {sorted(ALLOWED_BARRIER_POLICIES)}"
            )
        object.__setattr__(self, "barrier_policy", clean_policy)

        if not isinstance(self.resolution, str):
            raise TypeError(f"resolution must be a str, got {type(self.resolution).__name__}")
        clean_resolution = self.resolution.strip()
        if clean_resolution not in ALLOWED_V2_CONTEXT_WAVE_RESOLUTIONS:
            raise ValueError(
                f"Unsupported bundle resolution '{clean_resolution}'. "
                f"Allowed: {sorted(ALLOWED_V2_CONTEXT_WAVE_RESOLUTIONS)}"
            )
        object.__setattr__(self, "resolution", clean_resolution)

        if not isinstance(self.required_child_task_ids, (list, tuple)):
            raise TypeError("required_child_task_ids must be a tuple or list of strings")
        clean_ids: list[str] = []
        for idx, raw_id in enumerate(self.required_child_task_ids):
            clean_id = _require_bounded_id(raw_id, f"required_child_task_ids[{idx}]")
            if clean_id in clean_ids:
                raise ValueError(f"Duplicate required_child_task_ids entry: '{clean_id}'")
            clean_ids.append(clean_id)
        if not (MIN_WAVE_CHILDREN <= len(clean_ids) <= MAX_WAVE_CHILDREN):
            raise ValueError(
                f"required_child_task_ids must contain {MIN_WAVE_CHILDREN} to "
                f"{MAX_WAVE_CHILDREN} children, got {len(clean_ids)}"
            )
        object.__setattr__(self, "required_child_task_ids", tuple(clean_ids))

        if not isinstance(self.contributions, (list, tuple)):
            raise TypeError("contributions must be a tuple or list of ChildContribution")
        clean_contribs: list[ChildContribution] = []
        for idx, contrib in enumerate(self.contributions):
            if not isinstance(contrib, ChildContribution):
                raise TypeError(
                    f"contributions[{idx}] must be a ChildContribution, "
                    f"got {type(contrib).__name__}"
                )
            clean_contribs.append(contrib)
        if [c.child_task_id for c in clean_contribs] != clean_ids:
            raise ValueError(
                "contributions must represent every required child exactly once "
                "in required wave membership order"
            )
        object.__setattr__(self, "contributions", tuple(clean_contribs))

        byte_len = len(self.to_json().encode("utf-8"))
        if byte_len > MAX_CONTRIBUTION_BUNDLE_BYTES:
            raise ValueError(
                f"ContributionBundle byte size ({byte_len} bytes) exceeds maximum bound "
                f"of {MAX_CONTRIBUTION_BUNDLE_BYTES} bytes; assembly must fail closed "
                "rather than truncate, summarize, or omit members"
            )

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "version": self.version,
            "parent_task_id": self.parent_task_id,
            "wave_id": self.wave_id,
            "barrier_policy": self.barrier_policy,
            "resolution": self.resolution,
            "required_child_task_ids": list(self.required_child_task_ids),
            "contributions": [c.to_dict() for c in self.contributions],
        }
        check_no_credential_bearing_keys(data, "ContributionBundle")
        _reject_forbidden_projection_keys(data, "ContributionBundle")
        return data

    def to_json(self) -> str:
        return canonical_json_dumps(self.to_dict())

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "ContributionBundle":
        if not isinstance(data, Mapping):
            raise TypeError(f"data must be a dict, got {type(data).__name__}")

        allowed = {
            "version",
            "parent_task_id",
            "wave_id",
            "barrier_policy",
            "resolution",
            "required_child_task_ids",
            "contributions",
        }
        unexpected = set(data.keys()) - allowed
        if unexpected:
            raise TypeError(f"unexpected ContributionBundle fields: {sorted(unexpected)}")
        for req in allowed:
            if req not in data:
                raise ValueError(f"{req} is required")

        raw_ids = data["required_child_task_ids"]
        if not isinstance(raw_ids, (list, tuple)):
            raise TypeError(
                "required_child_task_ids must be a list or tuple of strings, "
                f"got {type(raw_ids).__name__}"
            )
        raw_contribs = data["contributions"]
        if not isinstance(raw_contribs, (list, tuple)):
            raise TypeError("contributions must be a list")
        contributions = tuple(
            c if isinstance(c, ChildContribution) else ChildContribution.from_dict(c)
            for c in raw_contribs
        )
        return cls(
            version=data["version"],
            parent_task_id=data["parent_task_id"],
            wave_id=data["wave_id"],
            barrier_policy=data["barrier_policy"],
            resolution=data["resolution"],
            required_child_task_ids=tuple(raw_ids),
            contributions=contributions,
        )

    @classmethod
    def from_json(cls, value: str) -> "ContributionBundle":
        if not isinstance(value, str):
            raise TypeError("value must be a JSON string")
        return cls.from_dict(json.loads(value))
