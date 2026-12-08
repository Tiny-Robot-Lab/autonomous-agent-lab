"""Host-neutral production guards for ADR-0016 Increment 4 Checkpoint 2.

This module defines validation and state semantics only. It creates no
lock on any host, selects no production path, implements no rollback,
and performs no mutation. Every function is pure and deterministic:
explicit inputs, no network, no Docker, no SSH, no Cloudflare, no host
access.

Covered boundaries:

- exclusive production deployment lock (validation + state classification,
  never automatic stale deletion);
- maintenance-mode prerequisite state machine (host-neutral, external
  verification gated, no application-owned or tunnel-owned mechanism);
- first-promotion failure containment (unsafe Redis rollback stays explicit);
- supply-chain prerequisites (base-image pinning, locked dependencies,
  bundle integrity, native platform verification);
- Q2/Q3 open questions (reported unresolved, never decided);
- mutation boundary (any future mutation entry point must refuse here).

Standard library only.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class GuardError(ValueError):
    """A production guard contract failed closed."""


# --- Deployment lock -------------------------------------------------------

LOCK_SCHEMA_VERSION = 1
_LOCK_STATES = frozenset({"active", "completed", "interrupted", "released"})
_LOCK_REQUIRED_KEYS = frozenset(
    {
        "schema_version",
        "lock_id",
        "candidate_id",
        "manifest_sha256",
        "holder",
        "status",
    }
)
_LOCK_OPTIONAL_KEYS = frozenset({"acquired_at", "updated_at", "detail"})
_HEX64_RE = re.compile(r"[0-9a-f]{64}\Z")

# After this many seconds without a fresh heartbeat an active lock is
# treated as stale evidence requiring human review, never auto-deleted.
DEFAULT_STALE_AFTER_SECONDS = 3600


def _require_lock_timing_seconds(name: str, value: int | None) -> None:
    """Require an actual int number of seconds when a timing hint is supplied."""
    if value is None:
        return
    if type(value) is not int:
        raise GuardError(f"deployment lock {name} must be an integer number of seconds")
    if value < 0:
        raise GuardError(f"deployment lock {name} must not be negative")


def _require_lock_keys(document: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(document, Mapping):
        raise GuardError("deployment lock must be a JSON object")
    unknown = set(document) - (_LOCK_REQUIRED_KEYS | _LOCK_OPTIONAL_KEYS)
    if unknown:
        raise GuardError(f"deployment lock has unexpected fields: {sorted(unknown)}")
    missing = _LOCK_REQUIRED_KEYS - set(document)
    if missing:
        raise GuardError(f"deployment lock is missing fields: {sorted(missing)}")
    return dict(document)


def validate_production_lock(document: Any) -> dict[str, Any]:
    """Validate a production deployment-lock document (no host effects)."""
    record = _require_lock_keys(document)
    if (
        type(record["schema_version"]) is not int
        or record["schema_version"] != LOCK_SCHEMA_VERSION
    ):
        raise GuardError(
            f"deployment lock schema_version {record['schema_version']!r} is unsupported"
        )
    for key in ("lock_id", "candidate_id", "holder"):
        value = record[key]
        if not isinstance(value, str) or not value.strip() or len(value) > 256:
            raise GuardError(f"deployment lock {key} must be a non-empty string")
        if re.search(r"\s", value.strip()) and key == "candidate_id":
            raise GuardError("deployment lock candidate_id must not contain whitespace")
    manifest = record["manifest_sha256"]
    if not isinstance(manifest, str) or not _HEX64_RE.fullmatch(manifest):
        raise GuardError("deployment lock manifest_sha256 must be 64 lowercase hex")
    if record["status"] not in _LOCK_STATES:
        raise GuardError(
            f"deployment lock status must be one of {sorted(_LOCK_STATES)}"
        )
    if ".." in record["candidate_id"] or "/" in record["candidate_id"]:
        raise GuardError("deployment lock candidate_id must not contain path separators")
    for key in ("acquired_at", "updated_at", "detail"):
        if (
            key in record
            and record[key] is not None
            and (not isinstance(record[key], str) or not record[key].strip())
        ):
            raise GuardError(f"deployment lock {key} must be a non-empty string")
    return record


@dataclass(frozen=True)
class LockAssessment:
    """Classification of existing lock evidence against a requested candidate."""

    state: str
    reason: str


def classify_lock(
    existing: Mapping[str, Any] | None,
    *,
    requested_candidate_id: str,
    requested_manifest_sha256: str,
    stale_seconds: int | None = None,
    heartbeat_age_seconds: int | None = None,
) -> LockAssessment:
    """Classify lock evidence without creating, deleting, or refreshing anything.

    States:

    - ``free``: no lock evidence exists;
    - ``active``: an operation is active (same or other candidate);
    - ``stale-requires-review``: interrupted evidence or a heartbeat older
      than the stale threshold; requires human review, never auto-cleared;
    - ``completed-identical``: the identical candidate already completed and
      an idempotent result can be established later;
    - ``conflicting``: an active lock names a different candidate or manifest.

    Timing hints are caller-supplied durations in seconds, not persisted
    timestamps: ``stale_seconds`` is the stale threshold duration and
    ``heartbeat_age_seconds`` is the age since the last heartbeat. Both are
    optional; ``None`` means no heartbeat evidence was supplied. When
    supplied, each must be an actual ``int`` (``type(value) is int``; bools,
    strings, floats, and other types are refused) with ``value >= 0``; zero
    is valid and means an immediate threshold or a fresh heartbeat. There is
    no upper bound in the current contract. Type and range checks run before
    any order comparison so malformed values raise ``GuardError``.
    """
    if existing is None:
        return LockAssessment(
            state="free", reason="no deployment lock evidence exists"
        )
    record = validate_production_lock(existing)
    if not isinstance(requested_candidate_id, str) or not requested_candidate_id:
        raise GuardError("requested candidate_id is required")
    if not isinstance(requested_manifest_sha256, str) or not _HEX64_RE.fullmatch(
        requested_manifest_sha256
    ):
        raise GuardError("requested manifest_sha256 must be 64 lowercase hex")
    status = record["status"]
    if status == "interrupted":
        return LockAssessment(
            state="stale-requires-review",
            reason="lock evidence is interrupted; human review required",
        )
    if status == "released":
        return LockAssessment(
            state="free", reason="previous lock was released; no operation active"
        )
    _require_lock_timing_seconds("stale_seconds", stale_seconds)
    _require_lock_timing_seconds("heartbeat_age_seconds", heartbeat_age_seconds)
    if (
        stale_seconds is not None
        and heartbeat_age_seconds is not None
        and heartbeat_age_seconds > stale_seconds
    ):
            return LockAssessment(
                state="stale-requires-review",
                reason="lock heartbeat is stale; human review required, not auto-cleared",
            )
    same_candidate = (
        record["candidate_id"] == requested_candidate_id
        and record["manifest_sha256"] == requested_manifest_sha256
    )
    if status == "completed":
        if same_candidate:
            return LockAssessment(
                state="completed-identical",
                reason="identical candidate already completed; idempotent result "
                "may be established later by human review",
            )
        return LockAssessment(
            state="conflicting",
            reason="completed lock names a different candidate or manifest",
        )
    # status == "active" from here.
    if same_candidate:
        return LockAssessment(
            state="active",
            reason="deployment operation already active for this candidate",
        )
    return LockAssessment(
        state="conflicting",
        reason="deployment operation active for a different candidate or manifest",
    )


def refuse_stale_lock_deletion(reason: str = "automatic stale-lock deletion is prohibited") -> None:
    """Explicit refusal entry point: stale locks are never auto-deleted."""
    raise GuardError(reason)


# --- Maintenance-mode prerequisite ------------------------------------------

# Host-neutral lifecycle states. No value here names Cloudflare Pages,
# Workers, redirect rules, tunnel routing, a sidecar, or a local web server.
MAINTENANCE_STATES = (
    "normal",
    "maintenance-requested",
    "maintenance-active-verified",
    "mutation-permitted",
    "verification-failed",
    "restoration-requested",
    "normal-restored-verified",
)

# (from, to) -> requires external verification evidence.
_MAINTENANCE_EDGES: dict[tuple[str, str], bool] = {
    ("normal", "maintenance-requested"): False,
    ("maintenance-requested", "maintenance-active-verified"): True,
    ("maintenance-requested", "normal"): False,
    ("maintenance-active-verified", "mutation-permitted"): False,
    ("mutation-permitted", "verification-failed"): False,
    ("mutation-permitted", "restoration-requested"): False,
    ("verification-failed", "mutation-permitted"): False,
    ("verification-failed", "restoration-requested"): False,
    ("maintenance-active-verified", "restoration-requested"): False,
    ("restoration-requested", "normal-restored-verified"): True,
    ("normal-restored-verified", "normal"): False,
    ("verification-failed", "maintenance-active-verified"): True,
}


def validate_maintenance_state(value: object) -> str:
    if value not in MAINTENANCE_STATES:
        raise GuardError(f"maintenance state must be one of {list(MAINTENANCE_STATES)}")
    return str(value)


def validate_maintenance_transition(
    current: str,
    requested: str,
    *,
    external_verification: bool = False,
) -> str:
    """Validate one maintenance lifecycle transition, failing closed.

    Transitions that enter an externally verified state require
    ``external_verification=True``: public, host-independent proof that the
    maintenance response (or the restored normal route) was observed from
    outside the application being updated. Mutation is permitted only from
    ``maintenance-active-verified``; any other origin fails closed.
    """
    validate_maintenance_state(current)
    validate_maintenance_state(requested)
    key = (current, requested)
    if key not in _MAINTENANCE_EDGES:
        raise GuardError(
            f"illegal maintenance transition: {current} -> {requested}"
        )
    if _MAINTENANCE_EDGES[key] and not external_verification:
        raise GuardError(
            f"maintenance transition {current} -> {requested} requires "
            "external verification before it is accepted"
        )
    return requested


def maintenance_permits_mutation(state: str) -> bool:
    """Return True only when the lifecycle explicitly permits application mutation."""
    validate_maintenance_state(state)
    return state == "mutation-permitted"


def require_mutation_permitted(state: str) -> None:
    """Fail closed unless application mutation is explicitly permitted."""
    if not maintenance_permits_mutation(state):
        raise GuardError(
            f"application mutation refused in maintenance state {state!r}: "
            "maintenance must be externally verified before mutation"
        )


# --- First-promotion failure containment ------------------------------------

ROLLBACK_EVIDENCE = (
    "pre-promotion production state preservation",
    "Redis state and persistence protection",
    "permitted versus prohibited application retreat",
    "stop conditions after Redis may have accepted writes",
    "maintenance-mode continuity",
    "operator review rather than automatic rollback",
)


@dataclass(frozen=True)
class RollbackAssessment:
    rollback_safe_claim: bool
    contained: bool
    reason: str
    required_evidence: tuple[str, ...]


def assess_rollback_containment(manifest: Mapping[str, Any]) -> RollbackAssessment:
    """Model unsafe Redis rollback as a mandatory unresolved prerequisite.

    A valid acceptance record never proves rollback safety. ``false`` stays
    explicit and blocks later mutation eligibility until Increment 5 owns the
    rollback drill and closure. No rollback is performed here.
    """
    if not isinstance(manifest, Mapping):
        raise GuardError("manifest is required for rollback assessment")
    rollback = manifest.get("rollback")
    if not isinstance(rollback, Mapping):
        raise GuardError("rollback metadata is absent; fail closed")
    safe = rollback.get("redis_state_rollback_safe")
    if not isinstance(safe, bool):
        raise GuardError("rollback.redis_state_rollback_safe must be a boolean")
    if safe:
        return RollbackAssessment(
            rollback_safe_claim=True,
            contained=False,
            reason="rollback-safe claim requires Increment 5 drill evidence; "
            "acceptance alone does not establish containment",
            required_evidence=tuple(ROLLBACK_EVIDENCE),
        )
    reason = rollback.get("reason")
    if not isinstance(reason, str) or not reason.strip():
        raise GuardError("unsafe rollback requires a reason")
    return RollbackAssessment(
        rollback_safe_claim=False,
        contained=False,
        reason=f"Redis state rollback unsafe: {reason.strip()}",
        required_evidence=tuple(ROLLBACK_EVIDENCE),
    )


# --- Supply-chain prerequisites ----------------------------------------------

SUPPLY_CHAIN_ITEMS = (
    "base-image digest pinning",
    "locked Python dependencies",
    "Candidate Bundle integrity",
    "native platform verification",
)

_PINNED_BASE_RE = re.compile(r"@sha256:[0-9a-f]{64}\Z")


@dataclass(frozen=True)
class SupplyChainAssessment:
    satisfied: dict[str, bool]
    blocks_mutation: bool
    repair_requires_new_candidate: bool
    detail: str


def assess_supply_chain(
    *,
    repo_root: Path,
    bundle_integrity_ok: bool,
    native_platform_ok: bool = False,
) -> SupplyChainAssessment:
    """Represent staged supply-chain controls as explicit prerequisites.

    Base-image and dependency evidence is an advisory worktree observation
    only to report the prerequisite state; it never establishes
    candidate-bound compliance, and candidate-bound closure requires
    immutable-source evidence. Nothing here alters source, Dockerfiles,
    dependencies, images, manifests, or bundles. When a required item is
    unsatisfied and fixing it would change the candidate bytes, the
    assessment reports that the existing candidate cannot be retroactively
    repaired and a new candidate would be required.
    """
    base_ok = _base_images_pinned(repo_root)
    deps_ok = _dependencies_locked(repo_root)
    satisfied = {
        "base-image digest pinning": base_ok,
        "locked Python dependencies": deps_ok,
        "Candidate Bundle integrity": bool(bundle_integrity_ok),
        "native platform verification": bool(native_platform_ok),
    }
    blocks = not all(satisfied.values())
    repair_new = (not base_ok) or (not deps_ok)
    if blocks and repair_new:
        detail = (
            "supply-chain prerequisites unsatisfied (advisory worktree "
            "observation; candidate-bound closure requires immutable-source "
            "evidence); satisfying base-image or dependency items would alter "
            "source, Dockerfiles, dependency inputs, images, manifest, release "
            "Compose, or bundle bytes, so the existing candidate cannot be "
            "retroactively repaired and a new candidate would be required"
        )
    elif blocks:
        detail = (
            "supply-chain prerequisites unsatisfied (advisory worktree "
            "observation); fail closed before mutation"
        )
    else:
        detail = (
            "supply-chain prerequisites satisfied as an advisory worktree "
            "observation; candidate-bound closure still requires "
            "immutable-source evidence"
        )
    return SupplyChainAssessment(
        satisfied=satisfied,
        blocks_mutation=blocks,
        repair_requires_new_candidate=repair_new,
        detail=detail,
    )


def _base_images_pinned(repo_root: Path) -> bool:
    dockerfiles = [
        repo_root / "services" / name / "Dockerfile"
        for name in ("orchestrator", "worker", "research_agent", "analysis_agent")
    ]
    for path in dockerfiles:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            return False
        for line in text.splitlines():
            stripped = line.strip()
            if stripped.startswith("FROM "):
                reference = stripped[5:].split()[0]
                if not _PINNED_BASE_RE.search(reference):
                    return False
    return True


def _dependencies_locked(repo_root: Path) -> bool:
    requirement_files = [
        repo_root / "services" / name / "requirements.txt"
        for name in ("orchestrator", "worker", "research_agent", "analysis_agent")
    ]
    for path in requirement_files:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError:
            return False
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("#"):
                continue
            if stripped.startswith("-"):
                continue
            if ";" in stripped:
                stripped = stripped.split(";", 1)[0].strip()
            if "[" in stripped:
                # extras marker: uvicorn[standard]==x is still pinned when == is present.
                pass
            # A locked requirement pins exactly one version with == and no
            # range operators elsewhere in the specifier.
            if "==" not in stripped:
                return False
            for operator in (">=", "<=", "~=", "!=", ">", "<"):
                # Allow the == itself; any other comparator fails the lock.
                remainder = stripped.replace("==", " ")
                if operator in remainder:
                    return False
    return True


# --- Q2 / Q3 ------------------------------------------------------------------

Q2_RECOMMENDATION = "archive after verified production promotion (advisory only)"
Q3_RECOMMENDATION = (
    "defer attestations for v1 and rely on existing digest, bundle, carrier, "
    "and repository controls (advisory only)"
)


def open_questions() -> dict[str, dict[str, str]]:
    """Report Q2/Q3 as unresolved human decisions; never decide them."""
    return {
        "q2": {
            "status": "unresolved-human-decision",
            "question": "accepted Candidate Bundle archive timing",
            "recommendation": Q2_RECOMMENDATION,
        },
        "q3": {
            "status": "unresolved-human-decision",
            "question": "provenance or attestation disposition",
            "recommendation": Q3_RECOMMENDATION,
        },
    }


# --- Mutation boundary --------------------------------------------------------

def refuse_production_mutation(action: str = "production mutation") -> None:
    """Inert structural boundary: Checkpoint 2 defines no production mutation."""
    raise GuardError(
        f"{action} refused: Checkpoint 2 is read-only and not-yet-authorized; "
        "no SSH, Docker deployment, Cloudflare, or home-core behavior exists here"
    )
