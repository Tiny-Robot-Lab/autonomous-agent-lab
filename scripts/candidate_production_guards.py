"""Host-neutral production guards for ADR-0016 Increment 4.

Checkpoint 2 defines validation and state semantics only. Increment 4
Stage 0 Work Package 0B adds deterministic, host-neutral validation
contracts for production preflight. Nothing here creates a lock on any
host, selects a production path, implements rollback, inspects or
mutates a deployment host, or performs mutation. Every function takes
explicit inputs and performs no network, Docker, SSH, Cloudflare, or
production-host access:

- filesystem validators read only explicitly supplied paths (synthetic
  fixtures in tests), checking types and links with ``lstat`` before
  reading; this check-then-read discipline reduces but does not
  eliminate symlink race risk, and no ``O_NOFOLLOW`` hardening is
  claimed or implemented here. Validators never ``chown`` anything;
- resolved-model, single-writer, command-policy, and promotion-safety
  validators assess caller-supplied facts only and never gather them.

Covered boundaries:

- exclusive production deployment lock (validation + state classification,
  never automatic stale deletion; 0C adds a deterministic file lifecycle
  over caller-supplied paths only, refusing to overwrite retained evidence
  at an occupied canonical path even when it classifies semantically free);
- maintenance-mode prerequisite state machine (host-neutral, external
  verification gated, no application-owned or tunnel-owned mechanism);
- first-promotion failure containment (unsafe Redis rollback stays explicit);
- supply-chain prerequisites (base-image pinning, locked dependencies,
  bundle integrity, native platform verification);
- Q2/Q3 open questions (reported unresolved, never decided);
- mutation boundary (any future mutation entry point must refuse here);
- Stage 0 0B host-owned Redis secret-root structural validation
  (fail-closed, never emits secret values);
- Stage 0 0B resolved release-model validation (environment-specific
  preflight evidence, never authority);
- Stage 0 0B Redis single-writer/volume-attachment assessment over
  supplied facts (never inspects Docker);
- Stage 0 0B Docker command-policy validation over structured operations
  (a passing result is not execution authority);
- Stage 0 0B promotion-safety classification (SAFE-ABORT-ready versus
  POST-WRITE-assumed predicates only, no orchestration).

Stage 0 Work Package 0C adds a deterministic deployment-lock file
lifecycle over caller-supplied paths only (synthetic temporary directories
in tests). 0C performs bounded local lock-file operations -- atomic
exclusive creation, bounded reads, and atomic same-directory replacement --
and nothing else: it never creates or touches the canonical production path
(``/opt/tiny-agent-lab/operations/production-lock.json``), never follows a
pre-existing symlink, never changes ownership (no ``chown``), never auto-deletes stale,
interrupted, completed, or released evidence, and performs no network,
Docker, Redis, Cloudflare, SSH, or production-host access. Existing 0B
validators above remain host-neutral and non-mutating; only the 0C
lifecycle functions named ``acquire_lock``, ``read_lock``,
``heartbeat_lock``, ``mark_completed``, and ``mark_interrupted`` (plus
their private file helpers) perform filesystem mutation, strictly bounded
to the caller-supplied lock path and same-directory temporary files.

Standard library only.
"""

from __future__ import annotations

import itertools
import json
import os
import re
import shlex
import stat
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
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
    disclaimer = (
        "this is not Candidate Bundle identity, not candidate acceptance, "
        "not production authorization, and not permission to mutate"
    )
    if blocks and repair_new:
        detail = (
            "supply-chain prerequisites unsatisfied (advisory worktree "
            "observation; candidate-bound closure requires immutable-source "
            "evidence); satisfying base-image or dependency items would alter "
            "source, Dockerfiles, dependency inputs, images, manifest, release "
            "Compose, or bundle bytes, so the existing candidate cannot be "
            "retroactively repaired and a new replacement candidate is "
            f"required for candidate-bound closure; {disclaimer}"
        )
    elif blocks:
        detail = (
            "supply-chain prerequisites unsatisfied (advisory worktree "
            f"observation); fail closed before mutation; {disclaimer}"
        )
    else:
        detail = (
            "supply-chain prerequisites satisfied as an advisory worktree "
            "observation only; candidate-bound closure still requires "
            "immutable-source evidence and a replacement candidate; "
            f"{disclaimer}"
        )
    return SupplyChainAssessment(
        satisfied=satisfied,
        blocks_mutation=blocks,
        repair_requires_new_candidate=repair_new,
        detail=detail,
    )


# --- Stage 0 Work Package 0D supply-chain governance ---------------------------
#
# ADR-0016 requires, before first production promotion, digest-pinned base
# images and sufficiently locked Python dependencies for every application
# image. The 0B-era `_base_images_pinned` / `_dependencies_locked` checks
# were too shallow for that contract (any digest-shaped suffix passed, and
# any `==` pin passed with no hash, platform, or installer enforcement), so
# 0D replaces their internals with strict validators. Assessment semantics
# are unchanged: results are advisory worktree observations only, never
# candidate-bound compliance, and repair still requires a new candidate.

# Exact governed set of application services (and therefore Dockerfiles and
# dependency locks). Any other Dockerfile or lock file under services/ is
# ungoverned input and fails closed.
GOVERNED_APP_SERVICES = (
    "orchestrator",
    "worker",
    "research_agent",
    "analysis_agent",
)

# Official Python, 3.12, slim Linux, one common multi-platform index. The
# pinned reference keeps a human-readable tag plus its immutable digest.
GOVERNED_BASE_REPOSITORY = "python"
GOVERNED_BASE_TAG = "3.12-slim"
GOVERNED_BASE_INDEX_DIGEST = (
    "sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016"
)
GOVERNED_BASE_REFERENCE = (
    f"{GOVERNED_BASE_REPOSITORY}:{GOVERNED_BASE_TAG}"
    f"@{GOVERNED_BASE_INDEX_DIGEST}"
)
GOVERNED_INDEX_MEDIA_TYPE = "application/vnd.oci.image.index.v1+json"

# Recorded platform children of the governed index (read-only registry
# evidence; see the Stage 0 supply-chain contract document). Linux/amd64 and
# linux/arm64 entries prove both native targets exist in the common index.
GOVERNED_AMD64_CHILD_DIGEST = (
    "sha256:4a68d3169325c47e1bafbb86425220f03fbdff6f079a419e8d39407183288217"
)
GOVERNED_ARM64_CHILD_DIGEST = (
    "sha256:d85015f061f0c189e6cc615135bf107d344b9eedcfaaf9d13c45aca0377c6a35"
)
_GOVERNED_CHILD_DIGESTS = frozenset(
    {GOVERNED_AMD64_CHILD_DIGEST, GOVERNED_ARM64_CHILD_DIGEST}
)

# Locked-dependency contract: one generated requirements.lock per service,
# consumed only with hash checking and binary-only installation.
GOVERNED_LOCK_FILENAME = "requirements.lock"
GOVERNED_HASH_ALGORITHM = "sha256"
_HASH_RE = re.compile(r"[0-9a-f]{64}\Z")
_LOCK_NAME_RE = re.compile(r"[A-Za-z0-9]([A-Za-z0-9._-]*[A-Za-z0-9])?\Z")
_LOCK_FORBIDDEN_VERSION_CHARS = frozenset("><!~*;| \t")
_LOCK_PATH_PREFIXES = ("./", "../", "/", "~", "file:")


def _governed_dockerfile_paths(repo_root: Path) -> dict[str, Path]:
    return {
        service: repo_root / "services" / service / "Dockerfile"
        for service in GOVERNED_APP_SERVICES
    }


def _governed_lock_paths(repo_root: Path) -> dict[str, Path]:
    return {
        service: repo_root / "services" / service / GOVERNED_LOCK_FILENAME
        for service in GOVERNED_APP_SERVICES
    }


def _join_continuations(text: str, *, context: str) -> list[str]:
    """Join backslash continuations into logical lines (fail-closed).

    Edge whitespace is stripped as ASCII space/tab only, so non-ASCII
    whitespace survives to the instruction parser instead of being
    silently normalized away.
    """
    logical: list[str] = []
    pending = ""
    for raw in text.splitlines():
        line = raw.rstrip(" \t")
        if line.endswith("\\"):
            pending += line[:-1] + " "
            continue
        logical.append(pending + raw.strip(" \t"))
        pending = ""
    if pending:
        raise GuardError(f"{context}: dangling line continuation")
    return logical


_DIRECTIVE_RE = re.compile(r"[A-Za-z]+\Z")


def _split_instruction(line: str) -> tuple[str, str, str]:
    """Split one logical Dockerfile line on ASCII space/tab.

    Returns an explicit ``(kind, directive, body)`` triple:

    - ``("blank", "", "")`` for empty or ASCII-whitespace-only lines;
    - ``("comment", "", "")`` for comment-only lines;
    - ``("instruction", DIRECTIVE, body)`` with the uppercased directive
      and the raw remainder after one or more mixed ASCII spaces/tabs;
    - ``("malformed", "", line)`` for any other nonblank line: no ASCII
      separator, or a directive token that is not pure ASCII letters.

    Only ASCII space and horizontal tab separate directive from body, and
    only ASCII space/tab is stripped at the edges. NBSP and other Unicode
    whitespace never act as separators, so a tab-separated hostile
    instruction cannot hide and an NBSP-fused pseudo-directive can never
    be accepted as a governed instruction.
    """
    content = line.strip(" \t")
    if not content:
        return ("blank", "", "")
    if content.startswith("#"):
        return ("comment", "", "")
    for index, char in enumerate(content):
        if char == " " or char == "\t":
            directive = content[:index]
            if not _DIRECTIVE_RE.fullmatch(directive):
                return ("malformed", "", content)
            return (
                "instruction",
                directive.upper(),
                content[index + 1 :].lstrip(" \t"),
            )
    return ("malformed", "", content)


def _from_references(text: str, *, context: str) -> list[str]:
    """Return every effective FROM reference in a Dockerfile (fail-closed)."""
    references: list[str] = []
    for line in _join_continuations(text, context=context):
        kind, directive, rest = _split_instruction(line)
        if kind in ("blank", "comment"):
            continue
        if kind == "malformed":
            raise GuardError(f"{context}: malformed Dockerfile instruction")
        if directive != "FROM":
            continue
        if not rest:
            raise GuardError(f"{context}: FROM has no image reference")
        tokens = [token for token in re.split(r"[ \t]+", rest) if token]
        tokens = [token for token in tokens if not token.startswith("--")]
        if not tokens:
            raise GuardError(f"{context}: FROM has no image reference")
        reference = tokens[0]
        remainder = tokens[1:]
        if remainder and not (
            len(remainder) == 2 and remainder[0].upper() == "AS" and remainder[1]
        ):
            raise GuardError(
                f"{context}: unexpected FROM suffix {remainder!r}"
            )
        references.append(reference)
    return references


def _check_from_reference(reference: object, *, context: str) -> None:
    """Require the exact governed base reference (fail-closed)."""
    if not isinstance(reference, str) or not reference:
        raise GuardError(f"{context}: FROM has no image reference")
    if "$" in reference:
        raise GuardError(
            f"{context}: variable-expanded FROM evades pin validation: "
            f"{reference!r}"
        )
    if "@" not in reference:
        raise GuardError(
            f"{context}: base image is not digest-pinned: {reference!r}"
        )
    name_tag, _, digest = reference.partition("@")
    if not _PINNED_BASE_RE.search("@" + digest):
        raise GuardError(
            f"{context}: malformed base-image digest: {reference!r}"
        )
    if digest != GOVERNED_BASE_INDEX_DIGEST:
        if digest in _GOVERNED_CHILD_DIGESTS:
            raise GuardError(
                f"{context}: arch-specific child digest under a contract "
                f"requiring the common index: {reference!r}"
            )
        raise GuardError(
            f"{context}: unexpected base-image digest: {reference!r}"
        )
    if "/" in name_tag:
        raise GuardError(
            f"{context}: unexpected base-image repository: {reference!r}"
        )
    repo, sep, tag = name_tag.partition(":")
    if not sep:
        raise GuardError(
            f"{context}: base-image reference has no tag: {reference!r}"
        )
    if repo != GOVERNED_BASE_REPOSITORY:
        raise GuardError(
            f"{context}: unexpected base-image repository {repo!r}"
        )
    if tag != GOVERNED_BASE_TAG:
        raise GuardError(
            f"{context}: unexpected base-image tag {tag!r}"
        )
    if reference != GOVERNED_BASE_REFERENCE:
        raise GuardError(
            f"{context}: base-image reference differs from the governed "
            f"reference: {reference!r}"
        )


def validate_application_base_images(repo_root: Path) -> dict[str, Any]:
    """Validate the exact governed set of application Dockerfiles.

    Every governed Dockerfile must exist and every effective FROM must be
    the governed digest-pinned base reference. Any additional Dockerfile
    under services/ is ungoverned input and fails closed. Returns recorded
    registry evidence on success; raises GuardError otherwise.
    """
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    expected = _governed_dockerfile_paths(repo_root)
    try:
        discovered = sorted(repo_root.glob("services/*/Dockerfile"))
    except OSError as exc:
        raise GuardError(f"cannot list services Dockerfiles: {exc}") from exc
    expected_set = {path.resolve() for path in expected.values()}
    for found in discovered:
        if found.resolve() not in expected_set:
            raise GuardError(
                f"additional ungoverned application Dockerfile: {found}"
            )
    for service, path in expected.items():
        context = f"{service} Dockerfile"
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise GuardError(f"{context}: missing Dockerfile: {path}") from exc
        references = _from_references(text, context=context)
        if not references:
            raise GuardError(f"{context}: no FROM instruction")
        for reference in references:
            _check_from_reference(reference, context=context)
    return {
        "dockerfiles": [
            f"services/{service}/Dockerfile" for service in GOVERNED_APP_SERVICES
        ],
        "reference": GOVERNED_BASE_REFERENCE,
        "index_digest": GOVERNED_BASE_INDEX_DIGEST,
        "index_media_type": GOVERNED_INDEX_MEDIA_TYPE,
        "amd64_child_digest": GOVERNED_AMD64_CHILD_DIGEST,
        "arm64_child_digest": GOVERNED_ARM64_CHILD_DIGEST,
    }


def _normalize_lock_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _parse_lock_requirement(
    requirement: str, hashes: list[str], *, context: str
) -> tuple[str, str, list[str]]:
    """Parse one logical lock line into (name, version, hashes)."""
    if requirement.startswith("-"):
        raise GuardError(
            f"{context}: ungoverned pip option line: {requirement!r}"
        )
    lowered = requirement.lower()
    for token in ("git+", "hg+", "svn+", "bzr+", "://"):
        if token in lowered:
            raise GuardError(
                f"{context}: VCS/URL requirement is not a governed lock "
                f"input: {requirement!r}"
            )
    if requirement.startswith(_LOCK_PATH_PREFIXES):
        raise GuardError(
            f"{context}: local-path requirement is not a governed lock "
            f"input: {requirement!r}"
        )
    for marker in ("-e ", "--editable", " -e", "@ "):
        if marker in requirement or requirement.startswith(("-e", "--editable")):
            raise GuardError(
                f"{context}: editable requirement is not a governed lock "
                f"input: {requirement!r}"
            )
    if " @" in requirement or requirement.strip().endswith("@"):
        raise GuardError(
            f"{context}: direct-reference requirement is not a governed "
            f"lock input: {requirement!r}"
        )
    if ";" in requirement:
        raise GuardError(
            f"{context}: environment markers are not permitted in "
            f"production locks: {requirement!r}"
        )
    if "[" in requirement or "]" in requirement:
        raise GuardError(
            f"{context}: extras are not permitted in production locks: "
            f"{requirement!r}"
        )
    if "===" in requirement:
        raise GuardError(
            f"{context}: arbitrary-equality requirement is not an exact "
            f"lock: {requirement!r}"
        )
    if requirement.count("==") != 1:
        raise GuardError(
            f"{context}: requirement is not one exact version: "
            f"{requirement!r}"
        )
    name, _, version = requirement.partition("==")
    name = name.strip()
    version = version.strip()
    if not name or not _LOCK_NAME_RE.fullmatch(name):
        raise GuardError(f"{context}: malformed package name: {requirement!r}")
    if not version or any(char in _LOCK_FORBIDDEN_VERSION_CHARS for char in version):
        raise GuardError(
            f"{context}: requirement is not one exact version: "
            f"{requirement!r}"
        )
    if not hashes:
        raise GuardError(
            f"{context}: unhashed requirement: {requirement!r}"
        )
    for entry in hashes:
        if not entry.startswith("--hash="):
            raise GuardError(
                f"{context}: unexpected requirement token {entry!r}"
            )
        algorithm, sep, digest = entry[len("--hash="):].partition(":")
        if not sep or algorithm != GOVERNED_HASH_ALGORITHM:
            raise GuardError(
                f"{context}: unsupported hash (sha256 required): {entry!r}"
            )
        if not _HASH_RE.fullmatch(digest):
            raise GuardError(f"{context}: malformed hash: {entry!r}")
    return (_normalize_lock_name(name), version, hashes)


def _parse_lock_file(path: Path) -> dict[str, dict[str, Any]]:
    """Parse a lock file into {name: {version, hashes}} (fail-closed)."""
    context = str(path)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise GuardError(f"{context}: missing service lock: {exc}") from exc
    parsed: dict[str, dict[str, Any]] = {}
    for line in _join_continuations(text, context=context):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parts = stripped.split()
        name, version, hashes = _parse_lock_requirement(
            parts[0], parts[1:], context=context
        )
        existing = parsed.get(name)
        if existing is None:
            parsed[name] = {"version": version, "hashes": list(hashes)}
        elif existing["version"] != version:
            raise GuardError(
                f"{context}: conflicting versions for {name}: "
                f"{existing['version']} versus {version}"
            )
        else:
            for entry in hashes:
                if entry not in existing["hashes"]:
                    existing["hashes"].append(entry)
    if not parsed:
        raise GuardError(f"{context}: lock file has no requirements")
    return parsed


# --- F-01 direct-to-lock consistency (bounded narrow grammar) ------------------
#
# `packaging` is importable in the development virtualenv but is not a
# declared, governed repository validation dependency (requirements-dev.txt
# does not list it; it arrives transitively), and this module must stay
# standard-library only so its validators run anywhere without extra
# installs. A general PEP 440 parser is therefore out of scope. Instead the
# validator below implements a deliberately narrow grammar covering exactly
# the direct-input forms present in this repository and refuses everything
# else. Version comparison is numeric release-segment comparison on simple
# canonical numeric releases only -- never lexical string comparison of
# arbitrary versions.
#
# Bounded v1 direct grammar:
#
#   name==version
#   name>=version
#   name>=lower,<upper
#   name[extra]==version
#   name[extra]>=version
#   name[extra]>=lower,<upper
#
# Environment markers, direct references, URLs, VCS, editables, local
# paths, includes, constraints, and index options are refused as outside
# the bounded v1 grammar.

_DIRECT_VERSION_RE = re.compile(r"\d+(?:\.\d+)*\Z")
_DIRECT_EXTRA_RE = re.compile(r"[A-Za-z0-9_-]+\Z")
_DIRECT_SPEC_RE = re.compile(
    r"(?P<name>[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?)"
    r"(?:\[(?P<extras>[A-Za-z0-9_-]+(?:\s*,\s*[A-Za-z0-9_-]+)*)\])?"
    r"\s*(?P<spec>==[^,;\s]+|(?:>=[^,;\s]+(?:\s*,\s*<[^,;\s]+)?))\Z"
)
_DIRECT_REFUSAL_PREFIXES = ("-", "./", "../", "/", "~", "file:")


def _release_tuple(version: str) -> tuple[int, ...]:
    """Numeric release segments for a simple canonical numeric version."""
    if not _DIRECT_VERSION_RE.fullmatch(version):
        raise GuardError(
            f"non-canonical direct version (numeric releases only): {version!r}"
        )
    return tuple(int(part) for part in version.split("."))


def _padded_release(version: str, width: int) -> tuple[int, ...]:
    segments = _release_tuple(version)
    return segments + (0,) * (width - len(segments))


def _check_release_satisfies(
    locked: str, *, lower: str | None, upper: str | None, context: str
) -> None:
    """Numeric bound check for a locked version (fail-closed)."""
    width = max(
        len(_release_tuple(locked)),
        len(_release_tuple(lower)) if lower else 0,
        len(_release_tuple(upper)) if upper else 0,
    )
    have = _padded_release(locked, width)
    if lower is not None and have < _padded_release(lower, width):
        raise GuardError(
            f"{context}: locked version {locked} is below required {lower}"
        )
    if upper is not None and have >= _padded_release(upper, width):
        raise GuardError(
            f"{context}: locked version {locked} reaches excluded {upper}"
        )


def _parse_direct_requirement(
    line: str, *, context: str
) -> tuple[str, tuple[str, ...], str | None, str | None, bool]:
    """Parse one direct requirement into (name, extras, lower, upper, exact).

    An exact pin sets ``exact`` and returns the release twice; a bare
    ``>=`` floor returns no upper bound; a degenerate ``>=v,<v`` range
    stays a range (never an exact pin). Anything outside the bounded v1
    grammar fails closed.
    """
    if not line or line.startswith(_DIRECT_REFUSAL_PREFIXES):
        raise GuardError(
            f"{context}: ungoverned direct input (option, include, "
            "constraint, path, or editable) refused"
        )
    lowered = line.lower()
    if any(token in lowered for token in ("git+", "hg+", "svn+", "bzr+", "://")):
        raise GuardError(f"{context}: VCS/URL direct input refused")
    if any(token in line for token in (";", "@")) or "*" in line:
        raise GuardError(
            f"{context}: markers, references, and wildcards are outside "
            "the bounded v1 direct grammar"
        )
    match = _DIRECT_SPEC_RE.fullmatch(line.strip())
    if match is None:
        raise GuardError(
            f"{context}: direct requirement outside bounded v1 grammar: "
            f"{line!r}"
        )
    name = match.group("name")
    if not _LOCK_NAME_RE.fullmatch(name):
        raise GuardError(f"{context}: malformed direct package name: {line!r}")
    raw_extras = match.group("extras")
    extras: tuple[str, ...] = ()
    if raw_extras is not None:
        extras = tuple(part.strip() for part in raw_extras.split(","))
        if not extras or any(
            not _DIRECT_EXTRA_RE.fullmatch(part) for part in extras
        ):
            raise GuardError(
                f"{context}: malformed direct extras: {line!r}"
            )
    spec = match.group("spec").replace(" ", "")
    if spec.startswith("=="):
        version = spec[2:]
        _release_tuple(version)
        return (_normalize_lock_name(name), extras, version, version, True)
    floor, _, ceiling = spec[2:].partition(",")
    _release_tuple(floor)
    upper: str | None = None
    if ceiling:
        if not ceiling.startswith("<"):
            raise GuardError(
                f"{context}: direct requirement outside bounded v1 grammar: "
                f"{line!r}"
            )
        upper = ceiling[1:]
        _release_tuple(upper)
    return (_normalize_lock_name(name), extras, floor, upper, False)


def _governed_direct_paths(repo_root: Path) -> dict[str, Path]:
    return {
        service: repo_root / "services" / service / "requirements.txt"
        for service in GOVERNED_APP_SERVICES
    }


def _parse_direct_file(
    path: Path,
) -> list[tuple[str, tuple[str, ...], str | None, str | None, bool]]:
    """Parse a service direct-intent file (fail-closed)."""
    context = str(path)
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise GuardError(f"{context}: missing direct requirements: {exc}") from exc
    parsed: list[tuple[str, tuple[str, ...], str | None, str | None, bool]] = []
    for line in _join_continuations(text, context=context):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        parsed.append(_parse_direct_requirement(stripped, context=context))
    if not parsed:
        raise GuardError(f"{context}: direct requirements file is empty")
    return parsed


def validate_direct_to_lock_binding(repo_root: Path) -> dict[str, Any]:
    """Bind every direct requirement to the service production lock.

    Each direct input must appear in the lock under the same normalized
    name; exact pins must resolve to the exact same release, and ranged
    inputs must be satisfied by the locked release under numeric
    comparison. Missing, stale, malformed, or incompatible direct inputs
    fail closed; a stale lock therefore keeps supply-chain assessment
    unsatisfied.
    """
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    expected_direct = _governed_direct_paths(repo_root)
    expected_locks = _governed_lock_paths(repo_root)
    evidence: dict[str, Any] = {"services": {}}
    for service in GOVERNED_APP_SERVICES:
        context = f"{service} direct-to-lock"
        direct = _parse_direct_file(expected_direct[service])
        locked = _parse_lock_file(expected_locks[service])
        bound: list[str] = []
        for name, extras, lower, upper, exact in direct:
            info = locked.get(name)
            if info is None:
                raise GuardError(
                    f"{context}: direct requirement {name} missing from lock"
                )
            if exact:
                assert lower is not None
                if _release_tuple(info["version"]) != _release_tuple(lower):
                    raise GuardError(
                        f"{context}: exact pin {name}=={lower} resolves to "
                        f"locked {info['version']}"
                    )
            else:
                _check_release_satisfies(
                    info["version"], lower=lower, upper=upper, context=context
                )
            label = name + (f"[{','.join(extras)}]" if extras else "")
            bound.append(label)
        evidence["services"][service] = {
            "direct": len(direct),
            "bound": bound,
        }
    return evidence


def validate_service_dependency_locks(repo_root: Path) -> dict[str, Any]:
    """Validate the exact governed set of service lock files.

    Every governed lock must exist, contain only exact SHA-256-hashed
    requirements (no ranges, URLs, VCS, editable, local-path, marker, or
    option lines), and agree on one version per package. Any additional
    lock file under services/ is ungoverned input and fails closed.
    """
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    expected = _governed_lock_paths(repo_root)
    try:
        discovered = sorted(repo_root.glob("services/*/*.lock"))
    except OSError as exc:
        raise GuardError(f"cannot list services lock files: {exc}") from exc
    expected_set = {path.resolve() for path in expected.values()}
    for found in discovered:
        if found.resolve() not in expected_set:
            raise GuardError(
                f"additional ungoverned service lock file: {found}"
            )
    evidence: dict[str, Any] = {"locks": {}}
    for service, path in expected.items():
        parsed = _parse_lock_file(path)
        evidence["locks"][service] = {
            "path": f"services/{service}/{GOVERNED_LOCK_FILENAME}",
            "requirements": len(parsed),
            "hashes": sum(len(info["hashes"]) for info in parsed.values()),
        }
    return evidence


# Fail-closed pip source/trust policy for image construction: the default
# public package index is used with the governed lock only. Any explicit
# index, trusted-host bypass, remote find-links source, index disablement,
# or certificate-check disablement is refused. Option names below are fixed
# validator vocabulary; offending values are never echoed, so errors cannot
# leak credentials or arbitrary URLs.
_PROHIBITED_PIP_SOURCE_OPTIONS = (
    "--index-url",
    "--extra-index-url",
    "--trusted-host",
    "--find-links",
    "--no-index",
    "--no-check-certificate",
    "-i",
    "-f",
)

# Dockerfile instructions that would redirect pip at a custom source or
# trust policy. Only these exact names are refused; unrelated base-image
# environment (PYTHONDONTWRITEBYTECODE, PYTHONUNBUFFERED, PYTHONPATH,
# APP_ENV, ...) is unaffected.
_PROHIBITED_PIP_ENV_NAMES = (
    "PIP_INDEX_URL",
    "PIP_EXTRA_INDEX_URL",
    "PIP_TRUSTED_HOST",
    "PIP_CONFIG_FILE",
)

# The one approved image-construction install command, as an exact token
# sequence after ``--option=value`` normalization.
_APPROVED_PIP_TOKENS = (
    "python",
    "-m",
    "pip",
    "install",
    "--no-cache-dir",
    "--require-hashes",
    "--only-binary",
    ":all:",
    "-r",
    GOVERNED_LOCK_FILENAME,
)

_PIP_CONFIG_LOCATION_MARKERS = (
    "pip.conf",
    ".pip/",
    ".config/pip",
    "/etc/pip",
)


def _normalize_pip_tokens(tokens: list[str]) -> list[str]:
    """Split ``--option=value`` tokens so long/short forms compare evenly."""
    normalized: list[str] = []
    for token in tokens:
        if token.startswith("--") and "=" in token:
            name, _, value = token.partition("=")
            normalized.extend([name, value])
        else:
            normalized.append(token)
    return normalized


# Narrow production RUN allowlist, derived exactly from the four current
# application Dockerfiles. No general shell parsing is attempted: a RUN body
# either normalizes exactly to one governed shape or fails closed. Any new
# build-time command shape requires an explicit reviewed source change.
_APPROVED_USERADD_TOKENS = (
    "groupadd",
    "--system",
    "--gid",
    "10001",
    "app",
    "&&",
    "useradd",
    "--system",
    "--uid",
    "10001",
    "--gid",
    "app",
    "--home-dir",
    "/nonexistent",
    "--shell",
    "/usr/sbin/nologin",
    "app",
)

# Destinations the governed permission-setting RUN may touch, derived from
# the current Dockerfiles (orchestrator, worker/research-agent,
# analysis-agent variants).
_ALLOWED_FIND_ROOTS = frozenset(
    {"/app/src", "/app/contracts", "/app/policy", "/app/infrastructure"}
)

# Refused command heads (fixed validator vocabulary, matched on the path
# basename where relevant). Anything else outside the three approved shapes
# is refused as unapproved; these heads only select the refusal category.
_SHELL_INTERPRETER_HEADS = frozenset({"sh", "bash", "dash", "zsh", "busybox"})
_EVALUATOR_HEADS = frozenset({"eval", "exec", "xargs"})
_UNAPPROVED_INSTALLER_HEADS = frozenset(
    {
        "pip",
        "pip3",
        "pipx",
        "uv",
        "poetry",
        "pdm",
        "conda",
        "apt",
        "apt-get",
        "apk",
        "yum",
        "dnf",
        "curl",
        "wget",
    }
)
def _diagnose_pip_body(normalized: list[str], *, where: str) -> None:
    """Refuse a non-approved ``python -m pip`` body with a fixed category.

    Never echoes the body: option names below are fixed vocabulary, and
    offending values (URLs, credentials) are never reported.
    """
    if normalized[:1] == ["config"]:
        raise GuardError(f"{where}: pip configuration mutation refused")
    if any("$" in token for token in normalized):
        raise GuardError(
            f"{where}: variable-expanded pip invocation evades validation"
        )
    for option in _PROHIBITED_PIP_SOURCE_OPTIONS:
        if option in normalized:
            raise GuardError(
                f"{where}: prohibited pip source option: {option}"
            )
    if "--upgrade" in normalized or "-U" in normalized:
        raise GuardError(f"{where}: implicit pip upgrade is not governed")
    if "requirements.txt" in normalized:
        raise GuardError(f"{where}: installs ungoverned requirements file")
    if "--require-hashes" not in normalized:
        raise GuardError(f"{where}: missing --require-hashes")
    if "--only-binary" not in normalized or ":all:" not in normalized:
        raise GuardError(f"{where}: missing --only-binary :all:")
    if GOVERNED_LOCK_FILENAME not in normalized:
        raise GuardError(f"{where}: does not consume {GOVERNED_LOCK_FILENAME}")
    raise GuardError(f"{where}: unapproved pip invocation")


def _refuse_known_indirect_head(tokens: list[str], *, where: str) -> None:
    """Refuse precise indirection heads before structural scans.

    Interpreter, evaluator, config-mutation, python-module, and sourcing
    heads prove indirection on their own, so they report their category
    even when the quoted payload also contains shell control characters.
    Unrecognized heads fall through to the structural scans below.
    Only fixed refusal categories are reported, never command text, so
    hostile payloads (URLs, credentials, Python source) cannot leak.
    """
    head = tokens[0].split("/")[-1]
    second = tokens[1] if len(tokens) > 1 else ""
    if head in _SHELL_INTERPRETER_HEADS or (
        head == "env"
    ) or (
        head == "command"
        and second.split("/")[-1] in _SHELL_INTERPRETER_HEADS
    ):
        raise GuardError(f"{where}: shell-interpreter indirection refused")
    if head in _EVALUATOR_HEADS:
        raise GuardError(f"{where}: evaluator indirection refused")
    if head in ("pip", "pip3") and "config" in tokens:
        raise GuardError(f"{where}: pip configuration mutation refused")
    if head in ("python", "python3", "python3.12"):
        if second == "-c":
            raise GuardError(f"{where}: evaluator indirection refused")
        if second == "-m":
            third = tokens[2] if len(tokens) > 2 else ""
            if third != "pip":
                raise GuardError(
                    f"{where}: unapproved python module execution refused"
                )
            body = _normalize_pip_tokens(tokens[3:])
            if any(
                mark in token for token in tokens[3:] for mark in ";|&<>$`"
            ):
                return
            _diagnose_pip_body(body, where=where)
        raise GuardError(f"{where}: unapproved python invocation refused")
    if head in ("source", "."):
        raise GuardError(f"{where}: script sourcing refused")


def _refuse_unapproved_head(tokens: list[str], *, where: str) -> None:
    """Refuse installer and unknown heads after structural scans.

    Runs after the structural scans so pipe-to-shell lines report the
    pipeline category while bare installer invocations still fail closed.
    """
    head = tokens[0].split("/")[-1]
    if head in _UNAPPROVED_INSTALLER_HEADS:
        raise GuardError(f"{where}: unapproved installer refused")
    raise GuardError(f"{where}: unapproved RUN command refused")


def _match_find_shape(tokens: list[str]) -> bool:
    """Match the governed permission-setting RUN shape exactly.

    ``find <dirs> -type d -exec chmod 0750 {} + &&`` followed by the same
    dir list with ``-type f`` and mode ``0640``. Directories must be a
    non-empty governed set; both commands must use the identical list.
    """
    try:
        joiner = tokens.index("&&")
    except ValueError:
        return False
    first, second = tokens[:joiner], tokens[joiner + 1 :]
    if not first or not second or "&&" in first or "&&" in second:
        return False

    def _parse_find(segment: list[str]) -> tuple[list[str], str, str] | None:
        if not segment or segment[0] != "find":
            return None
        try:
            type_at = segment.index("-type")
        except ValueError:
            return None
        roots = segment[1:type_at]
        rest = segment[type_at:]
        if (
            not roots
            or any(root not in _ALLOWED_FIND_ROOTS for root in roots)
            or len(rest) != 7
            or rest[0] != "-type"
            or rest[1] not in ("d", "f")
            or rest[2] != "-exec"
            or rest[3] != "chmod"
            or rest[4] not in ("0750", "0640")
            or rest[5] != "{}"
            or rest[6] != "+"
        ):
            return None
        return roots, rest[1], rest[4]

    first_parsed = _parse_find(first)
    second_parsed = _parse_find(second)
    if first_parsed is None or second_parsed is None:
        return False
    (first_roots, first_kind, first_mode), (
        second_roots,
        second_kind,
        second_mode,
    ) = (first_parsed, second_parsed)
    return (
        first_roots == second_roots
        and first_kind == "d"
        and second_kind == "f"
        and first_mode == "0750"
        and second_mode == "0640"
    )


def _check_run_body(body: str, *, context: str, line_number: int) -> bool:
    """Validate one RUN body; return True for the approved pip install.

    Fails closed on every build-time execution syntax outside the three
    governed shapes. Errors name only the Dockerfile, line number, and a
    fixed refusal category -- never command text, URLs, credentials, or
    embedded payloads.
    """
    where = f"{context} line {line_number}"
    stripped = body.strip()
    if not stripped:
        raise GuardError(f"{where}: empty RUN instruction refused")
    if stripped.startswith("["):
        raise GuardError(f"{where}: exec-form RUN outside contract refused")
    try:
        tokens = shlex.split(stripped)
    except ValueError as exc:
        raise GuardError(f"{where}: unreadable shell quoting") from exc
    if not tokens:
        raise GuardError(f"{where}: empty RUN instruction refused")
    if list(tokens) == list(_APPROVED_PIP_TOKENS):
        return True
    if list(tokens) == list(_APPROVED_USERADD_TOKENS):
        return False
    if _match_find_shape(tokens):
        return False
    _refuse_known_indirect_head(tokens, where=where)
    if "$" in stripped:
        raise GuardError(f"{where}: variable expansion in RUN refused")
    if "`" in stripped:
        raise GuardError(f"{where}: command substitution in RUN refused")
    if "<" in stripped or ">" in stripped:
        raise GuardError(f"{where}: redirection in RUN refused")
    if ";" in stripped or "&&" in stripped or "||" in stripped:
        raise GuardError(f"{where}: command chaining outside approved shape")
    if "|" in stripped:
        raise GuardError(f"{where}: pipeline in RUN refused")
    _refuse_unapproved_head(tokens, where=where)
    raise GuardError(f"{where}: unapproved RUN shape refused")


def _check_dockerfile_env_arg(
    kind: str, tokens: list[str], *, context: str, line_number: int
) -> None:
    """Refuse ENV/ARG declarations that redirect pip source or trust."""
    where = f"{context} line {line_number}"
    names: list[str] = []
    for token in tokens:
        if "=" in token and not token.startswith("="):
            names.append(token.partition("=")[0])
        elif token:
            names.append(token)
    for name in names:
        if name in _PROHIBITED_PIP_ENV_NAMES:
            raise GuardError(
                f"{where}: pip source/trust {kind} refused: {name}"
            )


def validate_dockerfile_install_contract(repo_root: Path) -> dict[str, Any]:
    """Validate the narrow production RUN allowlist per Dockerfile.

    Every RUN instruction must normalize exactly to one governed shape:
    the single approved ``python -m pip install`` command, the governed
    user/group creation command, or the governed ``find``/``chmod``
    permission command. Shell-interpreter and evaluator indirection,
    unapproved installers, variable expansion, substitution, redirection,
    chaining outside the approved shapes, exec-form RUN, build-shell
    overrides, script execution/sourcing, and source- or trust-modifying
    ENV/ARG/config operations all fail closed. Reported errors name only
    the Dockerfile, line number, and a fixed refusal category -- never
    command text, values, or URLs.
    """
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    expected = _governed_dockerfile_paths(repo_root)
    checked: list[str] = []
    for service, path in expected.items():
        context = f"{service} Dockerfile"
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise GuardError(f"{context}: missing Dockerfile: {path}") from exc
        approved = 0
        for number, line in enumerate(
            _join_continuations(text, context=context), start=1
        ):
            kind, directive, body = _split_instruction(line)
            if kind in ("blank", "comment"):
                continue
            if kind == "malformed":
                raise GuardError(
                    f"{context} line {number}: malformed Dockerfile instruction"
                )
            if directive == "RUN":
                if _check_run_body(
                    body, context=context, line_number=number
                ):
                    approved += 1
            elif directive == "SHELL":
                raise GuardError(
                    f"{context} line {number}: build-shell override refused"
                )
            elif directive in ("ENV", "ARG"):
                if not body:
                    raise GuardError(
                        f"{context} line {number}: empty {directive} refused"
                    )
                try:
                    tokens = shlex.split(body)
                except ValueError as exc:
                    raise GuardError(
                        f"{context} line {number}: unreadable {directive} body"
                    ) from exc
                _check_dockerfile_env_arg(
                    directive, tokens, context=context, line_number=number
                )
            elif directive in ("COPY", "ADD"):
                if not body:
                    raise GuardError(
                        f"{context} line {number}: empty {directive} refused"
                    )
                lowered = body.lower()
                if any(
                    marker in lowered for marker in _PIP_CONFIG_LOCATION_MARKERS
                ):
                    raise GuardError(
                        f"{context} line {number}: pip configuration file "
                        "operation refused"
                    )
        if approved != 1:
            raise GuardError(
                f"{context}: expected exactly one governed pip install step"
            )
        checked.append(f"services/{service}/Dockerfile")
    return {
        "dockerfiles": checked,
        "lock_filename": GOVERNED_LOCK_FILENAME,
        "flags": ["--require-hashes", "--only-binary :all:"],
        "installer": "python -m pip",
    }


# --- F-05 recorded artifact evidence ----------------------------------------
#
# Comment-only platform notes in lock files are readability metadata, not
# proof. Proof is a deterministic committed JSON artifact binding every
# lock hash to its exact wheel file, platform class, and generation
# provenance. Committed tests run offline against the recorded artifact;
# public package-index metadata was used only during bounded generation.

ARTIFACT_EVIDENCE_PATH = "supply-chain-evidence/lock-artifacts.json"
ARTIFACT_SCHEMA_VERSION = 1
ARTIFACT_PLATFORMS = ("linux/amd64", "linux/arm64/v8", "universal/any")
ARTIFACT_TARGET_PYTHON = "3.12"
ARTIFACT_TARGET_SYS_PLATFORM = "linux"
ARTIFACT_TARGET_IMPLEMENTATION = "CPython"
_ARTIFACT_RECORD_KEYS = frozenset(
    {
        "service",
        "package",
        "version",
        "filename",
        "sha256",
        "platform",
        "python_version",
        "pip_version",
        "index",
        "generated",
    }
)


def _artifact_platform_of(filename: str) -> str:
    if "aarch64" in filename:
        return "linux/arm64/v8"
    if "x86_64" in filename:
        return "linux/amd64"
    return "universal/any"


def _load_artifact_evidence(repo_root: Path) -> dict[str, Any]:
    """Load and shape-check the committed artifact evidence (offline)."""
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    path = repo_root / ARTIFACT_EVIDENCE_PATH
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise GuardError(f"missing artifact evidence: {path}") from exc
    try:
        document = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise GuardError(f"artifact evidence is not JSON: {path}") from exc
    if not isinstance(document, dict):
        raise GuardError("artifact evidence must be a JSON object")
    for key in (
        "schema_version",
        "generated",
        "generator",
        "python_version",
        "pip_version",
        "index",
        "records",
        "extras",
    ):
        if key not in document:
            raise GuardError(f"artifact evidence missing key: {key}")
    if document["schema_version"] != ARTIFACT_SCHEMA_VERSION:
        raise GuardError("artifact evidence has an unsupported schema version")
    for key in ("generated", "generator", "python_version", "pip_version", "index"):
        if not isinstance(document[key], str) or not document[key].strip():
            raise GuardError(f"artifact evidence has an empty {key}")
    if not isinstance(document["records"], list) or not document["records"]:
        raise GuardError("artifact evidence has no records")
    if not isinstance(document["extras"], dict):
        raise GuardError("artifact evidence extras must be an object")
    return document


def _check_artifact_record(
    record: object, *, context: str, seen: set[tuple[str, str]]
) -> dict[str, str]:
    """Shape-check one artifact record (fail-closed)."""
    if not isinstance(record, dict):
        raise GuardError(f"{context}: artifact record must be an object")
    if set(record) != _ARTIFACT_RECORD_KEYS:
        raise GuardError(f"{context}: artifact record has unexpected keys")
    for key in _ARTIFACT_RECORD_KEYS:
        if not isinstance(record[key], str) or not record[key].strip():
            raise GuardError(f"{context}: artifact record has an empty {key}")
    service = record["service"]
    package = record["package"]
    version = record["version"]
    filename = record["filename"]
    if service not in GOVERNED_APP_SERVICES:
        raise GuardError(f"{context}: unexpected service {service!r}")
    if package != _normalize_lock_name(package) or not _LOCK_NAME_RE.fullmatch(
        package
    ):
        raise GuardError(f"{context}: malformed package {package!r}")
    try:
        _release_tuple(version)
    except GuardError as exc:
        raise GuardError(f"{context}: {exc}") from exc
    if not _HASH_RE.fullmatch(record["sha256"]):
        raise GuardError(f"{context}: malformed sha256")
    if record["platform"] not in ARTIFACT_PLATFORMS:
        raise GuardError(
            f"{context}: mislabeled platform {record['platform']!r}"
        )
    if not filename.endswith(".whl"):
        raise GuardError(f"{context}: filename is not a wheel: {filename!r}")
    stem = filename[:-len(".whl")].split("-")
    if len(stem) < 3:
        raise GuardError(f"{context}: malformed wheel filename: {filename!r}")
    if _normalize_lock_name(stem[0]) != package:
        raise GuardError(
            f"{context}: filename {filename!r} names a different package "
            f"than {package!r}"
        )
    if stem[1] != version:
        raise GuardError(
            f"{context}: filename {filename!r} carries a different version "
            f"than {version!r}"
        )
    if _artifact_platform_of(filename) != record["platform"]:
        raise GuardError(
            f"{context}: mislabeled platform {record['platform']!r} for "
            f"filename {filename!r}"
        )
    file_key = (service, filename)
    if file_key in seen:
        raise GuardError(
            f"{context}: conflicting duplicate record for {filename!r}"
        )
    seen.add(file_key)
    return record  # type: ignore[return-value]


def validate_artifact_evidence(repo_root: Path) -> dict[str, Any]:
    """Validate recorded offline artifact evidence against service locks.

    Every non-universal hash establishing native-platform coverage appears
    with its exact wheel filename; every recorded hash appears in the
    corresponding lock; every lock hash is represented in the artifact;
    every governed service closes over both AMD64 and ARM64. Fails for
    mislabeled platforms, unrepresented hashes, wrong package/version
    bindings, missing architectures, and conflicting duplicates.
    """
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    document = _load_artifact_evidence(repo_root)
    seen: set[tuple[str, str]] = set()
    by_service: dict[str, dict[str, dict[str, set[str]]]] = {}
    for position, record in enumerate(document["records"]):
        checked = _check_artifact_record(
            record, context=f"artifact record {position}", seen=seen
        )
        service_map = by_service.setdefault(checked["service"], {})
        package_map = service_map.setdefault(checked["package"], {})
        version_set = package_map.setdefault(checked["version"], set())
        version_set.add(checked["sha256"])
    expected_locks = _governed_lock_paths(repo_root)
    for service in GOVERNED_APP_SERVICES:
        locked = _parse_lock_file(expected_locks[service])
        records = by_service.get(service, {})
        for name, info in locked.items():
            hashes = {
                entry[len("--hash=sha256:"):]
                for entry in info["hashes"]
            }
            recorded = records.get(name, {}).get(info["version"], set())
            for digest in sorted(hashes):
                if digest not in recorded:
                    raise GuardError(
                        f"{service}: lock hash not represented in artifact "
                        f"evidence for {name}"
                    )
            for digest in sorted(recorded):
                if digest not in hashes:
                    raise GuardError(
                        f"{service}: artifact hash not present in lock "
                        f"for {name}"
                    )
            platforms = {
                _artifact_platform_of(record["filename"])
                for record in document["records"]
                if record["service"] == service
                and _normalize_lock_name(record["package"]) == name
                and record["version"] == info["version"]
            }
            if "universal/any" not in platforms and not (
                {"linux/amd64", "linux/arm64/v8"} <= platforms
            ):
                raise GuardError(
                    f"{service}: missing architecture coverage for {name}"
                )
    return {
        "path": ARTIFACT_EVIDENCE_PATH,
        "records": len(document["records"]),
        "services": sorted(by_service),
    }


# --- F-03 extras-expansion contract -------------------------------------------
#
# A direct requirement with extras (today only ``uvicorn[standard]``) binds
# to the base distribution in the lock, and additionally requires recorded
# authoritative package metadata proving which dependencies the selected
# extra pulls in under the governed target (CPython 3.12 on linux for both
# native architectures). Expansion is evaluated from the recorded
# metadata, never inferred from comments, and never claimed as runtime
# behavior proof.

_GOVERNED_EXTRA_TARGET = {
    "python_version": ARTIFACT_TARGET_PYTHON,
    "sys_platform": ARTIFACT_TARGET_SYS_PLATFORM,
    "implementation": ARTIFACT_TARGET_IMPLEMENTATION,
    "platforms": ["linux/amd64", "linux/arm64/v8"],
}

_MARKER_TOKEN_RE = re.compile(
    r"\s*(\(|\)|==|!=|<=|>=|<|>|and\b|or\b|not\b|"
    r"'[^']*'|\"[^\"]*\"|[A-Za-z_][A-Za-z0-9_.]*)\s*"
)


def _tokenize_marker(expression: str, *, context: str) -> list[str]:
    tokens: list[str] = []
    position = 0
    while position < len(expression):
        match = _MARKER_TOKEN_RE.match(expression, position)
        if match is None:
            raise GuardError(
                f"{context}: unsupported marker expression: {expression!r}"
            )
        tokens.append(match.group(1))
        position = match.end()
    if not tokens:
        raise GuardError(f"{context}: empty marker expression")
    return tokens


def _eval_marker(
    tokens: list[str], position: int, variables: Mapping[str, str], *, context: str
) -> tuple[bool, int]:
    value, position = _eval_marker_or(tokens, position, variables, context=context)
    if position != len(tokens):
        raise GuardError(
            f"{context}: unsupported marker expression near {tokens[position]!r}"
        )
    return value, position


def _eval_marker_or(
    tokens: list[str], position: int, variables: Mapping[str, str], *, context: str
) -> tuple[bool, int]:
    value, position = _eval_marker_and(tokens, position, variables, context=context)
    while position < len(tokens) and tokens[position] == "or":
        other, position = _eval_marker_and(
            tokens, position + 1, variables, context=context
        )
        value = value or other
    return value, position


def _eval_marker_and(
    tokens: list[str], position: int, variables: Mapping[str, str], *, context: str
) -> tuple[bool, int]:
    value, position = _eval_marker_not(tokens, position, variables, context=context)
    while position < len(tokens) and tokens[position] == "and":
        other, position = _eval_marker_not(
            tokens, position + 1, variables, context=context
        )
        value = value and other
    return value, position


def _eval_marker_not(
    tokens: list[str], position: int, variables: Mapping[str, str], *, context: str
) -> tuple[bool, int]:
    if position < len(tokens) and tokens[position] == "not":
        value, position = _eval_marker_not(
            tokens, position + 1, variables, context=context
        )
        return (not value), position
    return _eval_marker_atom(tokens, position, variables, context=context)


def _marker_literal(token: str) -> str | None:
    if len(token) >= 2 and token[0] == token[-1] and token[0] in ("'", '"'):
        return token[1:-1]
    return None


def _eval_marker_atom(
    tokens: list[str], position: int, variables: Mapping[str, str], *, context: str
) -> tuple[bool, int]:
    if position >= len(tokens):
        raise GuardError(f"{context}: truncated marker expression")
    if tokens[position] == "(":
        value, position = _eval_marker_or(
            tokens, position + 1, variables, context=context
        )
        if position >= len(tokens) or tokens[position] != ")":
            raise GuardError(f"{context}: unbalanced marker parentheses")
        return value, position + 1
    if position + 2 >= len(tokens):
        raise GuardError(f"{context}: truncated marker comparison")
    left, operator, right = tokens[position : position + 3]
    if operator not in ("==", "!=", "<", "<=", ">", ">="):
        raise GuardError(f"{context}: unsupported marker operator {operator!r}")
    left_value = _marker_literal(left)
    if left_value is None:
        if left not in variables:
            raise GuardError(f"{context}: unsupported marker variable {left!r}")
        left_value = variables[left]
    right_value = _marker_literal(right)
    if right_value is None:
        if right not in variables:
            raise GuardError(f"{context}: unsupported marker variable {right!r}")
        right_value = variables[right]
    if operator in ("==", "!="):
        result = left_value == right_value
        return (result if operator == "==" else not result), position + 3
    if left not in ("python_version",) and right not in ("python_version",):
        raise GuardError(
            f"{context}: ordered marker comparison outside python_version"
        )
    left_tuple = _release_tuple(left_value)
    right_tuple = _release_tuple(right_value)
    width = max(len(left_tuple), len(right_tuple))
    left_tuple += (0,) * (width - len(left_tuple))
    right_tuple += (0,) * (width - len(right_tuple))
    outcomes = {
        "<": left_tuple < right_tuple,
        "<=": left_tuple <= right_tuple,
        ">": left_tuple > right_tuple,
        ">=": left_tuple >= right_tuple,
    }
    return outcomes[operator], position + 3


def _marker_applies(
    markers: str, *, extra: str, context: str
) -> bool:
    """Evaluate a recorded marker string under the governed target."""
    variables = {
        "extra": extra,
        "python_version": ARTIFACT_TARGET_PYTHON,
        "sys_platform": ARTIFACT_TARGET_SYS_PLATFORM,
        "platform_python_implementation": ARTIFACT_TARGET_IMPLEMENTATION,
    }
    tokens = _tokenize_marker(markers, context=context)
    value, _ = _eval_marker(tokens, 0, variables, context=context)
    return value


def _check_extras_shape(extras: object, *, context: str) -> dict[str, Any]:
    """Shape-check the recorded extras metadata (fail-closed)."""
    if not isinstance(extras, dict) or not extras:
        raise GuardError(f"{context}: extras evidence must be a non-empty object")
    for distribution, versions in extras.items():
        if not _LOCK_NAME_RE.fullmatch(distribution):
            raise GuardError(f"{context}: malformed extras distribution {distribution!r}")
        if not isinstance(versions, dict) or not versions:
            raise GuardError(f"{context}: extras versions must be an object")
        for version, extra_map in versions.items():
            _release_tuple(version)
            if not isinstance(extra_map, dict) or not extra_map:
                raise GuardError(f"{context}: extras map must be an object")
            for extra, entry in extra_map.items():
                if not _DIRECT_EXTRA_RE.fullmatch(extra):
                    raise GuardError(f"{context}: malformed extra {extra!r}")
                if not isinstance(entry, dict):
                    raise GuardError(f"{context}: extras entry must be an object")
                if set(entry) != {"target", "requires"}:
                    raise GuardError(f"{context}: extras entry has unexpected keys")
                if entry["target"] != _GOVERNED_EXTRA_TARGET:
                    raise GuardError(
                        f"{context}: extras evaluated under an unexpected target"
                    )
                if not isinstance(entry["requires"], list) or not entry["requires"]:
                    raise GuardError(f"{context}: extras requires must be non-empty")
                for item in entry["requires"]:
                    if not isinstance(item, dict) or set(item) != {
                        "package",
                        "specifier",
                        "markers",
                    }:
                        raise GuardError(f"{context}: malformed extras requirement")
                    if not _LOCK_NAME_RE.fullmatch(item["package"]):
                        raise GuardError(
                            f"{context}: malformed extras package {item['package']!r}"
                        )
                    _parse_direct_requirement(
                        f"{item['package']}{item['specifier']}", context=context
                    )
                    if not isinstance(item["markers"], str):
                        raise GuardError(f"{context}: extras markers must be text")
    return extras  # type: ignore[return-value]


def validate_extras_expansion(repo_root: Path) -> dict[str, Any]:
    """Prove recorded extras expansions are satisfied by service locks.

    Every direct requirement with extras binds to recorded authoritative
    metadata for that exact distribution version and extra; each metadata
    requirement applying under the governed target must be satisfied by
    the service lock. Unknown extras or absent, incompatible expansion
    evidence fail closed.
    """
    if not isinstance(repo_root, Path):
        raise GuardError("repo_root must be a Path")
    document = _load_artifact_evidence(repo_root)
    extras = _check_extras_shape(document["extras"], context="artifact extras")
    expected_direct = _governed_direct_paths(repo_root)
    expected_locks = _governed_lock_paths(repo_root)
    checked: list[str] = []
    for service in GOVERNED_APP_SERVICES:
        context = f"{service} extras"
        direct = _parse_direct_file(expected_direct[service])
        locked = _parse_lock_file(expected_locks[service])
        for name, requested, lower, upper, exact in direct:
            if not requested:
                continue
            versions = extras.get(name)
            if versions is None:
                raise GuardError(
                    f"{context}: no expansion evidence for {name}"
                )
            if not exact or lower is None:
                raise GuardError(
                    f"{context}: extras require an exact direct pin"
                )
            entry = (versions.get(lower) or {}).get(requested[0])
            if len(requested) != 1 or entry is None:
                have = sorted(
                    extra
                    for version_map in versions.values()
                    for extra in version_map
                )
                raise GuardError(
                    f"{context}: unknown extra for {name}: have {have}"
                )
            for item in entry["requires"]:
                applies = (
                    True
                    if not item["markers"].strip()
                    else _marker_applies(
                        item["markers"], extra=requested[0], context=context
                    )
                )
                if not applies:
                    continue
                dep = _normalize_lock_name(item["package"])
                info = locked.get(dep)
                if info is None:
                    raise GuardError(
                        f"{context}: extra dependency {dep} absent from lock"
                    )
                _, _, dep_lower, dep_upper, dep_exact = _parse_direct_requirement(
                    f"{item['package']}{item['specifier']}", context=context
                )
                if dep_exact:
                    assert dep_lower is not None
                    if _release_tuple(info["version"]) != _release_tuple(
                        dep_lower
                    ):
                        raise GuardError(
                            f"{context}: extra dependency {dep}=={dep_lower} "
                            f"resolves to locked {info['version']}"
                        )
                else:
                    _check_release_satisfies(
                        info["version"],
                        lower=dep_lower,
                        upper=dep_upper,
                        context=context,
                    )
            checked.append(f"{service}:{name}[{requested[0]}]")
    return {"expanded": checked}


def _base_images_pinned(repo_root: Path) -> bool:
    try:
        validate_application_base_images(repo_root)
    except (GuardError, OSError):
        return False
    return True


def _dependencies_locked(repo_root: Path) -> bool:
    """Locked-dependency worktree evidence across all 0D subcontracts.

    Requires lock syntax/hash discipline, direct-to-lock binding, extras
    expansion evidence, the Dockerfile install and package-source contract,
    and recorded AMD64/ARM64 artifact evidence over the exact governed
    file inventory. Any failure keeps supply-chain assessment unsatisfied
    and blocks mutation eligibility.
    """
    try:
        validate_service_dependency_locks(repo_root)
        validate_direct_to_lock_binding(repo_root)
        validate_extras_expansion(repo_root)
        validate_dockerfile_install_contract(repo_root)
        validate_artifact_evidence(repo_root)
    except (GuardError, OSError):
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


# --- Stage 0 Work Package 0B: host-owned Redis secret-root validation -------
#
# Host-neutral structural validation for one supplied secret root and one
# Candidate Bundle root. Later production tooling may gather host facts and
# pass them in; this section itself inspects only the explicit paths it is
# given (synthetic fixtures in tests), mutates nothing, follows no
# unvalidated symlink, emits no secret values, and changes no ownership.
#
# Neutral-contract note: the identity set, secret format, generation-ID
# format, metadata bound, metadata schema, and privacy modes below repeat
# the authoritative rules already represented by
# ``scripts/generate_redis_secrets.py`` (``IDENTITIES``,
# ``_GENERATION_ID_PATTERN``, ``_SECRET_PATTERN``, ``generation.json``
# schema, ``0o600`` files, ``0o700`` directories) and
# ``scripts/container/redis_secret_entrypoint.py`` (``REDIS_IDENTITIES``,
# ``SECRET_PATTERN``, ``GENERATION_ID_PATTERN``, the 4096-byte metadata
# bound, the exact ``{"generation_id", "identity_generations"}`` schema).
# The repetition is deliberate, not silent: importing the container
# entrypoint from host tooling would couple host validation to
# container-oriented side effects, and importing the generator would couple
# validation to generation/mutation helpers. This module is the bounded
# neutral contract location; keep the three sites in sync by review.

REDIS_SECRET_ROOT_ENV_VAR = "TINY_AGENT_LAB_REDIS_SECRET_ROOT"

# Authoritative runtime principal set. No extra runtime principal exists.
AUTHORITATIVE_REDIS_IDENTITIES = (
    "orchestrator",
    "worker-1",
    "research-agent-1",
    "research-agent-2",
    "analysis-agent-1",
    "healthcheck",
)

_GENERATION_ID_RE = re.compile(r"[0-9a-f]{32}\Z")
_REDIS_SECRET_RE = re.compile(rb"[A-Za-z0-9_-]{32,}\Z")

# Accepted generation-metadata bound (bytes), matching the container
# entrypoint's ``len(raw_metadata) > 4096`` refusal.
MAX_GENERATION_METADATA_BYTES = 4096

_GENERATIONS_DIR_NAME = "generations"
_CURRENT_POINTER_NAME = "current"
_GENERATION_METADATA_NAME = "generation.json"

# Secret-bearing files and the private directories above them must carry
# no group/world permission bits (files ``0o600``, directories ``0o700``).
_PRIVATE_MODE_MASK = 0o077


@dataclass(frozen=True)
class SecretRootAssessment:
    """A host-owned Redis secret root passed every structural check.

    Carries only paths, principal names, generation IDs, and file
    type/mode/ownership facts. It never carries credential bytes, decoded
    credentials, hashes of secrets, or file content excerpts.

    ``ownership_assessed`` records whether expected-UID/GID ownership
    facts were supplied and compared. Omitting both expected IDs means
    ownership was not assessed, and such a result is not sufficient
    production preflight evidence on its own; later production tooling
    must supply both expected UID and GID.
    """

    secret_root: str
    generation_id: str
    identities: tuple[str, ...]
    ownership_assessed: bool
    detail: str


def _lstat_no_follow(path: Path, *, context: str) -> os.stat_result:
    try:
        return path.lstat()
    except OSError as exc:
        raise GuardError(f"{context} is missing or unreadable: {path}") from exc


def _is_within_root(real_child: str, real_root: str) -> bool:
    """Pure containment check over already-resolved absolute paths."""
    if real_child == real_root:
        return True
    return real_child.startswith(real_root.rstrip(os.sep) + os.sep)


def _secret_root_real_dir(value: object) -> tuple[Path, str]:
    if not isinstance(value, (str, Path)) or not str(value).strip():
        raise GuardError("secret root is required and must be a non-blank path")
    candidate = Path(str(value))
    if not candidate.is_absolute():
        raise GuardError(f"secret root must be an absolute path: {candidate}")
    if os.path.islink(candidate):
        raise GuardError(f"secret root itself must not be a symlink: {candidate}")
    if not candidate.is_dir():
        raise GuardError(f"secret root is not a real directory: {candidate}")
    return candidate, os.path.realpath(candidate)


def _read_bounded(path: Path, *, limit: int, context: str) -> bytes:
    try:
        with path.open("rb") as stream:
            content = stream.read(limit + 1)
    except OSError as exc:
        raise GuardError(f"{context} is missing or unreadable: {path}") from exc
    if len(content) > limit:
        raise GuardError(
            f"{context} exceeds the accepted bound of {limit} bytes: {path}"
        )
    return content


def check_ownership_evidence(
    *,
    path: str,
    actual_uid: int,
    actual_gid: int,
    expected_uid: int,
    expected_gid: int,
) -> None:
    """Validate supplied ownership facts without changing anything.

    All four IDs are caller-supplied facts (filesystem validators pass
    ``lstat`` results; tests may pass synthetic IDs). Mismatches and
    malformed IDs fail closed. Nothing is chowned here.
    """
    for name, number in (
        ("actual_uid", actual_uid),
        ("actual_gid", actual_gid),
        ("expected_uid", expected_uid),
        ("expected_gid", expected_gid),
    ):
        if type(number) is not int or number < 0:
            raise GuardError(
                f"ownership evidence {name} for {path} must be a non-negative int"
            )
    if actual_uid != expected_uid or actual_gid != expected_gid:
        raise GuardError(
            f"ownership evidence mismatch for {path}: "
            f"expected uid={expected_uid} gid={expected_gid}, "
            f"observed uid={actual_uid} gid={actual_gid}"
        )


def assess_host_secret_root(
    secret_root: str | Path,
    *,
    bundle_root: str | Path | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> SecretRootAssessment:
    """Validate a host-owned Redis secret root against a bundle root.

    ``secret_root`` is the supplied host secret root; ``bundle_root`` is
    the Candidate Bundle root it must stay outside of. ``expected_uid``
    and ``expected_gid`` model the production ownership policy (root or
    operator as selected later); both or neither must be supplied, and
    only ``lstat`` facts are compared -- nothing is chowned.

    Every structural violation fails closed with a message naming only
    paths, principal names, generation IDs, or file type/mode/ownership
    facts. Secret values never appear in errors or in the assessment.
    """
    if (expected_uid is None) != (expected_gid is None):
        raise GuardError("expected ownership requires both uid and gid, or neither")
    if expected_uid is not None and (
        type(expected_uid) is not int or type(expected_gid) is not int
    ):
        raise GuardError("expected ownership uid and gid must be integers")

    root, real_root = _secret_root_real_dir(secret_root)

    if bundle_root is not None:
        if not isinstance(bundle_root, (str, Path)) or not str(bundle_root).strip():
            raise GuardError("bundle root must be a non-blank path when supplied")
        bundle = Path(str(bundle_root))
        if not bundle.is_absolute():
            raise GuardError(f"bundle root must be an absolute path: {bundle}")
        real_bundle = os.path.realpath(bundle)
        if real_root == real_bundle or _is_within_root(real_root, real_bundle):
            raise GuardError(
                f"secret root must stay outside the Candidate Bundle root: "
                f"secret root {real_root} is at or beneath bundle root {real_bundle}"
            )

    generations = root / _GENERATIONS_DIR_NAME
    generations_stat = _lstat_no_follow(generations, context="secret-root generations")
    if stat.S_ISLNK(generations_stat.st_mode):
        raise GuardError(f"secret-root generations must not be a symlink: {generations}")
    if not stat.S_ISDIR(generations_stat.st_mode):
        raise GuardError(f"secret-root generations is not a directory: {generations}")
    if generations_stat.st_mode & _PRIVATE_MODE_MASK:
        raise GuardError(
            f"secret-root generations directory permissions are not private "
            f"(no group/world bits): {generations} "
            f"mode={oct(stat.S_IMODE(generations_stat.st_mode))}"
        )

    current = root / _CURRENT_POINTER_NAME
    _lstat_no_follow(current, context="secret-root current pointer")
    if not os.path.islink(current):
        raise GuardError(f"secret-root current must be a symlink: {current}")
    try:
        target = os.readlink(current)
    except OSError as exc:
        raise GuardError(f"secret-root current pointer is unreadable: {current}") from exc
    if os.path.isabs(target):
        raise GuardError(f"secret-root current must not use an absolute target: {current}")
    if ".." in Path(target).parts:
        raise GuardError(f"secret-root current must not traverse '..': {current}")
    match = re.fullmatch(r"generations/([0-9a-f]{32})", target)
    if match is None:
        raise GuardError(
            f"secret-root current must target exactly "
            f"'generations/<32-lowercase-hex-generation-id>': {current}"
        )
    generation_id = match.group(1)

    generation_dir = root / _GENERATIONS_DIR_NAME / generation_id
    generation_stat = _lstat_no_follow(
        generation_dir, context="selected secret generation directory"
    )
    if stat.S_ISLNK(generation_stat.st_mode):
        raise GuardError(
            f"selected secret generation must not be a symlink: {generation_dir}"
        )
    if not stat.S_ISDIR(generation_stat.st_mode):
        raise GuardError(
            f"selected secret generation is not a directory: {generation_dir}"
        )
    if generation_stat.st_mode & _PRIVATE_MODE_MASK:
        raise GuardError(
            f"selected secret generation directory permissions are not private "
            f"(no group/world bits): {generation_dir} "
            f"mode={oct(stat.S_IMODE(generation_stat.st_mode))}"
        )
    if not _is_within_root(os.path.realpath(generation_dir), real_root):
        raise GuardError(
            f"selected secret generation escapes the approved secret root: "
            f"{generation_dir}"
        )

    metadata_path = generation_dir / _GENERATION_METADATA_NAME
    metadata_stat = _lstat_no_follow(
        metadata_path, context="secret generation metadata"
    )
    if stat.S_ISLNK(metadata_stat.st_mode):
        raise GuardError(
            f"secret generation metadata must not be a symlink: {metadata_path}"
        )
    if not stat.S_ISREG(metadata_stat.st_mode):
        raise GuardError(
            f"secret generation metadata is not a regular file: {metadata_path}"
        )
    if metadata_stat.st_mode & _PRIVATE_MODE_MASK:
        raise GuardError(
            f"secret generation metadata permissions are not private "
            f"(no group/world bits): {metadata_path} "
            f"mode={oct(stat.S_IMODE(metadata_stat.st_mode))}"
        )
    raw_metadata = _read_bounded(
        metadata_path,
        limit=MAX_GENERATION_METADATA_BYTES,
        context="secret generation metadata",
    )
    try:
        metadata = json.loads(raw_metadata.decode("ascii"))
        metadata_error = False
    except (UnicodeError, ValueError):
        # Classified here, raised below: the JSON error's ``.doc`` retains
        # the raw metadata document, so the GuardError is raised outside
        # the handler and the raw error never enters the exception chain.
        metadata_error = True
    if metadata_error:
        raise GuardError(
            f"secret generation metadata is not valid JSON: {metadata_path}"
        )
    if not isinstance(metadata, dict) or set(metadata) != {
        "generation_id",
        "identity_generations",
    }:
        raise GuardError(
            f"secret generation metadata must contain exactly "
            f"generation_id and identity_generations: {metadata_path}"
        )
    if metadata["generation_id"] != generation_id:
        raise GuardError(
            f"secret generation metadata generation_id "
            f"{metadata['generation_id']!r} does not match the selected "
            f"current generation {generation_id}: {metadata_path}"
        )
    identity_generations = metadata["identity_generations"]
    if not isinstance(identity_generations, dict) or set(
        identity_generations
    ) != set(AUTHORITATIVE_REDIS_IDENTITIES):
        raise GuardError(
            f"secret generation metadata must cover exactly the authoritative "
            f"identity set {sorted(AUTHORITATIVE_REDIS_IDENTITIES)}: {metadata_path}"
        )
    for identity in AUTHORITATIVE_REDIS_IDENTITIES:
        value = identity_generations[identity]
        if not isinstance(value, str) or not _GENERATION_ID_RE.fullmatch(value):
            raise GuardError(
                f"secret generation metadata has a malformed identity "
                f"generation for principal '{identity}': {metadata_path}"
            )

    try:
        leaf_names = sorted(child.name for child in generation_dir.iterdir())
    except OSError as exc:
        raise GuardError(
            f"selected secret generation is not listable: {generation_dir}"
        ) from exc
    expected_names = sorted([*AUTHORITATIVE_REDIS_IDENTITIES, _GENERATION_METADATA_NAME])
    if leaf_names != expected_names:
        raise GuardError(
            f"secret generation principal inventory differs from the approved "
            f"set {expected_names}: unexpected or missing leaves "
            f"{sorted(set(leaf_names) ^ set(expected_names))} "
            f"in {generation_dir}"
        )

    for identity in AUTHORITATIVE_REDIS_IDENTITIES:
        leaf = generation_dir / identity
        leaf_stat = _lstat_no_follow(
            leaf, context=f"required identity secret '{identity}'"
        )
        if stat.S_ISLNK(leaf_stat.st_mode):
            raise GuardError(f"identity secret must not be a symlink: {leaf}")
        if not stat.S_ISREG(leaf_stat.st_mode):
            raise GuardError(f"identity secret is not a regular file: {leaf}")
        if leaf_stat.st_mode & _PRIVATE_MODE_MASK:
            raise GuardError(
                f"identity secret permissions are not private "
                f"(no group/world bits): {leaf} "
                f"mode={oct(stat.S_IMODE(leaf_stat.st_mode))}"
            )
        # The 4096-byte leaf bound is intentionally stricter than the
        # current container runtime (fail-closed preflight hygiene); it is
        # not a claim about what the entrypoint accepts.
        secret = _read_bounded(
            leaf, limit=4096, context=f"identity secret '{identity}'"
        )
        if not _REDIS_SECRET_RE.fullmatch(secret):
            raise GuardError(
                f"identity secret for principal '{identity}' does not satisfy "
                f"the accepted secret format: {leaf}"
            )
        if not _is_within_root(os.path.realpath(leaf), real_root):
            raise GuardError(
                f"identity secret escapes the approved secret root: {leaf}"
            )
        if expected_uid is not None:
            assert expected_gid is not None
            check_ownership_evidence(
                path=str(leaf),
                actual_uid=leaf_stat.st_uid,
                actual_gid=leaf_stat.st_gid,
                expected_uid=expected_uid,
                expected_gid=expected_gid,
            )

    if expected_uid is not None:
        assert expected_gid is not None
        check_ownership_evidence(
            path=str(metadata_path),
            actual_uid=metadata_stat.st_uid,
            actual_gid=metadata_stat.st_gid,
            expected_uid=expected_uid,
            expected_gid=expected_gid,
        )

    return SecretRootAssessment(
        secret_root=str(root),
        generation_id=generation_id,
        identities=tuple(AUTHORITATIVE_REDIS_IDENTITIES),
        ownership_assessed=expected_uid is not None,
        detail=(
            f"host-owned Redis secret root {root} selected current generation "
            f"{generation_id} covering {len(AUTHORITATIVE_REDIS_IDENTITIES)} "
            f"authoritative identities; structural validation only, "
            f"no secret values inspected or emitted"
        ),
    )


# --- Stage 0 Work Package 0B: resolved release-model validation ---------------
#
# Pure assessment over caller-supplied resolved facts (for example parsed
# ``docker compose config`` output gathered later by production tooling).
# This section never runs ``docker compose`` itself. A successful result
# is explicitly labeled environment-specific preflight evidence: it is not
# Candidate Bundle identity, not acceptance authority, and not production
# authorization. Environment values are never stored in Candidate
# Manifests.

EXPECTED_COMPOSE_PROJECT = "autonomous-agent-lab"
EXPECTED_LOGICAL_REDIS_VOLUME = "redis_data"
EXPECTED_RESOLVED_REDIS_VOLUME = "autonomous-agent-lab_redis_data"
EXPECTED_LOGICAL_NETWORK = "agent_net"
EXPECTED_RESOLVED_NETWORK = "autonomous-agent-lab_agent_net"

# Approved top-level secret name -> host-relative leaf below the secret
# root. Mirrors ``scripts/candidate_release.py`` ``REDIS_SECRET_LEAVES``
# deliberately (see the neutral-contract note above); this module stays
# standard-library-only so it cannot import the release module.
EXPECTED_RESOLVED_SECRET_LEAVES = {
    "redis_generation": "current/generation.json",
    "redis_orchestrator": "current/orchestrator",
    "redis_worker_1": "current/worker-1",
    "redis_research_agent_1": "current/research-agent-1",
    "redis_research_agent_2": "current/research-agent-2",
    "redis_analysis_agent_1": "current/analysis-agent-1",
    "redis_healthcheck": "current/healthcheck",
}

PREFLIGHT_EVIDENCE_LABEL = "environment-specific preflight evidence"


@dataclass(frozen=True)
class ResolvedReleaseAssessment:
    """A resolved release model passed every preflight check.

    ``evidence_kind`` is always :data:`PREFLIGHT_EVIDENCE_LABEL`. The
    ``detail`` states explicitly that this is not Candidate Bundle
    identity, not acceptance authority, and not production authorization.
    """

    evidence_kind: str
    project_name: str
    volume: str
    network: str
    secret_root: str
    generation_id: str
    detail: str


def _require_non_blank_str(value: object, *, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise GuardError(f"resolved release evidence {field_name} must be a non-blank string")
    return value


def _require_name_pairs(
    value: object, *, field_name: str, key_a: str, key_b: str
) -> list[dict[str, str]]:
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise GuardError(f"resolved release evidence {field_name} must be a list of mappings")
    entries: list[dict[str, str]] = []
    for entry in value:
        if not isinstance(entry, Mapping):
            raise GuardError(
                f"resolved release evidence {field_name} entries must be mappings"
            )
        first = entry.get(key_a)
        second = entry.get(key_b)
        if (
            not isinstance(first, str)
            or not first.strip()
            or not isinstance(second, str)
            or not second.strip()
        ):
            raise GuardError(
                f"resolved release evidence {field_name} entries must carry "
                f"non-blank {key_a!r} and {key_b!r}"
            )
        entries.append({key_a: first, key_b: second})
    return entries


def _select_single_logical(
    entries: list[dict[str, str]],
    *,
    field_name: str,
    logical_key: str,
    resolved_key: str,
    expected_logical: str,
    expected_resolved: str,
) -> str:
    logicals = [entry[logical_key] for entry in entries]
    if len(set(logicals)) != len(logicals):
        raise GuardError(
            f"resolved release evidence {field_name} has a duplicate identity: "
            f"{sorted(logicals)}"
        )
    resolved_values = [entry[resolved_key] for entry in entries]
    if len(set(resolved_values)) != len(resolved_values):
        raise GuardError(
            f"resolved release evidence {field_name} has an ambiguous duplicate "
            f"resolved identity: {sorted(resolved_values)}"
        )
    # This is the production release-model validator, not a generic Compose
    # topology validator: exactly one volume identity and exactly one network
    # identity are accepted. Additional logical or resolved identities fail
    # closed even when they look distinct.
    if len(entries) != 1:
        raise GuardError(
            f"resolved release evidence {field_name} must contain exactly one "
            f"identity; observed {len(entries)}"
        )
    matches = [entry for entry in entries if entry[logical_key] == expected_logical]
    if not matches:
        raise GuardError(
            f"resolved release evidence {field_name} is missing {expected_logical!r}"
        )
    actual = matches[0][resolved_key]
    if actual != expected_resolved:
        raise GuardError(
            f"resolved release evidence {field_name} {expected_logical!r} "
            f"resolves to {actual!r}; expected {expected_resolved!r}"
        )
    return actual


def assess_resolved_release_model(
    facts: Mapping[str, Any],
    *,
    secret_root: str | Path,
    bundle_root: str | Path | None = None,
    generation_id: str,
) -> ResolvedReleaseAssessment:
    """Validate supplied resolved release-model facts, failing closed.

    ``facts`` carries ``project_name``, ``volumes`` (a list of
    ``{"logical", "resolved"}`` pairs), ``networks`` (same shape), and
    ``secrets`` (a list of ``{"name", "file"}`` pairs). ``secret_root``
    is the absolute approved host root the resolved secret files must
    sit beneath; ``bundle_root``, when supplied, is the Candidate Bundle
    root no resolved secret path may enter. ``generation_id`` anchors the
    selected current-generation contract. Comparisons against
    ``bundle_root`` are lexical (no filesystem access); the secret-root
    filesystem structure itself is validated by
    :func:`assess_host_secret_root`, not here.
    """
    if not isinstance(facts, Mapping):
        raise GuardError("resolved release evidence must be a mapping")
    for required in ("project_name", "volumes", "networks", "secrets"):
        if required not in facts:
            raise GuardError(f"resolved release evidence is missing {required!r}")
    project_name = _require_non_blank_str(facts["project_name"], field_name="project_name")
    if project_name != EXPECTED_COMPOSE_PROJECT:
        raise GuardError(
            f"resolved release project {project_name!r} differs from "
            f"{EXPECTED_COMPOSE_PROJECT!r}"
        )
    if not isinstance(generation_id, str) or not _GENERATION_ID_RE.fullmatch(generation_id):
        raise GuardError("resolved release generation_id must be 32 lowercase hex")
    root_text = _require_non_blank_str(secret_root, field_name="secret_root")
    if not os.path.isabs(root_text):
        raise GuardError(f"resolved release secret root must be absolute: {root_text}")
    normalized_root = os.path.normpath(root_text)
    if bundle_root is not None:
        bundle_text = _require_non_blank_str(bundle_root, field_name="bundle_root")
        if not os.path.isabs(bundle_text):
            raise GuardError(f"resolved release bundle root must be absolute: {bundle_text}")
        normalized_bundle = os.path.normpath(bundle_text)
        if normalized_root == normalized_bundle or normalized_root.startswith(
            normalized_bundle.rstrip(os.sep) + os.sep
        ):
            raise GuardError(
                f"resolved release secret root {normalized_root} must stay "
                f"outside the Candidate Bundle root {normalized_bundle}"
            )

    volumes = _require_name_pairs(
        facts["volumes"], field_name="volumes", key_a="logical", key_b="resolved"
    )
    volume = _select_single_logical(
        volumes,
        field_name="volumes",
        logical_key="logical",
        resolved_key="resolved",
        expected_logical=EXPECTED_LOGICAL_REDIS_VOLUME,
        expected_resolved=EXPECTED_RESOLVED_REDIS_VOLUME,
    )
    networks = _require_name_pairs(
        facts["networks"], field_name="networks", key_a="logical", key_b="resolved"
    )
    network = _select_single_logical(
        networks,
        field_name="networks",
        logical_key="logical",
        resolved_key="resolved",
        expected_logical=EXPECTED_LOGICAL_NETWORK,
        expected_resolved=EXPECTED_RESOLVED_NETWORK,
    )

    secrets = _require_name_pairs(
        facts["secrets"], field_name="secrets", key_a="name", key_b="file"
    )
    names = [entry["name"] for entry in secrets]
    if len(set(names)) != len(names):
        raise GuardError(
            f"resolved release evidence secrets has a duplicate identity: {sorted(names)}"
        )
    if set(names) != set(EXPECTED_RESOLVED_SECRET_LEAVES):
        raise GuardError(
            "resolved release evidence secrets must correspond exactly to the "
            f"approved seven secret mappings: "
            f"{sorted(set(names) ^ set(EXPECTED_RESOLVED_SECRET_LEAVES))} differ"
        )
    for entry in secrets:
        resolved_file = entry["file"]
        expected_file = f"{normalized_root}/{EXPECTED_RESOLVED_SECRET_LEAVES[entry['name']]}"
        if os.path.normpath(resolved_file) != expected_file:
            raise GuardError(
                f"resolved release secret {entry['name']!r} does not follow the "
                f"selected current generation contract for generation {generation_id}"
            )
        if not os.path.isabs(resolved_file):
            raise GuardError(
                f"resolved release secret {entry['name']!r} must be an absolute path"
            )
        if bundle_root is not None:
            normalized_file = os.path.normpath(resolved_file)
            if normalized_file == normalized_bundle or normalized_file.startswith(
                normalized_bundle.rstrip(os.sep) + os.sep
            ):
                raise GuardError(
                    f"resolved release secret {entry['name']!r} enters the "
                    f"Candidate Bundle root {normalized_bundle}"
                )

    return ResolvedReleaseAssessment(
        evidence_kind=PREFLIGHT_EVIDENCE_LABEL,
        project_name=project_name,
        volume=volume,
        network=network,
        secret_root=normalized_root,
        generation_id=generation_id,
        detail=(
            f"Resolved release-model {PREFLIGHT_EVIDENCE_LABEL} for project "
            f"{project_name}: volume {volume}, network {network}, secret root "
            f"{normalized_root} at current generation {generation_id}. "
            f"This assessment is not Candidate Bundle identity, is not "
            f"acceptance authority, and is not production authorization."
        ),
    )


# --- Stage 0 Work Package 0B: Redis single-writer/volume assessment ----------
#
# Pure assessment over caller-supplied container/volume facts. Later
# production tooling may gather Docker facts and pass them in; this
# section never invokes Docker and never infers runtime state that was
# not supplied.

EXPECTED_REDIS_DATA_VOLUME = "autonomous-agent-lab_redis_data"
REDIS_DATA_TARGET = "/data"

# Caller-supplied role labels this contract recognizes. Every attachment
# must carry exactly one of these roles; a missing, blank, malformed, or
# unknown role fails closed. A caller must never be able to omit the role
# and cause a non-Redis application container to satisfy the Redis
# single-writer posture.
REDIS_CURRENT_ROLE = "redis-current"
REDIS_REPLACEMENT_ROLE = "redis-replacement"
_RECOGNIZED_ATTACHMENT_ROLES = frozenset({REDIS_CURRENT_ROLE, REDIS_REPLACEMENT_ROLE})

_SINGLE_WRITER_PHASES = ("pre-transition", "transition", "post-transition")


@dataclass(frozen=True)
class RedisSingleWriterAssessment:
    """One phase's single-writer posture over the exact Redis data volume."""

    phase: str
    volume: str
    attacher: str
    detail: str


def _require_attachment(entry: object, *, index: int) -> dict[str, Any]:
    if not isinstance(entry, Mapping):
        raise GuardError(
            f"single-writer attachment evidence [{index}] must be a mapping"
        )
    container = entry.get("container")
    volume = entry.get("volume")
    target = entry.get("target")
    if (
        not isinstance(container, str)
        or not container.strip()
        or not isinstance(volume, str)
        or not volume.strip()
        or not isinstance(target, str)
        or not target.strip()
    ):
        raise GuardError(
            f"single-writer attachment evidence [{index}] must carry non-blank "
            f"container, volume, and target"
        )
    role = entry.get("role")
    if not isinstance(role, str) or not role.strip():
        raise GuardError(
            f"single-writer attachment evidence [{index}] must carry an "
            f"explicit recognized role"
        )
    if role not in _RECOGNIZED_ATTACHMENT_ROLES:
        raise GuardError(
            f"single-writer attachment evidence [{index}] role {role!r} is not "
            f"a recognized Redis role {sorted(_RECOGNIZED_ATTACHMENT_ROLES)}"
        )
    return {"container": container, "volume": volume, "target": target, "role": role}


def assess_redis_single_writer(
    *,
    phase: str,
    volumes: Sequence[str],
    attachments: Sequence[Mapping[str, Any]],
) -> RedisSingleWriterAssessment:
    """Assess single-writer posture for one transition phase.

    ``phase`` is ``pre-transition`` (exactly one current Redis attacher),
    ``transition`` (zero attachers on the volume), or ``post-transition``
    (exactly one replacement Redis attacher). ``volumes`` names the
    volumes present; ``attachments`` carries caller-supplied
    ``{"container", "volume", "target", "role"}`` facts where ``role`` is
    required and must be a recognized Redis role. No Docker state is read here.
    """
    if phase not in _SINGLE_WRITER_PHASES:
        raise GuardError(
            f"single-writer phase must be one of {list(_SINGLE_WRITER_PHASES)}"
        )
    if (
        not isinstance(volumes, Sequence)
        or isinstance(volumes, (str, bytes))
        or any(not isinstance(name, str) or not name.strip() for name in volumes)
    ):
        raise GuardError("single-writer volume evidence must be a list of non-blank names")
    if EXPECTED_REDIS_DATA_VOLUME not in volumes:
        raise GuardError(
            f"single-writer evidence is missing the expected Docker volume "
            f"{EXPECTED_REDIS_DATA_VOLUME}"
        )
    if not isinstance(attachments, Sequence) or isinstance(attachments, (str, bytes)):
        raise GuardError("single-writer attachment evidence must be a list of mappings")
    parsed = [_require_attachment(entry, index=index) for index, entry in enumerate(attachments)]
    known_volumes = set(volumes)
    for index, entry in enumerate(parsed):
        if entry["volume"] not in known_volumes:
            raise GuardError(
                f"single-writer attachment evidence [{index}] references an "
                f"unknown volume {entry['volume']!r}"
            )

    roles = {entry["role"] for entry in parsed if entry["role"] is not None}
    if REDIS_CURRENT_ROLE in roles and REDIS_REPLACEMENT_ROLE in roles:
        raise GuardError(
            "single-writer evidence shows old and new Redis both attached; "
            "only one Redis generation may hold the volume"
        )
    for index, entry in enumerate(parsed):
        if entry["volume"] != EXPECTED_REDIS_DATA_VOLUME and entry["role"] in (
            REDIS_CURRENT_ROLE,
            REDIS_REPLACEMENT_ROLE,
        ):
            raise GuardError(
                f"single-writer attachment evidence [{index}] puts a Redis "
                f"attacher on unexpected volume {entry['volume']!r}; the only "
                f"Redis data volume is {EXPECTED_REDIS_DATA_VOLUME}"
            )

    data_attachers = [
        entry for entry in parsed if entry["volume"] == EXPECTED_REDIS_DATA_VOLUME
    ]
    if phase == "transition":
        if data_attachers:
            names = sorted(entry["container"] for entry in data_attachers)
            raise GuardError(
                "transition evidence must show zero attachers on "
                f"{EXPECTED_REDIS_DATA_VOLUME}; observed {names}"
            )
        return RedisSingleWriterAssessment(
            phase=phase,
            volume=EXPECTED_REDIS_DATA_VOLUME,
            attacher="",
            detail=(
                f"transition posture on {EXPECTED_REDIS_DATA_VOLUME}: zero "
                f"attachers; no replacement Redis may start before later "
                f"stage prerequisites authorize it"
            ),
        )

    expected_role = (
        REDIS_CURRENT_ROLE if phase == "pre-transition" else REDIS_REPLACEMENT_ROLE
    )
    if not data_attachers:
        raise GuardError(
            f"{phase} evidence requires exactly one {expected_role} attacher on "
            f"{EXPECTED_REDIS_DATA_VOLUME} at {REDIS_DATA_TARGET}; observed zero"
        )
    if len(data_attachers) > 1:
        names = sorted(entry["container"] for entry in data_attachers)
        raise GuardError(
            f"{phase} evidence requires exactly one attacher on "
            f"{EXPECTED_REDIS_DATA_VOLUME}; observed multiple {names}"
        )
    only = data_attachers[0]
    if only["target"] != REDIS_DATA_TARGET:
        raise GuardError(
            f"{phase} attacher {only['container']!r} uses target "
            f"{only['target']!r}; expected {REDIS_DATA_TARGET}"
        )
    if only["role"] != expected_role:
        raise GuardError(
            f"{phase} attacher {only['container']!r} has role "
            f"{only['role']!r}; expected {expected_role!r}"
        )
    return RedisSingleWriterAssessment(
        phase=phase,
        volume=EXPECTED_REDIS_DATA_VOLUME,
        attacher=only["container"],
        detail=(
            f"{phase} posture on {EXPECTED_REDIS_DATA_VOLUME}: exactly one "
            f"attacher {only['container']!r} at {REDIS_DATA_TARGET}"
        ),
    )


# --- Stage 0 Work Package 0B: Docker command-policy contract -----------------
#
# Closed policy validation over structured command descriptions for later
# production tooling. Nothing here executes a command. A successful result
# means only "this command shape is not prohibited by this 0B safety
# contract"; it never authorizes execution. Raw shell strings are refused
# as unclassifiable so no unsafe shell parser is ever needed.

# Narrow explicitly allowed operation vocabulary. Volume removal has no
# representation at all: it cannot be expressed, so it cannot be allowed.
DOCKER_ALLOWED_ACTIONS = frozenset(
    {
        "pull",
        "inspect",
        "compose-config",
        "compose-ps",
        "service-stop",
        "service-create",
        "service-up",
        "service-start",
        "container-rm",
        "status-query",
    }
)

# Operations permanently forbidden during production promotion. Named
# explicitly so refusals can distinguish "prohibited" from "unknown".
DOCKER_PERMANENTLY_PROHIBITED_ACTIONS = frozenset(
    {
        "compose-down",
        "volume-rm",
        "volume-prune",
        "system-prune-volumes",
        "volume-rename",
        "volume-copy",
        "volume-import",
        "volume-export",
    }
)

# Release services later tooling may address. Mirrors the release Compose
# service order deliberately (see the neutral-contract note above).
DOCKER_GOVERNED_SERVICES = frozenset(
    {
        "redis",
        "orchestrator",
        "worker",
        "research-agent",
        "research-agent-2",
        "analysis-agent",
    }
)

_DOCKER_COMPOSE_SCOPED_ACTIONS = frozenset(
    {
        "compose-config",
        "compose-ps",
        "service-stop",
        "service-create",
        "service-up",
        "service-start",
        "container-rm",
    }
)
_DOCKER_SERVICE_SCOPED_ACTIONS = frozenset(
    {"service-stop", "service-create", "service-up", "service-start"}
)
_PINNED_IMAGE_RE = re.compile(r"@sha256:[0-9a-f]{64}\Z")


@dataclass(frozen=True)
class DockerOperation:
    """A structured command description for policy validation.

    Later command-generation code must pass through this shape; raw shell
    strings are refused as unclassifiable. ``remove_orphans`` exists only
    to be refused: no 0B case supports it.
    """

    action: str
    project: str | None = None
    service: str | None = None
    image: str | None = None
    container: str | None = None
    remove_orphans: bool = False


@dataclass(frozen=True)
class CommandPolicyAssessment:
    """A command shape passed the 0B safety contract.

    This is not execution authority: ``authority_note`` states the limit
    explicitly and tests pin that wording.
    """

    action: str
    reason: str
    authority_note: str = field(
        default="This command shape is not prohibited by the 0B safety "
        "contract. This is not execution authority and does not authorize "
        "running the command."
    )


def assess_docker_command(operation: object) -> CommandPolicyAssessment:
    """Validate one structured Docker operation, failing closed.

    Permanently prohibited destructive operations, unknown operations,
    project-name changes, ``--remove-orphans``, unpinned pulls, and
    ungoverned services fail closed. Success returns a policy assessment
    that explicitly disclaims execution authority.

    For ``pull`` the policy establishes only that the operation is a pull,
    that the image reference is digest-pinned, and that the command shape
    is not prohibited. It does not establish that the image is governed,
    accepted, authorized, or eligible for production; governed-image
    allowlisting belongs to later exact command generation and candidate
    authorization.
    """
    if not isinstance(operation, DockerOperation):
        raise GuardError(
            "docker command policy accepts only structured DockerOperation "
            "descriptions; raw commands are unclassifiable and refused"
        )
    action = operation.action
    if not isinstance(action, str) or not action.strip():
        raise GuardError("docker command policy action must be a non-blank string")
    if action in DOCKER_PERMANENTLY_PROHIBITED_ACTIONS:
        raise GuardError(
            f"docker command {action!r} is permanently prohibited during "
            f"production promotion"
        )
    if action not in DOCKER_ALLOWED_ACTIONS:
        raise GuardError(
            f"docker command {action!r} has semantics the 0B policy cannot "
            f"classify; refusing closed"
        )
    if operation.remove_orphans:
        raise GuardError(
            "docker command with --remove-orphans is refused; no reviewed "
            "0B case supports it"
        )
    if operation.project is not None and operation.project != EXPECTED_COMPOSE_PROJECT:
        raise GuardError(
            f"docker command project {operation.project!r} differs from the "
            f"governed project {EXPECTED_COMPOSE_PROJECT!r}"
        )
    if action in _DOCKER_COMPOSE_SCOPED_ACTIONS and (
        operation.project is None or not operation.project.strip()
    ):
        raise GuardError(
            f"docker command {action!r} requires the explicit governed project "
            f"{EXPECTED_COMPOSE_PROJECT!r}"
        )
    if action in _DOCKER_SERVICE_SCOPED_ACTIONS and (
        not isinstance(operation.service, str)
        or operation.service not in DOCKER_GOVERNED_SERVICES
    ):
        raise GuardError(
            f"docker command {action!r} must name exactly one governed "
            f"release service {sorted(DOCKER_GOVERNED_SERVICES)}"
        )
    if action == "pull" and (
        not isinstance(operation.image, str)
        or not _PINNED_IMAGE_RE.search(operation.image)
    ):
        raise GuardError(
            "docker pull is allowed only by accepted digest "
            "(repository@sha256:<64-hex>)"
        )
    if action == "container-rm" and (
        not isinstance(operation.container, str) or not operation.container.strip()
    ):
        raise GuardError(
            "docker container removal must name a non-blank container; "
            "volume removal has no representation and stays impossible"
        )
    return CommandPolicyAssessment(
        action=action,
        reason=(
            f"docker command {action!r} is within the narrow 0B allowed "
            f"vocabulary and is not prohibited by this safety contract"
        ),
    )


# --- Stage 0 Work Package 0B: SAFE-ABORT / POST-WRITE predicates --------------
#
# Pure classification semantics for later stages. No runtime orchestration,
# no process management, no maintenance-state mutation, no rollback, and
# no host access happen here.

SAFE_ABORT_READY = "safe-abort-ready"
POST_WRITE_ASSUMED = "post-write-assumed"
PROMOTION_BLOCKED = "blocked"

# Authoritative replacement application services. The promotion-safety
# assessment requires explicit running/stopped state for every one of
# them; an empty mapping or list is never treated as confirmed stopped.
REPLACEMENT_APPLICATION_SERVICES = (
    "orchestrator",
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)


@dataclass(frozen=True)
class PromotionSafetyAssessment:
    """Classification of promotion posture from supplied facts only."""

    state: str
    reason: str


def assess_promotion_safety(
    *,
    maintenance_state: str,
    tunnel_ready: bool,
    replacement_redis_running_healthy: bool,
    replacement_app_states: Mapping[str, bool],
) -> PromotionSafetyAssessment:
    """Classify SAFE-ABORT-ready versus POST-WRITE-assumed posture.

    ``replacement_app_states`` maps every authoritative replacement
    application service to its explicit running state (``True`` running,
    ``False`` explicitly confirmed not running). The mapping must contain
    exactly the five approved services with actual ``bool`` values; an
    empty mapping is never treated as confirmed stopped. Any ``True``
    value means the first replacement application start has occurred and
    the state is POST-WRITE-assumed, and no other input can downgrade
    that. Otherwise all four SAFE-ABORT-ready predicates must hold:
    maintenance claims mutation-permitted, an independent tunnel fact is
    ready, the exact replacement Redis is running and healthy on the
    exact volume (a caller-supplied fact, never inspected here), and all
    replacement application services are explicitly confirmed stopped.
    Anything else is blocked.
    """
    validate_maintenance_state(maintenance_state)
    if type(tunnel_ready) is not bool:
        raise GuardError("tunnel readiness evidence must be a boolean")
    if type(replacement_redis_running_healthy) is not bool:
        raise GuardError("replacement Redis health evidence must be a boolean")
    if not isinstance(replacement_app_states, Mapping):
        raise GuardError(
            "replacement application evidence must be a mapping of service "
            "name to running state"
        )
    if set(replacement_app_states) != set(REPLACEMENT_APPLICATION_SERVICES):
        raise GuardError(
            "replacement application evidence must contain exactly the five "
            f"approved services {sorted(REPLACEMENT_APPLICATION_SERVICES)}: "
            f"{sorted(set(replacement_app_states) ^ set(REPLACEMENT_APPLICATION_SERVICES))} differ"
        )
    for service in REPLACEMENT_APPLICATION_SERVICES:
        if type(replacement_app_states[service]) is not bool:
            raise GuardError(
                f"replacement application state for {service!r} must be an "
                f"actual bool"
            )
    running = sorted(
        service
        for service in REPLACEMENT_APPLICATION_SERVICES
        if replacement_app_states[service]
    )
    if running:
        return PromotionSafetyAssessment(
            state=POST_WRITE_ASSUMED,
            reason=(
                "first replacement application start has occurred "
                f"({sorted(running)} running); SAFE-ABORT no longer applies"
            ),
        )
    missing: list[str] = []
    if not maintenance_permits_mutation(maintenance_state):
        missing.append(f"maintenance state is {maintenance_state!r}, not mutation-permitted")
    if not tunnel_ready:
        missing.append("independent tunnel fact is not ready")
    if not replacement_redis_running_healthy:
        missing.append("exact replacement Redis is not running and healthy")
    if missing:
        return PromotionSafetyAssessment(
            state=PROMOTION_BLOCKED,
            reason="promotion safety blocked: " + "; ".join(missing),
        )
    return PromotionSafetyAssessment(
        state=SAFE_ABORT_READY,
        reason=(
            "SAFE-ABORT-ready: maintenance claims mutation-permitted, "
            "independent tunnel fact is ready, exact replacement Redis is "
            "running and healthy, and no replacement application service "
            "is running"
        ),
    )


# --- Stage 0 Work Package 0C: deployment-lock file lifecycle -----------------
#
# Deterministic, fail-closed lifecycle over a caller-supplied lock path.
# Stage 0 never creates the canonical production path; the constant below
# is documentary only. Tests use temporary directories exclusively.
#
# Fail-closed rules enforced throughout:
#
# - acquisition refuses when the lock path already exists in any form, even
#   when the retained record would classify semantically ``free``
#   (``released``): semantic free-ness never implies the exclusive canonical
#   path may be overwritten. Reuse of an occupied path requires an explicit
#   human archival/removal procedure outside this work package.
# - stale, interrupted, completed, and released evidence is never
#   automatically deleted, released, or recovered by any function here.
# - every success result carries the non-authority note: lock evidence is
#   not candidate acceptance, not production authorization, not permission
#   to mutate, and not production sign-off.
# - no ``mark_released`` operation exists: automatic release is prohibited
#   and archival/removal policy is not yet implemented.
# - if acquisition fails after ``O_EXCL`` creation, the created evidence is
#   preserved (never silently unlinked) and acquisition is reported failed.
# - temporary update files live in the same parent directory, are private
#   (``0o600``), and are removed only when the canonical lock was untouched.
# - v1 operates with exactly one updater process per acquired lock:
#   heartbeat, completion, and interruption updates are serialized by the
#   human-governed deployment process, and concurrent updater processes
#   are prohibited. Expected-revision checks and pre-replacement
#   reconfirmation are best-effort optimistic revision checks against
#   stale sequential callers, not atomic interprocess compare-and-swap; a
#   last-window race between reconfirmation and replacement remains if a
#   second updater process writes concurrently. Multiple updater processes
#   require a future separately reviewed stable serialization mechanism.

# Documentary production path. Stage 0 must never create or modify it.
PRODUCTION_LOCK_CANONICAL_PATH = "/opt/tiny-agent-lab/operations/production-lock.json"

# Production file expectations: exactly 0o600, owned root:root. Tests use
# the current process identity or synthetic assessment inputs instead.
PRODUCTION_LOCK_EXPECTED_MODE = 0o600
PRODUCTION_LOCK_EXPECTED_OWNER = "root:root"

# Fixed lifecycle timing policy (seconds).
LOCK_HEARTBEAT_INTERVAL_SECONDS = 300
LOCK_STALE_AFTER_SECONDS = 3600

# Bounded read size for lock evidence (bytes).
MAX_LOCK_FILE_BYTES = 65536

# Bounded single-line detail text (characters).
MAX_LOCK_DETAIL_CHARS = 512

LOCK_NON_AUTHORITY_NOTE = (
    "Lock-lifecycle evidence only: not candidate acceptance, not production "
    "authorization, not permission to mutate, and not production sign-off. "
    "A held lock does not permit maintenance activation or production "
    "mutation; the maintenance state machine and production authorization "
    "gates remain separate prerequisites."
)

_LOCK_LIFECYCLE_REQUIRED_KEYS = frozenset(
    {
        "schema_version",
        "lock_id",
        "candidate_id",
        "manifest_sha256",
        "holder",
        "status",
        "acquired_at",
        "updated_at",
        "detail",
    }
)

# Closed deterministic lock-ID syntax: 1-64 lowercase alphanumerics with
# interior hyphens only, starting and ending with an alphanumeric.
_LOCK_ID_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,62}[a-z0-9])?\Z")

# One structured holder component: 1-64 of letters, digits, '.', '_' '-'.
_HOLDER_PART_RE = re.compile(r"[A-Za-z0-9._-]{1,64}\Z")

# Canonical timestamps are timezone-aware UTC text in exactly
# 'YYYY-MM-DDTHH:MM:SSZ' (seconds precision, 'Z' only, no offsets,
# no fractional seconds, no space separator, no lowercase 'z').
_LOCK_TIMESTAMP_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\Z")

_LOCK_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")

# Permitted persisted-status transitions for 0C updates. Completed and
# interrupted records are terminal here; released records have no 0C
# transition at all. 'interrupted -> interrupted' permits a reviewed
# detail/timestamp refresh without resuming the operation.
_LOCK_TRANSITIONS = frozenset(
    {
        ("active", "active"),
        ("active", "completed"),
        ("active", "interrupted"),
        ("interrupted", "interrupted"),
    }
)

_LOCK_TEMP_COUNTER = itertools.count(1)

_O_NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)


def utc_now_iso() -> str:
    """Return the current UTC time in canonical lock-timestamp form.

    This is the only wall-clock touch point in 0C, kept separate from the
    deterministic core so tests pass explicit ``now`` values instead.
    """
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def validate_lock_id(value: object) -> str:
    """Validate a closed deterministic operation lock ID."""
    if not isinstance(value, str) or not _LOCK_ID_RE.fullmatch(value):
        raise GuardError(
            "deployment lock lock_id must be 1-64 lowercase alphanumerics "
            "with interior hyphens only, starting and ending alphanumeric"
        )
    return value


def validate_lock_holder(value: object) -> str:
    """Validate the structured holder ``operator@host:operation`` identity.

    The holder binds a human operator, a host, and a bounded operation ID
    in one deterministic string. Each component is 1-64 characters of
    letters, digits, ``.``, ``_``, or ``-``; the whole holder is at most
    256 characters. Blank, whitespace-bearing, newline/control-bearing,
    unbounded, or structurally incomplete holders are refused.
    """
    if not isinstance(value, str) or not value:
        raise GuardError(
            "deployment lock holder must have the form "
            "'<operator>@<host>:<operation>'"
        )
    if len(value) > 256:
        raise GuardError("deployment lock holder must be at most 256 characters")
    if ".." in value or "/" in value:
        raise GuardError(
            "deployment lock holder must not contain path traversal or separators"
        )
    if _LOCK_CONTROL_CHARS_RE.search(value):
        raise GuardError(
            "deployment lock holder must not contain newlines or control characters"
        )
    operator, at_mark, remainder = value.partition("@")
    host, colon_mark, operation = remainder.partition(":")
    if (
        not at_mark
        or not colon_mark
        or not operator
        or not host
        or not operation
        or "@" in remainder
        or ":" in operation
    ):
        raise GuardError(
            "deployment lock holder must have exactly the form "
            "'<operator>@<host>:<operation>'"
        )
    for part_name, part in (
        ("operator", operator),
        ("host", host),
        ("operation", operation),
    ):
        if not _HOLDER_PART_RE.fullmatch(part):
            raise GuardError(
                f"deployment lock holder {part_name} must be 1-64 characters "
                "of letters, digits, '.', '_' or '-'"
            )
    return value


def validate_lock_timestamp(value: object, *, field_name: str = "timestamp") -> datetime:
    """Validate one canonical UTC lock timestamp, returning an aware datetime."""
    if not isinstance(value, str) or not _LOCK_TIMESTAMP_RE.fullmatch(value):
        raise GuardError(
            f"deployment lock {field_name} must be canonical UTC text "
            "'YYYY-MM-DDTHH:MM:SSZ'"
        )
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        raise GuardError(
            f"deployment lock {field_name} is not a valid calendar timestamp"
        )
    return parsed.replace(tzinfo=UTC)


def validate_lock_detail(value: object) -> str:
    """Validate bounded single-line operational detail text.

    Detail is non-blank, at most 512 characters, and free of newlines and
    control characters. The lock code cannot prove semantic secrecy; it
    refuses uncontrolled multi-line data so secret-bearing or unbounded
    payloads cannot ride the lifecycle fields.
    """
    if not isinstance(value, str) or not value.strip():
        raise GuardError("deployment lock detail must be a non-blank string")
    if len(value) > MAX_LOCK_DETAIL_CHARS:
        raise GuardError(
            "deployment lock detail must be at most "
            f"{MAX_LOCK_DETAIL_CHARS} characters"
        )
    if _LOCK_CONTROL_CHARS_RE.search(value):
        raise GuardError(
            "deployment lock detail must not contain newlines or control characters"
        )
    return value


def validate_lifecycle_lock_record(document: Any) -> dict[str, Any]:
    """Validate a lifecycle-created lock record with strengthened rules.

    The existing :func:`validate_production_lock` contract stays intact for
    historical and unit callers; this validator layers the 0C lifecycle
    requirements above it without changing it:

    - all nine lifecycle fields are required (``acquired_at``,
      ``updated_at``, and ``detail`` included);
    - no unknown fields;
    - ``lock_id`` uses the closed deterministic syntax;
    - ``holder`` uses the structured ``operator@host:operation`` form;
    - timestamps are canonical UTC ``YYYY-MM-DDTHH:MM:SSZ`` with
      ``updated_at`` at or after ``acquired_at``;
    - ``detail`` is non-blank, bounded, and single-line.
    """
    record = validate_production_lock(document)
    missing = _LOCK_LIFECYCLE_REQUIRED_KEYS - set(record)
    if missing:
        raise GuardError(
            f"deployment lock lifecycle record is missing fields: {sorted(missing)}"
        )
    for key in ("acquired_at", "updated_at", "detail"):
        if record.get(key) is None:
            raise GuardError(
                f"deployment lock lifecycle record requires {key}"
            )
    validate_lock_id(record["lock_id"])
    validate_lock_holder(record["holder"])
    acquired = validate_lock_timestamp(record["acquired_at"], field_name="acquired_at")
    updated = validate_lock_timestamp(record["updated_at"], field_name="updated_at")
    if updated < acquired:
        raise GuardError(
            "deployment lock updated_at must not precede acquired_at"
        )
    validate_lock_detail(record["detail"])
    return record


def build_lock_record(
    *,
    lock_id: str,
    candidate_id: str,
    manifest_sha256: str,
    holder: str,
    acquired_at: str,
    updated_at: str,
    detail: str,
) -> dict[str, Any]:
    """Build one deterministic active lock record without touching the clock.

    All timestamps are caller-supplied canonical UTC text so lifecycle
    creation stays deterministic under test. Callers that need the current
    time pass :func:`utc_now_iso` explicitly. Lifecycle-created records are
    always ``active``; completion and interruption happen only through the
    atomic update path.
    """
    return validate_lifecycle_lock_record(
        {
            "schema_version": LOCK_SCHEMA_VERSION,
            "lock_id": lock_id,
            "candidate_id": candidate_id,
            "manifest_sha256": manifest_sha256,
            "holder": holder,
            "status": "active",
            "acquired_at": acquired_at,
            "updated_at": updated_at,
            "detail": detail,
        }
    )


def _canonical_lock_bytes(record: Mapping[str, Any]) -> bytes:
    """Serialize a validated record deterministically (sorted keys, compact)."""
    return (
        json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        + "\n"
    ).encode("utf-8")


@dataclass(frozen=True)
class LockAcquisition:
    """Evidence that one lock record was acquired at a caller-supplied path.

    This is lock-lifecycle evidence only; see :data:`LOCK_NON_AUTHORITY_NOTE`.
    """

    lock_path: str
    lock_id: str
    candidate_id: str
    manifest_sha256: str
    holder: str
    status: str
    acquired_at: str
    updated_at: str
    ownership_assessed: bool
    detail: str


@dataclass(frozen=True)
class LockReadAssessment:
    """Structured assessment of existing lock evidence (never authority)."""

    lock_path: str
    state: str
    reason: str
    lock_id: str
    candidate_id: str
    manifest_sha256: str
    holder: str
    status: str
    acquired_at: str
    updated_at: str
    heartbeat_age_seconds: int
    ownership_assessed: bool
    detail: str


@dataclass(frozen=True)
class LockUpdate:
    """Evidence that one atomic lock update completed (never authority)."""

    lock_path: str
    lock_id: str
    candidate_id: str
    manifest_sha256: str
    holder: str
    previous_status: str
    status: str
    previous_updated_at: str
    updated_at: str
    ownership_assessed: bool
    detail: str


def _refuse_symlinked_ancestors(parent: Path) -> None:
    """Refuse symlinked or non-directory existing ancestor components.

    Every existing path component from a stable platform anchor through
    the parent must be a real directory; symlinks and non-directories
    are refused without resolving through them. The anchor is the
    deepest self-resolving existing directory prefix (one whose
    ``realpath`` equals itself), so OS-level aliases above
    caller-controlled components (for example ``/var`` on macOS) do not
    cause false refusals, while every caller-controlled component at or
    below the anchor is checked with ``lstat`` and never followed.

    This is a check-then-use host-trust control: it does not secure
    against an adversarial host swapping path components concurrently
    between the check and the subsequent filesystem use.
    """
    absolute = parent if parent.is_absolute() else Path(os.path.abspath(str(parent)))
    anchor = Path(absolute.anchor)
    probe = Path(absolute.anchor)
    for part in absolute.parts[1:]:
        probe = probe / part
        if not os.path.lexists(probe):
            break
        if (
            os.path.realpath(probe) == str(probe)
            and not os.path.islink(probe)
            and probe.is_dir()
        ):
            anchor = probe
    current = anchor
    for part in absolute.parts[len(anchor.parts):]:
        current = current / part
        try:
            component_stat = os.lstat(current)
        except FileNotFoundError:
            return
        except OSError as exc:
            raise GuardError(
                f"deployment lock ancestor component is unreadable: {current}"
            ) from exc
        if stat.S_ISLNK(component_stat.st_mode):
            raise GuardError(
                f"deployment lock ancestor component must not be a symlink: "
                f"{current}"
            )
        if not stat.S_ISDIR(component_stat.st_mode):
            raise GuardError(
                f"deployment lock ancestor component is not a directory: "
                f"{current}"
            )


def _check_parent_for_create(lock_path: Path) -> Path:
    """Require an existing real (non-symlink) parent directory.

    Existing ancestor components at or below the stable platform anchor
    must also be real directories (see :func:`_refuse_symlinked_ancestors`);
    the parent itself must pre-exist and is never created, chmodded, or
    chowned here.
    """
    parent = lock_path.parent
    if str(parent) in ("", "."):
        raise GuardError(
            f"deployment lock parent directory is missing for: {lock_path}"
        )
    _refuse_symlinked_ancestors(parent)
    if not parent.exists():
        raise GuardError(
            f"deployment lock parent directory does not exist: {parent}"
        )
    if os.path.islink(parent):
        raise GuardError(
            f"deployment lock parent directory must not be a symlink: {parent}"
        )
    if not parent.is_dir():
        raise GuardError(
            f"deployment lock parent is not a directory: {parent}"
        )
    return parent


def _refuse_if_lock_path_exists(lock_path: Path) -> None:
    """Refuse when the exact lock path exists in any form (never followed)."""
    if os.path.lexists(lock_path):
        raise GuardError(
            f"deployment lock path already exists and is retained without "
            f"overwrite; explicit human archival/removal is required before "
            f"a new acquisition: {lock_path}"
        )


def _require_expected_ownership_pair(
    expected_uid: int | None, expected_gid: int | None
) -> bool:
    """Require both or neither expected ID; return whether assessed."""
    if (expected_uid is None) != (expected_gid is None):
        raise GuardError(
            "deployment lock ownership requires both expected uid and gid, "
            "or neither"
        )
    if expected_uid is not None and (
        type(expected_uid) is not int or type(expected_gid) is not int
    ):
        raise GuardError("deployment lock expected uid and gid must be integers")
    return expected_uid is not None


def _check_lock_file_type_and_mode(path_text: str, file_stat: os.stat_result) -> None:
    """Require a regular non-symlink file with exactly mode 0o600."""
    if stat.S_ISLNK(file_stat.st_mode):
        raise GuardError(
            f"deployment lock object must not be a symlink: {path_text}"
        )
    if not stat.S_ISREG(file_stat.st_mode):
        raise GuardError(
            f"deployment lock object is not a regular file: {path_text}"
        )
    if stat.S_IMODE(file_stat.st_mode) != PRODUCTION_LOCK_EXPECTED_MODE:
        raise GuardError(
            f"deployment lock file permissions must be exactly 0o600 "
            f"(observed {oct(stat.S_IMODE(file_stat.st_mode))}): {path_text}"
        )


def _check_lock_ownership(
    *,
    path_text: str,
    file_stat: os.stat_result,
    expected_uid: int | None,
    expected_gid: int | None,
) -> bool:
    """Compare ``lstat`` ownership facts against expected IDs (never chown).

    Returns True when ownership was assessed. Omitting both IDs records an
    explicitly unassessed result that is insufficient for production.
    """
    _require_expected_ownership_pair(expected_uid, expected_gid)
    if expected_uid is None:
        return False
    assert expected_gid is not None
    check_ownership_evidence(
        path=path_text,
        actual_uid=file_stat.st_uid,
        actual_gid=file_stat.st_gid,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )
    return True


def _fsync_parent_dir(parent_text: str) -> None:
    """Fsync a parent directory so a new or replaced entry is durable.

    Isolated behind this helper so tests can exercise it directly.
    """
    try:
        dir_fd = os.open(parent_text, os.O_RDONLY)
    except OSError as exc:
        raise GuardError(
            f"deployment lock parent directory is unreadable: {parent_text}"
        ) from exc
    try:
        os.fsync(dir_fd)
    except OSError as exc:
        raise GuardError(
            f"deployment lock parent directory fsync failed: {parent_text}"
        ) from exc
    finally:
        os.close(dir_fd)


def _write_all(fd: int, payload: bytes) -> None:
    """Write every byte of a prepared payload to an open file descriptor.

    A zero-length write return fails closed immediately instead of looping
    forever; Python already retries interrupted system calls for blocking
    descriptors, so no further EINTR handling is added here.
    """
    view = payload
    while view:
        written = os.write(fd, view)
        if written == 0:
            raise OSError("lock file write returned zero bytes; failing closed")
        view = view[written:]


def _write_new_lock_file(path_text: str, payload: bytes) -> None:
    """Create a new private lock file with O_CREAT|O_EXCL semantics.

    Canonical bytes are fully prepared before this call so a failure after
    creation leaves complete (not partial) evidence. The caller preserves
    the created file on any later failure: it is never silently unlinked.
    """
    try:
        new_fd = os.open(path_text, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError as exc:
        raise GuardError(
            f"deployment lock path already exists and is retained without "
            f"overwrite; explicit human archival/removal is required before "
            f"a new acquisition: {path_text}"
        ) from exc
    except OSError as exc:
        raise GuardError(
            f"deployment lock file could not be created: {path_text}"
        ) from exc
    try:
        os.fchmod(new_fd, PRODUCTION_LOCK_EXPECTED_MODE)
        _write_all(new_fd, payload)
        os.fsync(new_fd)
    except OSError as exc:
        try:
            os.close(new_fd)
        except OSError:
            pass
        raise GuardError(
            f"deployment lock acquisition failed after creation; created "
            f"evidence is preserved for human review and was not removed: "
            f"{path_text}"
        ) from exc
    try:
        os.close(new_fd)
    except OSError as exc:
        raise GuardError(
            f"deployment lock acquisition failed after creation; created "
            f"evidence is preserved for human review and was not removed: "
            f"{path_text}"
        ) from exc


def acquire_lock(
    lock_path: str | Path,
    record: Mapping[str, Any],
    *,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> LockAcquisition:
    """Atomically acquire a deployment lock at a caller-supplied path.

    The record is validated before any filesystem mutation, canonical bytes
    are prepared before ``O_EXCL`` creation, and the new file is written,
    flushed, fsynced, and verified (regular non-symlink, exactly ``0o600``,
    ownership against explicit expected IDs when supplied). The parent
    directory is fsynced after creation. Any failure after creation
    preserves the created evidence and reports acquisition as failed; no
    stale-lock deletion, recovery, or overwrite is ever attempted. The
    result is lock-lifecycle evidence only, never authority.
    """
    validated = validate_lifecycle_lock_record(record)
    if validated["status"] != "active":
        raise GuardError(
            "deployment lock acquisition requires a record with status 'active'"
        )
    _require_expected_ownership_pair(expected_uid, expected_gid)
    payload = _canonical_lock_bytes(validated)
    path = Path(str(lock_path))
    path_text = str(path)
    parent = _check_parent_for_create(path)
    _refuse_if_lock_path_exists(path)
    _write_new_lock_file(path_text, payload)
    try:
        _fsync_parent_dir(str(parent))
    except GuardError as exc:
        raise GuardError(
            f"{exc} Created lock evidence is preserved for human review "
            f"and was not removed: {path_text}"
        ) from exc
    try:
        file_stat = os.lstat(path_text)
    except OSError as exc:
        raise GuardError(
            f"deployment lock file is missing after acquisition; created "
            f"evidence state requires human review: {path_text}"
        ) from exc
    try:
        _check_lock_file_type_and_mode(path_text, file_stat)
        ownership_assessed = _check_lock_ownership(
            path_text=path_text,
            file_stat=file_stat,
            expected_uid=expected_uid,
            expected_gid=expected_gid,
        )
    except GuardError as exc:
        raise GuardError(
            f"{exc} Created lock evidence is preserved for human review "
            f"and was not removed: {path_text}"
        ) from exc
    if ownership_assessed:
        ownership_note = "ownership assessed against supplied expected uid/gid"
    else:
        ownership_note = (
            "ownership not assessed (no expected uid/gid supplied); "
            "insufficient for production on its own"
        )
    return LockAcquisition(
        lock_path=path_text,
        lock_id=validated["lock_id"],
        candidate_id=validated["candidate_id"],
        manifest_sha256=validated["manifest_sha256"],
        holder=validated["holder"],
        status=validated["status"],
        acquired_at=validated["acquired_at"],
        updated_at=validated["updated_at"],
        ownership_assessed=ownership_assessed,
        detail=(
            f"deployment lock {validated['lock_id']} acquired for candidate "
            f"{validated['candidate_id']}; {ownership_note}. "
            f"{LOCK_NON_AUTHORITY_NOTE}"
        ),
    )


def _read_exact_lock_payload(
    path_text: str, *, max_bytes: int
) -> tuple[bytes, os.stat_result]:
    """Read lock evidence without mutation, refusing symlinks and oversize.

    The object is ``lstat``-checked (symlink and non-regular objects
    refused) before a bounded, non-following read. Malformed or oversized
    evidence fails closed, and error messages never echo raw file content.
    """
    try:
        file_stat = os.lstat(path_text)
    except OSError as exc:
        raise GuardError(
            f"deployment lock evidence is missing or unreadable: {path_text}"
        ) from exc
    if stat.S_ISLNK(file_stat.st_mode):
        raise GuardError(
            f"deployment lock object must not be a symlink: {path_text}"
        )
    if not stat.S_ISREG(file_stat.st_mode):
        raise GuardError(
            f"deployment lock object is not a regular file: {path_text}"
        )
    if file_stat.st_size > max_bytes:
        raise GuardError(
            f"deployment lock evidence exceeds the accepted bound of "
            f"{max_bytes} bytes: {path_text}"
        )
    try:
        read_fd = os.open(path_text, os.O_RDONLY | _O_NOFOLLOW)
    except OSError as exc:
        raise GuardError(
            f"deployment lock evidence is missing or unreadable: {path_text}"
        ) from exc
    try:
        chunks: list[bytes] = []
        remaining = max_bytes + 1
        while remaining > 0:
            piece = os.read(read_fd, min(remaining, 65536))
            if not piece:
                break
            chunks.append(piece)
            remaining -= len(piece)
        payload = b"".join(chunks)
    except OSError as exc:
        raise GuardError(
            f"deployment lock evidence is missing or unreadable: {path_text}"
        ) from exc
    finally:
        os.close(read_fd)
    if len(payload) > max_bytes:
        raise GuardError(
            f"deployment lock evidence exceeds the accepted bound of "
            f"{max_bytes} bytes: {path_text}"
        )
    return payload, file_stat


def _parse_lock_payload(path_text: str, payload: bytes) -> dict[str, Any]:
    """Parse lock bytes as JSON without echoing raw content on failure."""
    try:
        document = json.loads(payload.decode("utf-8"))
        parse_error = False
    except (UnicodeError, ValueError):
        document = None
        parse_error = True
    if parse_error:
        raise GuardError(
            f"deployment lock evidence is not valid JSON: {path_text}"
        )
    return document


def read_lock(
    lock_path: str | Path,
    *,
    now: str,
    requested_candidate_id: str,
    requested_manifest_sha256: str,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
    stale_seconds: int | None = LOCK_STALE_AFTER_SECONDS,
    max_bytes: int = MAX_LOCK_FILE_BYTES,
) -> LockReadAssessment:
    """Read and assess existing lock evidence without mutating anything.

    The exact path is ``lstat``-checked (symlinks and non-regular objects
    refused), read through a bounded non-following read, parsed, validated
    through the lifecycle-strengthened schema, heartbeat-aged against the
    caller-supplied ``now``, and classified by composing with the existing
    :func:`classify_lock` semantics. Nothing is auto-deleted, auto-released,
    or auto-recovered. Candidate ID, manifest SHA, lock ID, holder identity,
    status, and timestamps are operational metadata and may appear in
    bounded output; unknown malformed values are never echoed.
    """
    now_instant = validate_lock_timestamp(now, field_name="now")
    path_text = str(Path(str(lock_path)))
    payload, file_stat = _read_exact_lock_payload(path_text, max_bytes=max_bytes)
    document = _parse_lock_payload(path_text, payload)
    record = validate_lifecycle_lock_record(document)
    _check_lock_file_type_and_mode(path_text, file_stat)
    ownership_assessed = _check_lock_ownership(
        path_text=path_text,
        file_stat=file_stat,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )
    updated_instant = validate_lock_timestamp(
        record["updated_at"], field_name="updated_at"
    )
    heartbeat_age_seconds = int((now_instant - updated_instant).total_seconds())
    if heartbeat_age_seconds < 0:
        raise GuardError(
            f"deployment lock heartbeat evidence is from the future relative "
            f"to the supplied now: {path_text}"
        )
    assessment = classify_lock(
        record,
        requested_candidate_id=requested_candidate_id,
        requested_manifest_sha256=requested_manifest_sha256,
        stale_seconds=stale_seconds,
        heartbeat_age_seconds=heartbeat_age_seconds,
    )
    if ownership_assessed:
        ownership_note = "ownership assessed against supplied expected uid/gid"
    else:
        ownership_note = (
            "ownership not assessed (no expected uid/gid supplied); "
            "insufficient for production on its own"
        )
    return LockReadAssessment(
        lock_path=path_text,
        state=assessment.state,
        reason=assessment.reason,
        lock_id=record["lock_id"],
        candidate_id=record["candidate_id"],
        manifest_sha256=record["manifest_sha256"],
        holder=record["holder"],
        status=record["status"],
        acquired_at=record["acquired_at"],
        updated_at=record["updated_at"],
        heartbeat_age_seconds=heartbeat_age_seconds,
        ownership_assessed=ownership_assessed,
        detail=(
            f"deployment lock {record['lock_id']} for candidate "
            f"{record['candidate_id']} assessed as {assessment.state} "
            f"(heartbeat age {heartbeat_age_seconds}s); {ownership_note}. "
            f"{LOCK_NON_AUTHORITY_NOTE}"
        ),
    )


def _write_temp_lock_file(parent_text: str, base_name: str, payload: bytes) -> str:
    """Write a private same-directory temporary file for atomic replacement.

    Temporary-file contract: the file lives in the same parent directory
    as the canonical lock under a bounded name owned by the current
    update attempt (``.<base>.tmp.<pid>.<counter>``); creation is
    exclusive (``O_CREAT | O_EXCL``), so a pre-existing temporary path is
    never truncated, and a symlink at the temporary path fails creation
    instead of being followed. Cleanup targets only the exact temporary
    path created by the current operation, never the canonical path, and
    a cleanup failure never hides the primary failure or erases canonical
    evidence. No generic directory cleanup is performed.
    """
    temp_name = f".{base_name}.tmp.{os.getpid()}.{next(_LOCK_TEMP_COUNTER)}"
    temp_path = str(Path(parent_text) / temp_name)
    try:
        temp_fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except OSError as exc:
        raise GuardError(
            f"deployment lock update staging failed: {parent_text}"
        ) from exc
    try:
        os.fchmod(temp_fd, PRODUCTION_LOCK_EXPECTED_MODE)
        _write_all(temp_fd, payload)
        os.fsync(temp_fd)
    except OSError as exc:
        try:
            os.close(temp_fd)
        except OSError:
            pass
        try:
            os.unlink(temp_path)
        except OSError:
            pass
        raise GuardError(
            f"deployment lock update staging failed; canonical evidence "
            f"untouched: {parent_text}"
        ) from exc
    try:
        os.close(temp_fd)
    except OSError as exc:
        try:
            os.unlink(temp_path)
        except OSError:
            pass
        raise GuardError(
            f"deployment lock update staging failed; canonical evidence "
            f"untouched: {parent_text}"
        ) from exc
    try:
        temp_stat = os.lstat(temp_path)
    except OSError as exc:
        raise GuardError(
            f"deployment lock staged file is missing; canonical evidence "
            f"untouched: {parent_text}"
        ) from exc
    _check_lock_file_type_and_mode(temp_path, temp_stat)
    return temp_path


def _remove_temp_lock_file(temp_path: str) -> None:
    """Remove an abandoned temporary file; canonical evidence is untouched."""
    try:
        os.unlink(temp_path)
    except OSError:
        pass


def update_lock(
    lock_path: str | Path,
    *,
    expected_lock_id: str,
    expected_candidate_id: str,
    expected_manifest_sha256: str,
    expected_holder: str,
    expected_updated_at: str,
    new_status: str,
    now: str,
    new_detail: str | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> LockUpdate:
    """Atomically update an already active exact lock.

    Permitted transitions are ``active -> active`` (heartbeat/detail),
    ``active -> completed``, ``active -> interrupted``, and
    ``interrupted -> interrupted`` (reviewed detail/timestamp refresh).
    Identity fields, ``acquired_at``, and optimistic-concurrency revision
    (``expected_updated_at``) must match; the new ``updated_at`` must move
    strictly forward. The complete new record is staged to a private
    same-directory temporary file, the canonical record is reconfirmed
    immediately before replacement as a best-effort check against stale
    sequential callers, and the canonical path is replaced atomically
    (never truncated in place). The canonical lock never disappears
    during a successful update.

    The v1 operational contract requires exactly one updater process per
    acquired lock; concurrent updater processes are prohibited. The
    expected-revision check and the pre-replacement reconfirmation are
    best-effort optimistic revision checks, not atomic interprocess
    compare-and-swap: a last-window race between reconfirmation and
    replacement remains if a second updater process writes concurrently.
    """
    if new_status not in ("active", "completed", "interrupted"):
        raise GuardError(
            f"deployment lock update refuses unknown or terminal status "
            f"{new_status!r}"
        )
    now_instant = validate_lock_timestamp(now, field_name="now")
    expected_revision = validate_lock_timestamp(
        expected_updated_at, field_name="expected_updated_at"
    )
    _require_expected_ownership_pair(expected_uid, expected_gid)
    path = Path(str(lock_path))
    path_text = str(path)
    parent = _check_parent_for_create(path)
    payload, file_stat = _read_exact_lock_payload(
        path_text, max_bytes=MAX_LOCK_FILE_BYTES
    )
    current = validate_lifecycle_lock_record(_parse_lock_payload(path_text, payload))
    _check_lock_file_type_and_mode(path_text, file_stat)
    _check_lock_ownership(
        path_text=path_text,
        file_stat=file_stat,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )
    for field_name, expected_value in (
        ("lock_id", expected_lock_id),
        ("candidate_id", expected_candidate_id),
        ("manifest_sha256", expected_manifest_sha256),
        ("holder", expected_holder),
    ):
        if current[field_name] != expected_value:
            raise GuardError(
                f"deployment lock update refuses {field_name} mismatch; "
                f"identity fields are immutable: {path_text}"
            )
    if (current["status"], new_status) not in _LOCK_TRANSITIONS:
        raise GuardError(
            f"deployment lock update refuses transition "
            f"{current['status']!r} -> {new_status!r}: {path_text}"
        )
    current_revision = validate_lock_timestamp(
        current["updated_at"], field_name="updated_at"
    )
    if current_revision != expected_revision:
        raise GuardError(
            f"deployment lock update refuses stale expected revision "
            f"{expected_updated_at!r}; current revision is "
            f"{current['updated_at']!r}: {path_text}"
        )
    if now_instant <= current_revision:
        raise GuardError(
            "deployment lock update requires updated_at to move strictly "
            f"forward; supplied now {now!r} does not follow "
            f"{current['updated_at']!r}: {path_text}"
        )
    detail = current["detail"] if new_detail is None else validate_lock_detail(new_detail)
    replacement = validate_lifecycle_lock_record(
        {
            "schema_version": LOCK_SCHEMA_VERSION,
            "lock_id": current["lock_id"],
            "candidate_id": current["candidate_id"],
            "manifest_sha256": current["manifest_sha256"],
            "holder": current["holder"],
            "status": new_status,
            "acquired_at": current["acquired_at"],
            "updated_at": now,
            "detail": detail,
        }
    )
    temp_path = _write_temp_lock_file(str(parent), path.name, _canonical_lock_bytes(replacement))
    try:
        reconfirm_payload, _ = _read_exact_lock_payload(
            path_text, max_bytes=MAX_LOCK_FILE_BYTES
        )
        reconfirmed = validate_lifecycle_lock_record(
            _parse_lock_payload(path_text, reconfirm_payload)
        )
    except GuardError as exc:
        _remove_temp_lock_file(temp_path)
        raise GuardError(
            f"{exc} Concurrent modification suspected; update refused and "
            f"canonical evidence untouched: {path_text}"
        ) from exc
    if tuple(reconfirmed[key] for key in ("lock_id", "candidate_id",
                                          "manifest_sha256", "holder",
                                          "status", "updated_at")) != tuple(
        current[key] for key in ("lock_id", "candidate_id",
                                "manifest_sha256", "holder",
                                "status", "updated_at")
    ):
        _remove_temp_lock_file(temp_path)
        raise GuardError(
            f"deployment lock update refuses concurrent modification; "
            f"canonical evidence changed since it was read and was left "
            f"untouched: {path_text}"
        )
    try:
        os.replace(temp_path, path_text)
    except OSError as exc:
        _remove_temp_lock_file(temp_path)
        raise GuardError(
            f"deployment lock atomic replacement failed; canonical evidence "
            f"untouched: {path_text}"
        ) from exc
    try:
        _fsync_parent_dir(str(parent))
    except GuardError as exc:
        raise GuardError(
            f"{exc} Replacement completed but directory durability is "
            f"unconfirmed; verify manually: {path_text}"
        ) from exc
    try:
        final_stat = os.lstat(path_text)
    except OSError as exc:
        raise GuardError(
            f"deployment lock file is missing after update; state requires "
            f"human review: {path_text}"
        ) from exc
    _check_lock_file_type_and_mode(path_text, final_stat)
    ownership_assessed = _check_lock_ownership(
        path_text=path_text,
        file_stat=final_stat,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )
    if ownership_assessed:
        ownership_note = "ownership assessed against supplied expected uid/gid"
    else:
        ownership_note = (
            "ownership not assessed (no expected uid/gid supplied); "
            "insufficient for production on its own"
        )
    return LockUpdate(
        lock_path=path_text,
        lock_id=replacement["lock_id"],
        candidate_id=replacement["candidate_id"],
        manifest_sha256=replacement["manifest_sha256"],
        holder=replacement["holder"],
        previous_status=current["status"],
        status=replacement["status"],
        previous_updated_at=current["updated_at"],
        updated_at=replacement["updated_at"],
        ownership_assessed=ownership_assessed,
        detail=(
            f"deployment lock {replacement['lock_id']} moved "
            f"{current['status']} -> {new_status} for candidate "
            f"{replacement['candidate_id']}; {ownership_note}. "
            f"{LOCK_NON_AUTHORITY_NOTE}"
        ),
    )


def heartbeat_lock(
    lock_path: str | Path,
    *,
    expected_lock_id: str,
    expected_candidate_id: str,
    expected_manifest_sha256: str,
    expected_holder: str,
    expected_updated_at: str,
    now: str,
    new_detail: str | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> LockUpdate:
    """Advance an active lock heartbeat deterministically (``active -> active``).

    Only the ``updated_at`` heartbeat (and optionally bounded ``detail``)
    changes; every immutable identity field must match and the revision
    token must be current. Callers are expected to heartbeat at each stage
    transition and at least every :data:`LOCK_HEARTBEAT_INTERVAL_SECONDS`
    (300 seconds) during longer operations, with review at
    :data:`LOCK_STALE_AFTER_SECONDS` (3600 seconds) without a fresh
    heartbeat. No background thread, scheduler, daemon, or timer exists
    here: this function performs one deterministic heartbeat only, and the
    result confers no deployment authority.
    """
    return update_lock(
        lock_path,
        expected_lock_id=expected_lock_id,
        expected_candidate_id=expected_candidate_id,
        expected_manifest_sha256=expected_manifest_sha256,
        expected_holder=expected_holder,
        expected_updated_at=expected_updated_at,
        new_status="active",
        now=now,
        new_detail=new_detail,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )


def mark_completed(
    lock_path: str | Path,
    *,
    expected_lock_id: str,
    expected_candidate_id: str,
    expected_manifest_sha256: str,
    expected_holder: str,
    expected_updated_at: str,
    now: str,
    new_detail: str | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> LockUpdate:
    """Record bounded-operation success (``active -> completed``).

    Completion records that the bounded operation finished successfully. It
    creates no acceptance, no production sign-off, no authorization for
    another operation, and neither deletes nor archives the lock evidence:
    the completed record stays at the canonical path for human review.
    """
    return update_lock(
        lock_path,
        expected_lock_id=expected_lock_id,
        expected_candidate_id=expected_candidate_id,
        expected_manifest_sha256=expected_manifest_sha256,
        expected_holder=expected_holder,
        expected_updated_at=expected_updated_at,
        new_status="completed",
        now=now,
        new_detail=new_detail,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )


def mark_interrupted(
    lock_path: str | Path,
    *,
    expected_lock_id: str,
    expected_candidate_id: str,
    expected_manifest_sha256: str,
    expected_holder: str,
    expected_updated_at: str,
    now: str,
    new_detail: str | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> LockUpdate:
    """Record that an operation requires human review (``active -> interrupted``).

    Interruption permits no automatic resumption, no automatic rollback, no
    release of the canonical path, and no deletion. The interrupted record
    stays at the canonical path until a human reviews it.

    There is intentionally no ``mark_released`` operation: automatic release
    is prohibited, and reuse of the canonical path after any retained
    record requires an explicit human archival/removal procedure outside
    this work package.
    """
    return update_lock(
        lock_path,
        expected_lock_id=expected_lock_id,
        expected_candidate_id=expected_candidate_id,
        expected_manifest_sha256=expected_manifest_sha256,
        expected_holder=expected_holder,
        expected_updated_at=expected_updated_at,
        new_status="interrupted",
        now=now,
        new_detail=new_detail,
        expected_uid=expected_uid,
        expected_gid=expected_gid,
    )
