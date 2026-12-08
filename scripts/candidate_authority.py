"""Fail-closed production-authority foundation for ADR-0016 Increment 4.

Checkpoint 2 only: repository mechanics and tests. The layer is inert with
respect to production. It inspects explicit repository inputs and registry
evidence where deliberately invoked, but it never deploys, alters services,
changes routing, or touches a host.

Contents:

- canonical acceptance-record location (``release/acceptances/<id>.json``);
- immutable explicit main-commit authority input (explicit commit bytes only);
- semantic carrier binding (ancestry + exact bundle, current admission only);
- validation-evidence convention (bounded, testable, additive to schema-v1);
- expected AMD64 production identity plan derived from the manifest;
- explicit read-only authorization command (``authorize``);
- inert mutation boundary (``request-mutation`` always refuses).

Standard library plus the Increment 1/2 contract modules only. Git access
uses explicit argument arrays, controlled environment, bounded output, and
fail-closed errors. No network is required. Errors never print secret values.
"""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import subprocess
import tarfile
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from scripts.candidate_manifest import (
    APP_IMAGE_NAMES,
    GOVERNED_BUNDLE_FILES,
    AcceptanceError,
    CarrierError,
    ManifestError,
    load_manifest_file,
    validate_acceptance,
    validate_candidate_id,
    validate_hex64,
    validate_manifest,
)
from scripts.candidate_production_guards import (
    GuardError,
    assess_rollback_containment,
    assess_supply_chain,
    classify_lock,
    maintenance_permits_mutation,
    open_questions,
    refuse_production_mutation,
    validate_maintenance_state,
)
from scripts.candidate_release import (
    BundleError,
    ReleaseComposeError,
    verify_bundle_for_current_admission,
)

ACCEPTANCE_ROOT = Path("release/acceptances")
ACCEPTANCE_FILENAME_SUFFIX = ".json"
CARRIER_BRANCH = "release-candidates"
CARRIER_DIR_PREFIX = "candidates/"

# Exact allowlist of carrier refs that may confer production authority.
# Any other ref, including shorthand spellings, suffix matches, or
# caller-defined mirrors, is refused. Adding another authoritative mirror
# requires a separately reviewed contract change.
ALLOWED_CARRIER_REFS = frozenset(
    {
        f"refs/heads/{CARRIER_BRANCH}",
        f"refs/remotes/origin/{CARRIER_BRANCH}",
    }
)

_COMMIT_SHA_RE = re.compile(r"[0-9a-f]{40}\Z")
_MAX_ACCEPTANCE_BYTES = 1_048_576


class AuthorityError(ValueError):
    """Production authorization failed closed."""


# --- Canonical acceptance path ------------------------------------------------

try:
    _REPO_ROOT = Path(__file__).resolve().parents[1]
except OSError:  # pragma: no cover - interpreter without a script path
    _REPO_ROOT = Path(".")


def canonical_acceptance_relative_path(candidate_id: str) -> Path:
    """Return the deterministic explicit main-commit path for one candidate."""
    validated = validate_candidate_id(candidate_id)
    return ACCEPTANCE_ROOT / f"{validated}{ACCEPTANCE_FILENAME_SUFFIX}"


def validate_canonical_acceptance_path(path: object) -> str:
    """Validate that a path is exactly the canonical acceptance location.

    Rejects traversal, malformed IDs, alternate paths, ambiguous discovery
    inputs, and anything outside the canonical acceptance root.
    """
    if not isinstance(path, (str, Path)):
        raise AuthorityError("acceptance path must be a string or Path")
    text = str(path).replace("\\", "/").strip()
    if not text or text.startswith(("/", "./")):
        raise AuthorityError("acceptance path must be a canonical relative path")
    if ".." in text.split("/"):
        raise AuthorityError("acceptance path must not traverse parent directories")
    parts = text.split("/")
    if len(parts) != 3:
        raise AuthorityError(
            "acceptance path must be exactly release/acceptances/<candidate_id>.json"
        )
    if parts[0] != "release" or parts[1] != "acceptances":
        raise AuthorityError(
            "acceptance record belongs only in release/acceptances/ at the "
            "explicit main commit"
        )
    filename = parts[2]
    if not filename.endswith(ACCEPTANCE_FILENAME_SUFFIX):
        raise AuthorityError("acceptance record must use the .json suffix")
    candidate_id = filename[: -len(ACCEPTANCE_FILENAME_SUFFIX)]
    try:
        validate_candidate_id(candidate_id)
    except ManifestError as exc:
        raise AuthorityError(f"malformed candidate ID in acceptance path: {exc}") from exc
    if ".." in candidate_id:
        raise AuthorityError("acceptance path candidate ID must not contain '..'")
    return candidate_id


def _checked_git(
    repo: Path,
    *args: str,
    input_bytes: bytes | None = None,
    max_bytes: int = 8_000_000,
) -> subprocess.CompletedProcess[bytes]:
    """Run Git with an explicit argument array and bounded output."""
    for token in args:
        # Tokens are passed positionally to git without a shell; still refuse
        # control characters and NUL to keep refs/paths unambiguous.
        if not isinstance(token, str) or not token:
            raise AuthorityError("refusing empty Git argument")
        if any(control in token for control in ("\0", "\n", "\r")):
            raise AuthorityError("refusing Git argument with control characters")
    denied = {
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_INDEX_FILE",
        "GIT_OBJECT_DIRECTORY",
        "GIT_ALTERNATE_OBJECT_DIRECTORIES",
        "GIT_NAMESPACE",
        "GIT_REPLACE_REF_BASE",
        "GIT_CONFIG_COUNT",
    }
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in denied
        and not key.startswith("GIT_CONFIG_KEY_")
        and not key.startswith("GIT_CONFIG_VALUE_")
    }
    env["GIT_CONFIG_NOSYSTEM"] = "1"
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["GIT_NO_REPLACE_OBJECTS"] = "1"
    env["LC_ALL"] = "C"
    env["LANG"] = "C"
    try:
        completed = subprocess.run(
            ["git", "-C", str(repo), *args],
            input=input_bytes,
            capture_output=True,
            env=env,
            check=False,
            timeout=60,
        )
    except subprocess.TimeoutExpired as exc:
        raise AuthorityError("Git subprocess timed out; failing closed") from exc
    except OSError as exc:
        raise AuthorityError("Git subprocess unavailable; failing closed") from exc
    if len(completed.stdout) > max_bytes or len(completed.stderr) > max_bytes:
        raise AuthorityError("Git output exceeded the bounded limit; failing closed")
    return completed


def _validate_commit_sha(value: object, *, field: str) -> str:
    if not isinstance(value, str) or not _COMMIT_SHA_RE.fullmatch(value):
        raise AuthorityError(f"{field} must be a full 40-character Git commit SHA")
    return value


def _validate_carrier_ref(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise AuthorityError("carrier ref is required and must be explicit")
    if value.startswith("-"):
        raise AuthorityError("carrier ref must not start with '-'")
    if any(control in value for control in ("\0", "\n", "\r")):
        raise AuthorityError("carrier ref must not contain control characters")
    if value in ALLOWED_CARRIER_REFS:
        return value
    raise AuthorityError(
        "carrier ref must be exactly one of "
        f"{sorted(ALLOWED_CARRIER_REFS)}; shorthand spellings, suffix matches, "
        "branch tips, and caller-defined mirrors are refused"
    )


def acceptance_bytes_at_commit(
    repo: Path, *, main_commit: str, candidate_id: str
) -> tuple[Path, bytes]:
    """Read the canonical acceptance bytes tracked at one explicit main commit.

    Never reads the worktree, uncommitted files, untracked files, ignored
    files, or caller-supplied local paths. Fails closed on symlinks,
    submodules, missing files, ambiguous refs, and oversized content.
    """
    commit = _validate_commit_sha(main_commit, field="main_commit")
    relative = canonical_acceptance_relative_path(candidate_id)
    relative_posix = relative.as_posix()
    completed = _checked_git(repo, "rev-parse", "--verify", f"{commit}^{{commit}}")
    if completed.returncode != 0:
        raise AuthorityError("main commit does not exist in the local repository")
    resolved = completed.stdout.decode("utf-8", errors="replace").strip()
    if resolved != commit:
        raise AuthorityError("main commit failed to resolve to the exact commit")
    listing = _checked_git(repo, "ls-tree", commit, "--", relative_posix)
    if listing.returncode != 0:
        raise AuthorityError("cannot inspect the acceptance path at the main commit")
    lines = listing.stdout.decode("utf-8", errors="replace").strip().splitlines()
    if len(lines) != 1:
        raise AuthorityError(
            "acceptance record is absent or ambiguous at the main commit; "
            "exactly one canonical file is required"
        )
    mode, kind, _sha, _name = lines[0].split(None, 3)
    if kind != "blob":
        raise AuthorityError("acceptance record must be a tracked regular file")
    if mode not in ("100644", "100755"):
        raise AuthorityError(
            "acceptance record must be a regular file; symlinks and "
            "gitlinks can never be production authority"
        )
    content = _checked_git(repo, "show", f"{commit}:{relative_posix}")
    if content.returncode != 0:
        raise AuthorityError("acceptance record is not readable at the main commit")
    raw = content.stdout
    if len(raw) > _MAX_ACCEPTANCE_BYTES:
        raise AuthorityError("acceptance record exceeds the bounded size limit")
    return relative, raw


def worktree_is_clean(repo: Path) -> bool:
    """Report whether the worktree has tracked modifications or untracked files."""
    status = _checked_git(repo, "status", "--porcelain=v1", "--untracked-files=all")
    if status.returncode != 0:
        raise AuthorityError("cannot determine worktree cleanliness; failing closed")
    return status.stdout.decode("utf-8", errors="replace").strip() == ""


def require_clean_worktree(repo: Path) -> None:
    """Fail closed when any worktree drift could confuse the authorized inputs."""
    if not worktree_is_clean(repo):
        raise AuthorityError(
            "dirty worktree refused: tracked modifications or untracked files "
            "cannot silently affect the authorized inputs"
        )


def load_canonical_acceptance(
    repo: Path, *, main_commit: str, candidate_id: str
) -> tuple[dict[str, Any], bytes]:
    """Load and parse the canonical acceptance record at an explicit commit."""
    validated_id = validate_candidate_id(candidate_id)
    _validate_commit_sha(main_commit, field="main_commit")
    _, raw = acceptance_bytes_at_commit(
        repo, main_commit=main_commit, candidate_id=validated_id
    )
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AuthorityError(f"acceptance record is not valid JSON: {exc}") from exc
    if not isinstance(document, Mapping):
        raise AuthorityError("acceptance record must be a JSON object")
    return dict(document), raw


# --- Validation-evidence convention --------------------------------------------

ALLOWED_EVIDENCE_CATEGORIES = (
    "bundle-manifest",
    "carrier",
    "pre-production",
    "amd64-smoke",
    "arm64-integration",
    "ingress",
    "recovery",
    "exception",
)
REQUIRED_EVIDENCE_CATEGORIES = ("bundle-manifest", "pre-production", "amd64-smoke")

# Categories that must appear at most once outside ``exception``; repeats
# indicate duplicated or conflicting attestation and fail closed.
SINGULAR_EVIDENCE_CATEGORIES = frozenset(
    {
        "bundle-manifest",
        "carrier",
        "pre-production",
        "amd64-smoke",
        "arm64-integration",
    }
)

MAX_EVIDENCE_ENTRIES = 32
MAX_EVIDENCE_ENTRY_LENGTH = 2000

_IMMUTABLE_REF_RE = re.compile(
    r"(carrier:[0-9a-f]{40}|commit:[0-9a-f]{40}|run:[0-9]{1,20}|"
    r"sha256:[0-9a-f]{64}|digest:sha256:[0-9a-f]{64}|"
    r"refs/heads/release-candidates|refs/remotes/origin/release-candidates)"
)
_REF_TOKEN_RE = re.compile(r"refs/(?:heads|remotes)/[A-Za-z0-9._/\-]+")
_RESULT_RE = re.compile(r"\b(PASS|FAIL|EXCEPTION|UNVALIDATED|SKIPPED)\b")


@dataclass(frozen=True)
class EvidenceAssessment:
    categories: tuple[str, ...]
    exceptions: tuple[str, ...]
    pre_production_pass: bool


def validate_evidence_convention(
    evidence: Any,
    *,
    candidate_id: str,
    manifest_sha256: str,
) -> EvidenceAssessment:
    """Apply the bounded semantic convention over schema-v1 evidence strings.

    Schema compatibility is preserved: schema-v1 remains a non-empty list of
    non-blank strings (enforced by ``validate_acceptance``). This additive
    validator additionally requires, for production authorization only, that
    every reference binds the candidate, binds the manifest, identifies an
    immutable or repository-controlled reference, and states its result
    explicitly. Free prose is refused. Required baseline categories must be
    covered, and at least one ``pre-production`` entry must record an accepted
    ``home-core-dev`` PASS. ``exception`` entries are accepted but surfaced
    rather than counted as passes. Duplicate entries, duplicate singular
    categories, conflicting outcomes for one category, traversal, fragments,
    control characters, and mutable branch tips fail closed.
    """
    validate_candidate_id(candidate_id)
    validate_hex64(manifest_sha256, field="manifest_sha256")
    if (
        not isinstance(evidence, list)
        or not evidence
        or any(not isinstance(item, str) or not item.strip() for item in evidence)
    ):
        raise AuthorityError(
            "validation_evidence must be a non-empty list of non-blank strings"
        )
    if len(evidence) > MAX_EVIDENCE_ENTRIES:
        raise AuthorityError("validation evidence exceeds the bounded entry count")
    categories: list[str] = []
    exceptions: list[str] = []
    pre_pass = False
    seen_entries: set[str] = set()
    seen_singular: set[str] = set()
    outcomes_by_category: dict[str, set[str]] = {}
    for entry in evidence:
        if len(entry) > MAX_EVIDENCE_ENTRY_LENGTH:
            raise AuthorityError("validation evidence entry exceeds the bounded length")
        if any(ord(char) < 32 or ord(char) == 127 for char in entry):
            raise AuthorityError(
                "validation evidence entry must not contain control characters"
            )
        if entry in seen_entries:
            raise AuthorityError("validation evidence must not contain duplicate entries")
        seen_entries.add(entry)
        category, separator, _detail = entry.partition(":")
        category = category.strip()
        if not separator or category not in ALLOWED_EVIDENCE_CATEGORIES:
            raise AuthorityError(
                "validation evidence entry must start with an allowed category "
                f"{list(ALLOWED_EVIDENCE_CATEGORIES)}; refusing free prose"
            )
        if category in SINGULAR_EVIDENCE_CATEGORIES:
            if category in seen_singular:
                raise AuthorityError(
                    f"validation evidence category must appear at most once: {category}"
                )
            seen_singular.add(category)
        if candidate_id not in entry:
            raise AuthorityError(
                f"validation evidence entry does not bind candidate_id: {category}"
            )
        if manifest_sha256 not in entry:
            raise AuthorityError(
                f"validation evidence entry does not bind manifest_sha256: {category}"
            )
        if ".." in entry:
            raise AuthorityError(
                "validation evidence entry must not contain traversal sequences"
            )
        if "#" in entry:
            raise AuthorityError(
                "validation evidence entry must not contain fragments"
            )
        for ref_token in _REF_TOKEN_RE.findall(entry):
            if ref_token not in ALLOWED_CARRIER_REFS:
                raise AuthorityError(
                    "validation evidence entry uses a mutable or ungoverned "
                    f"reference: {category}"
                )
        if not _IMMUTABLE_REF_RE.search(entry):
            raise AuthorityError(
                "validation evidence entry does not identify an immutable or "
                f"repository-controlled reference: {category}"
            )
        result = _RESULT_RE.search(entry)
        if result is None:
            raise AuthorityError(
                "validation evidence entry must state PASS, FAIL, EXCEPTION, "
                f"UNVALIDATED, or SKIPPED explicitly: {category}"
            )
        categories.append(category)
        token = result.group(1)
        outcomes_by_category.setdefault(category, set()).add(token)
        if category == "exception":
            if token not in ("EXCEPTION", "UNVALIDATED", "SKIPPED", "FAIL"):
                raise AuthorityError(
                    "exception evidence must not claim PASS without qualification"
                )
            exceptions.append(entry)
            continue
        if token in ("EXCEPTION", "UNVALIDATED", "SKIPPED", "FAIL"):
            exceptions.append(entry)
            continue
        if category == "pre-production" and "home-core-dev" in entry and token == "PASS":
            pre_pass = True
    for category, outcomes in outcomes_by_category.items():
        if category != "exception" and "PASS" in outcomes and len(outcomes) > 1:
            raise AuthorityError(
                "validation evidence category has conflicting outcomes: "
                f"{category}"
            )
    missing = [name for name in REQUIRED_EVIDENCE_CATEGORIES if name not in categories]
    if missing:
        raise AuthorityError(
            f"validation evidence is missing required baseline categories: {missing}"
        )
    if not pre_pass:
        raise AuthorityError(
            "validation evidence does not identify the accepted pre-production "
            "result (a pre-production PASS bound to home-core-dev)"
        )
    return EvidenceAssessment(
        categories=tuple(categories),
        exceptions=tuple(exceptions),
        pre_production_pass=pre_pass,
    )


# --- Semantic carrier binding ----------------------------------------------------

@dataclass(frozen=True)
class CarrierBinding:
    carrier_commit: str
    candidate_id: str
    manifest_sha256: str


def _carrier_tip(repo: Path, *, carrier_ref: str) -> str:
    ref = _validate_carrier_ref(carrier_ref)
    completed = _checked_git(repo, "rev-parse", "--verify", ref)
    if completed.returncode != 0:
        raise AuthorityError(
            "release-candidates ref is unavailable to the local tool; "
            "explicit main-commit provenance cannot be established"
        )
    tip = completed.stdout.decode("utf-8", errors="replace").strip()
    try:
        return _validate_commit_sha(tip, field="carrier tip")
    except AuthorityError as exc:
        raise AuthorityError("carrier ref does not resolve to a commit") from exc


def _require_commit_exists(repo: Path, commit: str) -> None:
    completed = _checked_git(repo, "cat-file", "-e", commit)
    if completed.returncode != 0:
        raise AuthorityError("carrier commit does not exist in the local repository")


def _require_carrier_ancestry(repo: Path, *, carrier_commit: str, tip: str) -> None:
    if carrier_commit == tip:
        return
    completed = _checked_git(repo, "merge-base", "--is-ancestor", carrier_commit, tip)
    if completed.returncode != 0:
        raise AuthorityError(
            "carrier commit is not part of the governed release-candidates history"
        )


def _bundle_files_at_commit(repo: Path, *, carrier_commit: str, candidate_id: str) -> None:
    prefix = f"{CARRIER_DIR_PREFIX}{candidate_id}/"
    listing = _checked_git(repo, "ls-tree", "-r", "--name-only", carrier_commit, "--", prefix)
    if listing.returncode != 0:
        raise AuthorityError("cannot inspect the carrier commit contents")
    names = [
        line
        for line in listing.stdout.decode("utf-8", errors="replace").splitlines()
        if line
    ]
    if not names:
        raise AuthorityError("candidate is absent at the recorded carrier commit")
    relatives = []
    for name in names:
        if not name.startswith(prefix):
            raise AuthorityError("carrier commit contains content outside the candidate")
        relatives.append(name[len(prefix):])
    if set(relatives) != set(GOVERNED_BUNDLE_FILES):
        raise AuthorityError(
            "candidate at the carrier commit does not contain exactly the "
            "closed governed Candidate Bundle inventory"
        )
    modes = _checked_git(repo, "ls-tree", "-r", carrier_commit, "--", prefix)
    if modes.returncode != 0:
        raise AuthorityError("cannot inspect carrier file modes at the commit")
    for line in modes.stdout.decode("utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        mode = line.split(None, 3)[0]
        if mode != "100644":
            raise AuthorityError(
                "candidate at the carrier commit must use regular files only; "
                "symlinks can never be production authority"
            )


def _materialize_candidate(repo: Path, *, carrier_commit: str, candidate_id: str) -> Path:
    prefix = f"{CARRIER_DIR_PREFIX}{candidate_id}"
    archive = _checked_git(repo, "archive", "--format=tar", carrier_commit, "--", prefix)
    if archive.returncode != 0:
        raise AuthorityError("cannot materialize the candidate at the carrier commit")
    scratch = Path(tempfile.mkdtemp(prefix="authority-carrier-"))
    try:
        with tarfile.open(fileobj=io.BytesIO(archive.stdout), mode="r:") as tar:
            tar.extractall(scratch, filter="data")
    except (tarfile.TarError, OSError) as exc:
        raise AuthorityError(f"carrier archive failed closed: {exc}") from exc
    bundle = scratch / prefix
    if not bundle.is_dir():
        raise AuthorityError("candidate directory missing after materialization")
    return bundle


def _verify_presented_bundle_exact(presented_bundle: Path, bundle: Path) -> None:
    """Require the presented bundle to match the governed inventory exactly.

    The complete presented representation must be exactly the closed governed
    inventory: no extra files, no missing files, no symlinks, no unexpected
    directories, and no non-regular entries. Every governed file is then
    compared byte-for-byte with the carrier materialization.
    """
    if presented_bundle.is_symlink() or not presented_bundle.is_dir():
        raise AuthorityError("presented bundle must be a directory")
    found: list[str] = []
    for entry in sorted(presented_bundle.rglob("*")):
        try:
            relative = entry.relative_to(presented_bundle).as_posix()
        except ValueError as exc:
            raise AuthorityError("presented bundle entry is outside the bundle") from exc
        if entry.is_symlink():
            raise AuthorityError(
                f"presented bundle must not contain symlinks: {relative}"
            )
        if entry.is_dir():
            if relative not in ("runtime-support",):
                raise AuthorityError(
                    f"presented bundle contains an unexpected directory: {relative}"
                )
            continue
        if not entry.is_file():
            raise AuthorityError(
                f"presented bundle contains a non-regular entry: {relative}"
            )
        found.append(relative)
    if set(found) != set(GOVERNED_BUNDLE_FILES):
        raise AuthorityError(
            "presented bundle must contain exactly the governed Candidate "
            "Bundle inventory"
        )
    for relative in GOVERNED_BUNDLE_FILES:
        try:
            expected = (bundle / relative).read_bytes()
            actual = (presented_bundle / relative).read_bytes()
        except OSError as exc:
            raise AuthorityError(
                f"presented bundle is not readable: {relative}"
            ) from exc
        if actual != expected:
            raise AuthorityError(
                f"presented bundle differs from the carrier commit: {relative}"
            )


def verify_carrier_binding(
    repo: Path,
    *,
    carrier_commit: str,
    candidate_id: str,
    manifest_sha256: str,
    source_commit: str,
    carrier_ref: str,
    presented_bundle: Path | None = None,
) -> CarrierBinding:
    """Prove semantic carrier binding under current admission semantics.

    Checks: the recorded commit exists; it is part of the governed
    release-candidates history reachable from the explicit ref; the exact
    candidate directory exists there with the closed governed inventory of
    regular files; its bytes validate under the *current* admission contract
    (preservation-only historical forms are refused); its manifest recomputes
    to the accepted digest; its source commit matches the acceptance record;
    and a separately presented bundle, when supplied, contains exactly the
    governed inventory with byte-identical contents. A later tip with newer
    candidates stays valid via ancestry; a valid-looking commit outside the
    governed history, a different candidate at a valid commit, or any
    rewritten/missing/extra/symlinked or mismatched file fails closed.

    Carrier-ref stability: the exact validated ``carrier_ref`` string is
    resolved once before lineage and content validation and again after all
    carrier materialization and validation work completes, using the same
    bounded Git wrapper with return-status checks and full-SHA validation.
    The two tips must be equal or authorization fails closed with no retry;
    ancestry, tree inspection, extraction, current-admission checks, manifest
    checks, source binding, and presented-bundle comparison all use immutable
    commit IDs. A stable ref and a tip that already contains later candidates
    before the operation still pass. This is a local two-observation guard
    only; it does not prove remote freshness or GitHub branch protection.
    """
    commit = _validate_commit_sha(carrier_commit, field="carrier_commit")
    validated_id = validate_candidate_id(candidate_id)
    validate_hex64(manifest_sha256, field="manifest_sha256")
    _validate_commit_sha(source_commit, field="source_commit")
    tip = _carrier_tip(repo, carrier_ref=carrier_ref)
    _require_commit_exists(repo, commit)
    _require_carrier_ancestry(repo, carrier_commit=commit, tip=tip)
    _bundle_files_at_commit(repo, carrier_commit=commit, candidate_id=validated_id)
    bundle = _materialize_candidate(repo, carrier_commit=commit, candidate_id=validated_id)
    try:
        try:
            verified = verify_bundle_for_current_admission(bundle)
        except (BundleError, ManifestError, ReleaseComposeError) as exc:
            raise AuthorityError(
                "candidate at the carrier commit is not currently admissible "
                f"(preservation is not acceptance): {exc}"
            ) from exc
        if verified.candidate_id != validated_id:
            raise AuthorityError("carrier candidate_id differs from the acceptance record")
        if verified.manifest_sha256 != manifest_sha256:
            raise AuthorityError(
                "carrier manifest digest differs from the acceptance record"
            )
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        if manifest["source"]["commit"] != source_commit:
            raise AuthorityError("carrier source commit differs from the acceptance record")
        if presented_bundle is not None:
            _verify_presented_bundle_exact(presented_bundle, bundle)
    finally:
        # Best-effort cleanup of the immutable materialization; the verified
        # bytes were already hashed before removal.
        import shutil

        shutil.rmtree(bundle.parents[1], ignore_errors=True)
    second_tip = _carrier_tip(repo, carrier_ref=carrier_ref)
    if second_tip != tip:
        raise AuthorityError(
            "carrier ref moved during authorization; failing closed"
        )
    return CarrierBinding(
        carrier_commit=commit, candidate_id=validated_id, manifest_sha256=manifest_sha256
    )


# --- AMD64 production identity plan -----------------------------------------------

EXPECTED_AMD64_COMPONENTS = (
    "orchestrator",
    "worker",
    "research_agent",
    "analysis_agent",
    "redis",
)


def expected_amd64_identities(manifest: Mapping[str, Any]) -> dict[str, str]:
    """Derive the exact expected AMD64 child digests from the exact manifest.

    Both Research Agent runtime containers (``research-agent`` and
    ``research-agent-2``) verify against the one accepted Research Agent image
    identity; no second identity is introduced.
    """
    validated = validate_manifest(manifest)
    identities = {
        name: validated["images"][name]["linux_amd64_digest"] for name in APP_IMAGE_NAMES
    }
    identities["redis"] = validated["redis"]["linux_amd64_digest"]
    if set(identities) != set(EXPECTED_AMD64_COMPONENTS):
        raise AuthorityError("AMD64 identity plan must cover exactly the governed set")
    return identities


# --- Read-only authorization ----------------------------------------------------------

@dataclass(frozen=True)
class AuthorizationResult:
    candidate_id: str
    manifest_sha256: str
    main_commit: str
    carrier_commit: str
    acceptance_valid: bool
    carrier_binding_valid: bool
    amd64_identities: dict[str, str]
    rollback_safe_claim: bool
    maintenance_state: str
    mutation_permitted: bool
    eligible_for_later_preflight: bool
    production_promotion_executed: bool
    production_promotion_authorized: bool
    exceptions: tuple[str, ...]
    prerequisites: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "candidate_id": self.candidate_id,
            "manifest_sha256": self.manifest_sha256,
            "main_commit": self.main_commit,
            "carrier_commit": self.carrier_commit,
            "acceptance_valid": self.acceptance_valid,
            "carrier_binding_valid": self.carrier_binding_valid,
            "amd64_identities": dict(self.amd64_identities),
            "rollback_safe_claim": self.rollback_safe_claim,
            "maintenance_state": self.maintenance_state,
            "mutation_permitted": self.mutation_permitted,
            "eligible_for_later_preflight": self.eligible_for_later_preflight,
            "production_promotion_executed": False,
            "production_promotion_authorized": False,
            "exceptions": list(self.exceptions),
            "prerequisites": dict(self.prerequisites),
        }


def authorize_production_candidate(
    repo: Path,
    *,
    main_commit: str,
    candidate_id: str,
    manifest_sha256: str,
    carrier_ref: str,
    maintenance_state: str = "normal",
    existing_lock: Mapping[str, Any] | None = None,
    presented_bundle: Path | None = None,
    require_clean_tree: bool = True,
) -> AuthorizationResult:
    """Read-only authorization check with explicit identities (no inference).

    Requires explicit ``main_commit``, ``candidate_id``, ``manifest_sha256``,
    and ``carrier_ref``. Never supports "latest", implicit candidate
    selection, mutable tags, or branch tip as authority. Validates the
    canonical acceptance record at the explicit commit, exact carrier history
    and contents, bundle integrity, canonical digest, release Compose
    contract, expected AMD64 identities, rollback metadata presence, and the
    mandatory prerequisites. Performs no pulls, no container operations, no
    ref or worktree mutation, no credential acquisition, and no host
    operation. Never creates the acceptance record and never makes the
    production decision for Tom: ``production_promotion_authorized`` is always
    False at Checkpoint 2.

    Local inspection proves exact commit identity, the tracked canonical
    path, record bytes at that commit, and local object relationships. It
    does not prove current GitHub branch protection, ruleset configuration,
    or reachability from protected origin/main. GitHub branch-protection
    confirmation remains a later human/repository-governance prerequisite
    before production promotion; no network branch-protection check is
    performed here. Authority inputs stay commit-derived; ``--allow-dirty-
    worktree`` never converts worktree observations into candidate-bound
    evidence, and worktree-derived supply findings are advisory only.

    Carrier-ref stability: the exact validated ``carrier_ref`` string is
    resolved once before lineage and content validation and again after all
    carrier materialization and validation work completes, using the same
    bounded Git wrapper. The two tips must match or authorization fails
    closed with no retry and no partial success result. This local
    two-observation guard does not prove remote freshness.
    """
    validated_id = validate_candidate_id(candidate_id)
    commit = _validate_commit_sha(main_commit, field="main_commit")
    validate_hex64(manifest_sha256, field="manifest_sha256")
    _validate_carrier_ref(carrier_ref)
    initial_tip = _carrier_tip(repo, carrier_ref=carrier_ref)
    validate_maintenance_state(maintenance_state)
    if require_clean_tree:
        require_clean_worktree(repo)
    record, _raw = load_canonical_acceptance(
        repo, main_commit=commit, candidate_id=validated_id
    )
    try:
        # Bind the record to a manifest materialized from the carrier commit.
        # The manifest itself is proven inside verify_carrier_binding; here we
        # first check the record shape against the expected identities.
        if record.get("candidate_id") != validated_id:
            raise AuthorityError("acceptance candidate_id differs from the request")
        if record.get("manifest_sha256") != manifest_sha256:
            raise AuthorityError("acceptance manifest_sha256 differs from the request")
        if record.get("status") != "accepted":
            raise AuthorityError("acceptance record status is not 'accepted'")
    except AcceptanceError as exc:
        raise AuthorityError(f"acceptance record invalid: {exc}") from exc
    binding = verify_carrier_binding(
        repo,
        carrier_commit=str(record.get("carrier_commit")),
        candidate_id=validated_id,
        manifest_sha256=manifest_sha256,
        source_commit=str(record.get("source_commit")),
        carrier_ref=carrier_ref,
        presented_bundle=presented_bundle,
    )
    # Re-materialize the governed bundle once to derive the AMD64 plan and
    # prove Compose/manifest agreement under the current admission contract.
    bundle = _materialize_candidate(
        repo, carrier_commit=binding.carrier_commit, candidate_id=validated_id
    )
    try:
        try:
            verify_bundle_for_current_admission(bundle)
        except (BundleError, ManifestError, ReleaseComposeError) as exc:
            raise AuthorityError(f"bundle failed current admission: {exc}") from exc
        manifest = load_manifest_file(bundle / "candidate-manifest.json")
        try:
            accepted = validate_acceptance(record, manifest=manifest)
        except AcceptanceError as exc:
            raise AuthorityError(f"acceptance binding failed: {exc}") from exc
        if accepted.manifest_sha256 != manifest_sha256:
            raise AuthorityError("manifest digest mismatch against the acceptance record")
        evidence = validate_evidence_convention(
            list(accepted.validation_evidence),
            candidate_id=validated_id,
            manifest_sha256=manifest_sha256,
        )
        amd64 = expected_amd64_identities(manifest)
    finally:
        import shutil

        shutil.rmtree(bundle.parents[1], ignore_errors=True)
    try:
        rollback = assess_rollback_containment(manifest)
    except GuardError as exc:
        raise AuthorityError(str(exc)) from exc
    supply = assess_supply_chain(
        repo_root=_REPO_ROOT,
        bundle_integrity_ok=True,
        native_platform_ok=False,
    )
    questions = open_questions()
    try:
        lock_assessment = classify_lock(
            existing_lock,
            requested_candidate_id=validated_id,
            requested_manifest_sha256=manifest_sha256,
        )
    except GuardError as exc:
        raise AuthorityError(str(exc)) from exc
    mutation_ok = maintenance_permits_mutation(maintenance_state)
    prerequisites: dict[str, Any] = {
        "maintenance_state": maintenance_state,
        "mutation_permitted_by_maintenance": mutation_ok,
        "deployment_lock": {
            "state": lock_assessment.state,
            "reason": lock_assessment.reason,
        },
        "rollback_contained": rollback.contained,
        "rollback_detail": rollback.reason,
        "rollback_required_evidence": list(rollback.required_evidence),
        "supply_chain": {
            "satisfied": dict(supply.satisfied),
            "blocks_mutation": supply.blocks_mutation,
            "repair_requires_new_candidate": supply.repair_requires_new_candidate,
            "detail": supply.detail,
        },
        "q2": questions["q2"],
        "q3": questions["q3"],
    }
    # Checkpoint 2 never authorizes promotion; eligibility for a later
    # preflight means the immutable bindings held while every future mutation
    # prerequisite stays explicitly unresolved. Rollback containment,
    # supply-chain, maintenance, and Q2/Q3 remain mandatory unresolved items:
    # they are reported, not satisfied, and mutation stays refused.
    final_tip = _carrier_tip(repo, carrier_ref=carrier_ref)
    if final_tip != initial_tip:
        raise AuthorityError(
            "carrier ref moved during authorization; failing closed"
        )
    eligible_for_preflight = lock_assessment.state in ("free", "completed-identical")
    return AuthorizationResult(
        candidate_id=validated_id,
        manifest_sha256=manifest_sha256,
        main_commit=commit,
        carrier_commit=binding.carrier_commit,
        acceptance_valid=True,
        carrier_binding_valid=True,
        amd64_identities=amd64,
        rollback_safe_claim=rollback.rollback_safe_claim,
        maintenance_state=maintenance_state,
        mutation_permitted=False,
        eligible_for_later_preflight=eligible_for_preflight,
        production_promotion_executed=False,
        production_promotion_authorized=False,
        exceptions=evidence.exceptions,
        prerequisites=prerequisites,
    )


# --- CLI -------------------------------------------------------------------------------

_REDACTED_HINTS = (
    "token",
    "secret",
    "password",
    "credential",
    "pepper",
    "private-key",
    "api_key",
    "api-key",
    "authorization",
    "bearer",
)


def _sanitized_error(message: str) -> str:
    lowered = message.lower()
    for hint in _REDACTED_HINTS:
        if hint in lowered:
            return "authorization failed closed (detail withheld to avoid secret disclosure)"
    if len(message) > 500:
        return message[:500] + "…"
    return message


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="candidate-authority",
        description="ADR-0016 Checkpoint 2 read-only production-authority checks",
    )
    sub = parser.add_subparsers(dest="command", required=True)
    auth = sub.add_parser("authorize", help="read-only authorization check")
    auth.add_argument("--repo", default=".")
    auth.add_argument("--main-commit", required=True)
    auth.add_argument("--candidate-id", required=True)
    auth.add_argument("--manifest-sha256", required=True)
    auth.add_argument("--carrier-ref", required=True)
    auth.add_argument("--maintenance-state", default="normal")
    auth.add_argument("--lock-file", default=None)
    auth.add_argument("--bundle-dir", default=None)
    auth.add_argument("--allow-dirty-worktree", action="store_true")
    auth.add_argument("--output", default=None)
    mutation = sub.add_parser(
        "request-mutation", help="inert future mutation boundary (always refuses)"
    )
    mutation.add_argument("--candidate-id", required=True)
    mutation.add_argument("--manifest-sha256", required=True)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "authorize":
            lock: Mapping[str, Any] | None = None
            if args.lock_file is not None:
                try:
                    lock = json.loads(Path(args.lock_file).read_text(encoding="utf-8"))
                except (OSError, json.JSONDecodeError) as exc:
                    raise AuthorityError(f"cannot read lock file: {exc}") from exc
            result = authorize_production_candidate(
                Path(args.repo),
                main_commit=args.main_commit,
                candidate_id=args.candidate_id,
                manifest_sha256=args.manifest_sha256,
                carrier_ref=args.carrier_ref,
                maintenance_state=args.maintenance_state,
                existing_lock=lock,
                presented_bundle=Path(args.bundle_dir) if args.bundle_dir else None,
                require_clean_tree=not args.allow_dirty_worktree,
            )
            document = result.as_dict()
            text = json.dumps(document, indent=2, sort_keys=True) + "\n"
            if args.output:
                Path(args.output).write_text(text, encoding="utf-8")
            else:
                print(text, end="")
            print(
                "authorization: valid human acceptance record; "
                "candidate eligible for later production preflight: "
                f"{result.eligible_for_later_preflight}; "
                "production promotion not executed and not authorized by this command"
            )
            return 0
        if args.command == "request-mutation":
            try:
                refuse_production_mutation("production mutation")
            except GuardError as exc:
                raise AuthorityError(str(exc)) from exc
            return 1
    except (AuthorityError, AcceptanceError, ManifestError, CarrierError) as exc:
        print(f"candidate-authority: error: {_sanitized_error(str(exc))}", flush=True)
        import sys

        print(
            "candidate-authority: error: see sanitized message above",
            file=sys.stderr,
            flush=True,
        )
        return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
