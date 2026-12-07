"""Versioned Candidate Manifest, acceptance-record, SHA256SUMS, and carrier contracts.

ADR-0016 Increment 1: Candidate Bundle Contract and Release-Compose Validation.

This module is pure contract logic with no filesystem side effects beyond
reading explicitly supplied files. It uses only the Python standard library.

Authority model (ADR-0016 section 5 and section 9):

- The authoritative candidate identity is ``candidate_id`` **plus**
  ``manifest_sha256``. ``candidate_id`` alone never authorizes deployment.
- ``manifest_sha256`` is the SHA-256 digest of the canonical JSON encoding of
  the Candidate Manifest, computed with the ``manifest_sha256`` field itself
  excluded. The persisted ``candidate-manifest.json`` therefore never contains
  a ``manifest_sha256`` field; validators recompute the digest from the file
  content and fail closed on mismatch. This keeps the hash non-self-referential.
- Canonical JSON follows the repository convention used by
  ``scripts/generate_redis_secrets.py``: ``json.dumps`` with ``sort_keys=True``
  and compact separators, encoded as ASCII.

Intentional strictness (N4, explicitly accepted by Tom): the four
application OCI index digests must be pairwise distinct. ADR-0016 does not
require this rule; it is a fail-safe copy/paste and publication-error guard,
not a cryptographic security requirement.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

CANDIDATE_SCHEMA_VERSION = 1
ACCEPTANCE_SCHEMA_VERSION = 1

APP_IMAGE_NAMES = (
    "orchestrator",
    "worker",
    "research_agent",
    "analysis_agent",
)

REQUIRED_PLATFORMS = (
    "linux/amd64",
    "linux/arm64",
)

RUNTIME_SUPPORT_DIR = "runtime-support"
RUNTIME_SUPPORT_BASENAMES = (
    "redis-acl-entrypoint.sh",
    "redis-healthcheck.sh",
    "redis-mountinfo.sh",
    "users.acl.template",
)
RUNTIME_SUPPORT_FILES = tuple(
    f"{RUNTIME_SUPPORT_DIR}/{name}" for name in RUNTIME_SUPPORT_BASENAMES
)
SCHEMA_V1_SUPPORT_INVENTORY_NOTE = (
    "Candidate Bundle schema v1 has a closed runtime-support inventory: exactly "
    "redis-acl-entrypoint.sh, redis-healthcheck.sh, redis-mountinfo.sh, "
    "users.acl.template"
)
ACL_TEMPLATE_BUNDLE_PATH = f"{RUNTIME_SUPPORT_DIR}/users.acl.template"

MANIFEST_FILE_NAME = "candidate-manifest.json"
RELEASE_COMPOSE_FILE_NAME = "compose.release.yaml"
SHA256SUMS_FILE_NAME = "SHA256SUMS"

GOVERNED_BUNDLE_FILES = (
    MANIFEST_FILE_NAME,
    RELEASE_COMPOSE_FILE_NAME,
    SHA256SUMS_FILE_NAME,
    *RUNTIME_SUPPORT_FILES,
)

CARRIER_ROOT = "candidates"

_DIGEST_RE = re.compile(r"sha256:[0-9a-f]{64}\Z")
_HEX64_RE = re.compile(r"[0-9a-f]{64}\Z")
_COMMIT_SHA_RE = re.compile(r"[0-9a-f]{40}\Z")
_CANDIDATE_ID_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,126}[A-Za-z0-9])?\Z")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_NON_BLANK_RE = re.compile(r"\S")

_MANIFEST_TOP_LEVEL_KEYS = frozenset(
    {
        "schema_version",
        "candidate_id",
        "source",
        "images",
        "redis",
        "release_compose_sha256",
        "files",
        "rollback",
    }
)
_SOURCE_KEYS = frozenset({"commit", "workflow_run", "workflow_commit"})
_APP_IMAGE_KEYS = frozenset(
    {"repository", "tag", "index_digest", "linux_amd64_digest", "linux_arm64_digest"}
)
_APP_IMAGE_REQUIRED_KEYS = frozenset(
    {"repository", "index_digest", "linux_amd64_digest", "linux_arm64_digest"}
)
_REDIS_KEYS = frozenset(
    {
        "repository",
        "tag",
        "version",
        "index_digest",
        "linux_amd64_digest",
        "linux_arm64_digest",
    }
)
_ROLLBACK_KEYS = frozenset(
    {
        "redis_state_rollback_safe",
        "redis_version",
        "redis_index_digest",
        "redis_linux_amd64_digest",
        "redis_linux_arm64_digest",
        "redis_acl_template_sha256",
        "secret_contract_version",
        "reason",
        "procedure",
        "restore_rehearsal",
        "compatibility_statement",
    }
)
_ACCEPTANCE_KEYS = frozenset(
    {
        "schema_version",
        "candidate_id",
        "manifest_sha256",
        "carrier_commit",
        "source_commit",
        "validation_evidence",
        "accepted_by",
        "accepted_at",
        "status",
    }
)


class ManifestError(ValueError):
    """A Candidate Manifest failed contract validation."""


class AcceptanceError(ValueError):
    """An acceptance record failed contract validation."""


class Sha256SumsError(ValueError):
    """A SHA256SUMS document failed contract validation."""


class CarrierError(ValueError):
    """A release-candidates carrier path or update failed contract validation."""


def validate_digest(value: object, *, field: str) -> str:
    """Validate an authoritative OCI digest (``sha256:`` + 64 lowercase hex)."""
    if not isinstance(value, str) or not _DIGEST_RE.fullmatch(value):
        raise ManifestError(
            f"{field} must be a lowercase sha256 digest "
            "(sha256 followed by exactly 64 hexadecimal characters)"
        )
    return value


def validate_hex64(value: object, *, field: str) -> str:
    """Validate a bare lowercase SHA-256 hex digest."""
    if not isinstance(value, str) or not _HEX64_RE.fullmatch(value):
        raise ManifestError(f"{field} must be exactly 64 lowercase hexadecimal characters")
    return value


def validate_commit_sha(value: object, *, field: str) -> str:
    """Validate a full 40-character lowercase Git commit SHA."""
    if not isinstance(value, str) or not _COMMIT_SHA_RE.fullmatch(value):
        raise ManifestError(
            f"{field} must be a full 40-character lowercase Git commit SHA"
        )
    return value


def validate_candidate_id(value: object) -> str:
    """Validate a candidate_id as a safe, traversal-free directory name."""
    if not isinstance(value, str) or not _CANDIDATE_ID_RE.fullmatch(value):
        raise ManifestError(
            "candidate_id must be 1-128 characters of letters, digits, '.', '_' "
            "or '-', starting and ending with a letter or digit"
        )
    if ".." in value:
        raise ManifestError("candidate_id must not contain '..'")
    return value


def validate_repository(value: object, *, field: str) -> str:
    """Validate an image repository (never a tag or digest; those are separate)."""
    if not isinstance(value, str) or not value or len(value) > 256:
        raise ManifestError(f"{field} must be a non-empty repository reference")
    if _NON_BLANK_RE.search(value) is None or re.search(r"\s", value):
        raise ManifestError(f"{field} must not contain whitespace")
    if "@" in value:
        raise ManifestError(f"{field} must be a repository, not a digest reference")
    if "/" in value:
        _, _, remainder = value.partition("/")
        if ":" in remainder:
            raise ManifestError(f"{field} must be a repository, not a tag reference")
    elif ":" in value:
        raise ManifestError(f"{field} must be a repository, not a tag reference")
    return value


def validate_tag(value: object, *, field: str) -> str:
    """Validate human-readable tag metadata (navigation only, never authority)."""
    if not isinstance(value, str) or not value or len(value) > 128:
        raise ManifestError(f"{field} must be a non-empty tag string")
    if re.search(r"\s", value) or "@" in value:
        raise ManifestError(f"{field} must be a plain tag without whitespace or digests")
    return value


def _require_keys(
    mapping: Mapping[str, Any], *, allowed: frozenset[str], kind: str
) -> dict[str, Any]:
    if not isinstance(mapping, Mapping):
        raise ManifestError(f"{kind} must be a JSON object")
    unknown = set(mapping) - set(allowed)
    if unknown:
        raise ManifestError(f"{kind} has unexpected fields: {sorted(unknown)}")
    return dict(mapping)


def _validate_app_image(name: str, image: Any) -> dict[str, Any]:
    record = _require_keys(image, allowed=_APP_IMAGE_KEYS, kind=f"images.{name}")
    missing = _APP_IMAGE_REQUIRED_KEYS - set(record)
    if missing:
        raise ManifestError(f"images.{name} is missing required fields: {sorted(missing)}")
    validate_repository(record["repository"], field=f"images.{name}.repository")
    if "tag" in record and record["tag"] is not None:
        validate_tag(record["tag"], field=f"images.{name}.tag")
    validate_digest(record["index_digest"], field=f"images.{name}.index_digest")
    validate_digest(record["linux_amd64_digest"], field=f"images.{name}.linux_amd64_digest")
    validate_digest(record["linux_arm64_digest"], field=f"images.{name}.linux_arm64_digest")
    return record


def _validate_redis(redis: Any) -> dict[str, Any]:
    record = _require_keys(redis, allowed=_REDIS_KEYS, kind="redis")
    missing = _REDIS_KEYS - set(record)
    if missing:
        raise ManifestError(f"redis is missing required fields: {sorted(missing)}")
    validate_repository(record["repository"], field="redis.repository")
    validate_tag(record["tag"], field="redis.tag")
    version = record["version"]
    if not isinstance(version, str) or not version or len(version) > 64:
        raise ManifestError("redis.version must be a non-empty version string")
    if re.search(r"\s", version):
        raise ManifestError("redis.version must not contain whitespace")
    validate_digest(record["index_digest"], field="redis.index_digest")
    validate_digest(record["linux_amd64_digest"], field="redis.linux_amd64_digest")
    validate_digest(record["linux_arm64_digest"], field="redis.linux_arm64_digest")
    return record


def _validate_files(files: Any) -> dict[str, str]:
    if not isinstance(files, Mapping):
        raise ManifestError("files must be a JSON object of relative path to SHA-256")
    if set(files) != set(RUNTIME_SUPPORT_FILES):
        raise ManifestError(
            "files must reference exactly the governed runtime-support files: "
            f"{sorted(set(files) ^ set(RUNTIME_SUPPORT_FILES))} differ. "
            f"{SCHEMA_V1_SUPPORT_INVENTORY_NOTE}"
        )
    validated: dict[str, str] = {}
    for path, digest in files.items():
        _validate_bundle_relative_path(path, field="files")
        validated[path] = validate_hex64(digest, field=f"files[{path}]")
    return validated


def _validate_bundle_relative_path(path: object, *, field: str) -> str:
    if not isinstance(path, str) or not path:
        raise ManifestError(f"{field} must be a non-empty relative path")
    if "\\" in path or "\r" in path or "\n" in path or "\0" in path:
        raise ManifestError(f"{field} must not contain separators or control characters")
    if path.startswith("/") or re.search(r"(^|/)\.\.(/|$)", path):
        raise ManifestError(f"{field} must be bundle-relative without traversal")
    if path in (".", ".."):
        raise ManifestError(f"{field} must name a file inside the bundle")
    return path


def _validate_rollback(rollback: Any, *, redis: Mapping[str, Any]) -> dict[str, Any]:
    record = _require_keys(rollback, allowed=_ROLLBACK_KEYS, kind="rollback")
    required = {
        "redis_state_rollback_safe",
        "redis_version",
        "redis_index_digest",
        "redis_linux_amd64_digest",
        "redis_linux_arm64_digest",
        "redis_acl_template_sha256",
        "secret_contract_version",
    }
    missing = required - set(record)
    if missing:
        raise ManifestError(f"rollback is missing required fields: {sorted(missing)}")
    safe = record["redis_state_rollback_safe"]
    if not isinstance(safe, bool):
        raise ManifestError("rollback.redis_state_rollback_safe must be a boolean")
    if record["redis_version"] != redis["version"]:
        raise ManifestError("rollback.redis_version must match redis.version")
    for key in ("redis_index_digest", "redis_linux_amd64_digest", "redis_linux_arm64_digest"):
        redis_key = {
            "redis_index_digest": "index_digest",
            "redis_linux_amd64_digest": "linux_amd64_digest",
            "redis_linux_arm64_digest": "linux_arm64_digest",
        }[key]
        validate_digest(record[key], field=f"rollback.{key}")
        if record[key] != redis[redis_key]:
            raise ManifestError(f"rollback.{key} must match redis.{redis_key}")
    validate_hex64(record["redis_acl_template_sha256"], field="rollback.redis_acl_template_sha256")
    contract_version = record["secret_contract_version"]
    if not isinstance(contract_version, int) or isinstance(contract_version, bool):
        raise ManifestError("rollback.secret_contract_version must be an integer")
    if contract_version < 1:
        raise ManifestError("rollback.secret_contract_version must be at least 1")
    reason = record.get("reason")
    procedure = record.get("procedure")
    rehearsal = record.get("restore_rehearsal")
    statement = record.get("compatibility_statement")
    if safe:
        for key in ("reason", "procedure"):
            if record.get(key) is not None:
                raise ManifestError(f"rollback.{key} must be absent when rollback is safe")
        rehearsed = rehearsal is True
        stated = isinstance(statement, str) and statement.strip() != ""
        if statement is not None and not isinstance(statement, str):
            raise ManifestError("rollback.compatibility_statement must be a string")
        if not (rehearsed or stated):
            raise ManifestError(
                "rollback with redis_state_rollback_safe=true requires "
                "restore_rehearsal=true or a compatibility_statement"
            )
        if rehearsal is not None and not isinstance(rehearsal, bool):
            raise ManifestError("rollback.restore_rehearsal must be a boolean")
    else:
        if not isinstance(reason, str) or not reason.strip():
            raise ManifestError(
                "rollback with redis_state_rollback_safe=false requires a reason"
            )
        if procedure is not None and (not isinstance(procedure, str) or not procedure.strip()):
            raise ManifestError("rollback.procedure must be a non-empty string when present")
        for key in ("restore_rehearsal", "compatibility_statement"):
            if record.get(key) is not None:
                raise ManifestError(f"rollback.{key} must be absent when rollback is unsafe")
    return record


def validate_manifest(manifest: Any) -> dict[str, Any]:
    """Validate a Candidate Manifest and return it as a plain dict.

    The manifest must not contain ``manifest_sha256``: the digest is computed
    over the canonical encoding and carried externally, never self-embedded.
    """
    record = _require_keys(manifest, allowed=_MANIFEST_TOP_LEVEL_KEYS, kind="manifest")
    if "manifest_sha256" in record:
        raise ManifestError("manifest must not embed manifest_sha256 (non-self-referential)")
    missing = _MANIFEST_TOP_LEVEL_KEYS - set(record)
    if missing:
        raise ManifestError(f"manifest is missing required fields: {sorted(missing)}")
    if record["schema_version"] != CANDIDATE_SCHEMA_VERSION:
        raise ManifestError(
            f"manifest schema_version {record['schema_version']!r} is unsupported "
            f"(expected {CANDIDATE_SCHEMA_VERSION})"
        )
    validate_candidate_id(record["candidate_id"])
    source = _require_keys(record["source"], allowed=_SOURCE_KEYS, kind="source")
    if set(source) != set(_SOURCE_KEYS):
        raise ManifestError(f"source is missing fields: {sorted(set(_SOURCE_KEYS) - set(source))}")
    validate_commit_sha(source["commit"], field="source.commit")
    workflow_run = source["workflow_run"]
    if (
        not isinstance(workflow_run, str)
        or not workflow_run
        or len(workflow_run) > 64
        or re.search(r"\s", workflow_run)
    ):
        raise ManifestError("source.workflow_run must be a non-empty token without whitespace")
    validate_commit_sha(source["workflow_commit"], field="source.workflow_commit")
    images = record["images"]
    if not isinstance(images, Mapping):
        raise ManifestError(
            "images must be a JSON object with exactly the four application images"
        )
    if set(images) != set(APP_IMAGE_NAMES):
        raise ManifestError(
            f"images must contain exactly {sorted(APP_IMAGE_NAMES)}: "
            f"{sorted(set(images))} differ"
        )
    validated_images = {name: _validate_app_image(name, images[name]) for name in APP_IMAGE_NAMES}
    index_digests = [validated_images[name]["index_digest"] for name in APP_IMAGE_NAMES]
    if len(set(index_digests)) != len(index_digests):
        raise ManifestError("application images must have distinct index digests")
    redis = _validate_redis(record["redis"])
    validate_hex64(record["release_compose_sha256"], field="release_compose_sha256")
    files = _validate_files(record["files"])
    rollback = _validate_rollback(record["rollback"], redis=redis)
    if record["rollback"]["redis_acl_template_sha256"] != files[ACL_TEMPLATE_BUNDLE_PATH]:
        raise ManifestError(
            "rollback.redis_acl_template_sha256 must match "
            f"files[{ACL_TEMPLATE_BUNDLE_PATH}]"
        )
    return {
        "schema_version": CANDIDATE_SCHEMA_VERSION,
        "candidate_id": record["candidate_id"],
        "source": {
            "commit": source["commit"],
            "workflow_run": workflow_run,
            "workflow_commit": source["workflow_commit"],
        },
        "images": validated_images,
        "redis": redis,
        "release_compose_sha256": record["release_compose_sha256"],
        "files": files,
        "rollback": rollback,
    }


def canonical_manifest_bytes(manifest: Mapping[str, Any]) -> bytes:
    """Encode a manifest in its canonical form for ``manifest_sha256``."""
    return json.dumps(
        dict(manifest), sort_keys=True, separators=(",", ":"), ensure_ascii=True
    ).encode("ascii")


def compute_manifest_sha256(manifest: Mapping[str, Any]) -> str:
    """Compute the authoritative candidate digest over the canonical encoding."""
    validated = validate_manifest(manifest)
    return hashlib.sha256(canonical_manifest_bytes(validated)).hexdigest()


def load_manifest_file(path: Path) -> dict[str, Any]:
    """Load and validate a persisted ``candidate-manifest.json`` file."""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ManifestError(f"cannot read Candidate Manifest {path}: {exc}") from exc
    return validate_manifest(raw)


def verify_manifest_digest(manifest: Mapping[str, Any], *, expected_sha256: str) -> str:
    """Recompute ``manifest_sha256`` and fail closed on mismatch."""
    validate_hex64(expected_sha256, field="expected manifest_sha256")
    validated = validate_manifest(manifest)
    actual = hashlib.sha256(canonical_manifest_bytes(validated)).hexdigest()
    if actual != expected_sha256:
        raise ManifestError("manifest_sha256 mismatch: presented bundle is not the accepted one")
    return actual


@dataclass(frozen=True)
class AcceptanceRecord:
    """A validated human acceptance record bound to one exact candidate."""

    candidate_id: str
    manifest_sha256: str
    carrier_commit: str
    source_commit: str
    validation_evidence: tuple[str, ...]
    accepted_by: str
    accepted_at: str


def validate_acceptance(record: Any, *, manifest: Mapping[str, Any]) -> AcceptanceRecord:
    """Validate an acceptance record and bind it to the presented manifest.

    Automation validates the decision; it must never create Tom's decision.
    """
    if not isinstance(record, Mapping):
        raise AcceptanceError("acceptance record must be a JSON object")
    unknown = set(record) - set(_ACCEPTANCE_KEYS)
    if unknown:
        raise AcceptanceError(f"acceptance record has unexpected fields: {sorted(unknown)}")
    missing = _ACCEPTANCE_KEYS - set(record)
    if missing:
        raise AcceptanceError(f"acceptance record is missing fields: {sorted(missing)}")
    if record["schema_version"] != ACCEPTANCE_SCHEMA_VERSION:
        raise AcceptanceError(
            f"acceptance schema_version {record['schema_version']!r} is unsupported "
            f"(expected {ACCEPTANCE_SCHEMA_VERSION})"
        )
    try:
        candidate_id = validate_candidate_id(record["candidate_id"])
    except ManifestError as exc:
        raise AcceptanceError(str(exc)) from exc
    try:
        manifest_sha256 = validate_hex64(record["manifest_sha256"], field="manifest_sha256")
    except ManifestError as exc:
        raise AcceptanceError(str(exc)) from exc
    for key in ("carrier_commit", "source_commit"):
        value = record[key]
        if not isinstance(value, str) or not _COMMIT_SHA_RE.fullmatch(value):
            raise AcceptanceError(f"acceptance record {key} must be a full commit SHA")
    evidence = record["validation_evidence"]
    if (
        not isinstance(evidence, list)
        or not evidence
        or any(not isinstance(item, str) or not item.strip() for item in evidence)
    ):
        raise AcceptanceError(
            "acceptance record validation_evidence must be a non-empty list of references"
        )
    accepted_by = record["accepted_by"]
    if not isinstance(accepted_by, str) or not accepted_by.strip() or len(accepted_by) > 128:
        raise AcceptanceError("acceptance record accepted_by must name the human authority")
    accepted_at = record["accepted_at"]
    if not isinstance(accepted_at, str) or not _DATE_RE.fullmatch(accepted_at):
        raise AcceptanceError("acceptance record accepted_at must be a YYYY-MM-DD date")
    try:
        datetime.date.fromisoformat(accepted_at)
    except ValueError as exc:
        raise AcceptanceError("acceptance record accepted_at is not a calendar date") from exc
    if record["status"] != "accepted":
        raise AcceptanceError("acceptance record status must be exactly 'accepted'")
    validated_manifest = validate_manifest(manifest)
    if candidate_id != validated_manifest["candidate_id"]:
        raise AcceptanceError("acceptance record candidate_id does not match the manifest")
    actual_digest = hashlib.sha256(
        canonical_manifest_bytes(validated_manifest)
    ).hexdigest()
    if manifest_sha256 != actual_digest:
        raise AcceptanceError("acceptance record manifest_sha256 does not match the manifest")
    if record["source_commit"] != validated_manifest["source"]["commit"]:
        raise AcceptanceError("acceptance record source_commit does not match the manifest")
    return AcceptanceRecord(
        candidate_id=candidate_id,
        manifest_sha256=manifest_sha256,
        carrier_commit=record["carrier_commit"],
        source_commit=record["source_commit"],
        validation_evidence=tuple(evidence),
        accepted_by=accepted_by,
        accepted_at=accepted_at,
    )


def load_acceptance_file(path: Path) -> dict[str, Any]:
    """Load an acceptance record file without binding it to a manifest."""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise AcceptanceError(f"cannot read acceptance record {path}: {exc}") from exc
    if not isinstance(raw, Mapping):
        raise AcceptanceError("acceptance record must be a JSON object")
    return dict(raw)


def format_sha256sums(entries: Mapping[str, str]) -> str:
    """Format SHA256SUMS text deterministically (sorted paths, LF endings)."""
    for path, digest in entries.items():
        _validate_bundle_relative_path(path, field="SHA256SUMS path")
        validate_hex64(digest, field=f"SHA256SUMS[{path}]")
    lines = [f"{entries[path]}  {path}\n" for path in sorted(entries)]
    return "".join(lines)


def parse_sha256sums(text: str) -> dict[str, str]:
    """Parse and validate SHA256SUMS text, rejecting duplicates and traversal."""
    if "\r" in text:
        raise Sha256SumsError("SHA256SUMS must use LF line endings")
    if not text.endswith("\n"):
        raise Sha256SumsError("SHA256SUMS must end with a newline")
    entries: dict[str, str] = {}
    for line_number, line in enumerate(text.split("\n")[:-1], start=1):
        if not line:
            raise Sha256SumsError(f"SHA256SUMS line {line_number} is blank")
        match = re.fullmatch(r"([0-9a-f]{64})  (\S+)", line)
        if match is None:
            raise Sha256SumsError(f"SHA256SUMS line {line_number} is malformed")
        digest, path = match.groups()
        try:
            _validate_bundle_relative_path(path, field=f"SHA256SUMS line {line_number}")
        except ManifestError as exc:
            raise Sha256SumsError(str(exc)) from exc
        if path in entries:
            raise Sha256SumsError(f"SHA256SUMS has a duplicate path: {path}")
        entries[path] = digest
    return entries


def candidate_directory_name(candidate_id: str) -> str:
    """Return the carrier-relative directory for a candidate."""
    return f"{CARRIER_ROOT}/{validate_candidate_id(candidate_id)}"


def validate_candidate_directory_update(
    existing_files: Mapping[str, bytes], new_files: Mapping[str, bytes]
) -> None:
    """Enforce the append-only carrier invariant for one candidate directory.

    A new candidate directory may be created. An existing one must be left
    byte-identical: no rewritten files and no added files.
    """
    for path in new_files:
        _validate_bundle_relative_path(path, field="candidate file")
    if not existing_files:
        return
    if set(new_files) != set(existing_files):
        raise CarrierError(
            "candidate directory already exists and must not be rewritten: "
            "file inventory differs"
        )
    for path, content in new_files.items():
        if existing_files[path] != content:
            raise CarrierError(
                f"candidate directory already exists and must not be rewritten: {path} differs"
            )
