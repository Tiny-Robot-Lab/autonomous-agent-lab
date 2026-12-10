#!/usr/bin/env python3
"""ADR-0016 Increment 5 pre-production same-candidate recovery tooling.

Checkpoint 2 implements the complete executable operator-side controller,
including real bounded production runners, exact command translation, and
an unprivileged, ephemeral, standard-library-only target helper streamed
over OpenSSH stdin (``python3 -I - v1.<bounded-base64url-request-token>``).
Offline tests inject fakes or mock low-level process/transport/filesystem/
network boundaries; no test executes live SSH, Docker, Cloudflare, or
remote HTTP endpoints.

Execution topology (accepted):

- Mac-side operator controller from an exact clean repository checkout.
- Remote operations use the system SSH binary with hardened options and
  an unprivileged, ephemeral, fixed-source Python helper over stdin.
- Target-local application checks execute inside the helper against
  ``http://127.0.0.1:8080`` (unauthenticated endpoints per orchestrator
  API contract).
- Public-ingress verification runs directly from the operator network.
- No tool is copied to or installed on the target host; privilege
  escalation (such as ``sudo``) is never used.
- The Candidate Bundle remains unchanged.

Public CLI: ``inspect``, ``recover``, ``verify``.

Recovery boundaries (attempt posture vs. environment posture):

- ``READ_ONLY_THIS_ATTEMPT``: the current invocation has not stopped or
  altered any service. A read-only attempt never implies the global
  environment is safe when a retained lock records prior unresolved or
  interrupted mutation evidence (``UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED``).
- ``MUTATION_STARTED`` (``MUTATION_STARTED_THIS_ATTEMPT``): begins
  immediately before the first running application service stop call is
  issued.
- ``REDIS_WRITE_ASSUMED`` (``REDIS_WRITE_ASSUMED_THIS_ATTEMPT``): begins
  immediately before replacement Redis is created or started against the
  preserved Redis volume.
- Existing ``POST_WRITE_ASSUMED`` promotion semantics are not renamed or
  repurposed here; recovery uses its own flags above.
- Any failure or unknown outcome at or after ``MUTATION_STARTED`` requires
  human review. A remote SSH disconnect may leave a Docker/Compose child
  running on the target; inspect live state before any later action.
- No automatic retry, resume, recovery, cleanup, restart, or rollback.
- ``redis_state_rollback_safe=false`` remains authoritative.
- Cross-candidate rollback is prohibited.
- Retained local locks assume one governed operator workstation and do
  not provide cross-workstation distributed exclusion.

Standard library plus in-repo authoritative contracts only.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import ipaddress
import itertools
import json
import os
import re
import selectors
import stat
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

REPO_ROOT = Path(__file__).resolve().parents[1]
if __package__ in (None, ""):
    sys.path.insert(0, str(REPO_ROOT))

_CONTRACTS_DIR = REPO_ROOT / "packages" / "contracts" / "src"
_ORCHESTRATOR_DIR = REPO_ROOT / "services" / "orchestrator" / "src"
for _contract_dir in (_CONTRACTS_DIR, _ORCHESTRATOR_DIR):
    if str(_contract_dir) not in sys.path:
        sys.path.insert(0, str(_contract_dir))

# Direct reuse of authoritative contracts (no mirrored fallbacks).
from orchestrator.domain.principal import (
    parse_master_secret,
    validate_principal_config_registry,
    verify_token,
)

from scripts.candidate_manifest import (
    ManifestError,
)
from scripts.candidate_manifest import (
    validate_candidate_id as validate_authoritative_candidate_id,
)
from scripts.candidate_manifest import (
    validate_commit_sha as validate_authoritative_commit_sha,
)
from scripts.candidate_manifest import (
    validate_digest as validate_authoritative_digest,
)
from scripts.candidate_manifest import (
    validate_hex64 as validate_authoritative_hex64,
)
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_NETWORK,
    EXPECTED_RESOLVED_REDIS_VOLUME,
    PRODUCTION_LOCK_CANONICAL_PATH,
    DockerOperation,
    GuardError,
    assess_docker_command,
)
from scripts.candidate_production_guards import (
    validate_lock_holder as validate_authoritative_holder,
)

# --- Versioned bounded defaults -------------------------------------------

SCHEMA_VERSION = 1
INSPECT_SCHEMA_VERSION = 1
RECOVER_SCHEMA_VERSION = 1
VERIFY_SCHEMA_VERSION = 1
LOCK_SCHEMA_VERSION = 1
HELPER_PROTOCOL_VERSION = "adr0016-inc5-helper-v1"

MAX_CAPTURE_BYTES = 262144
MAX_HELPER_SOURCE_BYTES = 65536
MAX_REQUEST_TOKEN_BYTES = 4096
MAX_HELPER_RESPONSE_BYTES = 262144
MAX_ENV_FILE_BYTES = 262144
MAX_HTTP_HEADERS = 64
MAX_HTTP_HEADER_BYTES = 16384
MIN_TARGET_PYTHON = (3, 11)
SSH_CONNECT_TIMEOUT_SECONDS = 10
REMOTE_PHASE_TIMEOUT_SECONDS = 120
REDIS_HEALTH_TIMEOUT_SECONDS = 120
ORCHESTRATOR_HEALTH_TIMEOUT_SECONDS = 120
AGENT_START_TIMEOUT_SECONDS = 60
HTTP_TIMEOUT_SECONDS = 20
POLL_ATTEMPTS_DEFAULT = 12
POLL_INTERVAL_SECONDS_DEFAULT = 5
LOCK_HEARTBEAT_INTERVAL_SECONDS = 300
LOCK_STALE_AFTER_SECONDS = 3600
MAX_EVIDENCE_BYTES = 1048576
MAX_LOCK_FILE_BYTES = 65536
MAX_PATH_CHARS = 4096
MAX_DETAIL_CHARS = 512
EVIDENCE_TEMP_ATTEMPTS = 10

STOP_ORDER = (
    "orchestrator",
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)
RECREATE_AGENT_SERVICES = (
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)
SIX_SERVICE_ALLOWLIST = (
    "redis",
    "orchestrator",
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)
EXPECTED_ARCHITECTURES = frozenset({"linux/amd64", "linux/arm64"})

RECOVERY_PHASES = (
    "verify-repo",
    "verify-candidate",
    "verify-bundle-contract",
    "pre-recovery-evidence",
    "validate-env",
    "validate-identities",
    "validate-inventory",
    "acquire-lock",
    "stop-applications",
    "confirm-redis-running",
    "stop-redis",
    "remove-redis-container",
    "confirm-volume-preserved",
    "recreate-redis",
    "wait-redis-health",
    "redis-support-healthcheck",
    "verify-persisted-state",
    "recreate-orchestrator",
    "wait-orchestrator-health",
    "recreate-agents",
    "wait-agent-registration",
    "verify-images",
    "verify-volume-attachment",
    "verify-persisted-collaboration",
    "functional-task",
    "verify-local-ingress",
    "verify-external-ingress",
    "verify-cloudflared-noninterference",
    "emit-recovery-evidence",
    "mark-lock-completed",
)

PHASE_INDEX = {name: idx for idx, name in enumerate(RECOVERY_PHASES)}

# Fixed reviewed target-local loopback endpoints (executed inside the
# target helper only; never called directly from the Mac). External ingress
# always uses the operator-supplied HTTPS public base URL through the
# operator-side HTTP runner.
TARGET_LOCAL_BASE_URL = "http://127.0.0.1:8080"
TARGET_HEALTH_URL = f"{TARGET_LOCAL_BASE_URL}/health"
TARGET_AGENTS_URL = f"{TARGET_LOCAL_BASE_URL}/api/agents"
TARGET_TASKS_URL = f"{TARGET_LOCAL_BASE_URL}/api/tasks"

# Fixed reviewed Redis healthcheck inside the exact Redis container.
REDIS_HEALTHCHECK_ARGV = ("/bin/sh", "/usr/local/bin/redis-healthcheck.sh")
REDIS_EXEC_HEALTHCHECK_ARGV = (
    "docker",
    "exec",
    f"{EXPECTED_COMPOSE_PROJECT}-redis-1",
    *REDIS_HEALTHCHECK_ARGV,
)

# Closed artifact type tags.
INSPECT_ARTIFACT_TYPE = "inspect"
RECOVER_ARTIFACT_TYPE = "recover"
VERIFY_ARTIFACT_TYPE = "verify"

INSPECT_ARTIFACT_KEYS = frozenset(
    {
        "artifact_type",
        "schema_version",
        "helper_protocol_version",
        "helper_source_sha256",
        "candidate_id",
        "manifest_sha256",
        "source_commit",
        "clean_worktree",
        "repository_root",
        "bundle_root",
        "deployment_root",
        "secret_root",
        "compose_file",
        "compose_project",
        "redis_volume",
        "network",
        "ssh_target",
        "expected_arch",
        "expected_images",
        "known_general_task_id",
        "known_collaboration_id",
        "known_child_ids",
        "cloudflared_expected_absent",
        "prerequisites",
        "attempt_posture",
        "environment_posture",
        "lock_caveat",
        "artifact_digest",
    }
)

RECOVER_ARTIFACT_KEYS = frozenset(
    {
        "artifact_type",
        "schema_version",
        "helper_protocol_version",
        "helper_source_sha256",
        "candidate_id",
        "manifest_sha256",
        "inspect_digest",
        "lock_path",
        "lock_id",
        "holder",
        "phase_history",
        "operations",
        "verification_facts",
        "mutation_started",
        "redis_write_assumed",
        "attempt_posture",
        "environment_posture",
        "failure_phase",
        "secondary_failures",
        "retained_evidence_path",
        "final_classification",
        "lock_completed",
        "artifact_digest",
    }
)

VERIFY_ARTIFACT_KEYS = frozenset(
    {
        "artifact_type",
        "schema_version",
        "helper_protocol_version",
        "helper_source_sha256",
        "candidate_id",
        "manifest_sha256",
        "recover_digest",
        "checks",
        "attempt_posture",
        "environment_posture",
        "lock_caveat",
        "final_disposition",
        "artifact_digest",
    }
)


class RecoveryError(ValueError):
    """A fail-closed recovery contract violation."""


class RunnerUnknownOutcomeError(RecoveryError):
    """A runner outcome whose effect window is unknown.

    Raised for timeouts, connection loss, truncated output after a
    possible effect, or any explicit unknown-outcome fake. At or after
    ``MUTATION_STARTED`` the flags are already set, so every such outcome
    requires human review.
    """


# --- Sanitization ----------------------------------------------------------

_SECRET_KEY_HINTS = (
    "token",
    "secret",
    "password",
    "passwd",
    "pepper",
    "credential",
    "private",
    "api_key",
    "apikey",
    "auth",
    "bearer",
    "tunnel",
)
_SECRET_VALUE_RE = re.compile(r"[A-Za-z0-9_\-+/=]{16,}")


def sanitize_text(value: object, *, limit: int = 2000) -> str:
    """Render a bounded, single-line, secret-scanned summary string."""
    text = value if isinstance(value, str) else repr(value)
    text = text.replace("\n", " ").replace("\r", " ")
    if len(text) > limit:
        text = text[:limit] + "...[truncated]"
    lowered = text.lower()
    if any(hint in lowered for hint in _SECRET_KEY_HINTS):
        return "[redacted: possible secret context]"
    if _SECRET_VALUE_RE.search(text) and len(text) >= 32:
        return "[redacted: possible secret value]"
    return text


def scan_for_secret_patterns(document: Mapping[str, Any]) -> None:
    """Refuse evidence publication when secret patterns are detected."""
    try:
        rendered = json.dumps(document, sort_keys=True, default=str)
    except (TypeError, ValueError) as exc:
        raise RecoveryError(f"evidence is not JSON-serializable: {exc}") from exc
    lowered = rendered.lower()
    for hint in (
        "runtime_token",
        "redis_password",
        "tunnel token",
        "authorization",
        "bearer ",
        "runtIme_credential_pepper".lower(),
        "assignment_proof_pepper",
    ):
        if hint in lowered:
            raise RecoveryError(
                "evidence contains a prohibited secret-bearing field; refusing publication"
            )


def canonical_hash(document: Mapping[str, Any]) -> str:
    """Deterministic non-self-referential SHA-256 over canonical JSON."""
    payload = {k: v for k, v in document.items() if k != "artifact_digest"}
    try:
        encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("ascii")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise RecoveryError(f"evidence is not canonical-JSON-encodable: {exc}") from exc
    if len(encoded) > MAX_EVIDENCE_BYTES:
        raise RecoveryError("evidence exceeds the accepted bounded size")
    return "sha256:" + hashlib.sha256(encoded).hexdigest()


# --- Runner protocols (injected or fake only in Checkpoint 2) -------------


@dataclass(frozen=True)
class CommandResult:
    """Bounded outcome of one runner invocation."""

    argv: tuple[str, ...]
    exit_code: int
    stdout: bytes
    stderr: bytes
    truncated: bool = False


def _bound_output(data: bytes) -> tuple[bytes, bool]:
    if len(data) > MAX_CAPTURE_BYTES:
        return data[:MAX_CAPTURE_BYTES], True
    return data, False


class LocalRunner(Protocol):
    """Local command execution (git, artifact reads)."""

    def run(
        self, argv: Sequence[str], *, timeout_seconds: int
    ) -> CommandResult: ...


class SSHRunner(Protocol):
    """Remote execution via the system SSH binary (explicit argv)."""

    def run(
        self,
        ssh_target: str,
        remote_argv: Sequence[str],
        *,
        timeout_seconds: int,
    ) -> CommandResult: ...


class DockerRunner(Protocol):
    """Remote Docker/Compose execution over SSH (structured operations)."""

    def run_compose(
        self, operation: Mapping[str, Any], *, timeout_seconds: int
    ) -> CommandResult: ...


class HTTPRunner(Protocol):
    """HTTP GET/POST returning bounded decoded JSON."""

    def get(self, url: str, *, timeout_seconds: int) -> Mapping[str, Any]: ...

    def post(
        self, url: str, payload: Mapping[str, Any], *, timeout_seconds: int
    ) -> Mapping[str, Any]: ...


class Clock(Protocol):
    """Deterministic time source for tests."""

    def now_iso(self) -> str: ...


class EvidenceWriter(Protocol):
    """Deterministic atomic evidence writer (failure-injectable)."""

    def write_json(self, path: str, document: Mapping[str, Any]) -> str: ...


class SystemClock:
    """Production clock (UTC ISO-8601, second precision)."""

    def now_iso(self) -> str:
        return datetime.now(UTC).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class FakeClock:
    """Deterministic fake clock advancing a fixed tick per call."""

    def __init__(self, start: str = "2026-01-01T00:00:00Z", *, tick_seconds: int = 1) -> None:
        _parse_lock_timestamp_text(start)
        if type(tick_seconds) is not int or tick_seconds < 0 or tick_seconds > 3600:
            raise RecoveryError("fake clock tick must be an integer in [0, 3600]")
        self._start = start
        self._tick = tick_seconds
        self._calls = 0

    def now_iso(self) -> str:
        base = datetime.strptime(self._start, "%Y-%m-%dT%H:%M:%SZ")
        from datetime import timedelta as _td

        instant = base + _td(seconds=self._tick * self._calls)
        self._calls += 1
        return instant.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_lock_timestamp_text(value: str) -> None:
    if not isinstance(value, str) or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", value
    ):
        raise RecoveryError("timestamp must use canonical YYYY-MM-DDTHH:MM:SSZ form")


def _iso_to_dt(value: str) -> datetime:
    _parse_lock_timestamp_text(value)
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


@dataclass
class FakeLocalRunner:
    """In-memory local runner keyed by exact argv tuple.

    A stored ``BaseException`` is raised instead of returning, which lets
    tests model timeouts, connection loss, and unknown outcomes.
    """

    outputs: dict[tuple[str, ...], CommandResult | BaseException] = field(default_factory=dict)
    calls: list[tuple[str, ...]] = field(default_factory=list)

    def run(self, argv: Sequence[str], *, timeout_seconds: int) -> CommandResult:
        key = tuple(argv)
        self.calls.append(key)
        if key not in self.outputs:
            raise RecoveryError(f"fake local runner has no output for {key!r}")
        stored = self.outputs[key]
        if isinstance(stored, BaseException):
            raise stored
        return stored


@dataclass
class FakeSSHRunner:
    """In-memory SSH runner keyed by (target, remote argv)."""

    outputs: dict[tuple[str, tuple[str, ...]], CommandResult | BaseException] = field(
        default_factory=dict
    )
    calls: list[tuple[str, tuple[str, ...]]] = field(default_factory=list)

    def run(
        self,
        ssh_target: str,
        remote_argv: Sequence[str],
        *,
        timeout_seconds: int,
    ) -> CommandResult:
        key = (ssh_target, tuple(remote_argv))
        self.calls.append(key)
        if key not in self.outputs:
            raise RecoveryError(f"fake SSH runner has no output for {key!r}")
        stored = self.outputs[key]
        if isinstance(stored, BaseException):
            raise stored
        return stored


@dataclass
class FakeDockerRunner:
    """In-memory Docker runner keyed by canonical operation JSON."""

    outputs: dict[str, CommandResult | BaseException] = field(default_factory=dict)
    calls: list[Mapping[str, Any]] = field(default_factory=list)

    def run_compose(
        self, operation: Mapping[str, Any], *, timeout_seconds: int
    ) -> CommandResult:
        key = json.dumps(operation, sort_keys=True)
        self.calls.append(dict(operation))
        if key not in self.outputs:
            raise RecoveryError(f"fake Docker runner has no output for {key!r}")
        stored = self.outputs[key]
        if isinstance(stored, BaseException):
            raise stored
        return stored


@dataclass
class FakeHTTPRunner:
    """In-memory HTTP runner for target and external ingress facts."""

    gets: dict[str, Mapping[str, Any] | BaseException] = field(default_factory=dict)
    posts: dict[str, Mapping[str, Any] | BaseException] = field(default_factory=dict)
    get_calls: list[str] = field(default_factory=list)
    post_calls: list[str] = field(default_factory=list)

    def get(self, url: str, *, timeout_seconds: int) -> Mapping[str, Any]:
        self.get_calls.append(url)
        if url not in self.gets:
            raise RecoveryError(f"fake HTTP runner has no GET output for {url!r}")
        stored = self.gets[url]
        if isinstance(stored, BaseException):
            raise stored
        return stored

    def post(
        self, url: str, payload: Mapping[str, Any], *, timeout_seconds: int
    ) -> Mapping[str, Any]:
        self.post_calls.append(url)
        if url not in self.posts:
            raise RecoveryError(f"fake HTTP runner has no POST output for {url!r}")
        stored = self.posts[url]
        if isinstance(stored, BaseException):
            raise stored
        return stored


@dataclass
class FakeEvidenceWriter:
    """In-memory evidence writer with failure injection."""

    fail_on: set[str] = field(default_factory=set)
    error_on: dict[str, BaseException] = field(default_factory=dict)
    written: dict[str, Mapping[str, Any]] = field(default_factory=dict)

    def write_json(self, path: str, document: Mapping[str, Any]) -> str:
        if path in self.error_on:
            raise self.error_on[path]
        if path in self.fail_on:
            raise RecoveryError(f"injected evidence-write failure for {path!r}")
        scan_for_secret_patterns(document)
        digest = canonical_hash(document)
        self.written[path] = dict(document)
        return digest


# --- Deployment .env parser (data only, never sourced) --------------------

_ENV_KEY_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_SHELL_OPERATORS = ("==", "!=", "&&", "||", "|", "&", ";", "`", "$(", "${", "<(", ">(", "<<")


def parse_dotenv_bytes(raw: bytes, *, source: str = ".env") -> dict[str, str]:
    """Parse deployment ``.env`` strictly as data.

    Rules: UTF-8 only; reject NUL bytes and undecodable content; accept LF
    and CRLF (stripping one boundary CR for CRLF only); reject lone CR
    inside logical content; accept a missing final newline; accept Unicode
    values without normalization; split assignments at the first ``=``
    only; preserve values exactly (JSON, quotes, spaces, equals signs, and
    supported special characters); reject malformed keys, duplicate
    assignments, missing ``=``, ``export`` prefixes, shell assignment
    operators, and ambiguous structure. Never sources or evaluates shell.
    """
    if b"\x00" in raw:
        raise RecoveryError(f"{source}: NUL byte rejected")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RecoveryError(f"{source}: undecodable content rejected: {exc}") from exc
    if "\x00" in text:
        raise RecoveryError(f"{source}: NUL byte rejected")
    # Lone-CR rejection: any CR not followed by LF is structural ambiguity.
    for idx, char in enumerate(text):
        if char == "\r" and (idx + 1 >= len(text) or text[idx + 1] != "\n"):
            raise RecoveryError(f"{source}: lone CR rejected at offset {idx}")
    values: dict[str, str] = {}
    for lineno, raw_line in enumerate(text.split("\n"), start=1):
        line = raw_line.removesuffix("\r")
        if raw_line.endswith("\r") and "\r" in line:
            raise RecoveryError(f"{source}:{lineno}: lone CR rejected")
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith(("export ", "export\t")):
            raise RecoveryError(f"{source}:{lineno}: export prefix rejected")
        if "=" not in line:
            raise RecoveryError(f"{source}:{lineno}: missing '=' rejected")
        key, _, value = line.partition("=")
        key = key.strip()
        if not key:
            raise RecoveryError(f"{source}:{lineno}: empty key rejected")
        if not _ENV_KEY_RE.match(key):
            raise RecoveryError(f"{source}:{lineno}: malformed key rejected")
        if any(op in key for op in (":", "+", "-", "?", "*")) or "+=" in line.split("=", 1)[0]:
            raise RecoveryError(f"{source}:{lineno}: shell assignment operator rejected")
        for op in _SHELL_OPERATORS:
            if op in key:
                raise RecoveryError(f"{source}:{lineno}: shell operator rejected")
        if key in values:
            raise RecoveryError(f"{source}:{lineno}: duplicate key {key!r} rejected")
        values[key] = value
    return values


# --- Atomic runtime credential validation (authoritative reuse) -----------

_APPROVED_PRINCIPALS = (
    "principal-worker-1",
    "principal-research-1",
    "principal-research-2",
    "principal-analysis-1",
)
_APPROVED_AGENT_BINDING = {
    "principal-worker-1": "worker-1",
    "principal-research-1": "research-agent-1",
    "principal-research-2": "research-agent-2",
    "principal-analysis-1": "analysis-agent-1",
}
_APPROVED_CAPABILITIES = {
    "principal-worker-1": {"general"},
    "principal-research-1": {"research"},
    "principal-research-2": {"research"},
    "principal-analysis-1": {"analysis"},
}
_ATOMIC_RUNTIME_KEYS = (
    "RUNTIME_CREDENTIAL_PEPPER",
    "ASSIGNMENT_PROOF_PEPPER",
    "RUNTIME_PRINCIPALS_JSON",
    "RUNTIME_TOKEN_WORKER",
    "RUNTIME_TOKEN_RESEARCH_1",
    "RUNTIME_TOKEN_RESEARCH_2",
    "RUNTIME_TOKEN_ANALYSIS_1",
)


def validate_atomic_runtime_group(env: Mapping[str, str]) -> dict[str, Any]:
    """Validate the atomic runtime credential group.

    The group is atomic: either completely present and valid, or
    completely absent where the contract permits an unprovisioned host.
    A partial group, blank required member, malformed pepper/registry,
    inactive principal, wrong capability/binding, duplicate token, digest
    mismatch, or whitespace-bearing token fails closed. Pepper parsing,
    registry validation, and digest comparison reuse the authoritative
    orchestrator principal contracts directly; this module adds only the
    deployment overlay (exact four-principal set, exact bindings and
    capabilities, token uniqueness). Returns redacted non-secret facts.
    """
    present = [k for k in _ATOMIC_RUNTIME_KEYS if k in env]
    if not present:
        return {"provisioned": False, "member_count": 0}
    if set(present) != set(_ATOMIC_RUNTIME_KEYS):
        missing = sorted(set(_ATOMIC_RUNTIME_KEYS) - set(present))
        raise RecoveryError(f"partial atomic runtime group rejected; missing {missing}")
    for key in _ATOMIC_RUNTIME_KEYS:
        val = env[key]
        if not isinstance(val, str) or not val.strip():
            raise RecoveryError(f"atomic runtime member {key} must be nonempty")
        if key != "RUNTIME_PRINCIPALS_JSON" and (
            val != val.strip() or any(ch.isspace() for ch in val)
        ):
            raise RecoveryError(f"atomic runtime member {key} must not carry whitespace")
    try:
        credential_pepper = parse_master_secret(env["RUNTIME_CREDENTIAL_PEPPER"])
        parse_master_secret(env["ASSIGNMENT_PROOF_PEPPER"])
    except (ValueError, TypeError) as exc:
        raise RecoveryError(f"atomic runtime pepper rejected: {sanitize_text(exc)}") from exc
    try:
        principals_raw = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    except (ValueError, TypeError) as exc:
        raise RecoveryError(
            f"RUNTIME_PRINCIPALS_JSON is malformed: {sanitize_text(exc)}"
        ) from exc
    try:
        validated = validate_principal_config_registry(principals_raw)
    except (ValueError, TypeError) as exc:
        raise RecoveryError(
            f"RUNTIME_PRINCIPALS_JSON failed authoritative validation: {sanitize_text(exc)}"
        ) from exc
    if set(validated) != set(_APPROVED_PRINCIPALS):
        raise RecoveryError("RUNTIME_PRINCIPALS_JSON principal IDs do not match the contract")
    tokens = [env[k] for k in _ATOMIC_RUNTIME_KEYS if k.startswith("RUNTIME_TOKEN_")]
    if len(set(tokens)) != len(tokens):
        raise RecoveryError("duplicate runtime tokens rejected")
    pepper_text = env["RUNTIME_CREDENTIAL_PEPPER"]
    token_by_principal = {
        "principal-worker-1": env["RUNTIME_TOKEN_WORKER"],
        "principal-research-1": env["RUNTIME_TOKEN_RESEARCH_1"],
        "principal-research-2": env["RUNTIME_TOKEN_RESEARCH_2"],
        "principal-analysis-1": env["RUNTIME_TOKEN_ANALYSIS_1"],
    }
    for pid in _APPROVED_PRINCIPALS:
        cfg = validated[pid]
        if cfg.get("active") is not True:
            raise RecoveryError(f"principal {pid} is inactive")
        if cfg.get("bound_agent_id") != _APPROVED_AGENT_BINDING[pid]:
            raise RecoveryError(f"principal {pid} has the wrong bound agent")
        if set(cfg.get("authorized_capabilities", ())) != _APPROVED_CAPABILITIES[pid]:
            raise RecoveryError(f"principal {pid} has the wrong capability")
        if not verify_token(
            token_by_principal[pid], pepper_text, cfg["token_digest"]
        ):
            raise RecoveryError(f"principal {pid} token digest mismatch")
    del credential_pepper
    # Only the count is recorded: member names carry the "token" hint
    # substring and must never reach published evidence.
    return {"provisioned": True, "member_count": len(_ATOMIC_RUNTIME_KEYS)}


def redact_env(env: Mapping[str, str]) -> Mapping[str, str]:
    """Return non-secret facts about an env mapping (keys only)."""
    return {key: f"<{len(val)}-chars-redacted>" for key, val in env.items()}


# --- Strict per-role field validation (CLI layer, before runners) ---------

_USER_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-]{0,31}\Z")
_HOST_LABEL_RE = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9\-]{0,61}[A-Za-z0-9])?\Z")
_TASK_ID_RE = re.compile(r"[A-Za-z0-9_.\-]{1,128}\Z")
_PROJECT_RE = re.compile(r"[a-z0-9][a-z0-9_\-]{0,63}\Z")
_DOCKER_NAME_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.\-]{0,127}\Z")
_REMOTE_TOKEN_RE = re.compile(r"[A-Za-z0-9_./:@={}\-]{1,512}\Z")
_IMAGE_REPO_RE = re.compile(r"[A-Za-z0-9_.\-/:]{1,256}\Z")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")


def _wrap_authoritative(label: str, func: Any, value: object, **kwargs: Any) -> str:
    try:
        return func(value, **kwargs)
    except (ManifestError, ValueError, TypeError) as exc:
        raise RecoveryError(f"{label} rejected: {sanitize_text(exc)}") from exc


def validate_candidate_field(value: object) -> str:
    """Candidate ID through the authoritative manifest validator."""
    return _wrap_authoritative("candidate_id", validate_authoritative_candidate_id, value)


def validate_manifest_digest_field(value: object) -> str:
    """Bare manifest SHA-256 through the authoritative hex validator."""
    return _wrap_authoritative(
        "manifest_sha256", validate_authoritative_hex64, value, field="manifest_sha256"
    )


def validate_artifact_digest_field(value: object, *, field: str) -> str:
    """Artifact digest (``sha256:`` + 64 hex) through the authoritative validator."""
    return _wrap_authoritative(field, validate_authoritative_digest, value, field=field)


def validate_commit_field(value: object) -> str:
    """Source commit through the authoritative commit-SHA validator."""
    return _wrap_authoritative(
        "expected_source_commit", validate_authoritative_commit_sha, value,
        field="expected_source_commit",
    )


def validate_ssh_user(value: object) -> str:
    """Validate the SSH username component on its own."""
    if not isinstance(value, str) or not _USER_RE.match(value):
        raise RecoveryError("SSH username must be 1-32 chars of letters, digits, '_', '.', '-'")
    if value.startswith(("-", ".")):
        raise RecoveryError("SSH username must not start with '-' or '.'")
    return value


def validate_ssh_host(value: object) -> str:
    """Validate the SSH hostname component on its own (DNS name or IPv4)."""
    if not isinstance(value, str) or not value or len(value) > 253:
        raise RecoveryError("SSH hostname must be a nonempty string of at most 253 chars")
    if _CONTROL_RE.search(value) or any(ch.isspace() for ch in value):
        raise RecoveryError("SSH hostname must not carry whitespace or control characters")
    try:
        ipaddress.IPv4Address(value)
        return value
    except ipaddress.AddressValueError:
        pass
    labels = value.split(".")
    if len(labels) > 127:
        raise RecoveryError("SSH hostname has too many labels")
    for label in labels:
        if not _HOST_LABEL_RE.match(label):
            raise RecoveryError(f"SSH hostname label {label!r} is malformed")
    if any(label.startswith("-") for label in labels):
        raise RecoveryError("SSH hostname labels must not start with '-'")
    return value


def split_ssh_target(value: object) -> tuple[str, str]:
    """Split and separately validate a bounded ``username@hostname`` target."""
    if not isinstance(value, str) or not value or len(value) > 270:
        raise RecoveryError("SSH target must be a bounded nonempty string")
    if _CONTROL_RE.search(value) or any(ch.isspace() for ch in value):
        raise RecoveryError("SSH target must not carry whitespace or control characters")
    for bad in (";", "&", "|", "`", "$", "(", ")", "<", ">", "*", "?", "~",
                "'", '"', "\\", "\n", "\r", "--"):
        if bad in value:
            raise RecoveryError(f"SSH target must not contain {bad!r}")
    if value.count("@") != 1:
        raise RecoveryError("SSH target must use exactly the username@hostname form")
    user, _, host = value.partition("@")
    if not user or not host:
        raise RecoveryError("SSH target requires a nonempty user and host")
    if user.startswith("-"):
        raise RecoveryError("SSH target user must not start with '-'")
    return validate_ssh_user(user), validate_ssh_host(host)


def validate_task_id_field(value: object, *, field: str) -> str:
    """Validate a task identifier token (known or freshly created)."""
    if not isinstance(value, str) or not _TASK_ID_RE.match(value):
        raise RecoveryError(f"{field} must be 1-128 chars of letters, digits, '_', '.', '-'")
    return value


def validate_project_name(value: object, *, field: str) -> str:
    """Validate a Compose project name (exact governed value checked elsewhere)."""
    if not isinstance(value, str) or not _PROJECT_RE.match(value):
        raise RecoveryError(f"{field} must be lowercase alphanumerics, '_', '-', 1-64 chars")
    return value


def validate_docker_name(value: object, *, field: str) -> str:
    """Validate a volume, network, service, or container name shape."""
    if not isinstance(value, str) or not _DOCKER_NAME_RE.match(value):
        raise RecoveryError(f"{field} must be 1-128 chars of letters, digits, '_', '.', '-'")
    if value.startswith(("-", ".")):
        raise RecoveryError(f"{field} must not start with '-' or '.'")
    return value


def validate_service_name(value: object) -> str:
    """Require membership in the exact six-service allowlist."""
    if not isinstance(value, str) or value not in SIX_SERVICE_ALLOWLIST:
        raise RecoveryError(f"unknown service name refused: {sanitize_text(value, limit=80)!r}")
    return value


def validate_image_map(images: object) -> dict[str, str]:
    """Require exactly the six-service immutable digest-pinned image map."""
    if not isinstance(images, Mapping):
        raise RecoveryError("expected_images must be a mapping")
    if set(images) != set(SIX_SERVICE_ALLOWLIST):
        raise RecoveryError(
            "exactly the six governed service images are required: "
            f"{sorted(SIX_SERVICE_ALLOWLIST)}"
        )
    pinned: dict[str, str] = {}
    for service in SIX_SERVICE_ALLOWLIST:
        ref = images[service]
        if not isinstance(ref, str) or not ref or len(ref) > 512:
            raise RecoveryError(f"image for {service} must be a bounded nonempty string")
        if _CONTROL_RE.search(ref) or any(ch.isspace() for ch in ref):
            raise RecoveryError(f"image for {service} must not carry whitespace")
        if ref.count("@") != 1:
            raise RecoveryError(f"image for {service} must pin exactly one digest")
        repo, _, digest = ref.partition("@")
        if not _IMAGE_REPO_RE.match(repo):
            raise RecoveryError(f"image repository for {service} is malformed")
        # Reject mutable tags: no ':' may appear after the final '/'.
        if ":" in repo.rpartition("/")[2]:
            raise RecoveryError(f"mutable tag refused for {service}; digest pinning required")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise RecoveryError(f"image for {service} must pin sha256:<64 hex>")
        pinned[service] = ref
    return pinned


def validate_public_url(value: object) -> str:
    """Require an approved absolute HTTPS URL with no credentials or fragment."""
    if not isinstance(value, str) or not value or len(value) > 2048:
        raise RecoveryError("public_base_url must be a bounded nonempty string")
    if _CONTROL_RE.search(value) or any(ch.isspace() for ch in value):
        raise RecoveryError("public_base_url must not carry whitespace or control characters")
    try:
        parts = urllib.parse.urlsplit(value)
    except ValueError as exc:
        raise RecoveryError(f"public_base_url is malformed: {sanitize_text(exc)}") from exc
    if parts.scheme != "https":
        raise RecoveryError("public_base_url must use the https scheme")
    if not parts.hostname:
        raise RecoveryError("public_base_url requires an approved host authority")
    if parts.username or parts.password or "@" in parts.netloc:
        raise RecoveryError("public_base_url must not carry credentials")
    if parts.fragment:
        raise RecoveryError("public_base_url must not carry a fragment")
    validate_ssh_host(parts.hostname)
    if parts.port is not None and not 1 <= parts.port <= 65535:
        raise RecoveryError("public_base_url port is out of range")
    return value


def validate_uid_gid_pair(uid: object, gid: object) -> tuple[int | None, int | None]:
    """Require both UID/GID (nonnegative bounded ints) or neither."""
    if (uid is None) != (gid is None):
        raise RecoveryError("expected uid and gid are required as a pair, or neither")
    if uid is None or gid is None:
        return None, None
    for label, num in (("uid", uid), ("gid", gid)):
        if type(num) is not int:
            raise RecoveryError(f"expected {label} must be an actual integer")
        if num < 0 or num > 2**32 - 1:
            raise RecoveryError(f"expected {label} is out of range")
    return uid, gid


def validate_bounded_int(name: str, value: object, lo: int, hi: int) -> int:
    """Validate a CLI timeout/limit as a bounded actual integer."""
    if type(value) is not int:
        raise RecoveryError(f"{name} must be an actual integer")
    if not lo <= value <= hi:
        raise RecoveryError(f"{name} must be an integer in [{lo}, {hi}]")
    return value


def validate_path_role(value: object, *, field: str, max_chars: int = MAX_PATH_CHARS) -> str:
    """Lexical absolute-path validation for an operator-supplied path role."""
    if not isinstance(value, str) or not value or len(value) > max_chars:
        raise RecoveryError(f"{field} must be a bounded nonempty path string")
    if "\x00" in value or _CONTROL_RE.search(value):
        raise RecoveryError(f"{field} must not carry NUL or control characters")
    if not os.path.isabs(value):
        raise RecoveryError(f"{field} must be an absolute path; inference refused")
    return value


# --- Runner knob validation (bounded actual integers) ------------------------

RUNNER_KNOB_BOUNDS = {
    "connect_timeout": (1, 60),
    "phase_timeout": (15, 240),
    "http_timeout": (1, 120),
    "poll_attempts": (1, 60),
    "poll_interval": (1, 60),
}


def derive_helper_inner_timeout(outer_timeout: int) -> int:
    """Derive the helper inner timeout strictly below the outer SSH timeout."""
    validate_bounded_int("outer ssh timeout", outer_timeout, 15, 240)
    if outer_timeout >= LOCK_HEARTBEAT_INTERVAL_SECONDS:
        raise RecoveryError("outer timeout must remain strictly below 300s heartbeat interval")
    inner = outer_timeout - 10
    if inner < 5:
        raise RecoveryError("helper inner timeout must be at least 5 seconds")
    return inner


def validate_runner_knobs(spec: Mapping[str, Any]) -> dict[str, int]:
    """Validate every timeout/limit knob and the timeout hierarchy."""
    knobs: dict[str, int] = {}
    for name, (lo, hi) in RUNNER_KNOB_BOUNDS.items():
        if name not in spec:
            raise RecoveryError(f"missing runner knob refused: {name}")
        knobs[name] = validate_bounded_int(name, spec[name], lo, hi)
    if knobs["phase_timeout"] >= LOCK_HEARTBEAT_INTERVAL_SECONDS:
        raise RecoveryError("phase_timeout must be strictly less than 300s heartbeat interval")
    if knobs["connect_timeout"] >= knobs["phase_timeout"]:
        raise RecoveryError("connect_timeout must be strictly less than phase_timeout")
    if knobs["http_timeout"] > knobs["phase_timeout"] - 10:
        raise RecoveryError(
            "http_timeout must leave at least 10 seconds margin below phase_timeout"
        )
    return knobs


# --- Exact required identities ----------------------------------------------

REQUIRED_IDENTITY_FIELDS = (
    "repository_root",
    "expected_source_commit",
    "ssh_target",
    "candidate_id",
    "manifest_sha256",
    "bundle_root",
    "deployment_root",
    "secret_root",
    "compose_file",
    "compose_project",
    "redis_volume",
    "network",
    "expected_arch",
    "expected_images",
    "known_general_task_id",
    "known_collaboration_id",
    "known_child_ids",
    "cloudflared_expected_absent",
    "public_base_url",
)


def validate_required_identities(spec: Mapping[str, Any], *, for_recover: bool) -> dict[str, Any]:
    """Require every exact identity; refuse all inference."""
    missing = [f for f in REQUIRED_IDENTITY_FIELDS if f not in spec or spec[f] in (None, "")]
    if missing:
        raise RecoveryError(f"missing required identities refused: {missing}")
    if for_recover and str(spec.get("lock_path", "")) == PRODUCTION_LOCK_CANONICAL_PATH:
        raise RecoveryError("production lock path must remain untouched")
    if for_recover and not spec.get("lock_path"):
        raise RecoveryError("recover requires an explicit pre-production lock path")
    validated: dict[str, Any] = {}
    validated["candidate_id"] = validate_candidate_field(spec["candidate_id"])
    validated["manifest_sha256"] = validate_manifest_digest_field(spec["manifest_sha256"])
    validated["source_commit"] = validate_commit_field(spec["expected_source_commit"])
    validated["expected_source_commit"] = validated["source_commit"]
    validated["repository_root"] = validate_path_role(
        spec["repository_root"], field="repository_root"
    )
    validated["bundle_root"] = validate_path_role(spec["bundle_root"], field="bundle_root")
    validated["deployment_root"] = validate_path_role(
        spec["deployment_root"], field="deployment_root"
    )
    validated["secret_root"] = validate_path_role(spec["secret_root"], field="secret_root")
    validated["compose_file"] = validate_path_role(spec["compose_file"], field="compose_file")
    validated["ssh_target"] = split_ssh_target(spec["ssh_target"])[0] + "@" + split_ssh_target(
        spec["ssh_target"]
    )[1]
    validated["compose_project"] = validate_project_name(
        spec["compose_project"], field="compose_project"
    )
    if validated["compose_project"] != EXPECTED_COMPOSE_PROJECT:
        raise RecoveryError("compose project inference refused; exact project required")
    validated["redis_volume"] = validate_docker_name(spec["redis_volume"], field="redis_volume")
    if validated["redis_volume"] != EXPECTED_RESOLVED_REDIS_VOLUME:
        raise RecoveryError("Redis volume inference refused; exact volume required")
    validated["network"] = validate_docker_name(spec["network"], field="network")
    if validated["network"] != EXPECTED_RESOLVED_NETWORK:
        raise RecoveryError("network inference refused; exact network required")
    if spec["expected_arch"] not in EXPECTED_ARCHITECTURES:
        raise RecoveryError("unexpected architecture refused")
    validated["expected_arch"] = spec["expected_arch"]
    validated["expected_images"] = validate_image_map(spec["expected_images"])
    validated["known_general_task_id"] = validate_task_id_field(
        spec["known_general_task_id"], field="known_general_task_id"
    )
    validated["known_collaboration_id"] = validate_task_id_field(
        spec["known_collaboration_id"], field="known_collaboration_id"
    )
    children = spec["known_child_ids"]
    if (
        not isinstance(children, list)
        or not 1 <= len(children) <= 8
        or len(set(children)) != len(children)
    ):
        raise RecoveryError("known_child_ids must be 1-8 unique task identifiers")
    validated["known_child_ids"] = [
        validate_task_id_field(child, field="known_child_ids[]") for child in children
    ]
    if type(spec["cloudflared_expected_absent"]) is not bool:
        raise RecoveryError("cloudflared_expected_absent must be a real boolean")
    validated["cloudflared_expected_absent"] = spec["cloudflared_expected_absent"]
    validated.update(validate_runner_knobs(spec))
    validated["public_base_url"] = validate_public_url(spec["public_base_url"])
    if for_recover:
        validated["lock_path"] = spec.get("lock_path")
    elif spec.get("lock_path") not in (None, ""):
        validated["lock_path"] = validate_path_role(spec["lock_path"], field="lock_path")
    if spec.get("target_env_file") not in (None, ""):
        validated["target_env_file"] = validate_path_role(
            spec["target_env_file"], field="target_env_file"
        )
    uid, gid = validate_uid_gid_pair(spec.get("expected_uid"), spec.get("expected_gid"))
    if uid is not None:
        validated["expected_uid"] = uid
        validated["expected_gid"] = gid
    allow_0640 = spec.get("allow_env_0640", False)
    if type(allow_0640) is not bool:
        raise RecoveryError("allow_env_0640 must be a boolean")
    if allow_0640 and uid is None:
        raise RecoveryError("allow_env_0640 requires explicit expected_uid and expected_gid")
    if allow_0640:
        validated["allow_env_0640"] = True
    return validated


# --- SSH and local command constructors (explicit argv, no shell) -----------

SSH_BASE_OPTIONS = (
    "-o",
    "BatchMode=yes",
    "-o",
    "StrictHostKeyChecking=yes",
    "-o",
    "ClearAllForwardings=yes",
    "-o",
    "ForwardAgent=no",
    "-o",
    "ForwardX11=no",
    "-o",
    "RequestTTY=no",
    "-o",
    "ControlMaster=no",
    "-o",
    "ControlPath=none",
    "-o",
    "ServerAliveInterval=15",
    "-o",
    "ServerAliveCountMax=3",
)


def validate_remote_argv(remote_argv: Sequence[str]) -> tuple[str, ...]:
    """Enforce the strict reviewed remote-token grammar.

    Because OpenSSH serializes the remote command through the remote
    shell, every token must be inert under shell serialization: no
    whitespace, no control characters, and no shell metacharacters.
    """
    if not remote_argv:
        raise RecoveryError("explicit remote argv is required")
    checked: list[str] = []
    for part in remote_argv:
        if part == "--":
            raise RecoveryError("remote argv must not carry a bare '--' token")
        if not isinstance(part, str):
            raise RecoveryError(
                f"remote argv token refused: {sanitize_text(part, limit=120)!r}"
            )
        if part.startswith("v1.") and len(part) <= MAX_REQUEST_TOKEN_BYTES:
            if not _REQUEST_TOKEN_RE.match(part):
                raise RecoveryError(
                    f"remote argv token refused: {sanitize_text(part, limit=120)!r}"
                )
        elif not _REMOTE_TOKEN_RE.match(part):
            raise RecoveryError(
                f"remote argv token refused: {sanitize_text(part, limit=120)!r}"
            )
        checked.append(part)
    if len(checked) > 64:
        raise RecoveryError("remote argv exceeds the bounded token count")
    return tuple(checked)


def build_ssh_argv(
    ssh_target: str,
    remote_argv: Sequence[str],
    *,
    port: int | None = None,
    identity_file: str | None = None,
    known_hosts_file: str | None = None,
    connect_timeout: int = SSH_CONNECT_TIMEOUT_SECONDS,
) -> tuple[str, ...]:
    """Construct the hardened system-SSH argv (no shell, no PTY, no config).

    Positions are fixed: base options, connect timeout, no-PTY/no-config
    flags (``-T -F /dev/null``), optional port, optional identity file
    (paired with ``IdentitiesOnly=yes``), optional known-hosts file, the
    validated ``user@host`` target, the ``--`` separator, then the
    validated remote argv.
    """
    user, host = split_ssh_target(ssh_target)
    validated_remote = validate_remote_argv(remote_argv)
    validate_bounded_int("ssh connect timeout", connect_timeout, 1, 60)
    argv: list[str] = [
        "ssh",
        *SSH_BASE_OPTIONS,
        "-o",
        f"ConnectTimeout={connect_timeout}",
        "-T",
        "-F",
        "/dev/null",
    ]
    if port is not None:
        validate_bounded_int("ssh port", port, 1, 65535)
        argv += ["-p", str(port)]
    if identity_file is not None:
        argv += [
            "-o",
            "IdentitiesOnly=yes",
            "-i",
            validate_path_role(identity_file, field="ssh_identity_file"),
        ]
    if known_hosts_file is not None:
        argv += [
            "-o",
            f"UserKnownHostsFile={validate_path_role(known_hosts_file, field='ssh_known_hosts_file')}",
        ]
    argv += [f"{user}@{host}", "--", *validated_remote]
    return tuple(argv)


def build_git_argv(repository_root: str, *args: str) -> tuple[str, ...]:
    """Build a fixed local git argv pinned to the exact repository root."""
    validate_path_role(repository_root, field="repository_root")
    if not args:
        raise RecoveryError("git argv requires an explicit subcommand")
    for part in args:
        if not isinstance(part, str) or not part or _CONTROL_RE.search(part):
            raise RecoveryError(f"git argv token refused: {sanitize_text(part, limit=120)!r}")
    return ("git", "-C", repository_root, *args)


# --- Bounded request token, helper identity, and streaming Popen (R1-R4) -----

HELPER_REQUEST_SCHEMA_VERSION = "adr0016.increment5.helper.request.v1"
HELPER_RESPONSE_SCHEMA_VERSION = "adr0016.increment5.helper.response.v1"
HELPER_OPERATIONS = frozenset(
    {
        "probe-prerequisites",
        "compose-config",
        "compose-ps",
        "status-query",
        "inspect",
        "service-stop",
        "service-start",
        "service-create",
        "service-up",
        "container-rm",
        "redis-healthcheck",
        "local-http-get",
        "local-http-post",
    }
)
HELPER_MUTATION_OPERATIONS = frozenset(
    {"service-stop", "service-start", "service-create", "service-up", "container-rm"}
)
HELPER_LOCAL_ENDPOINTS = frozenset(
    {
        "health",
        "agents",
        "task-result",
        "task-collaboration",
        "task-children",
        "tasks-create",
    }
)
REQUEST_TOKEN_FIELDS = frozenset(
    {
        "schema_version",
        "helper_protocol_version",
        "request_id",
        "expected_helper_sha256",
        "operation",
        "inner_timeout",
        "operands",
    }
)
REQUEST_OPERAND_FIELDS = frozenset(
    {
        "project",
        "compose_file",
        "bundle_root",
        "deployment_root",
        "secret_root",
        "target_env_file",
        "expected_uid",
        "expected_gid",
        "allow_env_0640",
        "service",
        "container",
        "inspect_kind",
        "inspect_target",
        "local_endpoint",
        "task_id",
    }
)
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}\Z")
_REQUEST_TOKEN_RE = re.compile(r"^v1\.[A-Za-z0-9_-]+\Z")
_HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
_SECRET_FORBIDDEN_KEY_HINTS = (
    "secret",
    "token",
    "pepper",
    "password",
    "credential",
    "proof",
    "private_key",
    "prompt",
    "result",
    "env_values",
    "raw_argv",
    "shell",
    "python_source",
)


def _json_loads_no_dups(raw: str, *, what: str) -> Any:
    """Decode JSON strictly rejecting duplicate object keys and NaN."""

    def _no_dups(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for k, v in pairs:
            if k in out:
                raise RecoveryError(f"{what} contains duplicate JSON key: {k!r}")
            out[k] = v
        return out

    def _no_nan(constant: str) -> Any:
        raise RecoveryError(f"{what} contains non-finite JSON constant: {constant!r}")

    try:
        return json.loads(raw, object_pairs_hook=_no_dups, parse_constant=_no_nan)
    except RecoveryError:
        raise
    except (ValueError, TypeError) as exc:
        raise RecoveryError(f"{what} contains malformed JSON: {sanitize_text(exc)}") from exc


def validate_request_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate the closed non-secret helper request payload schema."""
    if not isinstance(payload, Mapping):
        raise RecoveryError("helper request payload must be a mapping")
    if set(payload) != REQUEST_TOKEN_FIELDS:
        raise RecoveryError(
            f"helper request payload keys mismatch: expected {sorted(REQUEST_TOKEN_FIELDS)}"
        )
    if payload["schema_version"] != HELPER_REQUEST_SCHEMA_VERSION:
        raise RecoveryError("helper request schema_version mismatch")
    if payload["helper_protocol_version"] != HELPER_PROTOCOL_VERSION:
        raise RecoveryError("helper_protocol_version mismatch")
    request_id = payload["request_id"]
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.match(request_id):
        raise RecoveryError("helper request_id is malformed")
    helper_sha = payload["expected_helper_sha256"]
    if not isinstance(helper_sha, str) or not _HEX64_RE.match(helper_sha):
        raise RecoveryError("expected_helper_sha256 must be 64 lowercase hex chars")
    operation = payload["operation"]
    if not isinstance(operation, str) or operation not in HELPER_OPERATIONS:
        raise RecoveryError(f"helper operation refused: {sanitize_text(operation)!r}")
    inner_timeout = validate_bounded_int(
        "helper inner timeout", payload["inner_timeout"], 5, 220
    )
    operands = payload["operands"]
    if not isinstance(operands, Mapping):
        raise RecoveryError("helper operands must be a mapping")
    unexpected_ops = set(operands) - REQUEST_OPERAND_FIELDS
    if unexpected_ops:
        raise RecoveryError(
            f"unexpected helper operands refused: {sorted(unexpected_ops)}"
        )
    cleaned_ops: dict[str, Any] = {}
    for k, v in operands.items():
        if k in ("project", "compose_file", "bundle_root", "deployment_root", "secret_root", "target_env_file"):
            if v is None and k == "target_env_file":
                continue
            if k == "project":
                if v != EXPECTED_COMPOSE_PROJECT:
                    raise RecoveryError("helper project must match governed project")
                cleaned_ops[k] = v
            else:
                cleaned_ops[k] = validate_path_role(v, field=f"operand_{k}")
        elif k in ("expected_uid", "expected_gid"):
            if v is not None:
                cleaned_ops[k] = validate_bounded_int(k, v, 0, 2147483647)
        elif k == "allow_env_0640":
            if type(v) is not bool:
                raise RecoveryError("allow_env_0640 must be a boolean")
            cleaned_ops[k] = v
        elif k == "service":
            if v is not None:
                cleaned_ops[k] = validate_service_name(v)
        elif k == "container":
            if v is not None:
                cleaned_ops[k] = validate_docker_name(v, field="operand_container")
        elif k == "inspect_kind":
            if v is not None:
                if v not in ("volume", "image", "container"):
                    raise RecoveryError("operand inspect_kind invalid")
                cleaned_ops[k] = v
        elif k == "inspect_target":
            if v is not None:
                if not isinstance(v, str) or not v or len(v) > 256 or _CONTROL_RE.search(v):
                    raise RecoveryError("operand inspect_target invalid")
                cleaned_ops[k] = v
        elif k == "local_endpoint":
            if v is not None:
                if v not in HELPER_LOCAL_ENDPOINTS:
                    raise RecoveryError(f"operand local_endpoint refused: {v!r}")
                cleaned_ops[k] = v
        elif k == "task_id":
            if v is not None:
                cleaned_ops[k] = validate_task_id_field(v, field="operand_task_id")
    # Operation-specific mandatory non-secret field assertions
    if (
        operation in ("service-stop", "service-start", "service-create", "service-up", "status-query")
        and (
            "service" not in cleaned_ops
            or "project" not in cleaned_ops
            or "compose_file" not in cleaned_ops
            or "bundle_root" not in cleaned_ops
        )
    ):
        raise RecoveryError(f"helper operation {operation} missing required compose operands")
    if (
        operation in ("compose-config", "compose-ps")
        and (
            "project" not in cleaned_ops
            or "compose_file" not in cleaned_ops
            or "bundle_root" not in cleaned_ops
        )
    ):
        raise RecoveryError(f"helper operation {operation} missing required compose operands")
    if (
        operation in ("container-rm", "redis-healthcheck")
        and cleaned_ops.get("container") != exact_redis_container_name(EXPECTED_COMPOSE_PROJECT)
    ):
        raise RecoveryError(f"helper operation {operation} requires exact Redis container")
    if (
        operation == "inspect"
        and ("inspect_kind" not in cleaned_ops or "inspect_target" not in cleaned_ops)
    ):
        raise RecoveryError("helper inspect operation requires inspect_kind and inspect_target")
    if operation in ("local-http-get", "local-http-post"):
        endpoint = cleaned_ops.get("local_endpoint")
        if not endpoint:
            raise RecoveryError("helper local-http requires local_endpoint")
        if operation == "local-http-post" and endpoint != "tasks-create":
            raise RecoveryError("helper local-http-post supports only tasks-create")
        if endpoint in ("task-result", "task-collaboration", "task-children") and "task_id" not in cleaned_ops:
            raise RecoveryError(f"helper endpoint {endpoint} requires task_id")
    return {
        "schema_version": HELPER_REQUEST_SCHEMA_VERSION,
        "helper_protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request_id,
        "expected_helper_sha256": helper_sha,
        "operation": operation,
        "inner_timeout": inner_timeout,
        "operands": cleaned_ops,
    }


def encode_request_token(payload: Mapping[str, Any]) -> str:
    """Encode a closed, canonical, bounded ``v1.<base64url>`` request token."""
    validated = validate_request_payload(payload)
    canonical = json.dumps(
        validated, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    encoded = base64.urlsafe_b64encode(canonical).decode("ascii").rstrip("=")
    token = f"v1.{encoded}"
    if len(token.encode("ascii")) > MAX_REQUEST_TOKEN_BYTES:
        raise RecoveryError("helper request token exceeds 4096-byte cap")
    if not _REQUEST_TOKEN_RE.match(token):
        raise RecoveryError("encoded helper request token violates alphabet")
    return token


def decode_request_token(token: str) -> dict[str, Any]:
    """Decode and strictly verify one ``v1.<base64url-without-padding>`` token."""
    if not isinstance(token, str):
        raise RecoveryError("helper request token must be a string")
    if token.startswith("-"):
        raise RecoveryError("helper request token must not start with '-'")
    if "=" in token or any(ch.isspace() for ch in token):
        raise RecoveryError("helper request token must not contain padding or whitespace")
    if len(token.encode("utf-8", errors="replace")) > MAX_REQUEST_TOKEN_BYTES:
        raise RecoveryError("helper request token exceeds 4096-byte cap")
    if not _REQUEST_TOKEN_RE.match(token):
        raise RecoveryError("helper request token syntax rejected")
    b64_part = token[3:]
    padded = b64_part + ("=" * ((4 - (len(b64_part) % 4)) % 4))
    try:
        raw_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
    except (ValueError, UnicodeEncodeError) as exc:
        raise RecoveryError("helper request token base64url invalid") from exc
    try:
        raw_text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RecoveryError("helper request token is not valid UTF-8") from exc
    obj = _json_loads_no_dups(raw_text, what="helper request token")
    canonical = json.dumps(
        obj, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    if raw_bytes != canonical:
        raise RecoveryError("helper request token JSON must be strictly canonical")
    return validate_request_payload(obj)


def validate_helper_response(
    raw_stdout: bytes,
    *,
    expected_request_id: str,
    expected_operation: str,
    expected_helper_sha256: str | None = None,
    unknown_on_failure: bool = False,
) -> dict[str, Any]:
    """Parse and authenticate one bounded target helper JSON frame."""
    expected_sha = expected_helper_sha256 or HELPER_SOURCE_SHA256
    err_cls: type[RecoveryError] = (
        RunnerUnknownOutcomeError if unknown_on_failure else RecoveryError
    )
    if len(raw_stdout) > MAX_HELPER_RESPONSE_BYTES:
        raise err_cls("helper stdout exceeded bounded response limit")
    try:
        text = raw_stdout.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise err_cls(f"helper stdout is not UTF-8: {exc}") from exc
    stripped = text.strip()
    if not stripped or "\n" in stripped:
        raise err_cls(
            "transport contamination or unexpected startup noise on helper stdout"
        )
    try:
        obj = _json_loads_no_dups(stripped, what="helper response")
    except RecoveryError as exc:
        raise err_cls(
            f"transport contamination or truncated helper JSON: {exc}"
        ) from exc
    expected_keys = {
        "schema_version",
        "request_id",
        "helper_protocol_version",
        "helper_source_sha256",
        "operation",
        "ok",
        "result",
        "error",
    }
    if not isinstance(obj, dict) or set(obj) != expected_keys:
        raise err_cls("helper response keys do not match closed schema")
    if obj["schema_version"] != HELPER_RESPONSE_SCHEMA_VERSION:
        raise err_cls("helper response schema_version mismatch")
    if obj["helper_protocol_version"] != HELPER_PROTOCOL_VERSION:
        raise err_cls("helper response protocol version mismatch")
    if obj["helper_source_sha256"] != expected_sha:
        raise err_cls("helper response source SHA-256 mismatch")
    if obj["request_id"] != expected_request_id:
        raise err_cls("helper response request_id mismatch")
    if obj["operation"] != expected_operation:
        raise err_cls("helper response operation mismatch")
    if type(obj["ok"]) is not bool:
        raise err_cls("helper response ok flag must be boolean")
    return obj


def _terminate_process(proc: Any) -> None:
    """Terminate or kill a local child process deterministically; raise unknown on failure."""
    try:
        if proc.poll() is not None:
            return
        proc.terminate()
        try:
            proc.wait(timeout=1.0)
            return
        except subprocess.TimeoutExpired:
            pass
        proc.kill()
        proc.wait(timeout=1.0)
    except BaseException as exc:
        raise RunnerUnknownOutcomeError(
            f"failed to terminate timed-out/overflowed local child cleanly: {sanitize_text(exc)}"
        ) from exc


def _run_bounded_subprocess(
    argv: Sequence[str],
    *,
    env: Mapping[str, str],
    stdin_bytes: bytes,
    timeout_seconds: int,
    max_stdout_bytes: int,
    max_stderr_bytes: int,
    what: str,
    process_factory: Any = None,
    unknown_on_transport_error: bool = False,
) -> tuple[int, bytes, bytes]:
    """Execute a subprocess via Popen with incremental bounded streaming reads.

    Explicit argument arrays only (shell disabled; no ``capture_output``).
    Kills the child immediately if stdout or stderr exceeds hard byte caps
    or when the wall-clock deadline expires.
    """
    if "\x00" in "".join(argv):
        raise RecoveryError(f"{what}: NUL byte in argv refused")
    factory = process_factory or subprocess.Popen
    try:
        proc = factory(
            list(argv),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=dict(env),
            shell=False,
            close_fds=True,
        )
    except OSError as exc:
        raise RecoveryError(f"{what}: failed to launch subprocess: {sanitize_text(exc)}") from exc

    err_cls: type[RecoveryError] = (
        RunnerUnknownOutcomeError if unknown_on_transport_error else RecoveryError
    )
    deadline = time.monotonic() + float(timeout_seconds)
    stdout_buf = bytearray()
    stderr_buf = bytearray()
    stdin_view = memoryview(stdin_bytes)
    stdin_offset = 0

    def _supports_fd(stream: Any) -> int | None:
        if stream is None:
            return None
        try:
            fd = stream.fileno()
            if isinstance(fd, int) and fd >= 0:
                os.set_blocking(fd, False)
                return fd
        except (AttributeError, OSError, ValueError):
            return None
        return None

    stdin_fd = _supports_fd(proc.stdin)
    stdout_fd = _supports_fd(proc.stdout)
    stderr_fd = _supports_fd(proc.stderr)

    if stdout_fd is not None and stderr_fd is not None:
        sel = selectors.DefaultSelector()
        try:
            sel.register(stdout_fd, selectors.EVENT_READ, data="stdout")
            sel.register(stderr_fd, selectors.EVENT_READ, data="stderr")
            if stdin_fd is not None and stdin_offset < len(stdin_view):
                sel.register(stdin_fd, selectors.EVENT_WRITE, data="stdin")
            elif proc.stdin is not None:
                try:
                    proc.stdin.close()
                except OSError:
                    pass
                stdin_fd = None

            while sel.get_map():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    _terminate_process(proc)
                    raise err_cls(f"{what}: subprocess timed out after {timeout_seconds}s")
                events = sel.select(timeout=min(remaining, 0.25))
                if not events:
                    continue
                for key, _ in events:
                    role = key.data
                    if role == "stdin":
                        try:
                            written = os.write(key.fd, stdin_view[stdin_offset:stdin_offset + 16384])
                            stdin_offset += written
                        except BlockingIOError:
                            continue
                        except BrokenPipeError:
                            sel.unregister(key.fileobj)
                            try:
                                proc.stdin.close()
                            except OSError:
                                pass
                            stdin_fd = None
                            continue
                        if stdin_offset >= len(stdin_view):
                            sel.unregister(key.fileobj)
                            try:
                                proc.stdin.close()
                            except OSError:
                                pass
                            stdin_fd = None
                    else:
                        try:
                            chunk = os.read(key.fd, 8192)
                        except BlockingIOError:
                            continue
                        except OSError:
                            chunk = b""
                        if not chunk:
                            sel.unregister(key.fileobj)
                            continue
                        target_buf = stdout_buf if role == "stdout" else stderr_buf
                        cap = max_stdout_bytes if role == "stdout" else max_stderr_bytes
                        if len(target_buf) + len(chunk) > cap:
                            target_buf.extend(chunk[: max(0, cap - len(target_buf))])
                            _terminate_process(proc)
                            overflow_cls = (
                                RunnerUnknownOutcomeError
                                if unknown_on_transport_error
                                else RecoveryError
                            )
                            raise overflow_cls(
                                f"{what}: {role} stream exceeded {cap}-byte cap"
                            )
                        target_buf.extend(chunk)
        finally:
            sel.close()
            for stream in (proc.stdin, proc.stdout, proc.stderr):
                if stream is not None:
                    try:
                        stream.close()
                    except OSError:
                        pass
    else:
        # Mocked/in-memory stream path used by unit-level Popen fakes.
        if proc.stdin is not None:
            try:
                if stdin_bytes:
                    proc.stdin.write(stdin_bytes)
                proc.stdin.close()
            except OSError:
                pass
        if proc.stdout is not None:
            while True:
                if time.monotonic() >= deadline:
                    _terminate_process(proc)
                    raise err_cls(f"{what}: subprocess timed out after {timeout_seconds}s")
                chunk = proc.stdout.read(8192)
                if not chunk:
                    break
                if len(stdout_buf) + len(chunk) > max_stdout_bytes:
                    _terminate_process(proc)
                    overflow_cls = (
                        RunnerUnknownOutcomeError
                        if unknown_on_transport_error
                        else RecoveryError
                    )
                    raise overflow_cls(
                        f"{what}: stdout stream exceeded {max_stdout_bytes}-byte cap"
                    )
                stdout_buf.extend(chunk)
        if proc.stderr is not None:
            while True:
                if time.monotonic() >= deadline:
                    _terminate_process(proc)
                    raise err_cls(f"{what}: subprocess timed out after {timeout_seconds}s")
                chunk = proc.stderr.read(8192)
                if not chunk:
                    break
                if len(stderr_buf) + len(chunk) > max_stderr_bytes:
                    _terminate_process(proc)
                    overflow_cls = (
                        RunnerUnknownOutcomeError
                        if unknown_on_transport_error
                        else RecoveryError
                    )
                    raise overflow_cls(
                        f"{what}: stderr stream exceeded {max_stderr_bytes}-byte cap"
                    )
                stderr_buf.extend(chunk)

    remaining = max(0.05, deadline - time.monotonic())
    try:
        rc = proc.wait(timeout=remaining)
    except subprocess.TimeoutExpired as exc:
        _terminate_process(proc)
        raise err_cls(f"{what}: subprocess wait timed out after {timeout_seconds}s") from exc
    return int(rc), bytes(stdout_buf), bytes(stderr_buf)


HELPER_SOURCE = r'''
import base64
import hashlib
import hmac
import http.client
import json
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import urllib.error
import urllib.request

HELPER_PROTOCOL_VERSION = "adr0016-inc5-helper-v1"
REQUEST_SCHEMA_VERSION = "adr0016.increment5.helper.request.v1"
RESPONSE_SCHEMA_VERSION = "adr0016.increment5.helper.response.v1"
EXPECTED_PROJECT = "autonomous-agent-lab"
SIX_SERVICES = (
    "redis",
    "orchestrator",
    "worker-1",
    "research-agent-1",
    "research-agent-2",
    "analysis-agent-1",
)
ATOMIC_RUNTIME_KEYS = (
    "RUNTIME_CREDENTIAL_PEPPER",
    "ASSIGNMENT_PROOF_PEPPER",
    "RUNTIME_PRINCIPALS_JSON",
    "RUNTIME_TOKEN_WORKER",
    "RUNTIME_TOKEN_RESEARCH_1",
    "RUNTIME_TOKEN_RESEARCH_2",
    "RUNTIME_TOKEN_ANALYSIS_1",
)
APPROVED_PRINCIPALS = (
    "principal-worker-1",
    "principal-research-1",
    "principal-research-2",
    "principal-analysis-1",
)
APPROVED_AGENT_BINDING = {
    "principal-worker-1": "worker-1",
    "principal-research-1": "research-agent-1",
    "principal-research-2": "research-agent-2",
    "principal-analysis-1": "analysis-agent-1",
}
APPROVED_CAPS = {
    "principal-worker-1": {"general"},
    "principal-research-1": {"research"},
    "principal-research-2": {"research"},
    "principal-analysis-1": {"analysis"},
}
RECOGNIZED_CAPS = frozenset(
    {"general", "research", "analysis", "recovery_operator", "wave_cancel_operator", "trace_reader"}
)
ALLOWED_PRINCIPAL_KEYS = frozenset(
    {"principal_id", "bound_agent_id", "token_digest", "authorized_capabilities", "active"}
)
REDIS_IDENTITIES = (
    "orchestrator",
    "worker-1",
    "research-agent-1",
    "research-agent-2",
    "analysis-agent-1",
    "healthcheck",
)
ALLOWED_OPERATIONS = frozenset(
    {
        "probe-prerequisites",
        "compose-config",
        "compose-ps",
        "status-query",
        "inspect",
        "service-stop",
        "service-start",
        "service-create",
        "service-up",
        "container-rm",
        "redis-healthcheck",
        "local-http-get",
        "local-http-post",
    }
)
REQUEST_FIELDS = frozenset(
    {
        "schema_version",
        "helper_protocol_version",
        "request_id",
        "expected_helper_sha256",
        "operation",
        "inner_timeout",
        "operands",
    }
)
LOCAL_ENDPOINT_PATHS = {
    "health": "/health",
    "agents": "/api/agents",
    "tasks-create": "/api/tasks",
}
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
GEN_ID_RE = re.compile(r"^[0-9a-f]{32}$")
REDIS_SECRET_RE = re.compile(rb"^[A-Za-z0-9_-]{32,}$")
ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DOCKER_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
TASK_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}$")
TOKEN_RE = re.compile(r"^v1\.[A-Za-z0-9_-]+$")
MAX_TOKEN_BYTES = 4096
MAX_ENV_BYTES = 262144
MAX_HTTP_BYTES = 262144
MAX_SUBPROC_STDOUT = 262144
MAX_SUBPROC_STDERR = 65536
PRIVATE_MASK = 0o077
FALLBACK_PATH = "/usr/local/bin:/usr/bin:/bin"


class HelperError(Exception):
    pass


def _json_loads_strict(text, what):
    def no_dups(pairs):
        out = {}
        for k, v in pairs:
            if k in out:
                raise HelperError(f"{what}: duplicate key")
            out[k] = v
        return out

    def no_nan(c):
        raise HelperError(f"{what}: non-finite number")

    try:
        return json.loads(text, object_pairs_hook=no_dups, parse_constant=no_nan)
    except HelperError:
        raise
    except Exception as exc:
        raise HelperError(f"{what}: malformed JSON: {exc.__class__.__name__}")


def _decode_token(raw_token):
    if not isinstance(raw_token, str):
        raise HelperError("token must be string")
    if len(raw_token.encode("utf-8", errors="replace")) > MAX_TOKEN_BYTES:
        raise HelperError("token exceeds 4096 bytes")
    if raw_token.startswith("-") or "=" in raw_token or not TOKEN_RE.match(raw_token):
        raise HelperError("token format rejected")
    b64 = raw_token[3:]
    padded = b64 + ("=" * ((4 - (len(b64) % 4)) % 4))
    try:
        raw_bytes = base64.urlsafe_b64decode(padded.encode("ascii"))
        text = raw_bytes.decode("utf-8")
    except Exception:
        raise HelperError("token decoding failed")
    obj = _json_loads_strict(text, "token")
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if raw_bytes != canonical:
        raise HelperError("token JSON is not canonical")
    if not isinstance(obj, dict) or set(obj) != REQUEST_FIELDS:
        raise HelperError("token schema fields invalid")
    if obj["schema_version"] != REQUEST_SCHEMA_VERSION:
        raise HelperError("request schema_version mismatch")
    if obj["helper_protocol_version"] != HELPER_PROTOCOL_VERSION:
        raise HelperError("helper_protocol_version mismatch")
    req_id = obj["request_id"]
    if not isinstance(req_id, str) or not REQUEST_ID_RE.match(req_id):
        raise HelperError("request_id invalid")
    sha = obj["expected_helper_sha256"]
    if not isinstance(sha, str) or not HEX64_RE.match(sha):
        raise HelperError("expected_helper_sha256 invalid")
    op = obj["operation"]
    if not isinstance(op, str) or op not in ALLOWED_OPERATIONS:
        raise HelperError("operation refused")
    inner_timeout = obj["inner_timeout"]
    if type(inner_timeout) is not int or inner_timeout < 5 or inner_timeout > 220:
        raise HelperError("inner_timeout out of bounds")
    operands = obj["operands"]
    if not isinstance(operands, dict):
        raise HelperError("operands must be dict")
    return obj


def _clean_env(extra_env=None):
    env = {"LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "TZ": "UTC0"}
    for key in ("PATH", "HOME", "DOCKER_HOST"):
        val = os.environ.get(key)
        if val is not None and "\x00" not in val and "\n" not in val and "\r" not in val:
            env[key] = val
    env.setdefault("PATH", FALLBACK_PATH)
    if extra_env:
        for k, v in extra_env.items():
            if not isinstance(k, str) or not ENV_KEY_RE.match(k):
                raise HelperError("invalid env key")
            if k in ("LANG", "LC_ALL", "TZ", "PATH", "HOME", "DOCKER_HOST"):
                raise HelperError(f"deployment env must not override {k}")
            if not isinstance(v, str) or "\x00" in v:
                raise HelperError("invalid env value")
            env[k] = v
    return env


def _lexical_check_path(raw_path, what):
    if not isinstance(raw_path, str) or not raw_path or "\x00" in raw_path:
        raise HelperError(f"{what}: empty or NUL path")
    if not os.path.isabs(raw_path):
        raise HelperError(f"{what}: must be absolute path")
    parts = [p for p in raw_path.split("/") if p]
    if "." in parts or ".." in parts:
        raise HelperError(f"{what}: dot segments refused")
    return "/" + "/".join(parts) if parts else "/"


def _refuse_symlinked_ancestors(target_path, what):
    parts = [p for p in target_path.split("/") if p]
    anchor_len = 0
    probe = "/"
    for idx, part in enumerate(parts[:-1]):
        probe = os.path.join(probe, part)
        if not os.path.lexists(probe):
            break
        try:
            st = os.lstat(probe)
        except OSError:
            raise HelperError(f"{what}: ancestor unreadable")
        if os.path.realpath(probe) == probe and not stat.S_ISLNK(st.st_mode) and stat.S_ISDIR(st.st_mode):
            anchor_len = idx + 1
    current = "/" + "/".join(parts[:anchor_len]) if anchor_len else "/"
    for part in parts[anchor_len:-1]:
        current = os.path.join(current, part)
        try:
            st = os.lstat(current)
        except OSError:
            raise HelperError(f"{what}: ancestor missing or unreadable")
        if stat.S_ISLNK(st.st_mode):
            raise HelperError(f"{what}: symlinked ancestor refused")
        if not stat.S_ISDIR(st.st_mode):
            raise HelperError(f"{what}: non-directory ancestor refused")
        if stat.S_IMODE(st.st_mode) & stat.S_IWOTH:
            raise HelperError(f"{what}: world-writable parent ancestor refused")


def _parse_dotenv_bytes(raw):
    if b"\x00" in raw:
        raise HelperError("env: NUL byte rejected")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise HelperError("env: invalid UTF-8 rejected")
    if "\x00" in text:
        raise HelperError("env: NUL byte rejected")
    for idx, ch in enumerate(text):
        if ch == "\r" and (idx + 1 >= len(text) or text[idx + 1] != "\n"):
            raise HelperError("env: lone CR rejected")
    values = {}
    shell_ops = ("$(", "`", "&&", "||", ";", "|", ">", "<")
    for raw_line in text.split("\n"):
        line = raw_line.removesuffix("\r")
        if raw_line.endswith("\r") and "\r" in line:
            raise HelperError("env: lone CR rejected")
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        if stripped.startswith(("export ", "export\t")):
            raise HelperError("env: export prefix rejected")
        if "=" not in line:
            raise HelperError("env: missing '=' rejected")
        key, _, val = line.partition("=")
        key = key.strip()
        if not key or not ENV_KEY_RE.match(key):
            raise HelperError("env: malformed key rejected")
        if any(op in key for op in (":", "+", "-", "?", "*")) or "+=" in line.split("=", 1)[0]:
            raise HelperError("env: shell assignment operator rejected")
        for op in shell_ops:
            if op in key:
                raise HelperError("env: shell operator rejected")
        if key in values:
            raise HelperError("env: duplicate key rejected")
        values[key] = val
    return values


def _parse_master_secret(raw):
    if not isinstance(raw, str) or not raw or not raw.strip() or raw != raw.strip():
        raise HelperError("atomic runtime pepper rejected")
    try:
        decoded = base64.b64decode(raw.encode("ascii"), validate=True)
        if len(decoded) >= 32:
            return decoded
    except Exception:
        pass
    utf8_bytes = raw.encode("utf-8")
    if len(utf8_bytes) >= 32:
        return utf8_bytes
    raise HelperError("atomic runtime pepper shorter than 32 bytes")


def _validate_atomic_runtime(env):
    present = [k for k in ATOMIC_RUNTIME_KEYS if k in env]
    if not present:
        return {"provisioned": False, "member_count": 0}
    if set(present) != set(ATOMIC_RUNTIME_KEYS):
        raise HelperError("partial atomic runtime group rejected")
    for k in ATOMIC_RUNTIME_KEYS:
        v = env[k]
        if not isinstance(v, str) or not v.strip():
            raise HelperError("atomic runtime member empty")
        if k != "RUNTIME_PRINCIPALS_JSON" and (v != v.strip() or any(ch.isspace() for ch in v)):
            raise HelperError("atomic runtime member contains whitespace")
    _parse_master_secret(env["RUNTIME_CREDENTIAL_PEPPER"])
    _parse_master_secret(env["ASSIGNMENT_PROOF_PEPPER"])
    principals = _json_loads_strict(env["RUNTIME_PRINCIPALS_JSON"], "RUNTIME_PRINCIPALS_JSON")
    if not isinstance(principals, dict) or set(principals) != set(APPROVED_PRINCIPALS):
        raise HelperError("RUNTIME_PRINCIPALS_JSON principal set invalid")
    seen_digests = set()
    token_map = {
        "principal-worker-1": env["RUNTIME_TOKEN_WORKER"],
        "principal-research-1": env["RUNTIME_TOKEN_RESEARCH_1"],
        "principal-research-2": env["RUNTIME_TOKEN_RESEARCH_2"],
        "principal-analysis-1": env["RUNTIME_TOKEN_ANALYSIS_1"],
    }
    if len(set(token_map.values())) != 4:
        raise HelperError("duplicate runtime tokens rejected")
    pepper = env["RUNTIME_CREDENTIAL_PEPPER"].encode("utf-8")
    for pid in APPROVED_PRINCIPALS:
        cfg = principals[pid]
        if not isinstance(cfg, dict) or (set(cfg) - ALLOWED_PRINCIPAL_KEYS):
            raise HelperError("principal config invalid")
        emb = cfg.get("principal_id")
        if emb is not None and (not isinstance(emb, str) or emb.strip() != pid):
            raise HelperError("principal_id mismatch")
        if cfg.get("active") is not True:
            raise HelperError("principal inactive")
        if not isinstance(cfg.get("bound_agent_id"), str) or cfg["bound_agent_id"].strip() != APPROVED_AGENT_BINDING[pid]:
            raise HelperError("principal bound_agent_id mismatch")
        caps = cfg.get("authorized_capabilities")
        if not isinstance(caps, list) or not caps:
            raise HelperError("principal capabilities invalid")
        clean_caps = set()
        for c in caps:
            if not isinstance(c, str) or c.strip() not in RECOGNIZED_CAPS:
                raise HelperError("unrecognized capability")
            clean_caps.add(c.strip())
        if clean_caps != APPROVED_CAPS[pid]:
            raise HelperError("principal capability mismatch")
        dig = cfg.get("token_digest")
        if not isinstance(dig, str) or not HEX64_RE.match(dig) or dig in seen_digests:
            raise HelperError("principal token_digest invalid")
        seen_digests.add(dig)
        actual = hmac.new(pepper, token_map[pid].strip().encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(actual, dig):
            raise HelperError("principal token digest mismatch")
    return {"provisioned": True, "member_count": len(ATOMIC_RUNTIME_KEYS)}


def _validate_target_env(env_path, *, expected_uid=None, expected_gid=None, allow_0640=False):
    clean = _lexical_check_path(env_path, "target_env_file")
    _refuse_symlinked_ancestors(clean, "target_env_file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(clean, flags)
    except OSError as exc:
        raise HelperError(f"target .env open failed: {exc.__class__.__name__}")
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise HelperError("target .env must be a regular file")
        if st.st_size > MAX_ENV_BYTES:
            raise HelperError("target .env exceeds size limit")
        mode = stat.S_IMODE(st.st_mode)
        allowed_modes = {0o600}
        if allow_0640:
            if expected_gid is None or st.st_gid != expected_gid:
                raise HelperError("target .env 0640 requires expected_gid match")
            allowed_modes.add(0o640)
        if mode not in allowed_modes:
            raise HelperError(f"target .env mode {oct(mode)} refused")
        if expected_uid is not None and st.st_uid != expected_uid:
            raise HelperError("target .env uid mismatch")
        if expected_gid is not None and st.st_gid != expected_gid:
            raise HelperError("target .env gid mismatch")
        raw = os.read(fd, MAX_ENV_BYTES + 1)
        if len(raw) > MAX_ENV_BYTES:
            raise HelperError("target .env exceeds size limit")
    finally:
        os.close(fd)
    parsed = _parse_dotenv_bytes(raw)
    runtime_facts = _validate_atomic_runtime(parsed)
    return parsed, {"mode": oct(mode), "key_count": len(parsed), "runtime_group": runtime_facts}


def _validate_bundle_root(bundle_root, compose_file):
    b_clean = _lexical_check_path(bundle_root, "bundle_root")
    _refuse_symlinked_ancestors(b_clean, "bundle_root")
    try:
        st = os.lstat(b_clean)
    except OSError:
        raise HelperError("bundle_root missing or unreadable")
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise HelperError("bundle_root must be real directory")
    if os.path.lexists(os.path.join(b_clean, ".env")):
        raise HelperError("unexpected .env inside Candidate Bundle root refused")
    c_clean = _lexical_check_path(compose_file, "compose_file")
    _refuse_symlinked_ancestors(c_clean, "compose_file")
    try:
        cst = os.lstat(c_clean)
    except OSError:
        raise HelperError("compose_file missing or unreadable")
    if stat.S_ISLNK(cst.st_mode) or not stat.S_ISREG(cst.st_mode):
        raise HelperError("compose_file must be regular non-symlink file")
    b_real = os.path.realpath(b_clean)
    c_real = os.path.realpath(c_clean)
    if c_real != b_real and not c_real.startswith(b_real + "/"):
        raise HelperError("compose_file must reside under bundle_root")
    return b_clean, c_clean


def _validate_secret_root(secret_root, bundle_root, *, expected_uid=None, expected_gid=None):
    s_clean = _lexical_check_path(secret_root, "secret_root")
    _refuse_symlinked_ancestors(s_clean, "secret_root")
    try:
        s_st = os.lstat(s_clean)
    except OSError:
        raise HelperError("secret_root missing or unreadable")
    if stat.S_ISLNK(s_st.st_mode) or not stat.S_ISDIR(s_st.st_mode):
        raise HelperError("secret_root must be real directory")
    s_real = os.path.realpath(s_clean)
    b_real = os.path.realpath(bundle_root)
    if s_real == b_real or s_real.startswith(b_real + "/"):
        raise HelperError("secret_root must stay outside bundle_root")
    gen_dir = os.path.join(s_clean, "generations")
    try:
        g_st = os.lstat(gen_dir)
    except OSError:
        raise HelperError("secret_root/generations missing")
    if stat.S_ISLNK(g_st.st_mode) or not stat.S_ISDIR(g_st.st_mode) or (g_st.st_mode & PRIVATE_MASK):
        raise HelperError("secret_root/generations invalid type or non-private permissions")
    cur_link = os.path.join(s_clean, "current")
    try:
        c_st = os.lstat(cur_link)
        target = os.readlink(cur_link)
    except OSError:
        raise HelperError("secret_root/current missing or unreadable")
    if not stat.S_ISLNK(c_st.st_mode):
        raise HelperError("secret_root/current must be symlink")
    if os.path.isabs(target) or ".." in target.split("/"):
        raise HelperError("secret_root/current target unsafe")
    if not re.fullmatch(r"generations/[0-9a-f]{32}", target):
        raise HelperError("secret_root/current target shape invalid")
    gen_id = target.split("/", 1)[1]
    sel_dir = os.path.join(gen_dir, gen_id)
    try:
        d_st = os.lstat(sel_dir)
    except OSError:
        raise HelperError("selected secret generation missing")
    if stat.S_ISLNK(d_st.st_mode) or not stat.S_ISDIR(d_st.st_mode) or (d_st.st_mode & PRIVATE_MASK):
        raise HelperError("selected secret generation invalid type or permissions")
    meta_path = os.path.join(sel_dir, "metadata.json")
    try:
        m_st = os.lstat(meta_path)
    except OSError:
        raise HelperError("secret generation metadata missing")
    if stat.S_ISLNK(m_st.st_mode) or not stat.S_ISREG(m_st.st_mode) or (m_st.st_mode & PRIVATE_MASK):
        raise HelperError("secret generation metadata invalid type or permissions")
    if m_st.st_size > 4096:
        raise HelperError("secret generation metadata exceeds 4096 bytes")
    if expected_uid is not None and m_st.st_uid != expected_uid:
        raise HelperError("secret generation metadata uid mismatch")
    if expected_gid is not None and m_st.st_gid != expected_gid:
        raise HelperError("secret generation metadata gid mismatch")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(meta_path, flags)
    except OSError:
        raise HelperError("secret generation metadata unreadable")
    try:
        meta_raw = os.read(fd, 4097)
    finally:
        os.close(fd)
    if len(meta_raw) > 4096:
        raise HelperError("secret generation metadata exceeds 4096 bytes")
    try:
        meta = _json_loads_strict(meta_raw.decode("ascii"), "secret metadata")
    except Exception:
        raise HelperError("secret generation metadata invalid JSON")
    if not isinstance(meta, dict) or set(meta) != {"generation_id", "identity_generations"}:
        raise HelperError("secret generation metadata keys invalid")
    if meta["generation_id"] != gen_id:
        raise HelperError("secret generation metadata generation_id mismatch")
    id_gens = meta["identity_generations"]
    if not isinstance(id_gens, dict) or set(id_gens) != set(REDIS_IDENTITIES):
        raise HelperError("secret generation metadata identity set invalid")
    for ident in REDIS_IDENTITIES:
        if not isinstance(id_gens[ident], str) or not GEN_ID_RE.match(id_gens[ident]):
            raise HelperError("secret generation metadata identity generation invalid")
    try:
        names = sorted(os.listdir(sel_dir))
    except OSError:
        raise HelperError("selected secret generation unlistable")
    expected_names = sorted([*REDIS_IDENTITIES, "metadata.json"])
    if names != expected_names:
        raise HelperError("secret generation leaf inventory mismatch")
    for ident in REDIS_IDENTITIES:
        leaf = os.path.join(sel_dir, ident)
        try:
            l_st = os.lstat(leaf)
        except OSError:
            raise HelperError(f"secret leaf {ident} missing")
        if stat.S_ISLNK(l_st.st_mode) or not stat.S_ISREG(l_st.st_mode) or (l_st.st_mode & PRIVATE_MASK):
            raise HelperError(f"secret leaf {ident} invalid type or non-private permissions")
        if expected_uid is not None and l_st.st_uid != expected_uid:
            raise HelperError(f"secret leaf {ident} uid mismatch")
        if expected_gid is not None and l_st.st_gid != expected_gid:
            raise HelperError(f"secret leaf {ident} gid mismatch")
        try:
            lfd = os.open(leaf, flags)
            try:
                lraw = os.read(lfd, 4097)
            finally:
                os.close(lfd)
            if len(lraw) > 4096 or not REDIS_SECRET_RE.match(lraw):
                raise HelperError(f"secret leaf {ident} invalid format")
        except PermissionError:
            raise HelperError(f"secret leaf {ident} unreadable")
    return {"generation_id": gen_id, "leaf_count": len(REDIS_IDENTITIES)}


def _run_cmd(argv, *, env, timeout_seconds):
    try:
        res = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            shell=False,
            env=env,
            timeout=timeout_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired:
        raise HelperError(f"child command timed out after {timeout_seconds}s")
    except OSError as exc:
        raise HelperError(f"child command failed to start: {exc.__class__.__name__}")
    if len(res.stdout) > MAX_SUBPROC_STDOUT:
        raise HelperError("child stdout exceeded cap")
    if len(res.stderr) > MAX_SUBPROC_STDERR:
        raise HelperError("child stderr exceeded cap")
    return res.returncode, res.stdout.decode("utf-8", errors="replace"), res.stderr.decode("utf-8", errors="replace")


def _project_compose_config(raw_text, *, project, bundle_root):
    raw = _json_loads_strict(raw_text, "compose-config")
    if not isinstance(raw, dict):
        raise HelperError("compose-config must return JSON object")
    services_in = raw.get("services")
    if not isinstance(services_in, dict):
        raise HelperError("compose-config missing services")
    projected_services = {}
    for svc_name, svc_cfg in services_in.items():
        if not isinstance(svc_name, str) or not isinstance(svc_cfg, dict):
            continue
        vols = []
        for v in (svc_cfg.get("volumes") or []):
            if isinstance(v, dict):
                vols.append({"type": v.get("type"), "source": v.get("source"), "target": v.get("target")})
        ports = []
        for p in (svc_cfg.get("ports") or []):
            if isinstance(p, dict):
                ports.append({"published": p.get("published"), "target": p.get("target"), "protocol": p.get("protocol")})
        nets = svc_cfg.get("networks")
        net_names = sorted(nets) if isinstance(nets, dict) else (list(nets) if isinstance(nets, list) else [])
        entry = {
            "image": svc_cfg.get("image"),
            "networks": net_names,
            "volumes": vols,
            "ports": ports,
        }
        if "restart" in svc_cfg and isinstance(svc_cfg.get("restart"), str):
            entry["policy"] = svc_cfg["restart"]
        projected_services[svc_name] = entry
    top_vols = sorted(raw.get("volumes", {})) if isinstance(raw.get("volumes"), dict) else []
    top_nets = sorted(raw.get("networks", {})) if isinstance(raw.get("networks"), dict) else []
    return {
        "project_name": raw.get("name") or project,
        "working_dir": bundle_root,
        "services": projected_services,
        "volumes": top_vols,
        "networks": top_nets,
        "cloudflared_absent": "cloudflared" not in projected_services,
    }


def _project_inspect(raw_text, *, kind):
    arr = _json_loads_strict(raw_text, "docker inspect")
    if not isinstance(arr, list) or len(arr) != 1 or not isinstance(arr[0], dict):
        raise HelperError("docker inspect must return single-element JSON array")
    obj = arr[0]
    if kind == "volume":
        return [{
            "name": obj.get("Name"),
            "driver": obj.get("Driver"),
            "mountpoint": obj.get("Mountpoint"),
        }]
    if kind == "image":
        return [{
            "id": obj.get("Id"),
            "repo_tags": list(obj.get("RepoTags") or []),
            "repo_digests": list(obj.get("RepoDigests") or []),
            "architecture": obj.get("Architecture"),
            "os": obj.get("Os"),
        }]
    cfg = obj.get("Config") if isinstance(obj.get("Config"), dict) else {}
    state_obj = obj.get("State") if isinstance(obj.get("State"), dict) else {}
    health_obj = state_obj.get("Health") if isinstance(state_obj.get("Health"), dict) else {}
    nets_obj = (obj.get("NetworkSettings") or {}).get("Networks") if isinstance(obj.get("NetworkSettings"), dict) else {}
    ports_obj = (obj.get("NetworkSettings") or {}).get("Ports") if isinstance(obj.get("NetworkSettings"), dict) else {}
    labels_obj = cfg.get("Labels") if isinstance(cfg.get("Labels"), dict) else {}
    mounts = []
    for m in (obj.get("Mounts") or []):
        if isinstance(m, dict):
            mounts.append({
                "type": m.get("Type"),
                "name": m.get("Name"),
                "source": m.get("Source") or m.get("Name") or "",
                "destination": m.get("Destination"),
            })
    projected_ports = {}
    if isinstance(ports_obj, dict):
        for k, v in ports_obj.items():
            if isinstance(k, str):
                projected_ports[k] = [
                    {"host_ip": b.get("HostIp"), "host_port": b.get("HostPort")}
                    for b in (v or [])
                    if isinstance(b, dict)
                ]
    return [{
        "id": obj.get("Id"),
        "name": str(obj.get("Name", "")).lstrip("/"),
        "image": cfg.get("Image") or obj.get("Image"),
        "image_id": obj.get("Image"),
        "state": state_obj.get("Status"),
        "health": health_obj.get("Status"),
        "restarts": obj.get("RestartCount", 0),
        "compose_labels": {
            k: v for k, v in labels_obj.items()
            if isinstance(k, str) and k.startswith("com.docker.compose.")
        },
        "mounts": mounts,
        "networks": sorted(nets_obj) if isinstance(nets_obj, dict) else [],
        "ports": projected_ports,
    }]


def _parse_compose_ps(raw_text):
    stripped = raw_text.strip()
    if not stripped:
        return []
    if stripped.startswith("["):
        arr = _json_loads_strict(stripped, "compose ps")
        return arr if isinstance(arr, list) else []
    rows = []
    for line in stripped.splitlines():
        line = line.strip()
        if line:
            rows.append(_json_loads_strict(line, "compose ps line"))
    return rows


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirects disabled", headers, fp)


def _local_http_call(method, path, *, timeout_seconds, body_bytes=None):
    url = f"http://127.0.0.1:8080{path}"
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), _NoRedirectHandler())
    headers = {"Accept": "application/json"}
    if method == "POST":
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body_bytes, headers=headers, method=method)
    try:
        with opener.open(req, timeout=timeout_seconds) as resp:
            status = getattr(resp, "status", None)
            if status is None:
                status = resp.getcode()
            if 300 <= status < 400:
                raise HelperError("local HTTP redirect refused")
            raw = resp.read(MAX_HTTP_BYTES + 1)
            if len(raw) > MAX_HTTP_BYTES:
                raise HelperError("local HTTP body exceeded cap")
            return status, _json_loads_strict(raw.decode("utf-8"), "local HTTP response")
    except urllib.error.HTTPError as exc:
        raise HelperError(f"local HTTP failed with status {exc.code}")
    except urllib.error.URLError as exc:
        raise HelperError(f"local HTTP transport error: {exc.reason}")


def _handle_operation(req):
    op = req["operation"]
    ops = req["operands"]
    timeout_s = req["inner_timeout"]
    clean_env = _clean_env()

    if op == "probe-prerequisites":
        b_clean, c_clean = _validate_bundle_root(ops["bundle_root"], ops["compose_file"])
        secret_fact = _validate_secret_root(
            ops["secret_root"],
            b_clean,
            expected_uid=ops.get("expected_uid"),
            expected_gid=ops.get("expected_gid"),
        )
        env_fact = None
        if ops.get("target_env_file"):
            _, env_fact = _validate_target_env(
                ops["target_env_file"],
                expected_uid=ops.get("expected_uid"),
                expected_gid=ops.get("expected_gid"),
                allow_0640=bool(ops.get("allow_env_0640", False)),
            )
        rc_dv, out_dv, _ = _run_cmd(["docker", "version", "--format", "json"], env=clean_env, timeout_seconds=timeout_s)
        if rc_dv != 0:
            raise HelperError("docker daemon inaccessible without elevated privileges")
        dv = _json_loads_strict(out_dv, "docker version")
        srv = dv.get("Server") if isinstance(dv, dict) else None
        if not isinstance(srv, dict):
            raise HelperError("docker daemon server info unavailable")
        os_name = str(srv.get("Os", "")).lower()
        arch_name = str(srv.get("Arch", "")).lower()
        rc_dc, out_dc, _ = _run_cmd(["docker", "compose", "version", "--short"], env=clean_env, timeout_seconds=timeout_s)
        if rc_dc != 0 or not out_dc.strip():
            raise HelperError("docker compose v2 unavailable without elevated privileges")
        rc_cf, out_cf, _ = _run_cmd(["docker", "ps", "-a", "--filter", "name=cloudflared", "--format", "{{.Names}}"], env=clean_env, timeout_seconds=timeout_s)
        cloudflared_containers = [line.strip() for line in out_cf.splitlines() if line.strip()] if rc_cf == 0 else []
        try:
            http_status, _ = _local_http_call("GET", "/health", timeout_seconds=min(timeout_s, 15))
            local_http = {"reachable": True, "status": http_status}
        except HelperError as exc:
            local_http = {"reachable": False, "detail": str(exc)}
        return {
            "python_version": ".".join(str(x) for x in sys.version_info[:3]),
            "uid": os.getuid(),
            "euid": os.geteuid(),
            "gid": os.getgid(),
            "unprivileged": os.geteuid() != 0,
            "platform": platform.system().lower(),
            "machine": platform.machine().lower(),
            "docker_os": os_name,
            "docker_arch": arch_name,
            "compose_version": out_dc.strip()[:64],
            "secret_root": secret_fact,
            "target_env": env_fact,
            "cloudflared_containers": cloudflared_containers,
            "local_http": local_http,
            "json_only_framing": True,
        }

    if op == "compose-config":
        b_clean, c_clean = _validate_bundle_root(ops["bundle_root"], ops["compose_file"])
        argv = [
            "docker", "compose", "--project-name", ops["project"],
            "--project-directory", b_clean, "-f", c_clean,
            "config", "--no-interpolate", "--format", "json",
        ]
        rc, out, err = _run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"compose config failed rc={rc}: {err[:240]}")
        return _project_compose_config(out, project=ops["project"], bundle_root=b_clean)

    if op in ("compose-ps", "status-query"):
        b_clean, c_clean = _validate_bundle_root(ops["bundle_root"], ops["compose_file"])
        argv = [
            "docker", "compose", "--project-name", ops["project"],
            "--project-directory", b_clean, "-f", c_clean,
            "ps", "--format", "json",
        ]
        if op == "status-query":
            argv.append(ops["service"])
        rc, out, err = _run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"{op} failed rc={rc}: {err[:240]}")
        rows = _parse_compose_ps(out)
        if op == "status-query":
            if len(rows) != 1 or not isinstance(rows[0], dict):
                raise HelperError("status-query expected exactly one container row")
            row = rows[0]
            cname = row.get("Name") or f"{ops['project']}-{ops['service']}-1"
            image_ref = row.get("Image")
            if not image_ref and cname:
                irc, iout, _ = _run_cmd(["docker", "inspect", cname], env=clean_env, timeout_seconds=timeout_s)
                if irc == 0:
                    proj = _project_inspect(iout, kind="container")
                    image_ref = proj[0].get("image")
            return {
                "service": ops["service"],
                "running": str(row.get("State", "")).lower() == "running",
                "healthy": str(row.get("Health", "")).lower() == "healthy",
                "container": cname,
                "image": image_ref or "",
            }
        return [
            {
                "service": r.get("Service"),
                "running": str(r.get("State", "")).lower() == "running",
                "healthy": str(r.get("Health", "")).lower() == "healthy",
                "container": r.get("Name"),
                "image": r.get("Image", ""),
            }
            for r in rows if isinstance(r, dict)
        ]

    if op == "inspect":
        kind = ops["inspect_kind"]
        target = ops["inspect_target"]
        if kind != "image" and not DOCKER_NAME_RE.match(target):
            raise HelperError("inspect target name invalid")
        argv = ["docker", "inspect", target]
        rc, out, err = _run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"docker inspect failed rc={rc}: {err[:240]}")
        return _project_inspect(out, kind=kind)

    if op in ("service-stop", "service-start", "service-create", "service-up"):
        b_clean, c_clean = _validate_bundle_root(ops["bundle_root"], ops["compose_file"])
        exec_env = clean_env
        if op in ("service-start", "service-create", "service-up"):
            if not ops.get("target_env_file"):
                raise HelperError(f"{op} requires validated target_env_file")
            parsed_env, _ = _validate_target_env(
                ops["target_env_file"],
                expected_uid=ops.get("expected_uid"),
                expected_gid=ops.get("expected_gid"),
                allow_0640=bool(ops.get("allow_env_0640", False)),
            )
            exec_env = _clean_env(parsed_env)
        base = [
            "docker", "compose", "--project-name", ops["project"],
            "--project-directory", b_clean, "-f", c_clean,
        ]
        if op == "service-stop":
            argv = [*base, "stop", ops["service"]]
        elif op == "service-start":
            argv = [*base, "start", ops["service"]]
        else:
            argv = [*base, "up", "--detach", "--no-deps", "--no-build", "--pull", "never", ops["service"]]
        rc, _, err = _run_cmd(argv, env=exec_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"{op} failed rc={rc}: {err[:240]}")
        return {"service": ops["service"], "action": op, "returncode": rc}

    if op == "container-rm":
        argv = ["docker", "rm", ops["container"]]
        rc, _, err = _run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"container-rm failed rc={rc}: {err[:240]}")
        return {"container": ops["container"], "returncode": rc}

    if op == "redis-healthcheck":
        argv = ["docker", "exec", ops["container"], "/bin/sh", "/usr/local/bin/redis-healthcheck.sh"]
        rc, out, err = _run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"redis-healthcheck failed rc={rc}: {err[:240]}")
        return {"container": ops["container"], "returncode": rc, "healthy": True, "detail": out.strip()[:120]}

    if op == "local-http-get":
        ep = ops["local_endpoint"]
        if ep in LOCAL_ENDPOINT_PATHS:
            path = LOCAL_ENDPOINT_PATHS[ep]
        else:
            tid = ops.get("task_id")
            if not isinstance(tid, str) or not TASK_ID_RE.match(tid):
                raise HelperError("task_id missing or invalid")
            suffix = {"task-result": "result", "task-collaboration": "collaboration", "task-children": "children"}[ep]
            path = f"/api/tasks/{tid}/{suffix}"
        status, body = _local_http_call("GET", path, timeout_seconds=timeout_s)
        return {"status": status, "body": body}

    if op == "local-http-post":
        if ops.get("local_endpoint") != "tasks-create":
            raise HelperError("local-http-post endpoint refused")
        probe_body = b'{"capability":"general","prompt":"recovery smoke probe"}'
        status, body = _local_http_call("POST", "/api/tasks", timeout_seconds=timeout_s, body_bytes=probe_body)
        return {"status": status, "body": body}

    raise HelperError(f"unsupported operation {op}")


def main():
    req_id = ""
    expected_sha = ""
    op = ""
    try:
        if len(sys.argv) != 2:
            raise HelperError("exact single v1 token argv required")
        req = _decode_token(sys.argv[1])
        req_id = req["request_id"]
        expected_sha = req["expected_helper_sha256"]
        op = req["operation"]
        result = _handle_operation(req)
        resp = {
            "schema_version": RESPONSE_SCHEMA_VERSION,
            "request_id": req_id,
            "helper_protocol_version": HELPER_PROTOCOL_VERSION,
            "helper_source_sha256": expected_sha,
            "operation": op,
            "ok": True,
            "result": result,
            "error": None,
        }
        sys.stdout.write(json.dumps(resp, separators=(",", ":"), allow_nan=False) + "\n")
        sys.stdout.flush()
        return 0
    except Exception as exc:
        resp = {
            "schema_version": RESPONSE_SCHEMA_VERSION,
            "request_id": req_id,
            "helper_protocol_version": HELPER_PROTOCOL_VERSION,
            "helper_source_sha256": expected_sha,
            "operation": op,
            "ok": False,
            "result": None,
            "error": str(exc)[:240],
        }
        sys.stdout.write(json.dumps(resp, separators=(",", ":"), allow_nan=False) + "\n")
        sys.stdout.flush()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
'''

HELPER_SOURCE_BYTES = HELPER_SOURCE.lstrip("\n").encode("utf-8")
if len(HELPER_SOURCE_BYTES) > MAX_HELPER_SOURCE_BYTES:
    raise RuntimeError("HELPER_SOURCE exceeds MAX_HELPER_SOURCE_BYTES")
HELPER_SOURCE_SHA256 = hashlib.sha256(HELPER_SOURCE_BYTES).hexdigest()


# --- Controlled subprocess environment (F13) --------------------------------

_ENV_ALLOWLIST_DEFAULTS = {
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    "TZ": "UTC0",
}
_ENV_ALLOWLIST_INHERITED = ("PATH", "HOME")
_ENV_ALLOWLIST_KEYS = frozenset([*_ENV_ALLOWLIST_DEFAULTS, *_ENV_ALLOWLIST_INHERITED])
_ENV_FALLBACK_PATH = "/usr/bin:/bin"


def build_subprocess_env(
    *,
    purpose: str,
    deployment_values: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build the exact subprocess environment for one reviewed purpose.

    The mapping always starts empty. A minimal non-secret allowlist is
    added: fixed deterministic locale defaults plus ``PATH``/``HOME``
    inherited from the operator environment when present and clean
    (otherwise a safe ``PATH`` fallback; ``HOME`` is then omitted).
    Parsed deployment values reach only the exact ``compose`` purpose;
    every other purpose refuses them, so deployment secrets never reach
    unrelated SSH, inspection, Git, or HTTP processes. Deployment keys
    colliding with the allowlist are refused rather than overridden, and
    precedence is deterministic: fixed defaults, then inherited
    ``PATH``/``HOME``, then (compose only) deployment values.
    """
    if purpose not in ("git", "ssh", "compose", "inspect", "http"):
        raise RecoveryError(f"unknown subprocess purpose refused: {purpose!r}")
    env: dict[str, str] = dict(_ENV_ALLOWLIST_DEFAULTS)
    for key in _ENV_ALLOWLIST_INHERITED:
        inherited = os.environ.get(key)
        if inherited is None:
            continue
        if "\x00" in inherited or _CONTROL_RE.search(inherited):
            raise RecoveryError(f"inherited {key} carries control characters; refusing")
        env[key] = inherited
    env.setdefault("PATH", _ENV_FALLBACK_PATH)
    if deployment_values is not None:
        if purpose != "compose":
            raise RecoveryError(
                f"deployment values refused for the {purpose} subprocess"
            )
        for key, val in deployment_values.items():
            if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
                raise RecoveryError(f"deployment env key refused: {sanitize_text(key)!r}")
            if not isinstance(val, str) or "\x00" in val:
                raise RecoveryError(f"deployment env value refused for {key}")
            if key in _ENV_ALLOWLIST_KEYS:
                raise RecoveryError(
                    f"deployment value must not override allowlisted {key}"
                )
            env[key] = val
    return env


# --- Docker/Compose safety and exact command translation (F7) ---------------

def refuse_prohibited_final_argv(argv: Sequence[str]) -> None:
    """Refuse prohibited Docker/Compose shapes on the final argv, not labels.

    Every production argv produced by the translator below passes
    through this check on its exact tokens. Substring matching is never
    used, so ``--no-build`` does not trip the ``--build`` refusal.
    ``--pull`` is accepted only when immediately paired with ``never``
    for service creation.
    """
    tokens = list(argv)
    if "compose" in tokens and "down" in tokens:
        raise RecoveryError("docker compose down is structurally refused")
    if "volume" in tokens and "rm" in tokens:
        raise RecoveryError("docker volume rm is structurally refused")
    for idx, token in enumerate(tokens):
        if token in ("--remove-orphans", "--build", "prune"):
            raise RecoveryError(f"prohibited compose token refused: {token}")
        if token == "--pull" and (idx + 1 >= len(tokens) or tokens[idx + 1] != "never"):
            raise RecoveryError("prohibited compose --pull policy; only '--pull never' allowed")
    if "prune" in tokens:
        raise RecoveryError("prohibited prune operation refused")


def build_compose_operation(
    *,
    action: str,
    project: str,
    service: str | None = None,
    image: str | None = None,
    container: str | None = None,
    extra: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Build one structured compose operation and validate its policy."""
    if action == "redis-healthcheck":
        if service not in (None, "redis"):
            raise RecoveryError("redis-healthcheck is allowed only for the Redis service")
        expected = exact_redis_container_name(project)
        if container != expected or (extra or {}).get("expected_container") != expected:
            raise RecoveryError("redis-healthcheck requires the exact expected Redis container")
        shape: dict[str, Any] = {
            "action": action,
            "project": project,
            "service": "redis",
            "image": image,
            "container": expected,
        }
        if extra:
            shape["extra"] = dict(extra)
        return shape
    if action == "probe-prerequisites":
        if project != EXPECTED_COMPOSE_PROJECT:
            raise RecoveryError("probe-prerequisites requires the exact governed project")
        shape = {
            "action": action,
            "project": project,
            "service": None,
            "image": None,
            "container": None,
        }
        if extra:
            shape["extra"] = dict(extra)
        return shape
    op = DockerOperation(
        action=action,
        project=project,
        service=service,
        image=image,
        container=container,
        remove_orphans=bool((extra or {}).get("remove_orphans", False)),
    )
    try:
        assess_docker_command(op)
    except GuardError as exc:
        raise RecoveryError(f"docker policy refusal: {exc}") from exc
    if action == "container-rm":
        expected = (extra or {}).get("expected_container")
        if expected is not None and container != expected:
            raise RecoveryError("only the exact expected Redis container can be removed")
        if service is not None and service != "redis":
            raise RecoveryError("container removal is allowed only for the Redis service")
    if action == "inspect":
        kind = (extra or {}).get("kind")
        target = (extra or {}).get("target")
        if kind not in ("volume", "image", "container"):
            raise RecoveryError("inspect requires a reviewed kind: volume, image, or container")
        if not isinstance(target, str) or not target:
            raise RecoveryError("inspect requires an explicit nonempty target")
        validate_docker_name(target, field=f"inspect-{kind}-target") if kind != "image" else None
    shape = {
        "action": action,
        "project": project,
        "service": service,
        "image": image,
        "container": container,
    }
    if extra:
        shape["extra"] = dict(extra)
    return shape


def translate_compose_operation_to_argv(
    operation: Mapping[str, Any],
    *,
    compose_file: str,
    project: str,
    project_directory: str | None = None,
) -> tuple[str, ...]:
    """Translate one approved structured operation to one exact bounded argv.

    Explicit argv arrays only: no shell, no ``sh -c``, no dynamically
    constructed command strings. The translation enforces an explicit
    Compose project, project directory, and file, no build, ``--pull never``
    on service creation, ``--no-interpolate`` on Compose config resolution,
    no ``--remove-orphans``, no compose down, no volume removal, no prune,
    only exact approved services, only the exact expected Redis container
    removal/healthcheck, and preserved volume/network identities. ``pull``
    is refused outright: recovery must never fetch images, so only
    pre-provisioned same-candidate pinned images are used.
    """
    if not isinstance(operation, Mapping):
        raise RecoveryError("compose operation must be a mapping")
    action = operation.get("action")
    op_project = operation.get("project")
    service = operation.get("service")
    container = operation.get("container")
    extra = operation.get("extra") or {}
    if not isinstance(extra, Mapping):
        raise RecoveryError("compose operation extra must be a mapping")
    if op_project != project or project != EXPECTED_COMPOSE_PROJECT:
        raise RecoveryError("compose translation requires the exact governed project")
    validate_path_role(compose_file, field="compose_file")
    resolved_dir = (
        validate_path_role(project_directory, field="project_directory")
        if project_directory is not None
        else str(Path(compose_file).parent)
    )
    compose_base = [
        "docker",
        "compose",
        "--project-name",
        project,
        "--project-directory",
        resolved_dir,
        "-f",
        compose_file,
    ]
    if action in ("service-stop", "service-create", "service-up", "service-start"):
        validate_service_name(service)
        if action == "service-stop":
            argv = [*compose_base, "stop", service]
        elif action == "service-start":
            argv = [*compose_base, "start", service]
        else:
            # Creation path: start-or-create without build, pull, or orphans.
            argv = [
                *compose_base,
                "up",
                "--detach",
                "--no-deps",
                "--no-build",
                "--pull",
                "never",
                service,
            ]
    elif action == "container-rm":
        if service != "redis":
            raise RecoveryError("container removal is allowed only for the Redis service")
        expected = exact_redis_container_name(project)
        if container != expected or extra.get("expected_container") != expected:
            raise RecoveryError("only the exact expected Redis container can be removed")
        argv = ["docker", "rm", container]
    elif action == "redis-healthcheck":
        if service not in (None, "redis"):
            raise RecoveryError("redis-healthcheck is allowed only for the Redis service")
        expected = exact_redis_container_name(project)
        if container != expected or extra.get("expected_container") != expected:
            raise RecoveryError("redis-healthcheck requires the exact expected Redis container")
        argv = ["docker", "exec", expected, *REDIS_HEALTHCHECK_ARGV]
    elif action == "status-query":
        validate_service_name(service)
        argv = [*compose_base, "ps", "--format", "json", service]
    elif action == "compose-config":
        argv = [*compose_base, "config", "--no-interpolate", "--format", "json"]
    elif action == "compose-ps":
        argv = [*compose_base, "ps", "--format", "json"]
    elif action == "inspect":
        kind = extra.get("kind")
        target = extra.get("target")
        if kind not in ("volume", "image", "container"):
            raise RecoveryError("inspect translation requires a reviewed kind")
        if not isinstance(target, str) or not target:
            raise RecoveryError("inspect translation requires an explicit target")
        argv = ["docker", "inspect", target]
    elif action == "probe-prerequisites":
        # Runs read-only prerequisite probes inside the ephemeral helper.
        argv = ["docker", "version", "--format", "json"]
    elif action == "pull":
        raise RecoveryError("image pulls are refused during recovery; pinned images only")
    else:
        raise RecoveryError(f"untranslatable compose action refused: {action!r}")
    validate_remote_argv(argv)
    refuse_prohibited_final_argv(argv)
    return tuple(argv)


def exact_redis_container_name(project: str) -> str:
    """Derive the exact expected Redis container name (no inference)."""
    if project != EXPECTED_COMPOSE_PROJECT:
        raise RecoveryError("Redis container derivation requires the exact project")
    return f"{project}-redis-1"


# --- Bounded production runners (real execution via mocked/live boundaries) -

class SubprocessLocalRunner:
    """Production local runner enforcing git-only argv, clean env, and bounded Popen."""

    def __init__(
        self,
        *,
        repository_root: str,
        process_factory: Any = None,
    ) -> None:
        self._repository_root = validate_path_role(
            repository_root, field="repository_root"
        )
        self._process_factory = process_factory

    def build_git(self, *args: str) -> tuple[str, ...]:
        """Return the exact git argv that production would execute."""
        return build_git_argv(self._repository_root, *args)

    def run(self, argv: Sequence[str], *, timeout_seconds: int) -> CommandResult:
        """Execute a bounded read-only local git command inside the repository."""
        validate_bounded_int("local timeout", timeout_seconds, 1, 240)
        tokens = tuple(argv)
        if len(tokens) < 4 or tokens[:3] != ("git", "-C", self._repository_root):
            raise RecoveryError("local runner accepts only repo-pinned git argv")
        expected = self.build_git(*tokens[3:])
        env = build_subprocess_env(purpose="git")
        rc, out, err = _run_bounded_subprocess(
            expected,
            env=env,
            stdin_bytes=b"",
            timeout_seconds=timeout_seconds,
            max_stdout_bytes=MAX_HELPER_RESPONSE_BYTES,
            max_stderr_bytes=65536,
            what="local git",
            process_factory=self._process_factory,
        )
        return CommandResult(
            argv=expected,
            exit_code=rc,
            stdout=out,
            stderr=err,
        )


class SystemSSHRunner:
    """Production unprivileged OpenSSH runner executing the ephemeral helper on stdin."""

    def __init__(
        self,
        *,
        ssh_target: str,
        port: int | None = None,
        identity_file: str | None = None,
        known_hosts_file: str | None = None,
        connect_timeout: int = SSH_CONNECT_TIMEOUT_SECONDS,
        process_factory: Any = None,
    ) -> None:
        self._user, self._host = split_ssh_target(ssh_target)
        if port is not None:
            validate_bounded_int("ssh port", port, 1, 65535)
        self._port = port
        self._identity_file = (
            validate_path_role(identity_file, field="ssh_identity_file")
            if identity_file is not None
            else None
        )
        self._known_hosts_file = (
            validate_path_role(known_hosts_file, field="ssh_known_hosts_file")
            if known_hosts_file is not None
            else None
        )
        self._connect_timeout = validate_bounded_int(
            "ssh connect timeout", connect_timeout, 1, 60
        )
        self._process_factory = process_factory

    @property
    def ssh_target(self) -> str:
        return f"{self._user}@{self._host}"

    @property
    def port(self) -> int | None:
        return self._port

    @property
    def identity_file(self) -> str | None:
        return self._identity_file

    @property
    def known_hosts_file(self) -> str | None:
        return self._known_hosts_file

    @property
    def connect_timeout(self) -> int:
        return self._connect_timeout

    def build_remote(self, remote_argv: Sequence[str]) -> tuple[str, ...]:
        """Return the exact hardened system-SSH argv."""
        return build_ssh_argv(
            self.ssh_target,
            remote_argv,
            port=self._port,
            identity_file=self._identity_file,
            known_hosts_file=self._known_hosts_file,
            connect_timeout=self._connect_timeout,
        )

    def run_helper(
        self,
        request_token: str,
        *,
        timeout_seconds: int,
        expected_request_id: str,
        expected_operation: str,
    ) -> dict[str, Any]:
        """Execute ``python3 -I - <token>`` over OpenSSH with ``HELPER_SOURCE`` on stdin."""
        validate_bounded_int("ssh timeout", timeout_seconds, 15, 240)
        decoded = decode_request_token(request_token)
        if decoded["request_id"] != expected_request_id:
            raise RecoveryError("request_id mismatch before SSH invocation")
        if decoded["operation"] != expected_operation:
            raise RecoveryError("operation mismatch before SSH invocation")
        if decoded["expected_helper_sha256"] != HELPER_SOURCE_SHA256:
            raise RecoveryError("expected_helper_sha256 mismatch before SSH invocation")
        if decoded["inner_timeout"] > timeout_seconds - 10:
            raise RecoveryError("helper inner timeout violates outer SSH headroom requirement")
        remote_cmd = ("python3", "-I", "-", request_token)
        ssh_argv = self.build_remote(remote_cmd)
        env = build_subprocess_env(purpose="ssh")
        unknown_on_err = expected_operation in HELPER_MUTATION_OPERATIONS
        rc, out, err = _run_bounded_subprocess(
            ssh_argv,
            env=env,
            stdin_bytes=HELPER_SOURCE_BYTES,
            timeout_seconds=timeout_seconds,
            max_stdout_bytes=MAX_HELPER_RESPONSE_BYTES,
            max_stderr_bytes=65536,
            what=f"ssh helper {expected_operation}",
            process_factory=self._process_factory,
            unknown_on_transport_error=unknown_on_err,
        )
        if not out.strip() and rc != 0:
            err_cls: type[RecoveryError] = (
                RunnerUnknownOutcomeError if unknown_on_err else RecoveryError
            )
            raise err_cls(
                f"ssh helper {expected_operation} failed rc={rc}: "
                f"{sanitize_text(err.decode('utf-8', errors='replace'), limit=200)}"
            )
        resp = validate_helper_response(
            out,
            expected_request_id=expected_request_id,
            expected_operation=expected_operation,
            expected_helper_sha256=HELPER_SOURCE_SHA256,
            unknown_on_failure=unknown_on_err,
        )
        if rc != 0 or not resp["ok"]:
            detail = sanitize_text(resp.get("error") or f"rc={rc}", limit=240)
            if unknown_on_err:
                raise RunnerUnknownOutcomeError(
                    f"ssh helper {expected_operation} failed after dispatch: {detail}"
                )
            raise RecoveryError(f"ssh helper {expected_operation} refused: {detail}")
        return resp

    def run(
        self,
        ssh_target: str,
        remote_argv: Sequence[str],
        *,
        timeout_seconds: int,
    ) -> CommandResult:
        """Accept only the closed fixed ``python3 -I - <v1.token>`` helper framing."""
        if ssh_target != self.ssh_target:
            raise RecoveryError("ssh target mismatch refused")
        tokens = tuple(remote_argv)
        if len(tokens) != 4 or tokens[:3] != ("python3", "-I", "-"):
            raise RecoveryError(
                "arbitrary SSH commands are refused; closed ephemeral helper protocol only"
            )
        decoded = decode_request_token(tokens[3])
        resp = self.run_helper(
            tokens[3],
            timeout_seconds=timeout_seconds,
            expected_request_id=decoded["request_id"],
            expected_operation=decoded["operation"],
        )
        return CommandResult(
            argv=tuple(remote_argv),
            exit_code=0,
            stdout=json.dumps(resp, separators=(",", ":"), allow_nan=False).encode("utf-8"),
            stderr=b"",
        )


class ProductionDockerRunner:
    """Production Docker runner submitting closed helper requests over a configured SSH runner."""

    def __init__(
        self,
        *,
        ssh: SystemSSHRunner,
        compose_file: str,
        project: str,
        bundle_root: str,
        deployment_root: str,
        secret_root: str,
        target_env_file: str | None = None,
        expected_uid: int | None = None,
        expected_gid: int | None = None,
        allow_env_0640: bool = False,
    ) -> None:
        if not isinstance(ssh, SystemSSHRunner):
            raise RecoveryError("Docker runner must reuse configured SystemSSHRunner")
        self._ssh = ssh
        self._compose_file = validate_path_role(compose_file, field="compose_file")
        if project != EXPECTED_COMPOSE_PROJECT:
            raise RecoveryError("Docker runner requires the exact governed project")
        self._project = project
        self._bundle_root = validate_path_role(bundle_root, field="bundle_root")
        self._deployment_root = validate_path_role(
            deployment_root, field="deployment_root"
        )
        self._secret_root = validate_path_role(secret_root, field="secret_root")
        self._target_env_file = (
            validate_path_role(target_env_file, field="target_env_file")
            if target_env_file is not None
            else None
        )
        self._expected_uid = expected_uid
        self._expected_gid = expected_gid
        self._allow_env_0640 = bool(allow_env_0640)

    def build_remote_argv(self, operation: Mapping[str, Any]) -> tuple[str, ...]:
        """Return the exact remote docker argv for one structured operation."""
        return translate_compose_operation_to_argv(
            operation,
            compose_file=self._compose_file,
            project=self._project,
            project_directory=self._bundle_root,
        )

    def build_request_token(
        self,
        operation: Mapping[str, Any],
        *,
        timeout_seconds: int,
        request_id: str | None = None,
    ) -> tuple[str, str, str]:
        """Validate operation policy and build an encoded ``v1.`` request token."""
        self.build_remote_argv(operation)
        action = str(operation.get("action"))
        operands: dict[str, Any] = {
            "project": self._project,
            "compose_file": self._compose_file,
            "bundle_root": self._bundle_root,
            "deployment_root": self._deployment_root,
            "secret_root": self._secret_root,
            "allow_env_0640": self._allow_env_0640,
        }
        if self._target_env_file is not None:
            operands["target_env_file"] = self._target_env_file
        if self._expected_uid is not None:
            operands["expected_uid"] = self._expected_uid
        if self._expected_gid is not None:
            operands["expected_gid"] = self._expected_gid
        if operation.get("service") is not None:
            operands["service"] = operation["service"]
        if operation.get("container") is not None:
            operands["container"] = operation["container"]
        extra = operation.get("extra") or {}
        if action == "inspect":
            operands["inspect_kind"] = extra.get("kind")
            operands["inspect_target"] = extra.get("target")
        req_id = request_id or uuid.uuid4().hex[:24]
        inner_timeout = derive_helper_inner_timeout(timeout_seconds)
        payload = {
            "schema_version": HELPER_REQUEST_SCHEMA_VERSION,
            "helper_protocol_version": HELPER_PROTOCOL_VERSION,
            "request_id": req_id,
            "expected_helper_sha256": HELPER_SOURCE_SHA256,
            "operation": action,
            "inner_timeout": inner_timeout,
            "operands": operands,
        }
        token = encode_request_token(payload)
        return token, req_id, action

    def run_compose(
        self, operation: Mapping[str, Any], *, timeout_seconds: int
    ) -> CommandResult:
        """Execute one closed Docker/Compose operation through the unprivileged SSH helper."""
        validate_bounded_int("docker timeout", timeout_seconds, 15, 240)
        token, req_id, action = self.build_request_token(
            operation, timeout_seconds=timeout_seconds
        )
        resp = self._ssh.run_helper(
            token,
            timeout_seconds=timeout_seconds,
            expected_request_id=req_id,
            expected_operation=action,
        )
        return CommandResult(
            argv=self.build_remote_argv(operation),
            exit_code=0,
            stdout=json.dumps(resp["result"], separators=(",", ":"), allow_nan=False).encode("utf-8"),
            stderr=b"",
        )


class TargetHelperHTTPRunner:
    """Target-local loopback HTTP runner routed through the unprivileged SSH helper."""

    def __init__(
        self,
        *,
        ssh: SystemSSHRunner,
        compose_file: str,
        project: str,
        bundle_root: str,
        deployment_root: str,
        secret_root: str,
    ) -> None:
        if not isinstance(ssh, SystemSSHRunner):
            raise RecoveryError("Target HTTP runner must reuse configured SystemSSHRunner")
        self._ssh = ssh
        self._compose_file = validate_path_role(compose_file, field="compose_file")
        if project != EXPECTED_COMPOSE_PROJECT:
            raise RecoveryError("Target HTTP runner requires the exact governed project")
        self._project = project
        self._bundle_root = validate_path_role(bundle_root, field="bundle_root")
        self._deployment_root = validate_path_role(deployment_root, field="deployment_root")
        self._secret_root = validate_path_role(secret_root, field="secret_root")

    def _parse_local_endpoint(self, url: str) -> tuple[str, str | None]:
        if not isinstance(url, str) or not url.startswith(f"{TARGET_LOCAL_BASE_URL}/"):
            raise RecoveryError(
                f"target-local HTTP is limited to {TARGET_LOCAL_BASE_URL}"
            )
        path = url[len(TARGET_LOCAL_BASE_URL):]
        if path == "/health":
            return "health", None
        if path == "/api/agents":
            return "agents", None
        if path == "/api/tasks":
            return "tasks-create", None
        for suffix, ep in (
            ("/result", "task-result"),
            ("/collaboration", "task-collaboration"),
            ("/children", "task-children"),
        ):
            if path.startswith("/api/tasks/") and path.endswith(suffix):
                tid = path[len("/api/tasks/"):-len(suffix)]
                validate_task_id_field(tid, field="target_http_task_id")
                return ep, tid
        raise RecoveryError("target-local HTTP path is outside the closed endpoint set")

    def _invoke(
        self,
        *,
        operation: str,
        endpoint: str,
        task_id: str | None,
        timeout_seconds: int,
    ) -> Any:
        validate_bounded_int("target http timeout", timeout_seconds, 15, 240)
        req_id = uuid.uuid4().hex[:24]
        operands: dict[str, Any] = {
            "project": self._project,
            "compose_file": self._compose_file,
            "bundle_root": self._bundle_root,
            "deployment_root": self._deployment_root,
            "secret_root": self._secret_root,
            "local_endpoint": endpoint,
        }
        if task_id is not None:
            operands["task_id"] = task_id
        payload = {
            "schema_version": HELPER_REQUEST_SCHEMA_VERSION,
            "helper_protocol_version": HELPER_PROTOCOL_VERSION,
            "request_id": req_id,
            "expected_helper_sha256": HELPER_SOURCE_SHA256,
            "operation": operation,
            "inner_timeout": derive_helper_inner_timeout(timeout_seconds),
            "operands": operands,
        }
        token = encode_request_token(payload)
        resp = self._ssh.run_helper(
            token,
            timeout_seconds=timeout_seconds,
            expected_request_id=req_id,
            expected_operation=operation,
        )
        result = resp.get("result")
        if not isinstance(result, Mapping) or "body" not in result:
            raise RecoveryError(f"target-local HTTP {endpoint} returned malformed envelope")
        return result["body"]

    def get(self, url: str, *, timeout_seconds: int) -> Any:
        endpoint, task_id = self._parse_local_endpoint(url)
        if endpoint == "tasks-create":
            raise RecoveryError("GET is refused on tasks-create endpoint")
        return self._invoke(
            operation="local-http-get",
            endpoint=endpoint,
            task_id=task_id,
            timeout_seconds=timeout_seconds,
        )

    def post(
        self, url: str, payload: Mapping[str, Any], *, timeout_seconds: int
    ) -> Any:
        endpoint, task_id = self._parse_local_endpoint(url)
        if endpoint != "tasks-create" or task_id is not None:
            raise RecoveryError("target-local POST is restricted to /api/tasks smoke probe")
        if not isinstance(payload, Mapping) or dict(payload) != {
            "prompt": "recovery smoke probe",
            "capability": "general",
        }:
            raise RecoveryError("target-local POST accepts only the fixed smoke-probe payload")
        return self._invoke(
            operation="local-http-post",
            endpoint="tasks-create",
            task_id=None,
            timeout_seconds=timeout_seconds,
        )


class _ExternalNoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Fail closed on every HTTP 3xx redirect (never follow authority changes)."""

    def redirect_request(self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str) -> Any:
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            "redirects are refused for external public ingress checks",
            headers,
            fp,
        )


class UrllibHTTPRunner:
    """Operator-side HTTPS-only external ingress runner (no proxy, no redirect, bounded)."""

    def __init__(
        self,
        *,
        allowed_authority: str | None = None,
        opener: Any = None,
    ) -> None:
        self._allowed_authority = allowed_authority.lower() if allowed_authority else None
        self._opener = opener

    def _build_opener(self) -> Any:
        if self._opener is not None:
            return self._opener
        return urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _ExternalNoRedirectHandler(),
        )

    def _validate_external_url(self, url: str) -> str:
        parsed_url = validate_public_url(url)
        parts = urllib.parse.urlsplit(parsed_url)
        if parts.scheme != "https":
            raise RecoveryError("external HTTP runner requires HTTPS")
        if self._allowed_authority is not None and parts.netloc.lower() != self._allowed_authority:
            raise RecoveryError(
                f"external URL authority mismatch: expected {self._allowed_authority}"
            )
        return parsed_url

    def run_get(self, url: str, *, timeout_seconds: int) -> Mapping[str, Any] | list[Any]:
        """Perform one bounded HTTPS GET without redirects, proxies, cookies, or retries."""
        validate_bounded_int("http timeout", timeout_seconds, 1, 240)
        safe_url = self._validate_external_url(url)
        req = urllib.request.Request(
            safe_url,
            headers={"Accept": "application/json"},
            method="GET",
        )
        opener = self._build_opener()
        try:
            with opener.open(req, timeout=timeout_seconds) as resp:
                status = getattr(resp, "status", None)
                if status is None:
                    status = resp.getcode()
                if not isinstance(status, int) or status < 200 or status >= 300:
                    raise RecoveryError(f"external HTTPS returned non-2xx status: {status}")
                headers = getattr(resp, "headers", None)
                if headers is not None:
                    items = list(headers.items())
                    if len(items) > MAX_HTTP_HEADERS:
                        raise RecoveryError("external HTTPS response exceeded header count cap")
                    total_hdr = sum(len(str(k)) + len(str(v)) for k, v in items)
                    if total_hdr > MAX_HTTP_HEADER_BYTES:
                        raise RecoveryError("external HTTPS response exceeded header size cap")
                raw = resp.read(MAX_HELPER_RESPONSE_BYTES + 1)
                if len(raw) > MAX_HELPER_RESPONSE_BYTES:
                    raise RecoveryError("external HTTPS response body exceeded cap")
        except RecoveryError:
            raise
        except urllib.error.HTTPError as exc:
            raise RecoveryError(
                f"external HTTPS check failed with HTTP {exc.code}: {sanitize_text(exc.reason)}"
            ) from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise RecoveryError(
                f"external HTTPS transport failed: {sanitize_text(exc)}"
            ) from exc
        try:
            text = raw.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise RecoveryError(f"external HTTPS response is not UTF-8: {exc}") from exc
        parsed = _json_loads_no_dups(text, what="external HTTPS response")
        if not isinstance(parsed, (dict, list)):
            raise RecoveryError("external HTTPS response must decode to JSON object or array")
        return parsed

    def get(self, url: str, *, timeout_seconds: int) -> Mapping[str, Any] | list[Any]:
        """Execute bounded HTTPS GET."""
        return self.run_get(url, timeout_seconds=timeout_seconds)

    def post(
        self, url: str, payload: Mapping[str, Any], *, timeout_seconds: int
    ) -> Mapping[str, Any]:
        """Refuse POST on the operator-side external ingress runner."""
        raise RecoveryError("external HTTPS runner does not allow POST mutations")


# --- Pre-production lock paths (lexical trust boundary, no realpath) ------

def _refuse_symlinked_ancestors_lexical(
    parent: Path, *, label: str = "lock"
) -> None:
    """Refuse symlinked or non-directory existing ancestor components.

    Mirrors the accepted lifecycle semantics without resolving through
    symlinks: every existing path component from the deepest
    self-resolving existing directory prefix (the platform anchor, so
    OS-level aliases above caller-controlled components do not cause
    false refusals) through the parent is ``lstat``-checked and must be
    a real directory. The caller-controlled path itself is never
    canonicalized with ``realpath``: resolving it would accept symlinked
    caller-controlled ancestors and weaken the trust boundary.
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
            raise RecoveryError(
                f"{label} ancestor component is unreadable: {current}"
            ) from exc
        if stat.S_ISLNK(component_stat.st_mode):
            raise RecoveryError(
                f"{label} ancestor component must not be a symlink: {current}"
            )
        if not stat.S_ISDIR(component_stat.st_mode):
            raise RecoveryError(
                f"{label} ancestor component is not a directory: {current}"
            )


def _validate_directory_parent(parent: Path, *, label: str) -> Path:
    """Require a preexisting real, non-symlink, non-world-writable directory."""
    _refuse_symlinked_ancestors_lexical(parent, label=label)
    if not os.path.lexists(parent):
        raise RecoveryError(f"{label} parent directory must preexist: {parent}")
    try:
        parent_stat = os.lstat(parent)
    except OSError as exc:
        raise RecoveryError(f"{label} parent is unreadable: {parent}: {exc}") from exc
    if stat.S_ISLNK(parent_stat.st_mode):
        raise RecoveryError(f"{label} parent must not be a symlink: {parent}")
    if not stat.S_ISDIR(parent_stat.st_mode):
        raise RecoveryError(f"{label} parent must be a real directory: {parent}")
    if stat.S_IMODE(parent_stat.st_mode) & stat.S_IWOTH:
        raise RecoveryError(f"{label} parent must not be world-writable: {parent}")
    return parent


def _validate_lock_parent(parent: Path) -> Path:
    """Require a preexisting real, non-symlink, non-world-writable lock directory."""
    return _validate_directory_parent(parent, label="lock")


def validate_evidence_parent(parent: Path) -> Path:
    """Validate an evidence parent directory lexically without realpath bypass (C3)."""
    return _validate_directory_parent(parent, label="evidence")


def validate_lock_path_for_acquire(lock_path: str | Path) -> str:
    """Validate an explicit absolute pre-production lock path for acquisition.

    The path itself must not exist in any form (symlink, file, or
    directory); its parent chain is validated lexically without
    ``realpath`` canonicalization.
    """
    text = validate_path_role(str(lock_path), field="lock_path")
    if text == PRODUCTION_LOCK_CANONICAL_PATH:
        raise RecoveryError("production lock path must remain untouched")
    if os.path.lexists(text):
        raise RecoveryError(
            "lock path already exists in any form and is retained; "
            "explicit human archival/removal is required before a new acquisition"
        )
    _validate_lock_parent(Path(text).parent)
    return text


def validate_lock_path_for_read(lock_path: str | Path) -> str:
    """Validate an explicit absolute pre-production lock path for reading."""
    text = validate_path_role(str(lock_path), field="lock_path")
    if text == PRODUCTION_LOCK_CANONICAL_PATH:
        raise RecoveryError("production lock path must remain untouched")
    _validate_lock_parent(Path(text).parent)
    try:
        file_stat = os.lstat(text)
    except OSError as exc:
        raise RecoveryError(f"retained lock evidence is missing: {text}: {exc}") from exc
    if stat.S_ISLNK(file_stat.st_mode):
        raise RecoveryError(f"retained lock must not be a symlink: {text}")
    if not stat.S_ISREG(file_stat.st_mode):
        raise RecoveryError(f"retained lock must be a regular file: {text}")
    return text


def validate_holder(holder: object) -> str:
    """Require the existing operator@host:operation holder contract."""
    try:
        return validate_authoritative_holder(holder)
    except (GuardError, ValueError, TypeError) as exc:
        raise RecoveryError(f"holder rejected: {sanitize_text(exc)}") from exc


def derive_lock_id(candidate_id: str) -> str:
    """Derive a deterministic lifecycle-valid lock ID for a candidate.

    The lifecycle lock ID is lowercase alphanumerics with interior
    hyphens only, while candidate IDs may carry uppercase, dots, and
    underscores. The exact candidate identity stays in the lock record's
    ``candidate_id`` field; the lock ID is only the lifecycle handle.
    """
    slug = re.sub(r"[^a-z0-9]+", "-", candidate_id.lower()).strip("-")
    slug = re.sub(r"-{2,}", "-", slug) or "candidate"
    return f"preprod-{slug[:56]}"


def _import_guard_lifecycle() -> Any:
    import scripts.candidate_production_guards as guards

    for name in (
        "acquire_lock",
        "read_lock",
        "heartbeat_lock",
        "mark_completed",
        "mark_interrupted",
    ):
        if not hasattr(guards, name):
            raise RecoveryError(f"deployment-lock lifecycle is missing {name}")
    return guards


def preprod_lock_record(
    *,
    lock_id: str,
    candidate_id: str,
    manifest_sha256: str,
    holder: str,
    now_iso: str,
    detail: str = "preprod recovery lock; next=stop-applications",
) -> dict[str, Any]:
    """Build a lock record through the accepted lifecycle schema."""
    validate_holder(holder)
    validate_manifest_digest_field(manifest_sha256)
    validate_candidate_field(candidate_id)
    _parse_lock_timestamp_text(now_iso)
    if len(detail) > MAX_DETAIL_CHARS:
        raise RecoveryError("lock detail exceeds the bounded length")
    return {
        "schema_version": LOCK_SCHEMA_VERSION,
        "lock_id": lock_id,
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha256,
        "holder": holder,
        "status": "active",
        "acquired_at": now_iso,
        "updated_at": now_iso,
        "detail": detail,
    }


# --- API response contracts (read-only validation, no behavior change) -------

EXPECTED_AGENT_IDS = ("worker-1", "research-agent-1", "research-agent-2", "analysis-agent-1")


def validate_health_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate the real ``/health`` shape (``{"status": "ok"}``)."""
    if not isinstance(payload, Mapping) or payload.get("status") != "ok":
        raise RecoveryError("orchestrator /health must report status ok")
    return {"status": "ok"}


def validate_agents_payload(payload: Any) -> list[dict[str, Any]]:
    """Validate the real ``/api/agents`` list shape and exact registration."""
    if not isinstance(payload, list) or not payload:
        raise RecoveryError("agent registry must be a nonempty list")
    seen: set[str] = set()
    for entry in payload:
        if not isinstance(entry, Mapping):
            raise RecoveryError("agent registry entries must be mappings")
        agent_id = entry.get("agent_id")
        if not isinstance(agent_id, str) or not agent_id.strip():
            raise RecoveryError("agent registry entries must carry agent_id")
        if agent_id in seen:
            raise RecoveryError(f"duplicate agent registration: {agent_id}")
        seen.add(agent_id)
    if set(seen) != set(EXPECTED_AGENT_IDS):
        raise RecoveryError(
            f"agent registration must be exactly {sorted(EXPECTED_AGENT_IDS)}; "
            f"observed {sorted(seen)}"
        )
    return [dict(e) for e in payload if isinstance(e, Mapping)]


def validate_task_result_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a task-result payload; ``sources=null`` is accepted."""
    if not isinstance(payload, Mapping):
        raise RecoveryError("task result must be a mapping")
    status = payload.get("status")
    if status not in ("completed", "succeeded", "success", "ok", "done"):
        raise RecoveryError("functional task did not complete")
    # sources may be null; full child status belongs to collaboration.
    return {
        "status": status,
        "sources": payload.get("sources"),
        "task_id": payload.get("task_id"),
    }


def validate_task_collaboration_payload(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a collaboration payload (bounded keys, real content)."""
    if not isinstance(payload, Mapping) or not payload:
        raise RecoveryError("task collaboration must be a nonempty mapping")
    keys = sorted(str(k) for k in payload)
    if len(keys) > 32:
        raise RecoveryError("task collaboration carries too many keys")
    for key in keys:
        if not key or len(key) > 128:
            raise RecoveryError("task collaboration key is malformed")
    return {"present": True, "keys": keys[:16], "key_count": len(keys)}


def validate_task_children_payload(
    payload: Mapping[str, Any], *, parent_task_id: str
) -> dict[str, Any]:
    """Validate the children shape: parent_task_id plus child_task_ids."""
    if not isinstance(payload, Mapping):
        raise RecoveryError("task children must be a mapping")
    if payload.get("parent_task_id") != parent_task_id:
        raise RecoveryError("task children parent_task_id mismatch")
    children = payload.get("child_task_ids")
    if not isinstance(children, list) or not all(isinstance(c, str) for c in children):
        raise RecoveryError("child_task_ids must be a list of strings")
    for child in children:
        validate_task_id_field(child, field="child_task_ids[]")
    return {"parent_task_id": parent_task_id, "child_count": len(children)}


def validate_status_fact(payload: Mapping[str, Any], *, field: str) -> dict[str, Any]:
    """Validate a Docker status-query fact (running, healthy, container, image)."""
    if not isinstance(payload, Mapping):
        raise RecoveryError(f"{field} status fact must be a mapping")
    for key in ("service", "running", "healthy", "container", "image"):
        if key not in payload:
            raise RecoveryError(f"{field} status fact is missing {key}")
    if type(payload["running"]) is not bool or type(payload["healthy"]) is not bool:
        raise RecoveryError(f"{field} status fact running/healthy must be booleans")
    validate_service_name(payload["service"])
    validate_docker_name(payload["container"], field=f"{field}-container")
    if not isinstance(payload["image"], str) or not payload["image"]:
        raise RecoveryError(f"{field} status fact image must be nonempty")
    return {
        "service": payload["service"],
        "running": payload["running"],
        "healthy": payload["healthy"],
        "container": payload["container"],
        "image": payload["image"],
    }


def validate_volume_fact(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a Docker volume-inspect fact (name, driver, mountpoint)."""
    if not isinstance(payload, Mapping):
        raise RecoveryError("volume fact must be a mapping")
    for key in ("name", "driver", "mountpoint"):
        if not isinstance(payload.get(key), str) or not payload[key]:
            raise RecoveryError(f"volume fact is missing {key}")
    validate_docker_name(payload["name"], field="volume-name")
    return {
        "name": payload["name"],
        "driver": payload["driver"],
        "mountpoint": payload["mountpoint"],
    }


def validate_container_fact(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a Docker container-inspect fact (id, image, mounts)."""
    if not isinstance(payload, Mapping):
        raise RecoveryError("container fact must be a mapping")
    if not isinstance(payload.get("image"), str) or not payload["image"]:
        raise RecoveryError("container fact is missing its image")
    mounts = payload.get("mounts")
    if not isinstance(mounts, list):
        raise RecoveryError("container fact mounts must be a list")
    for mount in mounts:
        if not isinstance(mount, Mapping) or not isinstance(mount.get("source"), str):
            raise RecoveryError("container fact mount entries must carry a source")
    return {"image": payload["image"], "mounts": [dict(m) for m in mounts]}


def validate_compose_config_fact(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Validate a compose-config fact (project name plus per-service images)."""
    if not isinstance(payload, Mapping):
        raise RecoveryError("compose config fact must be a mapping")
    project = payload.get("project_name")
    if project != EXPECTED_COMPOSE_PROJECT:
        raise RecoveryError("compose config project drift refused")
    services = payload.get("services")
    if not isinstance(services, Mapping):
        raise RecoveryError("compose config fact is missing its services map")
    return {"project_name": project, "services": dict(services)}


# --- Recovery state machine (exact-next transitions, conservative flags) -----

READ_ONLY = "READ_ONLY"
MUTATION_STARTED = "MUTATION_STARTED"
REDIS_WRITE_ASSUMED = "REDIS_WRITE_ASSUMED"

ATTEMPT_READ_ONLY = "READ_ONLY_THIS_ATTEMPT"
ATTEMPT_MUTATION_STARTED = "MUTATION_STARTED_THIS_ATTEMPT"
ATTEMPT_REDIS_WRITE_ASSUMED = "REDIS_WRITE_ASSUMED_THIS_ATTEMPT"

ENV_POSTURE_CLEAR = "NO_UNRESOLVED_PRIOR_LOCK_OBSERVED"
ENV_POSTURE_UNRESOLVED_PRIOR = "UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED"
ENV_POSTURE_MUTATION_ACTIVE = "ACTIVE_MUTATION_HUMAN_REVIEW_REQUIRED"
ENV_POSTURE_RECOVERED_PENDING_VERIFY = "RECOVERED_AWAITING_VERIFY"
ENV_POSTURE_VERIFIED = "VERIFIED_CLEAN"
ENV_POSTURE_UNVERIFIED_LOCK_OMITTED = "LOCK_RETENTION_UNVERIFIED"


class RecoveryState:
    """Phase-indexed recovery posture with exact-next transitions.

    The phase, flags, and failure marker are read-only properties: only
    :meth:`advance`, :meth:`mark_mutation_started`,
    :meth:`mark_redis_write_assumed`, :meth:`mark_failed`, and
    :meth:`seal` mutate state, and no path ever clears a mutation flag.
    ``advance`` accepts exactly the next phase: no forward skips, no
    backward moves, no duplicates, and nothing past the terminal seal.
    """

    __slots__ = (
        "_failure_phase",
        "_mutation_started",
        "_phase_index",
        "_redis_write_assumed",
        "_terminal",
    )

    def __init__(self) -> None:
        self._phase_index = 0
        self._mutation_started = False
        self._redis_write_assumed = False
        self._failure_phase: str | None = None
        self._terminal = False

    @property
    def phase(self) -> str:
        """The current phase name."""
        return RECOVERY_PHASES[self._phase_index]

    @property
    def mutation_started(self) -> bool:
        """Whether the first live-service stop call has been issued."""
        return self._mutation_started

    @property
    def redis_write_assumed(self) -> bool:
        """Whether replacement Redis creation has been issued."""
        return self._redis_write_assumed

    @property
    def failure_phase(self) -> str | None:
        """The phase recorded at failure, if any."""
        return self._failure_phase

    @property
    def is_terminal(self) -> bool:
        """Whether the terminal phase sealed the run."""
        return self._terminal

    def posture(self) -> str:
        """Return the conservative state-machine flag posture."""
        if self._redis_write_assumed:
            return REDIS_WRITE_ASSUMED
        if self._mutation_started:
            return MUTATION_STARTED
        return READ_ONLY

    def attempt_posture(self) -> str:
        """Return the explicitly attempt-scoped mutation posture (R6)."""
        if self._redis_write_assumed:
            return ATTEMPT_REDIS_WRITE_ASSUMED
        if self._mutation_started:
            return ATTEMPT_MUTATION_STARTED
        return ATTEMPT_READ_ONLY

    def advance(self, phase: str) -> None:
        """Advance to exactly the next phase; refuse everything else."""
        if self._terminal:
            raise RecoveryError("recovery is terminal; no further transition is permitted")
        if phase not in PHASE_INDEX:
            raise RecoveryError(f"unknown recovery phase: {phase}")
        if PHASE_INDEX[phase] != self._phase_index + 1:
            raise RecoveryError(
                f"phase transition refused: {self.phase!r} admits only "
                f"{RECOVERY_PHASES[self._phase_index + 1]!r} next, not {phase!r}"
            )
        self._phase_index += 1

    def mark_mutation_started(self) -> None:
        """Record MUTATION_STARTED; never clears and never advances alone."""
        self._mutation_started = True

    def mark_redis_write_assumed(self) -> None:
        """Record REDIS_WRITE_ASSUMED; requires MUTATION_STARTED first."""
        if not self._mutation_started:
            raise RecoveryError("REDIS_WRITE_ASSUMED requires MUTATION_STARTED first")
        self._redis_write_assumed = True

    def mark_failed(self) -> None:
        """Record the current phase as the failure phase."""
        self._failure_phase = self.phase

    def seal(self) -> None:
        """Seal the terminal phase; no further transition is permitted."""
        if self.phase != RECOVERY_PHASES[-1]:
            raise RecoveryError("only the terminal phase can seal the run")
        self._terminal = True


@dataclass
class RecoveryContext:
    """Injected-runner orchestration context (Checkpoint 2: fakes only)."""

    spec: dict[str, Any]
    local: LocalRunner
    ssh: SSHRunner
    docker: DockerRunner
    http: HTTPRunner
    external_http: HTTPRunner
    clock: Clock
    evidence: EvidenceWriter
    heartbeat_log: list[dict[str, str]] = field(default_factory=list)
    lock_path: str | None = None
    lock_id: str | None = None
    holder: str | None = None
    expected_uid: int | None = None
    expected_gid: int | None = None
    expected_updated_at: str | None = None

    def heartbeat(self, phase: str, *, detail: str | None = None) -> None:
        """Record a heartbeat; chain the real lifecycle once a lock is held.

        Before acquisition there is no retained lock, so the tick is only
        logged. From acquisition on, every call chains
        ``heartbeat_lock`` with the latest revision, so the single-updater
        contract holds and no long wait can silently exceed the
        300-second heartbeat rule: every bounded runner wait is shorter,
        polls heartbeat between attempts, and multi-call phases heartbeat
        between calls.
        """
        iso = self.clock.now_iso()
        self.heartbeat_log.append({"at": iso, "phase": phase})
        if self.expected_updated_at is None:
            return
        if self.lock_path is None or self.lock_id is None or self.holder is None:
            raise RecoveryError("retained-lock heartbeat requires lock identity")
        guards = _import_guard_lifecycle()
        try:
            updated = guards.heartbeat_lock(
                self.lock_path,
                expected_lock_id=self.lock_id,
                expected_candidate_id=self.spec["candidate_id"],
                expected_manifest_sha256=self.spec["manifest_sha256"],
                expected_holder=self.holder,
                expected_updated_at=self.expected_updated_at,
                now=iso,
                new_detail=detail if detail is not None else f"phase={phase}",
                expected_uid=self.expected_uid,
                expected_gid=self.expected_gid,
            )
        except (RecoveryError, GuardError, OSError) as exc:
            raise RecoveryError(
                f"retained-lock heartbeat failed at {phase}: {sanitize_text(exc)}"
            ) from exc
        self.expected_updated_at = updated.updated_at

    def heartbeat_gaps_ok(self, *, limit_seconds: int = LOCK_HEARTBEAT_INTERVAL_SECONDS) -> bool:
        """Check that no two consecutive heartbeat ticks exceed the limit."""
        instants = [_iso_to_dt(entry["at"]) for entry in self.heartbeat_log]
        return all(
            (later - earlier).total_seconds() <= limit_seconds
            for earlier, later in itertools.pairwise(instants)
        )


# --- Artifact assembly and verified handoff (F2) ----------------------------

def _check_closed_schema(document: Mapping[str, Any], *, keys: frozenset[str]) -> None:
    if not isinstance(document, Mapping):
        raise RecoveryError("artifact must be a JSON object")
    unknown = set(document) - set(keys) - {"artifact_digest"}
    if unknown:
        raise RecoveryError(f"artifact carries unexpected fields: {sorted(unknown)}")
    missing = set(keys) - set(document) - {"artifact_digest"}
    if missing:
        raise RecoveryError(f"artifact is missing required fields: {sorted(missing)}")


def build_inspect_artifact(
    *,
    spec: Mapping[str, Any],
    repo_fact: Mapping[str, Any],
    prerequisites: Mapping[str, Any] | None = None,
    attempt_posture: str = ATTEMPT_READ_ONLY,
    environment_posture: str = ENV_POSTURE_CLEAR,
    lock_caveat: str | None = None,
) -> dict[str, Any]:
    """Assemble the versioned inspect artifact bound to helper identity and posture."""
    doc: dict[str, Any] = {
        "artifact_type": INSPECT_ARTIFACT_TYPE,
        "schema_version": INSPECT_SCHEMA_VERSION,
        "helper_protocol_version": HELPER_PROTOCOL_VERSION,
        "helper_source_sha256": HELPER_SOURCE_SHA256,
        "candidate_id": spec["candidate_id"],
        "manifest_sha256": spec["manifest_sha256"],
        "source_commit": repo_fact.get("commit"),
        "clean_worktree": repo_fact.get("clean"),
        "repository_root": str(spec["repository_root"]),
        "bundle_root": str(spec["bundle_root"]),
        "deployment_root": str(spec["deployment_root"]),
        "secret_root": str(spec["secret_root"]),
        "compose_file": str(spec["compose_file"]),
        "compose_project": spec["compose_project"],
        "redis_volume": spec["redis_volume"],
        "network": spec["network"],
        "ssh_target": spec["ssh_target"],
        "expected_arch": spec["expected_arch"],
        "expected_images": dict(spec["expected_images"]),
        "known_general_task_id": spec["known_general_task_id"],
        "known_collaboration_id": spec["known_collaboration_id"],
        "known_child_ids": list(spec["known_child_ids"]),
        "cloudflared_expected_absent": spec["cloudflared_expected_absent"],
        "prerequisites": dict(prerequisites or {}),
        "attempt_posture": attempt_posture,
        "environment_posture": environment_posture,
        "lock_caveat": lock_caveat,
    }
    _check_closed_schema(doc, keys=INSPECT_ARTIFACT_KEYS)
    scan_for_secret_patterns(doc)
    doc["artifact_digest"] = canonical_hash(doc)
    return doc


def build_recover_artifact(
    *,
    spec: Mapping[str, Any],
    inspect_digest: str,
    state: RecoveryState,
    phase_history: Sequence[str],
    operations: Sequence[Mapping[str, Any]],
    verification_facts: Mapping[str, Any],
    lock_path: str,
    lock_id: str,
    holder: str,
    retained_evidence_path: str,
    secondary_failures: Sequence[Mapping[str, Any]],
    classification: str,
    environment_posture: str,
    lock_completed: bool,
) -> dict[str, Any]:
    """Assemble the versioned recover artifact (linked, helper-bound, bounded)."""
    doc: dict[str, Any] = {
        "artifact_type": RECOVER_ARTIFACT_TYPE,
        "schema_version": RECOVER_SCHEMA_VERSION,
        "helper_protocol_version": HELPER_PROTOCOL_VERSION,
        "helper_source_sha256": HELPER_SOURCE_SHA256,
        "candidate_id": spec["candidate_id"],
        "manifest_sha256": spec["manifest_sha256"],
        "inspect_digest": inspect_digest,
        "lock_path": lock_path,
        "lock_id": lock_id,
        "holder": holder,
        "phase_history": list(phase_history),
        "operations": [dict(op) for op in operations],
        "verification_facts": dict(verification_facts),
        "mutation_started": state.mutation_started,
        "redis_write_assumed": state.redis_write_assumed,
        "attempt_posture": state.attempt_posture(),
        "environment_posture": environment_posture,
        "failure_phase": state.failure_phase,
        "secondary_failures": [dict(entry) for entry in secondary_failures],
        "retained_evidence_path": retained_evidence_path,
        "final_classification": classification,
        "lock_completed": lock_completed,
    }
    _check_closed_schema(doc, keys=RECOVER_ARTIFACT_KEYS)
    scan_for_secret_patterns(doc)
    doc["artifact_digest"] = canonical_hash(doc)
    return doc


def build_verify_artifact(
    *,
    spec: Mapping[str, Any],
    recover_digest: str,
    checks: Mapping[str, Any],
    disposition: str,
    environment_posture: str,
    lock_caveat: str | None = None,
) -> dict[str, Any]:
    """Assemble the versioned verify artifact (linked, helper-bound, bounded)."""
    doc: dict[str, Any] = {
        "artifact_type": VERIFY_ARTIFACT_TYPE,
        "schema_version": VERIFY_SCHEMA_VERSION,
        "helper_protocol_version": HELPER_PROTOCOL_VERSION,
        "helper_source_sha256": HELPER_SOURCE_SHA256,
        "candidate_id": spec["candidate_id"],
        "manifest_sha256": spec["manifest_sha256"],
        "recover_digest": recover_digest,
        "checks": dict(checks),
        "attempt_posture": ATTEMPT_READ_ONLY,
        "environment_posture": environment_posture,
        "lock_caveat": lock_caveat,
        "final_disposition": disposition,
    }
    _check_closed_schema(doc, keys=VERIFY_ARTIFACT_KEYS)
    scan_for_secret_patterns(doc)
    doc["artifact_digest"] = canonical_hash(doc)
    return doc


def _load_artifact_file(path: str, *, expected_kind: str) -> dict[str, Any]:
    """Read and parse one artifact file without trusting its content."""
    validate_path_role(path, field="artifact_path")
    try:
        with open(path, "rb") as handle:
            raw = handle.read(MAX_EVIDENCE_BYTES + 1)
    except OSError as exc:
        raise RecoveryError(f"artifact is missing or unreadable: {path}: {exc}") from exc
    if len(raw) > MAX_EVIDENCE_BYTES:
        raise RecoveryError("artifact exceeds the accepted bounded size")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as exc:
        raise RecoveryError(f"artifact is malformed JSON: {sanitize_text(exc)}") from exc
    if not isinstance(document, dict):
        raise RecoveryError("artifact must be a JSON object")
    if document.get("artifact_type") != expected_kind:
        raise RecoveryError(
            f"artifact type mismatch: expected {expected_kind}, "
            f"observed {sanitize_text(document.get('artifact_type'), limit=80)!r}"
        )
    return document


def _verify_artifact_digest(
    document: Mapping[str, Any], *, expected_digest: str, digest_field: str
) -> str:
    """Recompute the canonical digest and compare with both recorded values."""
    validate_artifact_digest_field(document.get("artifact_digest"), field="artifact_digest")
    validate_artifact_digest_field(expected_digest, field="approved_digest")
    recomputed = canonical_hash(document)
    if recomputed != document["artifact_digest"]:
        raise RecoveryError("artifact digest mismatch: content was tampered with")
    if recomputed != expected_digest:
        raise RecoveryError("artifact digest mismatch: unapproved artifact supplied")
    return recomputed


def load_inspect_artifact(
    path: str, *, expected_digest: str, spec: Mapping[str, Any]
) -> dict[str, Any]:
    """Load and fully verify the exact approved inspect artifact.

    Refuses a missing artifact, malformed JSON, the wrong schema or
    artifact type, any digest mismatch or tampering, and every identity
    mismatch against the operator-supplied spec: candidate, manifest,
    host, project, volume, network, deployment, secret root, bundle,
    architecture, source commit, or image.
    """
    spec = validate_required_identities(spec, for_recover=False)
    document = _load_artifact_file(path, expected_kind=INSPECT_ARTIFACT_TYPE)
    _check_closed_schema(document, keys=INSPECT_ARTIFACT_KEYS)
    if document.get("schema_version") != INSPECT_SCHEMA_VERSION:
        raise RecoveryError("inspect artifact schema version mismatch")
    if document.get("helper_protocol_version") != HELPER_PROTOCOL_VERSION:
        raise RecoveryError("inspect artifact helper_protocol_version mismatch")
    if document.get("helper_source_sha256") != HELPER_SOURCE_SHA256:
        raise RecoveryError("inspect artifact helper_source_sha256 mismatch")
    digest = _verify_artifact_digest(
        document, expected_digest=expected_digest, digest_field="inspect_digest"
    )
    bindings: dict[str, Any] = dict(spec)
    for name in (
        "candidate_id",
        "manifest_sha256",
        "source_commit",
        "repository_root",
        "bundle_root",
        "deployment_root",
        "secret_root",
        "compose_file",
        "compose_project",
        "redis_volume",
        "network",
        "ssh_target",
        "expected_arch",
        "known_general_task_id",
        "known_collaboration_id",
        "cloudflared_expected_absent",
    ):
        if document.get(name) != bindings.get(name):
            raise RecoveryError(f"inspect artifact identity mismatch: {name}")
    if document.get("expected_images") != dict(bindings.get("expected_images", {})):
        raise RecoveryError("inspect artifact identity mismatch: expected_images")
    if document.get("known_child_ids") != list(bindings.get("known_child_ids", [])):
        raise RecoveryError("inspect artifact identity mismatch: known_child_ids")
    if document.get("clean_worktree") is not True:
        raise RecoveryError("inspect artifact does not certify a clean worktree")
    if document.get("attempt_posture") != ATTEMPT_READ_ONLY:
        raise RecoveryError("inspect artifact attempt_posture invalid")
    if document.get("environment_posture") not in (
        ENV_POSTURE_CLEAR,
        ENV_POSTURE_UNRESOLVED_PRIOR,
    ):
        raise RecoveryError("inspect artifact environment_posture invalid")
    document["artifact_digest"] = digest
    return document


def load_recover_artifact(
    path: str, *, expected_digest: str, spec: Mapping[str, Any]
) -> dict[str, Any]:
    """Load and fully verify the exact completed recover artifact.

    Refuses a missing artifact, malformed JSON, the wrong schema or
    artifact type, any digest mismatch or tampering, interrupted,
    failed, or incomplete recovery, and any identity mismatch against
    the operator-supplied spec.
    """
    spec = validate_required_identities(spec, for_recover=False)
    document = _load_artifact_file(path, expected_kind=RECOVER_ARTIFACT_TYPE)
    _check_closed_schema(document, keys=RECOVER_ARTIFACT_KEYS)
    if document.get("schema_version") != RECOVER_SCHEMA_VERSION:
        raise RecoveryError("recover artifact schema version mismatch")
    if document.get("helper_protocol_version") != HELPER_PROTOCOL_VERSION:
        raise RecoveryError("recover artifact helper_protocol_version mismatch")
    if document.get("helper_source_sha256") != HELPER_SOURCE_SHA256:
        raise RecoveryError("recover artifact helper_source_sha256 mismatch")
    digest = _verify_artifact_digest(
        document, expected_digest=expected_digest, digest_field="recover_digest"
    )
    for name in ("candidate_id", "manifest_sha256"):
        if document.get(name) != spec.get(name):
            raise RecoveryError(f"recover artifact identity mismatch: {name}")
    if document.get("failure_phase") is not None:
        raise RecoveryError(
            f"recover artifact records failure at {document.get('failure_phase')}; "
            "verify refuses interrupted or failed recovery"
        )
    if document.get("mutation_started") is not True:
        raise RecoveryError("recover artifact is malformed: mutation flag missing")
    if document.get("final_classification") != "RECOVERED-verify-required":
        raise RecoveryError("recover artifact is incomplete or not certified for verify")
    if list(document.get("phase_history", [])) != list(RECOVERY_PHASES):
        raise RecoveryError("recover artifact phase history is incomplete")
    if document.get("lock_completed") is not True:
        raise RecoveryError("recover artifact lock was not marked completed")
    document["artifact_digest"] = digest
    return document


# --- Hardened evidence writing (F11) ----------------------------------------

_TEMP_COUNTER = 0


def _verify_installed(path: str, expected: bytes) -> None:
    """Verify an installed evidence file: regular, mode 0600, exact content."""
    try:
        file_stat = os.lstat(path)
    except OSError as exc:
        raise RecoveryError(f"evidence verification failed for {path}: {exc}") from exc
    if stat.S_ISLNK(file_stat.st_mode):
        raise RecoveryError(f"evidence target must not be a symlink: {path}")
    if not stat.S_ISREG(file_stat.st_mode):
        raise RecoveryError(f"evidence target must be a regular file: {path}")
    if stat.S_IMODE(file_stat.st_mode) != 0o600:
        raise RecoveryError(f"evidence file mode must be exactly 0600: {path}")
    try:
        with open(path, "rb") as handle:
            observed = handle.read(MAX_EVIDENCE_BYTES + 1)
    except OSError as exc:
        raise RecoveryError(f"evidence verification failed for {path}: {exc}") from exc
    if observed != expected:
        raise RecoveryError(f"evidence content mismatch after install: {path}")


def atomic_write_json(path: str | Path, document: Mapping[str, Any]) -> str:
    """Deterministic atomic evidence write, mode 0600, no secrets, no overwrite.

    Refuses an existing target in any form (file, symlink, directory, or
    special file); refuses symlink, directory, and special-file targets;
    creates the temporary file exclusively in the same parent directory
    (never following a preexisting temporary symlink or file); writes
    the full content, fsyncs the file, atomically installs it, fsyncs
    the parent where the platform supports it, and verifies mode and
    content. Filesystem errors map to sanitized bounded errors, and
    operation-owned temporary files are cleaned up without touching
    unrelated files. Never silently overwrites artifacts.
    """
    scan_for_secret_patterns(document)
    payload = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode(
        "ascii"
    )
    if len(payload) > MAX_EVIDENCE_BYTES:
        raise RecoveryError("evidence exceeds the accepted bounded size")
    target = Path(validate_path_role(str(path), field="evidence_path"))
    parent = validate_evidence_parent(target.parent)
    if os.path.lexists(str(target)):
        raise RecoveryError(
            f"evidence target already exists in any form and is retained: {target}"
        )
    global _TEMP_COUNTER
    tmp_path: str | None = None
    tmp_fd: int | None = None
    for _ in range(EVIDENCE_TEMP_ATTEMPTS):
        _TEMP_COUNTER += 1
        candidate = parent / f"{target.name}.tmp.{os.getpid()}.{_TEMP_COUNTER}"
        try:
            tmp_fd = os.open(
                str(candidate), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
            )
        except FileExistsError:
            continue
        except OSError as exc:
            raise RecoveryError(f"evidence staging failed: {exc}") from exc
        tmp_path = str(candidate)
        break
    if tmp_path is None or tmp_fd is None:
        raise RecoveryError("evidence staging collided repeatedly; refusing")
    try:
        try:
            tmp_stat = os.fstat(tmp_fd)
        except OSError as exc:
            raise RecoveryError(f"evidence staging failed: {exc}") from exc
        if not stat.S_ISREG(tmp_stat.st_mode):
            raise RecoveryError(f"evidence temporary target is not a regular file: {tmp_path}")
        os.fchmod(tmp_fd, 0o600)
        view = memoryview(payload)
        while view:
            try:
                written = os.write(tmp_fd, view)
            except OSError as exc:
                raise RecoveryError(f"evidence write failed: {exc}") from exc
            if written <= 0:
                raise RecoveryError("evidence short write; refusing partial content")
            view = view[written:]
        try:
            os.fsync(tmp_fd)
        except OSError as exc:
            raise RecoveryError(f"evidence file fsync failed: {exc}") from exc
    except RecoveryError:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise
    finally:
        try:
            os.close(tmp_fd)
        except OSError:
            pass
    try:
        os.replace(tmp_path, str(target))
    except OSError as exc:
        try:
            os.unlink(tmp_path)
        except OSError:
            pass
        raise RecoveryError(f"evidence install failed: {exc}") from exc
    try:
        parent_fd = os.open(str(parent), os.O_RDONLY)
    except OSError as exc:
        raise RecoveryError(f"evidence parent is unreadable: {exc}") from exc
    try:
        try:
            os.fsync(parent_fd)
        except OSError as exc:
            raise RecoveryError(
                f"evidence parent fsync failed; install may be undurable: {exc}"
            ) from exc
    finally:
        os.close(parent_fd)
    os.chmod(str(target), 0o600)
    _verify_installed(str(target), payload)
    return canonical_hash(document)


class ProductionEvidenceWriter:
    """Production evidence writer backed by the hardened atomic writer."""

    def write_json(self, path: str, document: Mapping[str, Any]) -> str:
        """Write evidence atomically and return its canonical digest."""
        return atomic_write_json(path, document)


# --- Orchestration ------------------------------------------------------------

def _record_op(
    operations: list[dict[str, Any]],
    *,
    phase: str,
    kind: str,
    shape: Mapping[str, Any],
    outcome: str,
) -> None:
    operations.append(
        {"phase": phase, "kind": kind, "shape": dict(shape), "outcome": outcome}
    )


def _normalize_runner_error(exc: BaseException, *, what: str) -> RecoveryError:
    """Normalize any operational failure into a sanitized recovery error.

    Timeouts, connection loss, and explicit unknown outcomes become
    ``RunnerUnknownOutcomeError`` so the effect window stays conservative.
    Every other operational failure (runner, decoding, malformed output,
    HTTP, lock, filesystem, evidence-writer) becomes a sanitized
    ``RecoveryError``. ``KeyboardInterrupt`` and ``SystemExit`` are never
    normalized here: they propagate so success is never falsely reported.
    """
    if isinstance(exc, (KeyboardInterrupt, SystemExit)):
        raise exc
    if isinstance(exc, RecoveryError):
        return exc
    if isinstance(exc, (TimeoutError, ConnectionError)):
        return RunnerUnknownOutcomeError(
            f"{what} outcome unknown (timeout/connection): {sanitize_text(exc)}"
        )
    return RecoveryError(f"{what} failed: {sanitize_text(exc)}")


def _checked(result: CommandResult, *, what: str) -> bytes:
    if result.exit_code != 0:
        raise RecoveryError(f"{what} failed: {sanitize_text(result.stderr[:512])}")
    if result.truncated:
        raise RunnerUnknownOutcomeError(
            f"{what} output was truncated; effect window unknown, refusing to proceed"
        )
    return result.stdout


def _require_ok(result: CommandResult, *, what: str) -> None:
    """Fail closed on nonzero exit or truncated runner output."""
    if result.exit_code != 0:
        raise RecoveryError(f"{what} failed: {sanitize_text(result.stderr[:512])}")
    if result.truncated:
        raise RunnerUnknownOutcomeError(
            f"{what} output was truncated; effect window unknown, refusing to proceed"
        )


def _decode_json(stdout: bytes, *, what: str, limit: int = MAX_EVIDENCE_BYTES) -> Any:
    """Decode bounded runner stdout as JSON, failing closed on any defect."""
    if len(stdout) > limit:
        raise RecoveryError(f"{what} output exceeds the accepted bounded size")
    try:
        text = stdout.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise RecoveryError(f"{what} output is not decodable: {exc}") from exc
    try:
        return json.loads(text)
    except ValueError as exc:
        raise RecoveryError(f"{what} output is malformed: {sanitize_text(exc)}") from exc


def _decode_inspect_object(stdout: bytes, *, what: str) -> Mapping[str, Any]:
    """Decode a bare ``docker inspect`` JSON array to its single object."""
    payload = _decode_json(stdout, what=what)
    if not isinstance(payload, list) or len(payload) != 1:
        raise RecoveryError(f"{what} must return a single-element JSON array")
    if not isinstance(payload[0], Mapping):
        raise RecoveryError(f"{what} must return a single JSON object")
    return payload[0]


def check_repo_fact(ctx: RecoveryContext) -> dict[str, Any]:
    """Verify the exact local repository commit and a clean worktree."""
    commit_argv = build_git_argv(ctx.spec["repository_root"], "rev-parse", "HEAD")
    status_argv = build_git_argv(ctx.spec["repository_root"], "status", "--porcelain")
    try:
        commit_out = ctx.local.run(list(commit_argv), timeout_seconds=ctx.spec["phase_timeout"])
        status_out = ctx.local.run(list(status_argv), timeout_seconds=ctx.spec["phase_timeout"])
    except BaseException as exc:
        raise _normalize_runner_error(exc, what="git worktree fact") from exc
    try:
        commit = _checked(commit_out, what="git rev-parse HEAD").decode(
            "utf-8", errors="strict"
        ).strip()
        status = _checked(status_out, what="git status").decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise RecoveryError(f"git output is not decodable: {exc}") from exc
    if commit != ctx.spec["expected_source_commit"]:
        raise RecoveryError("wrong source commit")
    if status.strip():
        raise RecoveryError("dirty repository refused")
    return {"commit": commit, "clean": True}


def _validate_prerequisite_fact(
    prereq: Mapping[str, Any],
    *,
    expected_arch: str,
    require_target_env: bool,
) -> dict[str, Any]:
    """Fail closed with BLOCKED if any governed target prerequisite is absent."""
    if not isinstance(prereq, Mapping):
        raise RecoveryError("BLOCKED: target prerequisite probe returned non-mapping")
    if prereq.get("json_only_framing") is not True:
        raise RecoveryError("BLOCKED: clean non-interactive JSON-only SSH framing unavailable")
    py_ver = str(prereq.get("python_version") or "")
    try:
        parts = tuple(int(p) for p in py_ver.split(".")[:2])
    except ValueError as exc:
        raise RecoveryError(f"BLOCKED: invalid target python3 version {py_ver!r}") from exc
    if len(parts) < 2 or parts < MIN_TARGET_PYTHON:
        raise RecoveryError(
            f"BLOCKED: target python3 {py_ver!r} is below minimum {MIN_TARGET_PYTHON[0]}.{MIN_TARGET_PYTHON[1]}"
        )
    if prereq.get("unprivileged") is not True:
        raise RecoveryError("BLOCKED: target helper must execute as unprivileged SSH operator")
    exp_os, _, exp_cpu = expected_arch.partition("/")
    actual_os = str(prereq.get("docker_os") or "").lower()
    actual_arch = str(prereq.get("docker_arch") or "").lower()
    arch_ok = actual_os == exp_os.lower() and (
        actual_arch == exp_cpu.lower()
        or (exp_cpu == "arm64" and actual_arch in ("arm64", "aarch64"))
    )
    if not arch_ok:
        raise RecoveryError(
            f"BLOCKED: target platform {actual_os}/{actual_arch} does not match expected {expected_arch}"
        )
    if not isinstance(prereq.get("compose_version"), str) or not prereq["compose_version"].strip():
        raise RecoveryError("BLOCKED: docker compose v2 unavailable without sudo")
    secret_fact = prereq.get("secret_root")
    if not isinstance(secret_fact, Mapping) or secret_fact.get("leaf_count") != 6:
        raise RecoveryError("BLOCKED: stable secret_root non-secret metadata check incomplete")
    local_http = prereq.get("local_http")
    if not isinstance(local_http, Mapping) or local_http.get("reachable") is not True:
        raise RecoveryError("BLOCKED: target-local loopback http://127.0.0.1:8080 unreachable")
    if require_target_env and not isinstance(prereq.get("target_env"), Mapping):
        raise RecoveryError("BLOCKED: target deployment .env validation missing")
    return dict(prereq)


def run_inspect(ctx: RecoveryContext, *, inspect_artifact_path: str) -> dict[str, Any]:
    """Read-only inspect: validate identities, target prerequisites, and emit artifact."""
    spec = validate_required_identities(ctx.spec, for_recover=False)
    validate_path_role(inspect_artifact_path, field="inspect_artifact")
    repo_fact = check_repo_fact(ctx)
    if spec["source_commit"] != repo_fact.get("commit"):
        raise RecoveryError("inspect source commit does not match the worktree HEAD")
    prereq_op = build_compose_operation(
        action="probe-prerequisites", project=spec["compose_project"]
    )
    prereq_result = _docker_raw(
        ctx,
        prereq_op,
        what="inspect target prerequisites",
        timeout_seconds=spec["phase_timeout"],
    )
    prereq_fact = _validate_prerequisite_fact(
        _decode_json(prereq_result.stdout, what="inspect prerequisite probe"),
        expected_arch=spec["expected_arch"],
        require_target_env=bool(spec.get("target_env_file")),
    )
    lock_caveat: str | None = None
    env_posture = ENV_POSTURE_CLEAR
    if spec.get("lock_path"):
        lock_target = str(spec["lock_path"])
        try:
            guards = _import_guard_lifecycle()
            validated_lock = validate_lock_path_for_read(lock_target)
            assessment = guards.read_lock(
                validated_lock,
                now=ctx.clock.now_iso(),
                requested_candidate_id=spec["candidate_id"],
                requested_manifest_sha256=spec["manifest_sha256"],
                expected_uid=spec.get("expected_uid"),
                expected_gid=spec.get("expected_gid"),
            )
            status = getattr(assessment, "status", None)
            if status in ("active", "interrupted", "stale"):
                env_posture = ENV_POSTURE_UNRESOLVED_PRIOR
                lock_caveat = (
                    f"unresolved recovery lock present ({status}); "
                    "this inspect attempt is READ_ONLY_THIS_ATTEMPT, "
                    "but environment requires human review"
                )
        except (RecoveryError, GuardError, OSError) as exc:
            if os.path.lexists(lock_target):
                env_posture = ENV_POSTURE_UNRESOLVED_PRIOR
                lock_caveat = (
                    "existing retained lock evidence is unreadable or invalid; "
                    f"human review required: {sanitize_text(exc)}"
                )
            else:
                lock_caveat = None
    artifact = build_inspect_artifact(
        spec=spec,
        repo_fact=repo_fact,
        prerequisites=prereq_fact,
        attempt_posture=ATTEMPT_READ_ONLY,
        environment_posture=env_posture,
        lock_caveat=lock_caveat,
    )
    try:
        ctx.evidence.write_json(inspect_artifact_path, artifact)
    except BaseException as exc:
        raise _normalize_runner_error(exc, what="inspect evidence write") from exc
    return artifact


class _PollNotReady(Exception):
    """One poll attempt observed a negative or transient fact; keep polling."""


def _docker_invoke(
    ctx: RecoveryContext,
    spec: Mapping[str, Any],
    operation: Mapping[str, Any],
    *,
    what: str,
    phase: str,
    operations: list[dict[str, Any]],
    timeout_seconds: int,
) -> tuple[CommandResult, tuple[str, ...]]:
    """Translate one structured op to its exact argv and invoke the runner."""
    argv = translate_compose_operation_to_argv(
        operation,
        compose_file=spec["compose_file"],
        project=spec["compose_project"],
        project_directory=spec["bundle_root"],
    )
    try:
        result = ctx.docker.run_compose(operation, timeout_seconds=timeout_seconds)
    except BaseException as exc:
        raise _normalize_runner_error(exc, what=what) from exc
    _require_ok(result, what=what)
    _record_op(
        operations,
        phase=phase,
        kind="docker",
        shape={
            "action": operation.get("action"),
            "service": operation.get("service"),
            "argv": list(argv),
        },
        outcome="ok",
    )
    return result, argv


def _ssh_invoke(
    ctx: RecoveryContext,
    remote_argv: Sequence[str],
    *,
    what: str,
    phase: str,
    operations: list[dict[str, Any]],
    timeout_seconds: int,
) -> CommandResult:
    """Validate fixed remote argv and invoke the SSH runner."""
    validated = validate_remote_argv(remote_argv)
    try:
        result = ctx.ssh.run(
            ctx.spec["ssh_target"], list(validated), timeout_seconds=timeout_seconds
        )
    except BaseException as exc:
        raise _normalize_runner_error(exc, what=what) from exc
    _require_ok(result, what=what)
    _record_op(
        operations,
        phase=phase,
        kind="ssh",
        shape={"remote_argv": list(validated)},
        outcome="ok",
    )
    return result


def _http_get(
    runner: HTTPRunner,
    url: str,
    *,
    what: str,
    phase: str,
    operations: list[dict[str, Any]],
    timeout_seconds: int,
) -> Any:
    """Invoke one HTTP GET and record the bounded fact request."""
    try:
        payload = runner.get(url, timeout_seconds=timeout_seconds)
    except BaseException as exc:
        raise _normalize_runner_error(exc, what=what) from exc
    if not isinstance(payload, (Mapping, list)):
        raise RecoveryError(f"{what} returned a non-mapping non-list payload")
    _record_op(
        operations, phase=phase, kind="http",
        shape={"method": "GET", "url": url}, outcome="ok",
    )
    return payload


def _http_post(
    runner: HTTPRunner,
    url: str,
    payload: Mapping[str, Any],
    *,
    what: str,
    phase: str,
    operations: list[dict[str, Any]],
    timeout_seconds: int,
) -> Mapping[str, Any]:
    """Invoke one HTTP POST and record the bounded fact request."""
    try:
        answered = runner.post(url, payload, timeout_seconds=timeout_seconds)
    except BaseException as exc:
        raise _normalize_runner_error(exc, what=what) from exc
    if not isinstance(answered, Mapping):
        raise RecoveryError(f"{what} returned a non-mapping payload")
    _record_op(
        operations, phase=phase, kind="http",
        shape={"method": "POST", "url": url}, outcome="ok",
    )
    return answered


def _poll_with_heartbeat(
    ctx: RecoveryContext,
    *,
    label: str,
    attempts: int,
    what: str,
    exhausted_error: type[RecoveryError],
    try_fn: Any,
) -> dict[str, Any]:
    """Boundedly poll a read-only check, heartbeating between attempts.

    The check raises ``_PollNotReady`` for negative or transient facts
    (keep polling) and ``RecoveryError`` for fatal defects (abort now).
    Exhaustion raises the caller-selected conservative error, and every
    inter-attempt wait heartbeats, so no poll can silently exceed the
    300-second heartbeat rule.
    """
    last_note = "no attempts made"
    for attempt in range(1, attempts + 1):
        try:
            return try_fn(attempt)
        except _PollNotReady as exc:
            last_note = sanitize_text(exc)
            if attempt < attempts:
                ctx.heartbeat(label, detail=f"poll={label} attempt={attempt}")
                continue
            raise exhausted_error(
                f"{what} was not ready after {attempts} bounded polls: {last_note}"
            ) from exc
    raise exhausted_error(f"{what} polling exited without a verdict")


def run_recover(
    ctx: RecoveryContext,
    *,
    inspect_artifact_path: str,
    expected_inspect_digest: str,
    holder: str,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
) -> dict[str, Any]:
    """Run the complete reviewed 30-phase same-candidate recovery sequence."""
    uid, gid = validate_uid_gid_pair(expected_uid, expected_gid)
    spec = validate_required_identities(ctx.spec, for_recover=True)
    if not spec.get("lock_path"):
        raise RecoveryError("recover requires an explicit pre-production lock path")
    recover_path = ctx.spec.get("recover_artifact_path")
    validate_path_role(recover_path, field="recover_artifact")
    holder = validate_holder(holder)
    validate_artifact_digest_field(expected_inspect_digest, field="approved_inspect_digest")
    validate_path_role(inspect_artifact_path, field="inspect_artifact")
    inspect_doc = load_inspect_artifact(
        inspect_artifact_path, expected_digest=expected_inspect_digest, spec=spec
    )
    inspect_digest = inspect_doc["artifact_digest"]
    raw = ctx.spec
    state = RecoveryState()
    operations: list[dict[str, Any]] = []
    facts: dict[str, Any] = {}
    secondary: list[dict[str, Any]] = []
    history: list[str] = [state.phase]
    lock_id = derive_lock_id(spec["candidate_id"])
    guards = _import_guard_lifecycle()
    ctx.lock_path = spec["lock_path"]
    ctx.lock_id = lock_id
    ctx.holder = holder
    ctx.expected_uid = uid
    ctx.expected_gid = gid
    ctx.expected_updated_at = None
    phase_timeout = spec["phase_timeout"]
    http_timeout = spec["http_timeout"]
    poll_attempts = spec["poll_attempts"]
    preexisting_lock_unresolved = False

    def _phase(name: str) -> None:
        state.advance(name)
        history.append(name)
        ctx.heartbeat(name, detail=f"phase={name}")

    def _fail(exc: BaseException) -> dict[str, Any]:
        state.mark_failed()
        outcome = "unknown" if isinstance(exc, RunnerUnknownOutcomeError) else "failed"
        _record_op(
            operations, phase=state.phase, kind="failure",
            shape={"error": sanitize_text(exc)}, outcome=outcome,
        )
        if state.mutation_started:
            classification = "MUTATION_STARTED-human-review-required"
            env_posture = ENV_POSTURE_MUTATION_ACTIVE
        elif preexisting_lock_unresolved:
            classification = "READ_ONLY_THIS_ATTEMPT-refused-unresolved-prior-lock"
            env_posture = ENV_POSTURE_UNRESOLVED_PRIOR
        else:
            classification = "READ_ONLY_THIS_ATTEMPT-aborted-pre-mutation"
            env_posture = ENV_POSTURE_CLEAR
        retained_path = ctx.lock_path or ""
        # At or after MUTATION_STARTED, best-effort preserve the retained
        # lock as interrupted using the latest known revision. Refreshing
        # the revision first keeps optimistic-concurrency races
        # conservative; every secondary failure is recorded without ever
        # masking the primary failure.
        if state.mutation_started and ctx.expected_updated_at is not None:
            try:
                try:
                    assessment = guards.read_lock(
                        retained_path,
                        now=ctx.clock.now_iso(),
                        requested_candidate_id=spec["candidate_id"],
                        requested_manifest_sha256=spec["manifest_sha256"],
                        expected_uid=uid,
                        expected_gid=gid,
                    )
                    ctx.expected_updated_at = assessment.updated_at
                except (RecoveryError, GuardError, OSError) as read_exc:
                    secondary.append(
                        {"stage": "lock-refresh", "error": sanitize_text(read_exc)}
                    )
                updated = guards.mark_interrupted(
                    retained_path,
                    expected_lock_id=lock_id,
                    expected_candidate_id=spec["candidate_id"],
                    expected_manifest_sha256=spec["manifest_sha256"],
                    expected_holder=holder,
                    expected_updated_at=ctx.expected_updated_at,
                    now=ctx.clock.now_iso(),
                    new_detail=f"interrupted at {state.phase}; human review required",
                    expected_uid=uid,
                    expected_gid=gid,
                )
                ctx.expected_updated_at = updated.updated_at
            except (RecoveryError, GuardError, OSError) as mark_exc:
                secondary.append(
                    {"stage": "mark-interrupted", "error": sanitize_text(mark_exc)}
                )
        artifact = build_recover_artifact(
            spec=spec,
            inspect_digest=inspect_digest,
            state=state,
            phase_history=history,
            operations=operations,
            verification_facts=facts,
            lock_path=retained_path,
            lock_id=lock_id,
            holder=holder,
            retained_evidence_path=retained_path,
            secondary_failures=secondary,
            classification=classification,
            environment_posture=env_posture,
            lock_completed=False,
        )
        try:
            ctx.evidence.write_json(recover_path, artifact)
        except (KeyboardInterrupt, SystemExit):
            raise
        except Exception as write_exc:  # noqa: BLE001 - best effort; primary failure already recorded
            secondary.append(
                {"stage": "failure-evidence-write", "error": sanitize_text(write_exc)}
            )
            artifact["secondary_failures"] = list(secondary)
            artifact["artifact_digest"] = canonical_hash(artifact)
        return artifact

    try:
        # 1: verify-repo (initial phase): exact commit and clean worktree.
        commit_argv = build_git_argv(spec["repository_root"], "rev-parse", "HEAD")
        status_argv = build_git_argv(spec["repository_root"], "status", "--porcelain")
        repo_fact = check_repo_fact(ctx)
        _record_op(
            operations, phase="verify-repo", kind="local",
            shape={"commands": [list(commit_argv), list(status_argv)],
                   "commit": repo_fact.get("commit")},
            outcome="ok",
        )
        # 2: verify-candidate: re-assert exact bindings from the artifact.
        _phase("verify-candidate")
        for field in ("candidate_id", "manifest_sha256"):
            if spec[field] != inspect_doc.get(field):
                raise RecoveryError(f"candidate binding mismatch: {field}")
        _record_op(
            operations, phase="verify-candidate", kind="identity",
            shape={"candidate_id": spec["candidate_id"]}, outcome="ok",
        )
        # 3: verify-bundle-contract: arch, source, and images vs the artifact.
        _phase("verify-bundle-contract")
        for field in ("expected_arch", "source_commit"):
            if spec[field] != inspect_doc.get(field):
                raise RecoveryError(f"bundle contract mismatch: {field}")
        validate_image_map(inspect_doc.get("expected_images"))
        if dict(inspect_doc.get("expected_images", {})) != dict(spec["expected_images"]):
            raise RecoveryError("bundle contract mismatch: expected_images")
        _record_op(
            operations, phase="verify-bundle-contract", kind="validation",
            shape={"phase": "verify-bundle-contract"}, outcome="ok",
        )
        # 4: pre-recovery-evidence: fresh clean-worktree confirmation.
        _phase("pre-recovery-evidence")
        pre_fact = check_repo_fact(ctx)
        if pre_fact.get("commit") != spec["source_commit"]:
            raise RecoveryError("worktree HEAD drifted before recovery")
        _record_op(
            operations, phase="pre-recovery-evidence", kind="validation",
            shape={"commit": pre_fact.get("commit")}, outcome="ok",
        )
        # 5: validate-env: strict local or target-side parse plus atomic validation.
        _phase("validate-env")
        deployment_env = raw.get("deployment_env")
        if deployment_env is not None:
            if isinstance(deployment_env, bytes):
                parsed_env = parse_dotenv_bytes(deployment_env, source="deployment.env")
            elif isinstance(deployment_env, Mapping):
                parsed_env = {str(k): str(v) for k, v in deployment_env.items()}
            else:
                raise RecoveryError("deployment environment must be bytes or a string mapping")
            env_facts = validate_atomic_runtime_group(parsed_env)
        elif spec.get("target_env_file"):
            prereq_res = _docker_raw(
                ctx,
                build_compose_operation(
                    action="probe-prerequisites", project=spec["compose_project"]
                ),
                what="validate target deployment env",
                timeout_seconds=phase_timeout,
            )
            prereq_fact = _validate_prerequisite_fact(
                _decode_json(prereq_res.stdout, what="target env validation"),
                expected_arch=spec["expected_arch"],
                require_target_env=True,
            )
            target_env = prereq_fact["target_env"]
            runtime_group = target_env.get("runtime_group")
            if not isinstance(runtime_group, Mapping):
                raise RecoveryError("target .env runtime group validation missing")
            env_facts = dict(runtime_group)
        else:
            raise RecoveryError("recover requires the exact deployment environment or target_env_file")
        facts["env"] = env_facts
        _record_op(
            operations, phase="validate-env", kind="validation",
            shape={"provisioned": env_facts["provisioned"]}, outcome="ok",
        )
        # 6: validate-identities: host, lock holder, SSH options, project names.
        _phase("validate-identities")
        user, host = split_ssh_target(spec["ssh_target"])
        if f"{user}@{host}" != inspect_doc.get("ssh_target"):
            raise RecoveryError("SSH identity does not match the approved artifact")
        ssh_port = raw.get("ssh_port")
        if ssh_port is not None:
            validate_bounded_int("ssh port", ssh_port, 1, 65535)
        for key in ("ssh_identity_file", "ssh_known_hosts_file"):
            if raw.get(key) is not None:
                validate_path_role(raw[key], field=key)
        for field in ("compose_project", "redis_volume", "network"):
            if spec[field] != inspect_doc.get(field):
                raise RecoveryError(f"identity mismatch: {field}")
        _record_op(
            operations, phase="validate-identities", kind="validation",
            shape={"ssh_target": f"{user}@{host}"}, outcome="ok",
        )
        # 7: validate-inventory: exact services, container derivation, file.
        _phase("validate-inventory")
        for service in (*STOP_ORDER, *RECREATE_AGENT_SERVICES, "redis"):
            validate_service_name(service)
        redis_container = exact_redis_container_name(spec["compose_project"])
        validate_path_role(spec["compose_file"], field="compose_file")
        facts["inventory"] = {
            "redis_container": redis_container,
            "stops": list(STOP_ORDER),
            "agents": list(RECREATE_AGENT_SERVICES),
        }
        _record_op(
            operations, phase="validate-inventory", kind="validation",
            shape={"redis_container": redis_container}, outcome="ok",
        )
        # 8: acquire the explicit pre-production lock before MUTATION_STARTED.
        _phase("acquire-lock")
        try:
            lock_path = validate_lock_path_for_acquire(spec["lock_path"])
            ctx.lock_path = lock_path
            acquired_at = ctx.clock.now_iso()
            record = preprod_lock_record(
                lock_id=lock_id,
                candidate_id=spec["candidate_id"],
                manifest_sha256=spec["manifest_sha256"],
                holder=holder,
                now_iso=acquired_at,
            )
            acquired = guards.acquire_lock(
                lock_path, record, expected_uid=uid, expected_gid=gid
            )
            ctx.expected_updated_at = acquired.updated_at
        except (RecoveryError, GuardError, OSError) as exc:
            if os.path.lexists(str(spec["lock_path"])):
                preexisting_lock_unresolved = True
            raise RecoveryError(f"occupied or unresolved lock refuses recover: {exc}") from exc
        _record_op(
            operations, phase="acquire-lock", kind="lock",
            shape={"lock_path": lock_path, "lock_id": lock_id, "holder": holder},
            outcome="ok",
        )
        # 9: stop the five application services in deterministic order.
        # All stop operations are pre-translated (pure, no effect) then
        # MUTATION_STARTED is set and durably reflected in the retained
        # lock before the first live-service stop call is issued.
        _phase("stop-applications")
        stop_ops = [
            build_compose_operation(
                action="service-stop", project=spec["compose_project"], service=service
            )
            for service in STOP_ORDER
        ]
        for op in stop_ops:
            translate_compose_operation_to_argv(
                op,
                compose_file=spec["compose_file"],
                project=spec["compose_project"],
                project_directory=spec["bundle_root"],
            )
        state.mark_mutation_started()
        ctx.heartbeat("stop-applications", detail="MUTATION_STARTED next=stop:orchestrator")
        for service, op in zip(STOP_ORDER, stop_ops):
            _docker_invoke(
                ctx, spec, op, what=f"stop {service}", phase="stop-applications",
                operations=operations, timeout_seconds=phase_timeout,
            )
            ctx.heartbeat("stop-applications", detail=f"stopped {service}")
        # 10: confirm Redis is running and healthy before the transition.
        _phase("confirm-redis-running")
        status_op = build_compose_operation(
            action="status-query", project=spec["compose_project"], service="redis"
        )
        status_result, _ = _docker_invoke(
            ctx, spec, status_op, what="confirm-redis-running",
            phase="confirm-redis-running", operations=operations,
            timeout_seconds=phase_timeout,
        )
        redis_pre = validate_status_fact(
            _decode_json(status_result.stdout, what="redis status"), field="redis-pre"
        )
        if not redis_pre["running"] or not redis_pre["healthy"]:
            raise RecoveryError("Redis is not running and healthy before transition")
        if redis_pre["container"] != redis_container:
            raise RecoveryError("Redis container identity drifted before transition")
        if redis_pre["image"] != spec["expected_images"]["redis"]:
            raise RecoveryError("Redis image identity drifted before transition")
        facts["redis_pre"] = redis_pre
        # 11: stop Redis (already MUTATION_STARTED; outcome stays conservative).
        _phase("stop-redis")
        stop_redis_op = build_compose_operation(
            action="service-stop", project=spec["compose_project"], service="redis"
        )
        _docker_invoke(
            ctx, spec, stop_redis_op, what="stop-redis", phase="stop-redis",
            operations=operations, timeout_seconds=phase_timeout,
        )
        # 12: remove exactly the expected Redis container, once.
        _phase("remove-redis-container")
        rm_op = build_compose_operation(
            action="container-rm",
            project=spec["compose_project"],
            service="redis",
            container=redis_container,
            extra={"expected_container": redis_container},
        )
        rm_argv = translate_compose_operation_to_argv(
            rm_op,
            compose_file=spec["compose_file"],
            project=spec["compose_project"],
            project_directory=spec["bundle_root"],
        )
        try:
            rm_result = ctx.docker.run_compose(rm_op, timeout_seconds=phase_timeout)
        except BaseException as exc:
            raise _normalize_runner_error(exc, what="remove-redis-container") from exc
        _require_ok(rm_result, what="remove-redis-container")
        _record_op(
            operations, phase="remove-redis-container", kind="docker",
            shape={"action": "container-rm", "argv": list(rm_argv)}, outcome="ok",
        )
        # 13: confirm the preserved volume is present after removal.
        _phase("confirm-volume-preserved")
        volume_op = build_compose_operation(
            action="inspect",
            project=spec["compose_project"],
            extra={"kind": "volume", "target": spec["redis_volume"]},
        )
        volume_result, _ = _docker_invoke(
            ctx, spec, volume_op, what="confirm-volume-preserved",
            phase="confirm-volume-preserved", operations=operations,
            timeout_seconds=phase_timeout,
        )
        volume_pre = validate_volume_fact(
            _decode_inspect_object(volume_result.stdout, what="volume inspect")
        )
        if volume_pre["name"] != spec["redis_volume"]:
            raise RecoveryError("Redis volume identity changed after container removal")
        facts["volume_post_removal"] = volume_pre
        # 14: recreate Redis against the preserved volume. The write flag
        # is set and durably reflected before the create call is issued.
        _phase("recreate-redis")
        create_op = build_compose_operation(
            action="service-create", project=spec["compose_project"], service="redis"
        )
        translate_compose_operation_to_argv(
            create_op,
            compose_file=spec["compose_file"],
            project=spec["compose_project"],
            project_directory=spec["bundle_root"],
        )
        state.mark_redis_write_assumed()
        ctx.heartbeat("recreate-redis", detail="REDIS_WRITE_ASSUMED next=create:redis")
        _docker_invoke(
            ctx, spec, create_op, what="recreate-redis", phase="recreate-redis",
            operations=operations, timeout_seconds=phase_timeout,
        )
        # 15: bounded Redis health polling with heartbeats between attempts.
        _phase("wait-redis-health")

        def _try_redis_health(attempt: int) -> dict[str, Any]:
            op = build_compose_operation(
                action="status-query", project=spec["compose_project"], service="redis"
            )
            argv = translate_compose_operation_to_argv(
                op,
                compose_file=spec["compose_file"],
                project=spec["compose_project"],
                project_directory=spec["bundle_root"],
            )
            try:
                result = ctx.docker.run_compose(op, timeout_seconds=phase_timeout)
            except Exception as exc:
                raise _PollNotReady(f"redis health attempt {attempt}: {exc}") from exc
            _require_ok(result, what="redis health poll")
            fact = validate_status_fact(
                _decode_json(result.stdout, what="redis health"), field="redis-post"
            )
            if not fact["running"] or not fact["healthy"]:
                raise _PollNotReady(f"redis health attempt {attempt}: not ready")
            if fact["image"] != spec["expected_images"]["redis"]:
                raise RecoveryError("recreated Redis image identity mismatch")
            return {"fact": fact, "argv": list(argv), "attempts": attempt}

        redis_health = _poll_with_heartbeat(
            ctx, label="wait-redis-health", attempts=poll_attempts,
            what="recreated Redis health", exhausted_error=RecoveryError,
            try_fn=_try_redis_health,
        )
        facts["redis_post"] = redis_health["fact"]
        _record_op(
            operations, phase="wait-redis-health", kind="docker",
            shape={"argv": redis_health["argv"], "attempts": redis_health["attempts"]},
            outcome="ok",
        )
        # 16: Redis support healthcheck via exact bounded docker exec helper op.
        _phase("redis-support-healthcheck")
        healthcheck_op = build_compose_operation(
            action="redis-healthcheck",
            project=spec["compose_project"],
            service="redis",
            container=redis_container,
            extra={"expected_container": redis_container},
        )
        _docker_invoke(
            ctx,
            spec,
            healthcheck_op,
            what="redis-support-healthcheck",
            phase="redis-support-healthcheck",
            operations=operations,
            timeout_seconds=phase_timeout,
        )
        # 17: volume identity must be unchanged across recreation.
        _phase("verify-persisted-state")
        volume_op2 = build_compose_operation(
            action="inspect",
            project=spec["compose_project"],
            extra={"kind": "volume", "target": spec["redis_volume"]},
        )
        volume_result2, _ = _docker_invoke(
            ctx, spec, volume_op2, what="verify-persisted-state",
            phase="verify-persisted-state", operations=operations,
            timeout_seconds=phase_timeout,
        )
        volume_post = validate_volume_fact(
            _decode_inspect_object(volume_result2.stdout, what="volume re-inspect")
        )
        if volume_post != facts["volume_post_removal"]:
            raise RecoveryError("Redis volume identity changed across recreation")
        facts["volume_post_recreate"] = volume_post
        # 18: recreate the orchestrator against the same-candidate image.
        _phase("recreate-orchestrator")
        orch_op = build_compose_operation(
            action="service-create",
            project=spec["compose_project"],
            service="orchestrator",
        )
        _docker_invoke(
            ctx, spec, orch_op, what="recreate-orchestrator",
            phase="recreate-orchestrator", operations=operations,
            timeout_seconds=phase_timeout,
        )
        # 19: bounded orchestrator health polling (negative facts retry).
        _phase("wait-orchestrator-health")

        def _try_orchestrator_health(attempt: int) -> dict[str, Any]:
            try:
                payload = ctx.http.get(TARGET_HEALTH_URL, timeout_seconds=http_timeout)
            except Exception as exc:
                raise _PollNotReady(
                    f"orchestrator health attempt {attempt}: {exc}"
                ) from exc
            if not isinstance(payload, Mapping):
                raise RecoveryError("orchestrator health returned a non-mapping")
            if payload.get("status") != "ok":
                raise _PollNotReady(
                    f"orchestrator health attempt {attempt}: not ok"
                )
            return {"health": validate_health_payload(payload), "attempts": attempt}

        orch_health = _poll_with_heartbeat(
            ctx, label="wait-orchestrator-health", attempts=poll_attempts,
            what="orchestrator health", exhausted_error=RecoveryError,
            try_fn=_try_orchestrator_health,
        )
        facts["orchestrator_health"] = orch_health["health"]
        _record_op(
            operations, phase="wait-orchestrator-health", kind="http",
            shape={"method": "GET", "url": TARGET_HEALTH_URL,
                   "attempts": orch_health["attempts"]},
            outcome="ok",
        )
        # 20: recreate the four agents in deterministic order.
        _phase("recreate-agents")
        agent_ops = [
            build_compose_operation(
                action="service-create",
                project=spec["compose_project"],
                service=agent,
            )
            for agent in RECREATE_AGENT_SERVICES
        ]
        for op in agent_ops:
            translate_compose_operation_to_argv(
                op,
                compose_file=spec["compose_file"],
                project=spec["compose_project"],
                project_directory=spec["bundle_root"],
            )
        for agent, op in zip(RECREATE_AGENT_SERVICES, agent_ops):
            _docker_invoke(
                ctx, spec, op, what=f"recreate-{agent}", phase="recreate-agents",
                operations=operations, timeout_seconds=phase_timeout,
            )
            ctx.heartbeat("recreate-agents", detail=f"recreated {agent}")
        # 21: bounded agent-registration polling with exact registration.
        _phase("wait-agent-registration")

        def _try_agent_registration(attempt: int) -> dict[str, Any]:
            try:
                payload = ctx.http.get(TARGET_AGENTS_URL, timeout_seconds=http_timeout)
            except Exception as exc:
                raise _PollNotReady(
                    f"agent registration attempt {attempt}: {exc}"
                ) from exc
            if not isinstance(payload, list):
                raise RecoveryError("agent registry must be a list")
            try:
                agents = validate_agents_payload(payload)
            except RecoveryError as exc:
                raise _PollNotReady(
                    f"agent registration attempt {attempt}: {exc}"
                ) from exc
            return {"ids": sorted(e["agent_id"] for e in agents), "attempts": attempt}

        registration = _poll_with_heartbeat(
            ctx, label="wait-agent-registration", attempts=poll_attempts,
            what="agent registration", exhausted_error=RecoveryError,
            try_fn=_try_agent_registration,
        )
        facts["agents"] = registration["ids"]
        _record_op(
            operations, phase="wait-agent-registration", kind="http",
            shape={"method": "GET", "url": TARGET_AGENTS_URL,
                   "attempts": registration["attempts"]},
            outcome="ok",
        )
        # 22: six image identities plus the deployment identity, exact.
        _phase("verify-images")
        config_op = build_compose_operation(
            action="compose-config", project=spec["compose_project"]
        )
        config_result, _ = _docker_invoke(
            ctx, spec, config_op, what="verify-images", phase="verify-images",
            operations=operations, timeout_seconds=phase_timeout,
        )
        config_fact = validate_compose_config_fact(
            _decode_json(config_result.stdout, what="compose config")
        )
        observed_services = config_fact["services"]
        if set(observed_services) - {"cloudflared"} != set(SIX_SERVICE_ALLOWLIST):
            raise RecoveryError(
                "compose config must carry exactly the six governed services"
            )
        for service in SIX_SERVICE_ALLOWLIST:
            entry = observed_services[service]
            if not isinstance(entry, Mapping):
                raise RecoveryError(f"compose config entry for {service} is malformed")
            observed_image = entry.get("image")
            if observed_image != spec["expected_images"][service]:
                raise RecoveryError(f"image identity mismatch for {service}")
        facts["images"] = {s: observed_services[s].get("image") for s in SIX_SERVICE_ALLOWLIST}
        facts["deployment"] = {"project": config_fact["project_name"]}
        facts["compose_services"] = sorted(observed_services)
        # 23: Redis recreation and volume-attachment identity.
        _phase("verify-volume-attachment")
        container_op = build_compose_operation(
            action="inspect",
            project=spec["compose_project"],
            extra={"kind": "container", "target": redis_container},
        )
        container_result, _ = _docker_invoke(
            ctx, spec, container_op, what="verify-volume-attachment",
            phase="verify-volume-attachment", operations=operations,
            timeout_seconds=phase_timeout,
        )
        container_fact = validate_container_fact(
            _decode_inspect_object(container_result.stdout, what="container inspect")
        )
        if container_fact["image"] != spec["expected_images"]["redis"]:
            raise RecoveryError("recreated Redis container image mismatch")
        attached = [m["source"] for m in container_fact["mounts"]]
        if spec["redis_volume"] not in attached:
            raise RecoveryError("Redis volume is not attached to the recreated container")
        facts["volume_attachment"] = {
            "container": redis_container,
            "image": container_fact["image"],
            "volumes": attached,
        }
        # 24: exact persisted general task, collaboration, and child IDs.
        _phase("verify-persisted-collaboration")
        general_url = f"{TARGET_TASKS_URL}/{spec['known_general_task_id']}/result"
        general_payload = _http_get(
            ctx.http, general_url, what="persisted general task",
            phase="verify-persisted-collaboration", operations=operations,
            timeout_seconds=http_timeout,
        )
        general_result = validate_task_result_payload(general_payload)
        if general_result.get("task_id") != spec["known_general_task_id"]:
            raise RecoveryError("persisted general task identity mismatch")
        collab_id = spec["known_collaboration_id"]
        collab_payload = _http_get(
            ctx.http, f"{TARGET_TASKS_URL}/{collab_id}/collaboration",
            what="persisted collaboration", phase="verify-persisted-collaboration",
            operations=operations, timeout_seconds=http_timeout,
        )
        collab_result = validate_task_collaboration_payload(collab_payload)
        children_payload = _http_get(
            ctx.http, f"{TARGET_TASKS_URL}/{collab_id}/children",
            what="persisted collaboration children",
            phase="verify-persisted-collaboration", operations=operations,
            timeout_seconds=http_timeout,
        )
        children_result = validate_task_children_payload(
            children_payload, parent_task_id=collab_id
        )
        observed_children = children_payload.get("child_task_ids", [])
        if sorted(observed_children) != sorted(spec["known_child_ids"]):
            raise RecoveryError("persisted collaboration child IDs mismatch")
        facts["persisted_general"] = {
            "task_id": general_result.get("task_id"),
            "status": general_result.get("status"),
        }
        facts["persisted_collaboration"] = {
            "task_id": collab_id,
            "child_ids": sorted(observed_children),
            "child_count": children_result["child_count"],
            "collab_keys": collab_result["keys"],
        }
        # 25: fresh bounded functional task with conservative unknown handling.
        _phase("functional-task")
        created = _http_post(
            ctx.http, TARGET_TASKS_URL,
            {"prompt": "recovery smoke probe", "capability": "general"},
            what="functional task creation", phase="functional-task",
            operations=operations, timeout_seconds=http_timeout,
        )
        fresh_task_id = created.get("task_id")
        validate_task_id_field(fresh_task_id, field="functional_task_id")
        fresh_url = f"{TARGET_TASKS_URL}/{fresh_task_id}/result"

        def _try_functional_task(attempt: int) -> dict[str, Any]:
            try:
                payload = ctx.http.get(fresh_url, timeout_seconds=http_timeout)
            except Exception as exc:
                raise _PollNotReady(
                    f"functional task attempt {attempt}: {exc}"
                ) from exc
            if not isinstance(payload, Mapping):
                raise RecoveryError("functional task result must be a mapping")
            if payload.get("status") not in (
                "completed", "succeeded", "success", "ok", "done",
            ):
                raise _PollNotReady(
                    f"functional task attempt {attempt}: not complete"
                )
            checked = validate_task_result_payload(payload)
            return {"status": checked["status"], "attempts": attempt}

        functional = _poll_with_heartbeat(
            ctx, label="functional-task", attempts=poll_attempts,
            what="functional task completion",
            exhausted_error=RunnerUnknownOutcomeError,
            try_fn=_try_functional_task,
        )
        facts["functional_task"] = {"task_id": fresh_task_id, "status": functional["status"]}
        _record_op(
            operations, phase="functional-task", kind="http",
            shape={"method": "GET", "url": fresh_url, "attempts": functional["attempts"]},
            outcome="ok",
        )
        # 26: local ingress health plus agent evidence over the target runner.
        _phase("verify-local-ingress")
        local_health = validate_health_payload(
            _http_get(
                ctx.http, TARGET_HEALTH_URL, what="local ingress health",
                phase="verify-local-ingress", operations=operations,
                timeout_seconds=http_timeout,
            )
        )
        local_agents = validate_agents_payload(
            _http_get(
                ctx.http, TARGET_AGENTS_URL, what="local ingress agents",
                phase="verify-local-ingress", operations=operations,
                timeout_seconds=http_timeout,
            )
        )
        facts["local_ingress"] = {
            "health": local_health,
            "agent_ids": sorted(e["agent_id"] for e in local_agents),
        }
        # 27: external ingress over the operator-side runner only. Target
        # host HTTP can never substitute for this external proof.
        _phase("verify-external-ingress")
        external_health = validate_health_payload(
            _http_get(
                ctx.external_http, spec["public_base_url"] + "/health",
                what="external ingress health", phase="verify-external-ingress",
                operations=operations, timeout_seconds=http_timeout,
            )
        )
        external_agents = validate_agents_payload(
            _http_get(
                ctx.external_http, spec["public_base_url"] + "/api/agents",
                what="external ingress agents", phase="verify-external-ingress",
                operations=operations, timeout_seconds=http_timeout,
            )
        )
        facts["external_ingress"] = {
            "health": external_health,
            "agent_ids": sorted(e["agent_id"] for e in external_agents),
        }
        # 28: cloudflared before/after identity and noninterference.
        _phase("verify-cloudflared-noninterference")
        cloudflared_present = "cloudflared" in facts["compose_services"]
        if spec["cloudflared_expected_absent"] and cloudflared_present:
            raise RecoveryError("cloudflared service present despite expected absence")
        facts["cloudflared"] = {
            "expected_absent": spec["cloudflared_expected_absent"],
            "present": cloudflared_present,
            "inspect_had_cloudflared": "cloudflared" in inspect_doc.get("expected_images", {}),
        }
        _record_op(
            operations, phase="verify-cloudflared-noninterference", kind="validation",
            shape={"expected_absent": spec["cloudflared_expected_absent"],
                   "present": cloudflared_present},
            outcome="ok",
        )
        # 29: evidence checkpoint (the artifact is written once, below).
        _phase("emit-recovery-evidence")
        _record_op(
            operations, phase="emit-recovery-evidence", kind="evidence",
            shape={"inspect_digest": inspect_digest}, outcome="ok",
        )
        # 30: mark the retained lock completed, then write the artifact once
        # so lock_completed is durably true in the single stored evidence.
        _phase("mark-lock-completed")
        completed = guards.mark_completed(
            lock_path,
            expected_lock_id=lock_id,
            expected_candidate_id=spec["candidate_id"],
            expected_manifest_sha256=spec["manifest_sha256"],
            expected_holder=holder,
            expected_updated_at=ctx.expected_updated_at,
            now=ctx.clock.now_iso(),
            expected_uid=uid,
            expected_gid=gid,
        )
        ctx.expected_updated_at = completed.updated_at
        _record_op(
            operations, phase="mark-lock-completed", kind="lock",
            shape={"lock_path": lock_path, "lock_id": lock_id}, outcome="ok",
        )
        artifact = build_recover_artifact(
            spec=spec,
            inspect_digest=inspect_digest,
            state=state,
            phase_history=history,
            operations=operations,
            verification_facts=facts,
            lock_path=lock_path,
            lock_id=lock_id,
            holder=holder,
            retained_evidence_path=lock_path,
            secondary_failures=secondary,
            classification="RECOVERED-verify-required",
            environment_posture=ENV_POSTURE_RECOVERED_PENDING_VERIFY,
            lock_completed=True,
        )
        try:
            ctx.evidence.write_json(recover_path, artifact)
        except BaseException as exc:  # noqa: BLE001 - normalized below, KI/SystemExit re-raise
            if isinstance(exc, RecoveryError):
                return _fail(exc)
            return _fail(_normalize_runner_error(exc, what="recover evidence write"))
        state.seal()
        return artifact
    except (KeyboardInterrupt, SystemExit):
        # Never falsely report success: conservatively interrupt the
        # retained lock on the way out, then re-raise.
        if state.mutation_started and ctx.expected_updated_at is not None:
            try:
                guards.mark_interrupted(
                    ctx.lock_path or "",
                    expected_lock_id=lock_id,
                    expected_candidate_id=spec["candidate_id"],
                    expected_manifest_sha256=spec["manifest_sha256"],
                    expected_holder=holder,
                    expected_updated_at=ctx.expected_updated_at,
                    now=ctx.clock.now_iso(),
                    new_detail=(
                        f"interrupted at {state.phase} by operator signal; "
                        "human review required"
                    ),
                    expected_uid=uid,
                    expected_gid=gid,
                )
            except (RecoveryError, GuardError, OSError):
                pass
        raise
    except BaseException as exc:  # noqa: BLE001 - every operational failure needs retained evidence
        if isinstance(exc, RecoveryError):
            return _fail(exc)
        return _fail(_normalize_runner_error(exc, what=f"recover at {state.phase}"))


def run_verify(
    ctx: RecoveryContext, *, recover_artifact_path: str, expected_recover_digest: str
) -> dict[str, Any]:
    """Read-only verify bound to the exact completed recover artifact.

    Loads and validates the completed recover artifact, re-gathers every
    verification fact fresh, compares each fact with both the recover
    artifact record and the operator spec, and certifies ``verified`` only
    when every check passes and no unresolved retained lock remains.
    Unresolved lock evidence yields a refused disposition (facts still
    gathered); malformed, interrupted, failed, or mismatched recovery
    raises instead of certifying.
    """
    spec = validate_required_identities(ctx.spec, for_recover=False)
    verify_path = ctx.spec.get("verify_artifact_path")
    validate_path_role(verify_path, field="verify_artifact")
    validate_artifact_digest_field(expected_recover_digest, field="approved_recover_digest")
    validate_path_role(recover_artifact_path, field="recover_artifact")
    recover_doc = load_recover_artifact(
        recover_artifact_path, expected_digest=expected_recover_digest, spec=spec
    )
    recover_digest = recover_doc["artifact_digest"]
    recorded = recover_doc.get("verification_facts", {})
    if not isinstance(recorded, Mapping):
        raise RecoveryError("recover artifact verification facts are malformed")
    checks: dict[str, Any] = {}
    http_timeout = spec["http_timeout"]

    def _compare(name: str, fresh: Any, recorded_value: Any) -> None:
        if fresh != recorded_value:
            raise RecoveryError(f"verify fact drifted from recovery evidence: {name}")
        checks[name] = fresh

    def _tget(url: str, *, what: str) -> Any:
        try:
            return ctx.http.get(url, timeout_seconds=http_timeout)
        except BaseException as exc:
            raise _normalize_runner_error(exc, what=what) from exc

    def _eget(url: str, *, what: str) -> Any:
        try:
            return ctx.external_http.get(url, timeout_seconds=http_timeout)
        except BaseException as exc:
            raise _normalize_runner_error(exc, what=what) from exc

    # Fresh facts, each compared with the recovery record and the spec.
    fresh_health = validate_health_payload(
        _tget(TARGET_HEALTH_URL, what="verify orchestrator health")
    )
    checks["orchestrator_health"] = fresh_health["status"]
    fresh_agents = sorted(
        e["agent_id"]
        for e in validate_agents_payload(
            _tget(TARGET_AGENTS_URL, what="verify agent registry")
        )
    )
    _compare("agents", fresh_agents, recorded.get("agents"))
    if fresh_agents != sorted(EXPECTED_AGENT_IDS):
        raise RecoveryError("agent registration drifted from the exact four agents")
    config_payload = _decode_json(
        _docker_raw(
            ctx,
            build_compose_operation(
                action="compose-config", project=spec["compose_project"]
            ),
            what="verify compose config",
            timeout_seconds=spec["phase_timeout"],
        ).stdout,
        what="verify compose config",
    )
    config_fact = validate_compose_config_fact(config_payload)
    fresh_images = {
        service: config_fact["services"][service].get("image")
        for service in SIX_SERVICE_ALLOWLIST
        if isinstance(config_fact["services"][service], Mapping)
    }
    if set(fresh_images) != set(SIX_SERVICE_ALLOWLIST):
        raise RecoveryError("verify images are incomplete")
    _compare("images", fresh_images, recorded.get("images"))
    for service in SIX_SERVICE_ALLOWLIST:
        if fresh_images[service] != spec["expected_images"][service]:
            raise RecoveryError(f"verify image identity mismatch: {service}")
    _compare("deployment", {"project": config_fact["project_name"]}, recorded.get("deployment"))
    redis_container = exact_redis_container_name(spec["compose_project"])
    container_fact = validate_container_fact(
        _decode_inspect_object(
            _docker_raw(
                ctx,
                build_compose_operation(
                    action="inspect",
                    project=spec["compose_project"],
                    extra={"kind": "container", "target": redis_container},
                ),
                what="verify container inspect",
                timeout_seconds=spec["phase_timeout"],
            ).stdout,
            what="verify container inspect",
        )
    )
    attached = sorted(m["source"] for m in container_fact["mounts"])
    if spec["redis_volume"] not in attached:
        raise RecoveryError("verify volume attachment missing")
    _compare(
        "volume_attachment",
        {"container": redis_container, "volumes": attached},
        {
            "container": recorded.get("volume_attachment", {}).get("container"),
            "volumes": sorted(recorded.get("volume_attachment", {}).get("volumes", [])),
        }
        if isinstance(recorded.get("volume_attachment"), Mapping)
        else None,
    )
    if container_fact["image"] != spec["expected_images"]["redis"]:
        raise RecoveryError("verify Redis recreation image mismatch")
    general_payload = _tget(
        f"{TARGET_TASKS_URL}/{spec['known_general_task_id']}/result",
        what="verify persisted general task",
    )
    general_result = validate_task_result_payload(general_payload)
    _compare(
        "persisted_general",
        {"task_id": general_result.get("task_id"), "status": general_result.get("status")},
        recorded.get("persisted_general"),
    )
    collab_payload = _tget(
        f"{TARGET_TASKS_URL}/{spec['known_collaboration_id']}/collaboration",
        what="verify persisted collaboration",
    )
    validate_task_collaboration_payload(collab_payload)
    children_payload = _tget(
        f"{TARGET_TASKS_URL}/{spec['known_collaboration_id']}/children",
        what="verify persisted collaboration children",
    )
    children_result = validate_task_children_payload(
        children_payload, parent_task_id=spec["known_collaboration_id"]
    )
    fresh_children = sorted(children_payload.get("child_task_ids", []))
    _compare(
        "persisted_collaboration_children",
        fresh_children,
        recorded.get("persisted_collaboration", {}).get("child_ids")
        if isinstance(recorded.get("persisted_collaboration"), Mapping)
        else None,
    )
    if fresh_children != sorted(spec["known_child_ids"]):
        raise RecoveryError("verify collaboration child IDs mismatch")
    checks["persisted_collaboration_count"] = children_result["child_count"]
    fresh_functional = recorded.get("functional_task")
    if not isinstance(fresh_functional, Mapping) or not fresh_functional.get("task_id"):
        raise RecoveryError("recover artifact functional task record is malformed")
    functional_payload = _tget(
        f"{TARGET_TASKS_URL}/{fresh_functional['task_id']}/result",
        what="verify functional task result",
    )
    functional_result = validate_task_result_payload(functional_payload)
    _compare(
        "functional_task",
        {"task_id": functional_result.get("task_id"), "status": functional_result.get("status")},
        {"task_id": fresh_functional.get("task_id"), "status": fresh_functional.get("status")},
    )
    local_health = validate_health_payload(
        _tget(TARGET_HEALTH_URL, what="verify local ingress health")
    )
    checks["local_ingress"] = local_health["status"]
    external_health = validate_health_payload(
        _eget(spec["public_base_url"] + "/health", what="verify external ingress health")
    )
    external_agents = sorted(
        e["agent_id"]
        for e in validate_agents_payload(
            _eget(
                spec["public_base_url"] + "/api/agents",
                what="verify external ingress agents",
            )
        )
    )
    if external_agents != sorted(EXPECTED_AGENT_IDS):
        raise RecoveryError("external agent evidence drifted from the exact four agents")
    checks["external_ingress"] = {
        "health": external_health["status"],
        "agent_ids": external_agents,
    }
    if recorded.get("external_ingress", {}).get("agent_ids") != external_agents:
        raise RecoveryError("external agent evidence drifted from recovery evidence")
    cloudflared_present = "cloudflared" in config_fact["services"]
    if spec["cloudflared_expected_absent"] and cloudflared_present:
        raise RecoveryError("cloudflared service present despite expected absence")
    checks["cloudflared"] = {
        "expected_absent": spec["cloudflared_expected_absent"],
        "present": cloudflared_present,
    }
    # Retained-lock evidence: verify may gather facts while an
    # interrupted lock exists but must refuse to certify success while
    # any unresolved lock remains.
    lock_caveat: str | None = None
    unresolved: str | None = None
    if spec.get("lock_path"):
        try:
            guards = _import_guard_lifecycle()
            assessment = guards.read_lock(
                validate_lock_path_for_read(spec["lock_path"]),
                now=ctx.clock.now_iso(),
                requested_candidate_id=spec["candidate_id"],
                requested_manifest_sha256=spec["manifest_sha256"],
                expected_uid=spec.get("expected_uid"),
                expected_gid=spec.get("expected_gid"),
            )
            raw_status = str(getattr(assessment, "status", "unknown"))
            if raw_status in ("active", "interrupted", "stale"):
                unresolved = f"unresolved recovery lock present: {raw_status}"
                lock_caveat = unresolved
        except (RecoveryError, GuardError, OSError) as exc:
            unresolved = f"retained lock evidence unreadable: {sanitize_text(exc)}"
            lock_caveat = unresolved
        env_posture = ENV_POSTURE_UNRESOLVED_PRIOR if unresolved else ENV_POSTURE_VERIFIED
    else:
        lock_caveat = "no retained lock path supplied; retention unverified"
        env_posture = ENV_POSTURE_UNVERIFIED_LOCK_OMITTED
    disposition = "verified" if unresolved is None else "refused-unresolved-lock"
    artifact = build_verify_artifact(
        spec=spec,
        recover_digest=recover_digest,
        checks=checks,
        disposition=disposition,
        environment_posture=env_posture,
        lock_caveat=lock_caveat,
    )
    try:
        ctx.evidence.write_json(verify_path, artifact)
    except BaseException as exc:
        raise _normalize_runner_error(exc, what="verify evidence write") from exc
    return artifact


def _require_ok_result(result: CommandResult, *, what: str) -> CommandResult:
    """Fail closed on nonzero exit or truncated runner output (verify path)."""
    _require_ok(result, what=what)
    return result


def _docker_raw(
    ctx: RecoveryContext, operation: Mapping[str, Any], *, what: str, timeout_seconds: int
) -> CommandResult:
    """Invoke one Docker operation with normalized failure semantics."""
    try:
        result = ctx.docker.run_compose(operation, timeout_seconds=timeout_seconds)
    except BaseException as exc:
        raise _normalize_runner_error(exc, what=what) from exc
    return _require_ok_result(result, what=what)


# --- CLI (wired dispatch, validated before runner construction) --------------

RECOVER_HELP = """Mutation-capable same-candidate recovery (30 phases).

UNPRIVILEGED EPHEMERAL HELPER: Streams the reviewed stdlib-only Python
helper over hardened OpenSSH stdin as the operator account (no sudo).
Target stdout must stay clean JSON-only framed; unexpected shell
startup noise fails closed. Timeout or transport ambiguity leaves any
remote Docker/Compose child conservatively classified until human review.

ATTEMPT VS ENVIRONMENT POSTURE: Any READ_ONLY_THIS_ATTEMPT abort
reflects only the current invocation; if a prior retained recovery lock
records MUTATION_STARTED, REDIS_WRITE_ASSUMED, interrupted, stale, or
unreadable evidence, recover refuses and environment_posture remains
UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED.

MUTATION BOUNDARY: stopping the first application service sets
MUTATION_STARTED; creating replacement Redis sets REDIS_WRITE_ASSUMED.
Any failure or unknown outcome at or after MUTATION_STARTED requires
human review. There is no automatic retry, resume, recovery, cleanup,
restart, or rollback, and cross-candidate rollback is prohibited.

LOCK RETENTION: the retained pre-production lock (assuming a single
governed operator workstation) is never deleted, overwritten, released,
archived, or recovered by this tool. Completion or interruption is
marked on the latest revision with expected UID/GID parity.

ARTIFACT HANDOFF: recover loads the exact approved inspect artifact,
recomputes its digest and helper source SHA-256 binding, and refuses any
identity or digest mismatch. Verify checks the completed recover artifact.
"""

VERIFY_HELP = """Read-only recovery verification bound to one completed recover artifact.

Certifies 'verified' only when every fresh fact matches the recovery
evidence and the operator spec and no unresolved retained lock remains.
Unresolved lock evidence yields 'refused-unresolved-lock' with
UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED while keeping verify
attempt_posture READ_ONLY_THIS_ATTEMPT. Never mutates, never rolls back,
and never substitutes target-host HTTP for the operator-side HTTPS proof.
"""


def _add_identity_arguments(parser: argparse.ArgumentParser, *, need_lock_holder: bool) -> None:
    parser.add_argument("--repository-root", required=True)
    parser.add_argument("--expected-source-commit", required=True)
    parser.add_argument("--ssh-target", required=True)
    parser.add_argument("--ssh-port", type=int, default=None)
    parser.add_argument("--ssh-identity-file", default=None)
    parser.add_argument("--ssh-known-hosts-file", default=None)
    parser.add_argument("--candidate-id", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--bundle-root", required=True)
    parser.add_argument("--deployment-root", required=True)
    parser.add_argument("--stable-redis-secret-root", required=True)
    parser.add_argument("--compose-file", required=True)
    parser.add_argument("--compose-project", required=True)
    parser.add_argument("--redis-volume", required=True)
    parser.add_argument("--network", required=True)
    parser.add_argument("--expected-arch", required=True)
    parser.add_argument("--expected-image", action="append", default=[])
    parser.add_argument("--known-general-task-id", required=True)
    parser.add_argument("--known-collaboration-id", required=True)
    parser.add_argument("--known-child-id", action="append", default=[])
    parser.add_argument("--cloudflared-expected-absent", action="store_true")
    parser.add_argument("--public-base-url", required=True)
    parser.add_argument("--connect-timeout", type=int, default=SSH_CONNECT_TIMEOUT_SECONDS)
    parser.add_argument("--phase-timeout", type=int, default=REMOTE_PHASE_TIMEOUT_SECONDS)
    parser.add_argument("--http-timeout", type=int, default=HTTP_TIMEOUT_SECONDS)
    parser.add_argument("--poll-attempts", type=int, default=POLL_ATTEMPTS_DEFAULT)
    parser.add_argument("--poll-interval", type=int, default=POLL_INTERVAL_SECONDS_DEFAULT)
    parser.add_argument("--deployment-env-file", default=None)
    parser.add_argument("--target-env-file", default=None)
    parser.add_argument("--allow-target-env-0640", action="store_true")
    parser.add_argument("--expected-uid", type=int, default=None)
    parser.add_argument("--expected-gid", type=int, default=None)
    if need_lock_holder:
        parser.add_argument("--preprod-lock-path", required=True)
        parser.add_argument("--holder", required=True)
    else:
        parser.add_argument("--preprod-lock-path", default=None)


def _images_from_args(items: Sequence[str]) -> dict[str, str]:
    images: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise RecoveryError(f"expected image must use SERVICE=REF form: {item!r}")
        name, _, ref = item.partition("=")
        if name in images:
            raise RecoveryError(f"duplicate expected image refused: {name}")
        images[name] = ref
    return images


def _read_deployment_env_file(path: str | None) -> bytes | None:
    if path is None:
        return None
    validate_path_role(path, field="deployment_env_file")
    try:
        with open(path, "rb") as handle:
            raw = handle.read(MAX_EVIDENCE_BYTES + 1)
    except OSError as exc:
        raise RecoveryError(f"deployment environment file unreadable: {exc}") from exc
    if len(raw) > MAX_EVIDENCE_BYTES:
        raise RecoveryError("deployment environment file exceeds the bounded size")
    return raw


def build_spec_from_args(args: argparse.Namespace) -> dict[str, Any]:
    """Build and strictly validate the operator spec before runners exist."""
    known_child_ids = list(args.known_child_id or [])
    if len(set(known_child_ids)) != len(known_child_ids):
        raise RecoveryError("duplicate known child ID refused")
    spec: dict[str, Any] = {
        "repository_root": args.repository_root,
        "expected_source_commit": args.expected_source_commit,
        "ssh_target": args.ssh_target,
        "ssh_port": args.ssh_port,
        "ssh_identity_file": args.ssh_identity_file,
        "ssh_known_hosts_file": args.ssh_known_hosts_file,
        "candidate_id": args.candidate_id,
        "manifest_sha256": args.manifest_sha256,
        "bundle_root": args.bundle_root,
        "deployment_root": args.deployment_root,
        "secret_root": args.stable_redis_secret_root,
        "compose_file": args.compose_file,
        "compose_project": args.compose_project,
        "redis_volume": args.redis_volume,
        "network": args.network,
        "expected_arch": args.expected_arch,
        "expected_images": _images_from_args(args.expected_image or []),
        "known_general_task_id": args.known_general_task_id,
        "known_collaboration_id": args.known_collaboration_id,
        "known_child_ids": known_child_ids,
        "cloudflared_expected_absent": bool(args.cloudflared_expected_absent),
        "public_base_url": args.public_base_url,
        "lock_path": getattr(args, "preprod_lock_path", None),
        "connect_timeout": args.connect_timeout,
        "phase_timeout": args.phase_timeout,
        "http_timeout": args.http_timeout,
        "poll_attempts": args.poll_attempts,
        "poll_interval": args.poll_interval,
        "target_env_file": getattr(args, "target_env_file", None),
        "allow_env_0640": bool(getattr(args, "allow_target_env_0640", False)),
        "expected_uid": getattr(args, "expected_uid", None),
        "expected_gid": getattr(args, "expected_gid", None),
    }
    deployment_env = _read_deployment_env_file(args.deployment_env_file)
    if deployment_env is not None:
        spec["deployment_env"] = deployment_env
    validated = validate_required_identities(
        spec, for_recover=getattr(args, "need_recover", False)
    )
    validated["lock_path"] = spec["lock_path"]
    validated["ssh_port"] = spec["ssh_port"]
    validated["ssh_identity_file"] = spec["ssh_identity_file"]
    validated["ssh_known_hosts_file"] = spec["ssh_known_hosts_file"]
    if spec.get("deployment_env") is not None:
        validated["deployment_env"] = spec["deployment_env"]
    return validated


def build_parser() -> argparse.ArgumentParser:
    """Build the exact public CLI: inspect, recover, verify."""
    parser = argparse.ArgumentParser(
        prog="candidate_preprod_recovery",
        description=(
            "ADR-0016 Increment 5 same-candidate pre-production recovery tooling "
            "(unprivileged ephemeral helper over hardened OpenSSH stdin; "
            "attempt-scoped READ_ONLY_THIS_ATTEMPT vs environment posture)."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)
    inspect_p = sub.add_parser(
        "inspect",
        help="read-only pre-recovery inspection and target prerequisite probe",
    )
    _add_identity_arguments(inspect_p, need_lock_holder=False)
    inspect_p.add_argument("--inspect-artifact", required=True)
    inspect_p.add_argument("--recover-artifact", default=None)
    inspect_p.add_argument("--verify-artifact", default=None)
    recover_p = sub.add_parser(
        "recover",
        help="mutation-capable same-candidate recovery",
        description=RECOVER_HELP,
    )
    _add_identity_arguments(recover_p, need_lock_holder=True)
    recover_p.add_argument("--inspect-artifact", required=True)
    recover_p.add_argument("--approved-inspect-digest", required=True)
    recover_p.add_argument("--recover-artifact", required=True)
    recover_p.add_argument("--verify-artifact", default=None)
    verify_p = sub.add_parser(
        "verify",
        help="read-only recovery verification",
        description=VERIFY_HELP,
    )
    _add_identity_arguments(verify_p, need_lock_holder=False)
    verify_p.add_argument("--inspect-artifact", default=None)
    verify_p.add_argument("--recover-artifact", required=True)
    verify_p.add_argument("--approved-recover-digest", required=True)
    verify_p.add_argument("--verify-artifact", required=True)
    return parser


def build_runner_bundle(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Construct the configured production runner bundle after CLI validation.

    ``ProductionDockerRunner`` and ``TargetHelperHTTPRunner`` both reuse
    the fully configured ``SystemSSHRunner`` (preserving port, identity
    file, known-hosts file, and connect timeout). External ingress runs
    solely through ``UrllibHTTPRunner`` pinned to ``public_base_url``.
    """
    ssh = SystemSSHRunner(
        ssh_target=spec["ssh_target"],
        port=spec.get("ssh_port"),
        identity_file=spec.get("ssh_identity_file"),
        known_hosts_file=spec.get("ssh_known_hosts_file"),
        connect_timeout=spec["connect_timeout"],
    )
    public_authority = urllib.parse.urlsplit(spec["public_base_url"]).netloc
    return {
        "local": SubprocessLocalRunner(repository_root=spec["repository_root"]),
        "ssh": ssh,
        "docker": ProductionDockerRunner(
            ssh=ssh,
            compose_file=spec["compose_file"],
            project=spec["compose_project"],
            bundle_root=spec["bundle_root"],
            deployment_root=spec["deployment_root"],
            secret_root=spec["secret_root"],
            target_env_file=spec.get("target_env_file"),
            expected_uid=spec.get("expected_uid"),
            expected_gid=spec.get("expected_gid"),
            allow_env_0640=bool(spec.get("allow_env_0640", False)),
        ),
        "http": TargetHelperHTTPRunner(
            ssh=ssh,
            compose_file=spec["compose_file"],
            project=spec["compose_project"],
            bundle_root=spec["bundle_root"],
            deployment_root=spec["deployment_root"],
            secret_root=spec["secret_root"],
        ),
        "external_http": UrllibHTTPRunner(allowed_authority=public_authority),
        "clock": SystemClock(),
        "evidence": ProductionEvidenceWriter(),
    }


def main(
    argv: Sequence[str] | None = None,
    *,
    runner_factory: Any = None,
) -> int:
    """CLI entry point dispatching inspect, recover, and verify.

    The spec is fully validated before any runner is constructed. The
    default factory builds the explicit production bundle (which fails
    closed instead of executing); tests inject fakes.
    """
    args = build_parser().parse_args(argv)
    args.need_recover = args.command == "recover"
    try:
        spec = build_spec_from_args(args)
    except RecoveryError as exc:
        print(f"candidate_preprod_recovery: invalid arguments: {exc}", file=sys.stderr)
        return 2
    factory = runner_factory or build_runner_bundle
    try:
        bundle = factory(spec)
        ctx = RecoveryContext(
            spec=dict(spec),
            local=bundle["local"],
            ssh=bundle["ssh"],
            docker=bundle["docker"],
            http=bundle["http"],
            external_http=bundle["external_http"],
            clock=bundle["clock"],
            evidence=bundle["evidence"],
        )
    except RecoveryError as exc:
        print(f"candidate_preprod_recovery: runner setup refused: {exc}", file=sys.stderr)
        return 2
    if args.command == "inspect":
        if args.recover_artifact:
            spec["recover_artifact_path"] = args.recover_artifact
        if args.verify_artifact:
            spec["verify_artifact_path"] = args.verify_artifact
        ctx.spec = dict(spec)
        try:
            artifact = run_inspect(ctx, inspect_artifact_path=args.inspect_artifact)
        except RecoveryError as exc:
            print(f"candidate_preprod_recovery: inspect refused: {exc}", file=sys.stderr)
            return 1
        print(f"inspect ok: {artifact['artifact_digest']}")
        return 0
    if args.command == "recover":
        spec["recover_artifact_path"] = args.recover_artifact
        if args.verify_artifact:
            spec["verify_artifact_path"] = args.verify_artifact
        ctx.spec = dict(spec)
        try:
            artifact = run_recover(
                ctx,
                inspect_artifact_path=args.inspect_artifact,
                expected_inspect_digest=args.approved_inspect_digest,
                holder=args.holder,
                expected_uid=args.expected_uid,
                expected_gid=args.expected_gid,
            )
        except RecoveryError as exc:
            print(f"candidate_preprod_recovery: recover refused: {exc}", file=sys.stderr)
            return 1
        print(
            f"recover {artifact['final_classification']}: {artifact['artifact_digest']}"
        )
        return 0 if artifact["final_classification"] == "RECOVERED-verify-required" else 1
    if args.command == "verify":
        spec["verify_artifact_path"] = args.verify_artifact
        ctx.spec = dict(spec)
        try:
            artifact = run_verify(
                ctx,
                recover_artifact_path=args.recover_artifact,
                expected_recover_digest=args.approved_recover_digest,
            )
        except RecoveryError as exc:
            print(f"candidate_preprod_recovery: verify refused: {exc}", file=sys.stderr)
            return 1
        print(f"verify {artifact['final_disposition']}: {artifact['artifact_digest']}")
        return 0 if artifact["final_disposition"] == "verified" else 1
    print("candidate_preprod_recovery: unknown command", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
