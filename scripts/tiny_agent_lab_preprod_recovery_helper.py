#!/usr/bin/python3 -IEs
"""Persistent root-owned recovery helper for ADR-0016 Increment 5.

Installed target files:
    Launcher: /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper (0755 root:root)
    Helper:   /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py (0644 root:root)

Invoked solely as:
    sudo -n -- /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper

Security model:
- Python standard library only; zero repository imports.
- Executed via fixed launcher calling /usr/bin/python3 -I -E -s with fixed env.
- Accepts zero command-line arguments and ignores caller environment overrides.
- Validates both launcher and Python source digests plus filesystem trust via
  component-by-component dir_fd/O_NOFOLLOW/fstat/st_nlink==1 checks before dispatch.
- Accepts one canonical UTF-8 JSON request (<= 8192 bytes) followed by '\n'
  on stdin; emits one canonical JSON response line on stdout.
- Enforces root-owned time-bounded single-use-request-ID authorizations,
  closed operation allowlist, durable pre-launch request consumption, and
  root-owned non-secret audit records.
"""

from __future__ import annotations

import base64
import errno
import fcntl
import hashlib
import hmac
import http.client
import json
import os
import platform
import re
import stat
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime

HELPER_PROTOCOL_VERSION = "adr0016-inc5-helper-v2"
REQUEST_SCHEMA_VERSION = "adr0016.increment5.helper.request.v2"
RESPONSE_SCHEMA_VERSION = "adr0016.increment5.helper.response.v2"
IDENTITY_SCHEMA_VERSION = 1
AUTHORIZATION_SCHEMA_VERSION = 1
INSTALLATION_SCHEMA_VERSION = 1
AUDIT_SCHEMA_VERSION = 1

DEFAULT_HELPER_LAUNCHER_PATH = "/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper"
DEFAULT_HELPER_SOURCE_PATH = "/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py"
DEFAULT_HELPER_IDENTITY_PATH = "/etc/tiny-agent-lab-preprod-recovery/helper-identity.json"
DEFAULT_HELPER_STATE_ROOT = "/var/lib/tiny-agent-lab-preprod-recovery"
DEFAULT_DOCKER_BIN = "/usr/bin/docker"
STATE_NAMESPACES = ("authorizations", "requests", "audit", "state")

EXPECTED_PROJECT = "autonomous-agent-lab"
EXPECTED_REDIS_VOLUME = "autonomous-agent-lab_redis_data"
EXPECTED_REDIS_CONTAINER = "autonomous-agent-lab-redis-1"
EXPECTED_NETWORK = "autonomous-agent-lab_agent_net"
ALLOWED_COMPOSE_PROJECTS = frozenset({EXPECTED_PROJECT})
SIX_SERVICES = (
    "redis",
    "orchestrator",
    "worker-1",
    "research-agent-1",
    "research-agent-2",
    "analysis-agent-1",
)
SIX_SERVICE_ALLOWLIST = (
    "redis",
    "orchestrator",
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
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
        "authorization-status",
        "seal-authorization",
        "service-stop",
        "service-create",
        "service-up",
        "container-rm",
        "redis-healthcheck",
        "local-http-get",
        "local-http-post",
    }
)
MUTATION_OPERATIONS = frozenset(
    {"service-stop", "service-create", "service-up", "container-rm", "local-http-post"}
)
OPERATION_CLASSES = {
    "read_only_inspection": frozenset(
        {
            "probe-prerequisites",
            "compose-config",
            "compose-ps",
            "status-query",
            "inspect",
            "authorization-status",
            "seal-authorization",
        }
    ),
    "post_recovery_verification": frozenset(
        {
            "probe-prerequisites",
            "compose-config",
            "compose-ps",
            "status-query",
            "inspect",
            "redis-healthcheck",
            "local-http-get",
            "authorization-status",
            "seal-authorization",
        }
    ),
    "same_candidate_recovery": frozenset(ALLOWED_OPERATIONS),
}

# Conservative repository constants derived from the 30-phase recovery workflow:
# - read_only_inspection: 1 probe + bounded read-only diagnostics, 15m TTL.
# - same_candidate_recovery: 26 fixed calls (phases 5-26) + up to 4*60 bounded
#   poll attempts + 14 headroom = 280 requests, 60m TTL (matches lock stale window).
# - post_recovery_verification: 9 verification calls + diagnostic margin = 24, 30m TTL.
CLASS_TTL_LIMITS = {
    "read_only_inspection": 900,
    "same_candidate_recovery": 3600,
    "post_recovery_verification": 1800,
}
CLASS_MAX_REQUESTS = {
    "read_only_inspection": 8,
    "same_candidate_recovery": 280,
    "post_recovery_verification": 24,
}

AUTHORIZATION_STATES = frozenset(
    {"active", "completed", "revoked", "interrupted", "exhausted", "expired"}
)
RESPONSE_STATUSES = frozenset(
    {
        "success",
        "authorization_refusal",
        "prerequisite_block",
        "failure_before_mutation",
        "failure_after_mutation_started",
        "unknown_or_ambiguous_outcome",
    }
)
ATTEMPT_READ_ONLY = "READ_ONLY_THIS_ATTEMPT"
ATTEMPT_MUTATION_STARTED = "MUTATION_STARTED_THIS_ATTEMPT"
ATTEMPT_REDIS_WRITE_ASSUMED = "REDIS_WRITE_ASSUMED_THIS_ATTEMPT"

ENV_POSTURE_CLEAR = "NO_UNRESOLVED_PRIOR_LOCK_OBSERVED"
ENV_POSTURE_UNRESOLVED = "UNRESOLVED_PRIOR_LOCK_HUMAN_REVIEW_REQUIRED"
ENV_POSTURE_MUTATION_ACTIVE = "ACTIVE_MUTATION_HUMAN_REVIEW_REQUIRED"
ENV_POSTURE_RECOVERED = "RECOVERED_AWAITING_VERIFY"
ENV_POSTURE_VERIFIED = "VERIFIED_CLEAN"
ENV_POSTURE_UNKNOWN = "UNKNOWN_HUMAN_REVIEW_REQUIRED"

REQUEST_FIELDS = frozenset(
    {
        "schema_version",
        "protocol",
        "authorization_id",
        "authorization_nonce",
        "request_id",
        "operation",
        "candidate_id",
        "manifest_sha256",
        "helper_sha256",
        "inner_timeout",
        "operands",
    }
)
REQUEST_OPERAND_FIELDS = frozenset(
    {
        "project",
        "service",
        "container",
        "inspect_kind",
        "inspect_target",
        "local_endpoint",
        "task_id",
    }
)
RESPONSE_FIELDS = frozenset(
    {
        "schema_version",
        "protocol",
        "request_id",
        "authorization_id",
        "helper_sha256",
        "operation",
        "status",
        "authorization_state",
        "attempt_posture",
        "environment_posture",
        "audit_id",
        "result",
        "error",
    }
)
LOCAL_ENDPOINT_PATHS = {
    "health": "/health",
    "agents": "/api/agents",
    "tasks-create": "/api/tasks",
}

HEX64_RE = re.compile(r"^[0-9a-f]{64}\Z")
COMMIT40_RE = re.compile(r"^[0-9a-f]{40}\Z")
GEN_ID_RE = re.compile(r"^[0-9a-f]{32}\Z")
REDIS_SECRET_RE = re.compile(rb"^[A-Za-z0-9_-]{32,}\Z")
ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")
DOCKER_NAME_RE = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}\Z")
TASK_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}\Z")
ID_TOKEN_RE = re.compile(r"^[A-Za-z0-9_-]{8,64}\Z")
NONCE_RE = re.compile(r"^[A-Za-z0-9_-]{32,128}\Z")
CANDIDATE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
IMAGE_REF_RE = re.compile(r"^[a-z0-9][a-z0-9._/-]{0,255}@sha256:[0-9a-f]{64}\Z")
ISO_UTC_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z\Z")

MAX_REQUEST_BYTES = 8192
MAX_HELPER_BYTES = 131072
MAX_IDENTITY_BYTES = 16384
MAX_STATE_FILE_BYTES = 262144
MAX_ENV_BYTES = 262144
MAX_HTTP_BYTES = 262144
MAX_SUBPROC_STDOUT = 262144
MAX_SUBPROC_STDERR = 65536
PRIVATE_MASK = 0o077
FIXED_SAFE_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
FIXED_BASE_ENV: dict[str, str] = {
    "PATH": FIXED_SAFE_PATH,
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    "TZ": "UTC0",
}
RESERVED_ENV_KEYS = frozenset(
    {
        "PATH",
        "HOME",
        "LANG",
        "LC_ALL",
        "TZ",
        "DOCKER_HOST",
        "DOCKER_CONTEXT",
        "DOCKER_CONFIG",
        "PYTHONPATH",
        "PYTHONHOME",
        "VIRTUAL_ENV",
        "LD_PRELOAD",
        "LD_LIBRARY_PATH",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
    }
)

SECRET_SCAN_HINTS = (
    "runtime_token",
    "redis_password",
    "tunnel_token",
    "tunnel token",
    "authorization_nonce",
    "bearer ",
    "runtime_credential_pepper",
    "assignment_proof_pepper",
    "private_key",
)


class HelperError(Exception):
    """Classified failure inside the persistent helper."""

    def __init__(self, message: str, *, status: str = "failure_before_mutation") -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class HelperRuntime:
    """Target path and ownership trust parameters (production defaults hardcoded)."""

    launcher_path: str = DEFAULT_HELPER_LAUNCHER_PATH
    helper_source_path: str = DEFAULT_HELPER_SOURCE_PATH
    identity_path: str = DEFAULT_HELPER_IDENTITY_PATH
    state_root: str = DEFAULT_HELPER_STATE_ROOT
    docker_bin: str = DEFAULT_DOCKER_BIN
    trusted_uid: int = 0
    trusted_gid: int = 0
    accepted_ancestor_uids: frozenset[int] = frozenset({0})
    accepted_deployment_uids: frozenset[int] = frozenset({0})
    require_root_euid: bool = True
    now_fn: object = None
    cmd_runner: object = None
    http_caller: object = None
    pre_exec_hook: object = None
    io_fault_hook: object = None

    @classmethod
    def production(cls) -> HelperRuntime:
        return cls()


def _utc_now(runtime: HelperRuntime) -> datetime:
    if callable(runtime.now_fn):
        val = runtime.now_fn()
        if isinstance(val, datetime):
            return val.astimezone(UTC)
        if isinstance(val, str):
            return _parse_iso_utc(val, "clock")
    return datetime.now(UTC).replace(microsecond=0)


def _format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(UTC).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_iso_utc(value: object, what: str) -> datetime:
    if not isinstance(value, str) or not ISO_UTC_RE.match(value):
        raise HelperError(f"{what}: invalid UTC timestamp", status="authorization_refusal")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=UTC)


def _sanitize_error(text: object, *, limit: int = 240, secret_values: tuple[str, ...] = ()) -> str:
    raw = text if isinstance(text, str) else repr(text)
    raw = raw.replace("\n", " ").replace("\r", " ").replace("\x00", "")
    for sec in secret_values:
        if sec and len(sec) >= 8 and sec in raw:
            raw = raw.replace(sec, "[redacted]")
    lowered = raw.lower()
    for hint in ("nonce", "pepper", "password", "bearer ", "runtime_token", "secret_key"):
        if hint in lowered:
            return "[redacted: sensitive context]"
    return raw[:limit]


def _json_loads_strict(text: str, what: str, *, status: str = "failure_before_mutation") -> object:
    def no_dups(pairs: list[tuple[str, object]]) -> dict[str, object]:
        out: dict[str, object] = {}
        for k, v in pairs:
            if k in out:
                raise HelperError(f"{what}: duplicate key", status=status)
            out[k] = v
        return out

    def no_nan(constant: str) -> object:
        raise HelperError(f"{what}: non-finite JSON constant {constant}", status=status)

    try:
        return json.loads(text, object_pairs_hook=no_dups, parse_constant=no_nan)
    except HelperError:
        raise
    except (ValueError, TypeError) as exc:
        raise HelperError(f"{what}: malformed JSON ({exc.__class__.__name__})", status=status) from exc


def _lexical_abs_parts(raw_path: object, what: str) -> tuple[str, list[str]]:
    if not isinstance(raw_path, str) or not raw_path or "\x00" in raw_path:
        raise HelperError(f"{what}: empty or NUL path")
    if not raw_path.startswith("/"):
        raise HelperError(f"{what}: must be absolute path")
    raw_parts = raw_path.split("/")
    parts = [p for p in raw_parts if p]
    if not parts or "." in parts or ".." in parts:
        raise HelperError(f"{what}: dot or root-only segments refused")
    if "//" in raw_path:
        raise HelperError(f"{what}: duplicate slashes refused")
    return "/" + "/".join(parts), parts


def _open_trusted_dir_fd(
    dir_path: str,
    *,
    what: str,
    trusted_uid: int,
    trusted_gid: int,
    accepted_ancestor_uids: frozenset[int],
    exact_mode: int | None = None,
) -> int:
    """Open a directory component-by-component with O_NOFOLLOW + O_DIRECTORY."""
    _, parts = _lexical_abs_parts(dir_path, what)
    trav_base = getattr(os, "O_SEARCH", os.O_RDONLY)
    dir_bit = getattr(os, "O_DIRECTORY", 0)
    nofollow_bit = getattr(os, "O_NOFOLLOW", 0)
    dir_flags = trav_base | dir_bit | nofollow_bit
    cur_fd = os.open("/", trav_base | dir_bit)
    try:
        root_st = os.fstat(cur_fd)
        if not stat.S_ISDIR(root_st.st_mode) or (root_st.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
            raise HelperError(f"{what}: root directory permissions unsafe")
        for idx, part in enumerate(parts):
            try:
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            except OSError as exc:
                raise HelperError(
                    f"{what}: directory component rejected ({exc.__class__.__name__})"
                ) from exc
            os.close(cur_fd)
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode):
                raise HelperError(f"{what}: non-directory component refused")
            if st.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
                raise HelperError(f"{what}: group/world-writable ancestor refused")
            is_leaf = idx == len(parts) - 1
            if is_leaf:
                if st.st_uid != trusted_uid or st.st_gid != trusted_gid:
                    raise HelperError(f"{what}: directory owner mismatch")
                if exact_mode is not None and stat.S_IMODE(st.st_mode) != exact_mode:
                    raise HelperError(f"{what}: directory mode {oct(stat.S_IMODE(st.st_mode))} refused")
            else:
                if st.st_uid not in accepted_ancestor_uids:
                    raise HelperError(f"{what}: untrusted ancestor owner uid={st.st_uid}")
        if hasattr(os, "O_SEARCH"):
            leaf_st = os.fstat(cur_fd)
            rd_fd = os.open(".", os.O_RDONLY | dir_bit, dir_fd=cur_fd)
            rd_st = os.fstat(rd_fd)
            if (rd_st.st_dev, rd_st.st_ino) != (leaf_st.st_dev, leaf_st.st_ino):
                os.close(rd_fd)
                raise HelperError(f"{what}: leaf directory identity drifted")
            os.close(cur_fd)
            cur_fd = rd_fd
        return cur_fd
    except Exception:
        try:
            os.close(cur_fd)
        except OSError:
            pass
        raise


def _read_trusted_file_fd(
    dir_fd: int,
    filename: str,
    *,
    what: str,
    trusted_uid: int,
    trusted_gid: int,
    exact_mode: int,
    max_bytes: int,
) -> bytes:
    if not filename or "/" in filename or filename in (".", "..") or "\x00" in filename:
        raise HelperError(f"{what}: invalid filename")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(filename, flags, dir_fd=dir_fd)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise HelperError(f"{what}: symlink refused") from exc
        raise HelperError(f"{what}: open failed ({exc.__class__.__name__})") from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise HelperError(f"{what}: must be regular file")
        if st.st_nlink != 1:
            raise HelperError(f"{what}: hard-linked file refused (nlink={st.st_nlink})")
        if st.st_uid != trusted_uid or st.st_gid != trusted_gid:
            raise HelperError(f"{what}: file owner mismatch")
        if stat.S_IMODE(st.st_mode) != exact_mode:
            raise HelperError(f"{what}: file mode {oct(stat.S_IMODE(st.st_mode))} refused")
        if st.st_size > max_bytes:
            raise HelperError(f"{what}: exceeds maximum size {max_bytes}")
        chunks: list[bytes] = []
        total = 0
        while True:
            chunk = os.read(fd, 16384)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise HelperError(f"{what}: exceeds maximum size {max_bytes}")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _maybe_io_fault(runtime: HelperRuntime | None, stage: str) -> None:
    if runtime is not None and callable(runtime.io_fault_hook):
        runtime.io_fault_hook(stage)


def _fsync_dir_fd(dir_fd: int, what: str, *, runtime: HelperRuntime | None = None) -> None:
    try:
        _maybe_io_fault(runtime, f"{what}:dir_fsync")
        _maybe_io_fault(runtime, "dir_fsync")
        os.fsync(dir_fd)
    except OSError as exc:
        raise HelperError(f"{what}: parent dir fsync failed ({exc.__class__.__name__})") from exc


def _atomic_write_trusted_json(
    dir_fd: int,
    filename: str,
    document: dict[str, object],
    *,
    what: str,
    trusted_uid: int,
    trusted_gid: int,
    allow_replace: bool,
    runtime: HelperRuntime | None = None,
) -> None:
    if not filename or "/" in filename or filename in (".", "..") or "\x00" in filename:
        raise HelperError(f"{what}: invalid filename")
    _maybe_io_fault(runtime, what)
    encoded = (
        json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
    ).encode("utf-8")
    if len(encoded) > MAX_STATE_FILE_BYTES:
        raise HelperError(f"{what}: payload exceeds state file limit")
    if not allow_replace:
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(filename, flags, 0o600, dir_fd=dir_fd)
        except FileExistsError as exc:
            raise HelperError(f"{what}: target already exists", status="authorization_refusal") from exc
        except OSError as exc:
            raise HelperError(f"{what}: create failed ({exc.__class__.__name__})") from exc
        try:
            os.fchmod(fd, 0o600)
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_uid != trusted_uid or st.st_gid != trusted_gid:
                raise HelperError(f"{what}: created file trust check failed")
            view = memoryview(encoded)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise HelperError(f"{what}: short write")
                view = view[written:]
            _maybe_io_fault(runtime, f"{what}:fsync")
            _maybe_io_fault(runtime, "fsync")
            os.fsync(fd)
        except Exception:
            try:
                os.unlink(filename, dir_fd=dir_fd)
            except OSError:
                pass
            raise
        finally:
            os.close(fd)
        _fsync_dir_fd(dir_fd, what, runtime=runtime)
        return

    # Atomic replace via O_EXCL temp file in same dir_fd
    tmp_name = f".{filename}.tmp.{os.getpid()}.{uuid.uuid4().hex[:12]}"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(tmp_name, flags, 0o600, dir_fd=dir_fd)
    except OSError as exc:
        raise HelperError(f"{what}: temp create failed ({exc.__class__.__name__})") from exc
    try:
        os.fchmod(fd, 0o600)
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != trusted_uid or st.st_gid != trusted_gid:
            raise HelperError(f"{what}: temp trust check failed")
        view = memoryview(encoded)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise HelperError(f"{what}: short write")
            view = view[written:]
        _maybe_io_fault(runtime, f"{what}:fsync")
        _maybe_io_fault(runtime, "fsync")
        os.fsync(fd)
    except Exception:
        try:
            os.unlink(tmp_name, dir_fd=dir_fd)
        except OSError:
            pass
        raise
    finally:
        os.close(fd)
    try:
        _maybe_io_fault(runtime, f"{what}:replace")
        _maybe_io_fault(runtime, "atomic_replace")
        os.replace(tmp_name, filename, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
    except OSError as exc:
        try:
            os.unlink(tmp_name, dir_fd=dir_fd)
        except OSError:
            pass
        raise HelperError(f"{what}: atomic replace failed ({exc.__class__.__name__})") from exc
    _fsync_dir_fd(dir_fd, what, runtime=runtime)


def _open_state_namespaces(runtime: HelperRuntime) -> dict[str, int]:
    """Validate state_root and open dir_fds for all four state namespaces."""
    root_fd = _open_trusted_dir_fd(
        runtime.state_root,
        what="state_root",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        exact_mode=0o700,
    )
    fds: dict[str, int] = {"root": root_fd}
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        for ns in STATE_NAMESPACES:
            try:
                ns_fd = os.open(ns, dir_flags, dir_fd=root_fd)
            except OSError as exc:
                raise HelperError(
                    f"state namespace {ns} invalid ({exc.__class__.__name__})"
                ) from exc
            fds[ns] = ns_fd
            st = os.fstat(ns_fd)
            if not stat.S_ISDIR(st.st_mode):
                raise HelperError(f"state namespace {ns} must be directory")
            if st.st_uid != runtime.trusted_uid or st.st_gid != runtime.trusted_gid:
                raise HelperError(f"state namespace {ns} owner mismatch")
            if stat.S_IMODE(st.st_mode) != 0o700:
                raise HelperError(f"state namespace {ns} mode must be 0700")
        return fds
    except Exception:
        for fd in fds.values():
            try:
                os.close(fd)
            except OSError:
                pass
        raise


def _verify_self_identity(runtime: HelperRuntime, state_fd: int) -> tuple[str, dict[str, object]]:
    """Verify launcher and helper binary digests, helper-identity.json, and installation generation."""
    if runtime.require_root_euid and os.geteuid() != 0:
        raise HelperError("helper must run with euid=0", status="prerequisite_block")

    launcher_norm, launcher_parts = _lexical_abs_parts(runtime.launcher_path, "helper_launcher")
    launcher_parent = "/" + "/".join(launcher_parts[:-1])
    launcher_dir_fd = _open_trusted_dir_fd(
        launcher_parent,
        what="helper_launcher_parent",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        exact_mode=None,
    )
    try:
        launcher_bytes = _read_trusted_file_fd(
            launcher_dir_fd,
            launcher_parts[-1],
            what="helper_launcher",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            exact_mode=0o755,
            max_bytes=MAX_IDENTITY_BYTES,
        )
    finally:
        os.close(launcher_dir_fd)
    actual_launcher_sha = hashlib.sha256(launcher_bytes).hexdigest()

    src_norm, src_parts = _lexical_abs_parts(runtime.helper_source_path, "helper_source")
    src_parent = "/" + "/".join(src_parts[:-1])
    src_dir_fd = _open_trusted_dir_fd(
        src_parent,
        what="helper_source_parent",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        exact_mode=None,
    )
    try:
        src_bytes = _read_trusted_file_fd(
            src_dir_fd,
            src_parts[-1],
            what="helper_source",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            exact_mode=0o644,
            max_bytes=MAX_HELPER_BYTES,
        )
    finally:
        os.close(src_dir_fd)
    actual_helper_sha = hashlib.sha256(src_bytes).hexdigest()

    _, id_parts = _lexical_abs_parts(runtime.identity_path, "helper_identity")
    id_parent = "/" + "/".join(id_parts[:-1])
    id_dir_fd = _open_trusted_dir_fd(
        id_parent,
        what="helper_identity_parent",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        exact_mode=0o700,
    )
    try:
        id_bytes = _read_trusted_file_fd(
            id_dir_fd,
            id_parts[-1],
            what="helper_identity",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            exact_mode=0o600,
            max_bytes=MAX_IDENTITY_BYTES,
        )
    finally:
        os.close(id_dir_fd)
    try:
        id_doc = _json_loads_strict(id_bytes.decode("utf-8"), "helper_identity")
    except UnicodeDecodeError as exc:
        raise HelperError("helper_identity: invalid UTF-8") from exc
    expected_id_keys = {
        "schema_version",
        "protocol",
        "launcher_path",
        "installed_launcher_sha256",
        "reviewed_launcher_sha256",
        "helper_source_path",
        "installed_helper_sha256",
        "reviewed_helper_sha256",
        "source_commit",
        "installation_generation",
        "supported_operations",
        "installed_at",
        "installed_by",
    }
    if not isinstance(id_doc, dict) or set(id_doc) != expected_id_keys:
        raise HelperError("helper_identity schema invalid")
    if id_doc["schema_version"] != IDENTITY_SCHEMA_VERSION:
        raise HelperError("helper_identity schema_version mismatch")
    if id_doc["protocol"] != HELPER_PROTOCOL_VERSION:
        raise HelperError("helper_identity protocol mismatch")
    if id_doc["launcher_path"] != launcher_norm:
        raise HelperError("helper_identity launcher_path mismatch")
    if id_doc["helper_source_path"] != src_norm:
        raise HelperError("helper_identity helper_source_path mismatch")
    for sha_key in (
        "installed_launcher_sha256",
        "reviewed_launcher_sha256",
        "installed_helper_sha256",
        "reviewed_helper_sha256",
    ):
        if not isinstance(id_doc[sha_key], str) or not HEX64_RE.match(id_doc[sha_key]):
            raise HelperError(f"helper_identity {sha_key} malformed")
    if id_doc["installed_launcher_sha256"] != actual_launcher_sha:
        raise HelperError("installed launcher digest mismatch against identity record")
    if id_doc["reviewed_launcher_sha256"] != actual_launcher_sha:
        raise HelperError("installed launcher digest mismatch against reviewed digest")
    if id_doc["installed_helper_sha256"] != actual_helper_sha:
        raise HelperError("installed helper digest mismatch against identity record")
    if id_doc["reviewed_helper_sha256"] != actual_helper_sha:
        raise HelperError("installed helper digest mismatch against reviewed digest")
    if not isinstance(id_doc["source_commit"], str) or not COMMIT40_RE.match(id_doc["source_commit"]):
        raise HelperError("helper_identity source_commit malformed")
    gen = id_doc["installation_generation"]
    if type(gen) is not int or gen < 1:
        raise HelperError("helper_identity installation_generation invalid")
    if id_doc["supported_operations"] != sorted(ALLOWED_OPERATIONS):
        raise HelperError("helper_identity supported_operations mismatch")
    _parse_iso_utc(id_doc["installed_at"], "helper_identity.installed_at")
    if (
        not isinstance(id_doc["installed_by"], str)
        or not id_doc["installed_by"].strip()
        or id_doc["installed_by"].strip() == "ubuntu"
    ):
        raise HelperError("helper_identity installed_by invalid")

    inst_bytes = _read_trusted_file_fd(
        state_fd,
        "installation.json",
        what="state_installation",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        exact_mode=0o600,
        max_bytes=MAX_IDENTITY_BYTES,
    )
    try:
        inst_doc = _json_loads_strict(inst_bytes.decode("utf-8"), "state_installation")
    except UnicodeDecodeError as exc:
        raise HelperError("state_installation: invalid UTF-8") from exc
    if not isinstance(inst_doc, dict) or set(inst_doc) != {
        "schema_version",
        "protocol",
        "installation_generation",
        "installed_helper_sha256",
        "installed_launcher_sha256",
    }:
        raise HelperError("state_installation schema invalid")
    if inst_doc["schema_version"] != INSTALLATION_SCHEMA_VERSION:
        raise HelperError("state_installation schema_version mismatch")
    if inst_doc["protocol"] != HELPER_PROTOCOL_VERSION:
        raise HelperError("state_installation protocol mismatch")
    if inst_doc["installation_generation"] != gen:
        raise HelperError("installed generation inconsistent with state root")
    if inst_doc["installed_helper_sha256"] != actual_helper_sha:
        raise HelperError("installed helper digest inconsistent with state root")
    if inst_doc["installed_launcher_sha256"] != actual_launcher_sha:
        raise HelperError("installed launcher digest inconsistent with state root")
    return actual_helper_sha, id_doc


def _validate_request_bytes(raw_bytes: bytes) -> dict[str, object]:
    if not raw_bytes:
        raise HelperError("empty request frame", status="authorization_refusal")
    if len(raw_bytes) > MAX_REQUEST_BYTES:
        raise HelperError("request exceeds 8192-byte cap", status="authorization_refusal")
    if b"\x00" in raw_bytes:
        raise HelperError("NUL byte in request refused", status="authorization_refusal")
    if not raw_bytes.endswith(b"\n"):
        raise HelperError("request frame must end with newline", status="authorization_refusal")
    body_bytes = raw_bytes[:-1]
    if b"\n" in body_bytes or b"\r" in body_bytes:
        raise HelperError("exactly one request frame allowed", status="authorization_refusal")
    try:
        text = body_bytes.decode("utf-8", errors="strict")
    except UnicodeDecodeError as exc:
        raise HelperError("request is not valid UTF-8", status="authorization_refusal") from exc
    obj = _json_loads_strict(text, "request", status="authorization_refusal")
    if not isinstance(obj, dict):
        raise HelperError("request must be JSON object", status="authorization_refusal")
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if body_bytes != canonical:
        raise HelperError("request JSON must be canonical", status="authorization_refusal")
    if set(obj) != REQUEST_FIELDS:
        raise HelperError("request fields mismatch closed schema", status="authorization_refusal")
    if obj["schema_version"] != REQUEST_SCHEMA_VERSION:
        raise HelperError("request schema_version mismatch", status="authorization_refusal")
    if obj["protocol"] != HELPER_PROTOCOL_VERSION:
        raise HelperError("request protocol mismatch", status="authorization_refusal")
    for field in ("authorization_id", "request_id"):
        if not isinstance(obj[field], str) or not ID_TOKEN_RE.match(obj[field]):
            raise HelperError(f"request {field} invalid", status="authorization_refusal")
    nonce = obj["authorization_nonce"]
    if not isinstance(nonce, str) or not NONCE_RE.match(nonce):
        raise HelperError("request authorization_nonce invalid", status="authorization_refusal")
    cand = obj["candidate_id"]
    if not isinstance(cand, str) or not CANDIDATE_ID_RE.match(cand) or ".." in cand:
        raise HelperError("request candidate_id invalid", status="authorization_refusal")
    for hex_field in ("manifest_sha256", "helper_sha256"):
        if not isinstance(obj[hex_field], str) or not HEX64_RE.match(obj[hex_field]):
            raise HelperError(f"request {hex_field} invalid", status="authorization_refusal")
    op = obj["operation"]
    if not isinstance(op, str) or op not in ALLOWED_OPERATIONS:
        raise HelperError("request operation refused", status="authorization_refusal")
    inner_timeout = obj["inner_timeout"]
    if type(inner_timeout) is not int or inner_timeout < 5 or inner_timeout > 220:
        raise HelperError("request inner_timeout out of bounds", status="authorization_refusal")

    operands = obj["operands"]
    if not isinstance(operands, dict):
        raise HelperError("request operands must be dict", status="authorization_refusal")
    if set(operands) - REQUEST_OPERAND_FIELDS:
        raise HelperError("unexpected operand keys refused", status="authorization_refusal")

    # Refuse secrets or path selection in operands/non-nonce fields.
    non_nonce_dump = json.dumps(
        {k: v for k, v in obj.items() if k != "authorization_nonce"},
        sort_keys=True,
        separators=(",", ":"),
    ).lower()
    if nonce.lower() in non_nonce_dump:
        raise HelperError("nonce value must not appear in non-nonce fields", status="authorization_refusal")
    for hint in SECRET_SCAN_HINTS:
        if hint in non_nonce_dump:
            raise HelperError("secret-bearing content refused in request", status="authorization_refusal")

    cleaned_ops: dict[str, object] = {}
    for k, v in operands.items():
        if v is None:
            continue
        if not isinstance(v, str) or not v or "\x00" in v or len(v) > 512:
            raise HelperError(f"operand {k} invalid", status="authorization_refusal")
        if k == "project":
            if v not in ALLOWED_COMPOSE_PROJECTS:
                raise HelperError("operand project refused", status="authorization_refusal")
            cleaned_ops[k] = v
        elif k == "service":
            if v not in SIX_SERVICE_ALLOWLIST:
                raise HelperError("operand service refused", status="authorization_refusal")
            cleaned_ops[k] = v
        elif k == "container":
            if not DOCKER_NAME_RE.match(v) or "/" in v or ".." in v:
                raise HelperError("operand container refused", status="authorization_refusal")
            cleaned_ops[k] = v
        elif k == "inspect_kind":
            if v not in ("volume", "image", "container"):
                raise HelperError("operand inspect_kind refused", status="authorization_refusal")
            cleaned_ops[k] = v
        elif k == "inspect_target":
            # Path check: volume/container cannot contain '/' or '..'; image checked below.
            if ".." in v:
                raise HelperError("operand inspect_target traversal refused", status="authorization_refusal")
            cleaned_ops[k] = v
        elif k == "local_endpoint":
            if v not in (
                "health",
                "agents",
                "task-result",
                "task-collaboration",
                "task-children",
                "tasks-create",
            ):
                raise HelperError("operand local_endpoint refused", status="authorization_refusal")
            cleaned_ops[k] = v
        elif k == "task_id":
            if not TASK_ID_RE.match(v) or "/" in v or ".." in v:
                raise HelperError("operand task_id invalid", status="authorization_refusal")
            cleaned_ops[k] = v

    # Operation-specific operand requirements & path-free checks
    if (
        op in ("service-stop", "service-create", "service-up", "status-query")
        and "service" not in cleaned_ops
    ):
        raise HelperError(f"{op} requires service operand", status="authorization_refusal")
    if op in ("container-rm", "redis-healthcheck") and "container" not in cleaned_ops:
        raise HelperError(f"{op} requires container operand", status="authorization_refusal")
    if op == "inspect":
        kind = cleaned_ops.get("inspect_kind")
        target = cleaned_ops.get("inspect_target")
        if not kind or not isinstance(target, str):
            raise HelperError("inspect requires inspect_kind and inspect_target", status="authorization_refusal")
        if kind == "image":
            if not IMAGE_REF_RE.match(target):
                raise HelperError("inspect image target must be digest-pinned ref", status="authorization_refusal")
            repo = target.partition("@")[0]
            if ":" in repo.rpartition("/")[2]:
                raise HelperError("mutable image tag refused", status="authorization_refusal")
        else:
            if "/" in target or not DOCKER_NAME_RE.match(target):
                raise HelperError("inspect target name invalid", status="authorization_refusal")
    if op in ("local-http-get", "local-http-post"):
        ep = cleaned_ops.get("local_endpoint")
        if not ep:
            raise HelperError("local-http requires local_endpoint", status="authorization_refusal")
        if op == "local-http-post" and ep != "tasks-create":
            raise HelperError("local-http-post allows only tasks-create", status="authorization_refusal")
        if ep in ("task-result", "task-collaboration", "task-children") and "task_id" not in cleaned_ops:
            raise HelperError(f"{ep} requires task_id", status="authorization_refusal")

    return {
        "schema_version": REQUEST_SCHEMA_VERSION,
        "protocol": HELPER_PROTOCOL_VERSION,
        "authorization_id": obj["authorization_id"],
        "authorization_nonce": nonce,
        "request_id": obj["request_id"],
        "operation": op,
        "candidate_id": cand,
        "manifest_sha256": obj["manifest_sha256"],
        "helper_sha256": obj["helper_sha256"],
        "inner_timeout": inner_timeout,
        "operands": cleaned_ops,
    }


def _compute_nonce_digest(authorization_id: str, salt: str, raw_nonce: str) -> str:
    payload = f"{authorization_id}:{salt}:{raw_nonce}".encode()
    return hashlib.sha256(payload).hexdigest()


def _validate_authorization_record(
    auth_doc: object,
    *,
    expected_auth_id: str,
    actual_helper_sha: str,
) -> dict[str, object]:
    expected_keys = {
        "schema_version",
        "protocol",
        "authorization_id",
        "candidate_id",
        "manifest_sha256",
        "helper_sha256",
        "operation_class",
        "nonce_salt",
        "nonce_sha256",
        "created_by",
        "created_at",
        "not_before",
        "expires_at",
        "state",
        "max_requests",
        "consumed_request_ids",
        "revoked",
        "revocation_reason",
        "revoked_at",
        "revoked_by",
        "mutation_started",
        "redis_write_assumed",
        "interruption_reason",
        "deployment",
    }
    if not isinstance(auth_doc, dict) or set(auth_doc) != expected_keys:
        raise HelperError("authorization record schema invalid", status="authorization_refusal")
    if auth_doc["schema_version"] != AUTHORIZATION_SCHEMA_VERSION:
        raise HelperError("authorization schema_version mismatch", status="authorization_refusal")
    if auth_doc["protocol"] != HELPER_PROTOCOL_VERSION:
        raise HelperError("authorization protocol mismatch", status="authorization_refusal")
    if auth_doc["authorization_id"] != expected_auth_id:
        raise HelperError("authorization_id mismatch", status="authorization_refusal")
    op_class = auth_doc["operation_class"]
    if not isinstance(op_class, str) or op_class not in OPERATION_CLASSES:
        raise HelperError("authorization operation_class invalid", status="authorization_refusal")
    if not isinstance(auth_doc["candidate_id"], str) or not CANDIDATE_ID_RE.match(auth_doc["candidate_id"]):
        raise HelperError("authorization candidate_id invalid", status="authorization_refusal")
    if not isinstance(auth_doc["manifest_sha256"], str) or not HEX64_RE.match(auth_doc["manifest_sha256"]):
        raise HelperError("authorization manifest_sha256 invalid", status="authorization_refusal")
    if not isinstance(auth_doc["helper_sha256"], str) or not HEX64_RE.match(auth_doc["helper_sha256"]):
        raise HelperError("authorization helper_sha256 invalid", status="authorization_refusal")
    if auth_doc["helper_sha256"] != actual_helper_sha:
        raise HelperError(
            "authorization bound to replaced/different helper digest",
            status="authorization_refusal",
        )
    if not isinstance(auth_doc["nonce_salt"], str) or not re.fullmatch(r"[0-9a-f]{32}", auth_doc["nonce_salt"]):
        raise HelperError("authorization nonce_salt invalid", status="authorization_refusal")
    if not isinstance(auth_doc["nonce_sha256"], str) or not HEX64_RE.match(auth_doc["nonce_sha256"]):
        raise HelperError("authorization nonce_sha256 invalid", status="authorization_refusal")
    created_by = auth_doc["created_by"]
    if not isinstance(created_by, str) or not created_by.strip() or created_by.strip() == "ubuntu":
        raise HelperError("authorization created_by invalid", status="authorization_refusal")
    created_dt = _parse_iso_utc(auth_doc["created_at"], "created_at")
    nbf_dt = _parse_iso_utc(auth_doc["not_before"], "not_before")
    exp_dt = _parse_iso_utc(auth_doc["expires_at"], "expires_at")
    if nbf_dt > exp_dt or exp_dt <= created_dt:
        raise HelperError("authorization timestamps invalid", status="authorization_refusal")
    if (exp_dt - created_dt).total_seconds() > CLASS_TTL_LIMITS[op_class]:
        raise HelperError("authorization lifetime exceeds repository maximum", status="authorization_refusal")
    if auth_doc["state"] not in AUTHORIZATION_STATES:
        raise HelperError("authorization state invalid", status="authorization_refusal")
    max_req = auth_doc["max_requests"]
    if type(max_req) is not int or max_req < 1 or max_req > CLASS_MAX_REQUESTS[op_class]:
        raise HelperError("authorization max_requests exceeds repository bound", status="authorization_refusal")
    consumed = auth_doc["consumed_request_ids"]
    if not isinstance(consumed, list) or not all(isinstance(r, str) and ID_TOKEN_RE.match(r) for r in consumed):
        raise HelperError("authorization consumed_request_ids invalid", status="authorization_refusal")
    if len(set(consumed)) != len(consumed):
        raise HelperError("authorization consumed_request_ids contains duplicates", status="authorization_refusal")
    if type(auth_doc["revoked"]) is not bool:
        raise HelperError("authorization revoked must be boolean", status="authorization_refusal")
    if type(auth_doc["mutation_started"]) is not bool or type(auth_doc["redis_write_assumed"]) is not bool:
        raise HelperError("authorization mutation flags must be boolean", status="authorization_refusal")

    dep = auth_doc["deployment"]
    dep_keys = {
        "compose_project",
        "redis_volume",
        "redis_container",
        "network",
        "bundle_root",
        "compose_file",
        "deployment_root",
        "secret_root",
        "target_env_file",
        "expected_uid",
        "expected_gid",
        "allow_env_0640",
    }
    if not isinstance(dep, dict) or set(dep) != dep_keys:
        raise HelperError("authorization deployment binding schema invalid", status="authorization_refusal")
    if dep["compose_project"] not in ALLOWED_COMPOSE_PROJECTS:
        raise HelperError("authorization compose_project invalid", status="authorization_refusal")
    if dep["redis_volume"] != f"{dep['compose_project']}_redis_data":
        raise HelperError("authorization redis_volume mismatch", status="authorization_refusal")
    if dep["redis_container"] != f"{dep['compose_project']}-redis-1":
        raise HelperError("authorization redis_container mismatch", status="authorization_refusal")
    if dep["network"] != EXPECTED_NETWORK:
        raise HelperError("authorization network mismatch", status="authorization_refusal")
    for path_key in ("bundle_root", "compose_file", "deployment_root", "secret_root"):
        _lexical_abs_parts(dep[path_key], f"authorization.deployment.{path_key}")
    if dep["target_env_file"] is not None:
        _lexical_abs_parts(dep["target_env_file"], "authorization.deployment.target_env_file")
    if (dep["expected_uid"] is None) != (dep["expected_gid"] is None):
        raise HelperError("authorization expected uid/gid must be paired", status="authorization_refusal")
    if dep["expected_uid"] is not None and (
        type(dep["expected_uid"]) is not int or dep["expected_uid"] < 0
    ):
        raise HelperError("authorization expected_uid invalid", status="authorization_refusal")
    if dep["expected_gid"] is not None and (
        type(dep["expected_gid"]) is not int or dep["expected_gid"] < 0
    ):
        raise HelperError("authorization expected_gid invalid", status="authorization_refusal")
    if type(dep["allow_env_0640"]) is not bool:
        raise HelperError("authorization allow_env_0640 must be bool", status="authorization_refusal")
    return auth_doc


def _is_mutation_operation(op: str) -> bool:
    return op in MUTATION_OPERATIONS


def _is_redis_write_operation(op: str, ops: dict[str, object]) -> bool:
    return ops.get("service") == "redis" and op in ("service-create", "service-up")


def _clean_env(extra_env: dict[str, str] | None = None) -> dict[str, str]:
    env = dict(FIXED_BASE_ENV)
    if extra_env:
        for k, v in extra_env.items():
            if not isinstance(k, str) or not ENV_KEY_RE.match(k):
                raise HelperError("invalid env key")
            if k in RESERVED_ENV_KEYS or k.upper() in RESERVED_ENV_KEYS:
                raise HelperError(f"deployment env must not override reserved key {k}")
            if not isinstance(v, str) or "\x00" in v:
                raise HelperError("invalid env value")
            env[k] = v
    return env


def _lexical_check_path(raw_path: str, what: str) -> str:
    norm, _ = _lexical_abs_parts(raw_path, what)
    return norm


def _refuse_symlinked_ancestors(target_path: str, what: str) -> None:
    parts = [p for p in target_path.split("/") if p]
    current = "/"
    for part in parts[:-1]:
        current = os.path.join(current, part)
        try:
            st = os.lstat(current)
        except OSError as exc:
            raise HelperError(f"{what}: ancestor missing or unreadable") from exc
        if stat.S_ISLNK(st.st_mode):
            raise HelperError(f"{what}: symlinked ancestor refused")
        if not stat.S_ISDIR(st.st_mode):
            raise HelperError(f"{what}: non-directory ancestor refused")
        if stat.S_IMODE(st.st_mode) & stat.S_IWOTH:
            raise HelperError(f"{what}: world-writable ancestor refused")


def _parse_dotenv_bytes(raw: bytes) -> dict[str, str]:
    if b"\x00" in raw:
        raise HelperError("env: NUL byte rejected")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise HelperError("env: invalid UTF-8 rejected") from exc
    if "\x00" in text:
        raise HelperError("env: NUL byte rejected")
    for idx, ch in enumerate(text):
        if ch == "\r" and (idx + 1 >= len(text) or text[idx + 1] != "\n"):
            raise HelperError("env: lone CR rejected")
    values: dict[str, str] = {}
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


def _parse_master_secret(raw: str) -> bytes:
    if not isinstance(raw, str) or not raw or not raw.strip() or raw != raw.strip():
        raise HelperError("atomic runtime pepper rejected")
    try:
        decoded = base64.b64decode(raw.encode("ascii"), validate=True)
        if len(decoded) >= 32:
            return decoded
    except (ValueError, UnicodeEncodeError):
        pass
    utf8_bytes = raw.encode("utf-8")
    if len(utf8_bytes) >= 32:
        return utf8_bytes
    raise HelperError("atomic runtime pepper shorter than 32 bytes")


def _validate_atomic_runtime(env: dict[str, str]) -> dict[str, object]:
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
    seen_digests: set[str] = set()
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
        clean_caps: set[str] = set()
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


def _stat_identity(st: os.stat_result) -> tuple[int, int]:
    return (int(st.st_dev), int(st.st_ino))


def _open_deployment_dir_fd(
    dir_path: str,
    *,
    what: str,
    accepted_ancestor_uids: frozenset[int] | None,
    accepted_leaf_uids: frozenset[int] | None,
    deployment_root: str | None = None,
) -> tuple[int, tuple[int, int]]:
    """Open a deployment-tree directory component-by-component with O_NOFOLLOW."""
    norm_path, parts = _lexical_abs_parts(dir_path, what)
    dep_parts: list[str] = []
    if deployment_root is not None:
        dep_norm, dep_cand_parts = _lexical_abs_parts(deployment_root, f"{what}.deployment_root")
        if norm_path == dep_norm or norm_path.startswith(dep_norm + "/"):
            dep_parts = dep_cand_parts
    trav_base = getattr(os, "O_SEARCH", os.O_RDONLY)
    dir_bit = getattr(os, "O_DIRECTORY", 0)
    nofollow_bit = getattr(os, "O_NOFOLLOW", 0)
    dir_flags = trav_base | dir_bit | nofollow_bit
    cur_fd = os.open("/", trav_base | dir_bit)
    try:
        root_st = os.fstat(cur_fd)
        if not stat.S_ISDIR(root_st.st_mode) or (root_st.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
            raise HelperError(f"{what}: root directory permissions unsafe")
        for idx, part in enumerate(parts):
            try:
                next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            except OSError as exc:
                raise HelperError(
                    f"{what}: directory component rejected ({exc.__class__.__name__})"
                ) from exc
            os.close(cur_fd)
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode):
                raise HelperError(f"{what}: non-directory component refused")
            if st.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
                raise HelperError(f"{what}: group/world-writable ancestor refused")
            in_deployment_tree = bool(dep_parts) and (idx + 1 >= len(dep_parts))
            is_leaf = idx == len(parts) - 1
            if accepted_ancestor_uids is not None and accepted_leaf_uids is not None:
                allowed_uids = (
                    accepted_ancestor_uids | accepted_leaf_uids
                    if (is_leaf or in_deployment_tree)
                    else accepted_ancestor_uids
                )
                if st.st_uid not in allowed_uids:
                    raise HelperError(f"{what}: untrusted owner uid={st.st_uid}")
        leaf_st = os.fstat(cur_fd)
        if hasattr(os, "O_SEARCH"):
            rd_fd = os.open(".", os.O_RDONLY | dir_bit, dir_fd=cur_fd)
            rd_st = os.fstat(rd_fd)
            if _stat_identity(rd_st) != _stat_identity(leaf_st):
                os.close(rd_fd)
                raise HelperError(f"{what}: leaf directory identity drifted")
            os.close(cur_fd)
            cur_fd = rd_fd
        return cur_fd, _stat_identity(leaf_st)
    except Exception:
        try:
            os.close(cur_fd)
        except OSError:
            pass
        raise


def _validate_target_env(
    env_path: str,
    *,
    accepted_ancestor_uids: frozenset[int] | None = None,
    accepted_deployment_uids: frozenset[int] = frozenset({0}),
    deployment_root: str | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
    allow_0640: bool = False,
    snapshot_out: dict[str, tuple[int, int]] | None = None,
) -> tuple[dict[str, str], dict[str, object]]:
    norm_path, parts = _lexical_abs_parts(env_path, "target_env_file")
    parent_path = "/" + "/".join(parts[:-1]) if len(parts) > 1 else "/"
    filename = parts[-1]
    leaf_uids: frozenset[int] | None = None
    if accepted_ancestor_uids is not None:
        leaf_uids = accepted_ancestor_uids | accepted_deployment_uids
        if expected_uid is not None and accepted_ancestor_uids != frozenset({0}):
            leaf_uids = leaf_uids | frozenset({expected_uid})
        elif expected_uid is not None and deployment_root is not None:
            dep_norm, _ = _lexical_abs_parts(deployment_root, "deployment_root")
            if norm_path.startswith(dep_norm + "/"):
                leaf_uids = leaf_uids | frozenset({expected_uid})
    parent_fd, parent_id = _open_deployment_dir_fd(
        parent_path,
        what="target_env_file.parent",
        accepted_ancestor_uids=accepted_ancestor_uids,
        accepted_leaf_uids=leaf_uids,
        deployment_root=deployment_root,
    )
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd: int | None = None
    try:
        try:
            fd = os.open(filename, flags, dir_fd=parent_fd)
        except OSError as exc:
            raise HelperError(f"target .env open failed: {exc.__class__.__name__}") from exc
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise HelperError("target .env must be a regular file")
        if st.st_nlink != 1:
            raise HelperError("target .env must not be hard-linked")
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
        if leaf_uids is not None and st.st_uid not in leaf_uids:
            raise HelperError(f"target .env untrusted owner uid={st.st_uid}")
        if expected_uid is not None and st.st_uid != expected_uid:
            raise HelperError("target .env uid mismatch")
        if expected_gid is not None and st.st_gid != expected_gid:
            raise HelperError("target .env gid mismatch")
        raw = os.read(fd, MAX_ENV_BYTES + 1)
        if len(raw) > MAX_ENV_BYTES:
            raise HelperError("target .env exceeds size limit")
        if snapshot_out is not None:
            snapshot_out["parent_id"] = parent_id
            snapshot_out["file_id"] = _stat_identity(st)
    finally:
        if fd is not None:
            os.close(fd)
        os.close(parent_fd)
    parsed = _parse_dotenv_bytes(raw)
    runtime_facts = _validate_atomic_runtime(parsed)
    return parsed, {"mode": oct(mode), "key_count": len(parsed), "runtime_group": runtime_facts}


def _validate_bundle_root(
    bundle_root: str,
    compose_file: str,
    *,
    accepted_ancestor_uids: frozenset[int] | None = None,
    accepted_deployment_uids: frozenset[int] = frozenset({0}),
    deployment_root: str | None = None,
    expected_uid: int | None = None,
    allowed_env_file: str | None = None,
    snapshot_out: dict[str, tuple[int, int]] | None = None,
) -> tuple[str, str]:
    b_clean, b_parts = _lexical_abs_parts(bundle_root, "bundle_root")
    c_clean, c_parts = _lexical_abs_parts(compose_file, "compose_file")
    if len(c_parts) <= len(b_parts) or c_parts[: len(b_parts)] != b_parts:
        raise HelperError("compose_file must reside under bundle_root")
    leaf_uids: frozenset[int] | None = None
    if accepted_ancestor_uids is not None:
        leaf_uids = accepted_ancestor_uids | accepted_deployment_uids
        if expected_uid is not None and accepted_ancestor_uids != frozenset({0}):
            leaf_uids = leaf_uids | frozenset({expected_uid})
        elif expected_uid is not None and deployment_root is not None:
            dep_norm, _ = _lexical_abs_parts(deployment_root, "deployment_root")
            if b_clean == dep_norm or b_clean.startswith(dep_norm + "/"):
                leaf_uids = leaf_uids | frozenset({expected_uid})
    b_fd, b_id = _open_deployment_dir_fd(
        b_clean,
        what="bundle_root",
        accepted_ancestor_uids=accepted_ancestor_uids,
        accepted_leaf_uids=leaf_uids,
        deployment_root=deployment_root,
    )
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    file_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    cur_fd = b_fd
    compose_fd: int | None = None
    try:
        # Check for unexpected .env inside bundle_root without path race.
        dotenv_in_bundle = f"{b_clean}/.env"
        if allowed_env_file != dotenv_in_bundle:
            probe_failed_safely = False
            probe_fd: int | None = None
            try:
                probe_fd = os.open(".env", file_flags, dir_fd=b_fd)
            except FileNotFoundError:
                probe_failed_safely = True
            except OSError:
                probe_failed_safely = False
            finally:
                if probe_fd is not None:
                    os.close(probe_fd)
            if not probe_failed_safely:
                raise HelperError("unexpected .env inside Candidate Bundle root refused")

        rel_parts = c_parts[len(b_parts) :]
        for sub in rel_parts[:-1]:
            try:
                next_fd = os.open(sub, dir_flags, dir_fd=cur_fd)
            except OSError as exc:
                raise HelperError(f"compose_file ancestor refused: {exc.__class__.__name__}") from exc
            if cur_fd != b_fd:
                os.close(cur_fd)
            cur_fd = next_fd
            sub_st = os.fstat(cur_fd)
            if not stat.S_ISDIR(sub_st.st_mode):
                raise HelperError("compose_file ancestor must be directory")
            if sub_st.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
                raise HelperError("compose_file ancestor group/world-writable refused")
            if leaf_uids is not None and sub_st.st_uid not in leaf_uids:
                raise HelperError(f"compose_file ancestor untrusted owner uid={sub_st.st_uid}")

        try:
            compose_fd = os.open(rel_parts[-1], file_flags, dir_fd=cur_fd)
        except OSError as exc:
            raise HelperError(f"compose_file open failed: {exc.__class__.__name__}") from exc
        cst = os.fstat(compose_fd)
        if not stat.S_ISREG(cst.st_mode):
            raise HelperError("compose_file must be regular non-symlink file")
        if cst.st_nlink != 1:
            raise HelperError("compose_file must not be hard-linked")
        if cst.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
            raise HelperError("compose_file must not be group/world-writable")
        if leaf_uids is not None and cst.st_uid not in leaf_uids:
            raise HelperError(f"compose_file untrusted owner uid={cst.st_uid}")
        if expected_uid is not None and cst.st_uid != expected_uid:
            raise HelperError("compose_file uid mismatch")
        if snapshot_out is not None:
            snapshot_out["bundle_id"] = b_id
            snapshot_out["compose_id"] = _stat_identity(cst)
    finally:
        if compose_fd is not None:
            os.close(compose_fd)
        if cur_fd != b_fd:
            os.close(cur_fd)
        os.close(b_fd)
    return b_clean, c_clean


def _validate_secret_root(
    secret_root: str,
    bundle_root: str,
    *,
    accepted_ancestor_uids: frozenset[int] | None = None,
    accepted_deployment_uids: frozenset[int] = frozenset({0}),
    deployment_root: str | None = None,
    expected_uid: int | None = None,
    expected_gid: int | None = None,
    snapshot_out: dict[str, tuple[int, int]] | None = None,
) -> dict[str, object]:
    s_clean, s_parts = _lexical_abs_parts(secret_root, "secret_root")
    _b_clean, b_parts = _lexical_abs_parts(bundle_root, "bundle_root")
    if s_parts[: len(b_parts)] == b_parts:
        raise HelperError("secret_root must stay outside bundle_root")
    leaf_uids: frozenset[int] | None = None
    if accepted_ancestor_uids is not None:
        leaf_uids = accepted_ancestor_uids | accepted_deployment_uids
        if expected_uid is not None and accepted_ancestor_uids != frozenset({0}):
            leaf_uids = leaf_uids | frozenset({expected_uid})
        elif expected_uid is not None and deployment_root is not None:
            dep_norm, _ = _lexical_abs_parts(deployment_root, "deployment_root")
            if s_clean.startswith(dep_norm + "/"):
                leaf_uids = leaf_uids | frozenset({expected_uid})
    s_fd, s_id = _open_deployment_dir_fd(
        s_clean,
        what="secret_root",
        accepted_ancestor_uids=accepted_ancestor_uids,
        accepted_leaf_uids=leaf_uids,
        deployment_root=deployment_root,
    )
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    file_flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    gen_dir_fd: int | None = None
    sel_fd: int | None = None
    meta_fd: int | None = None
    try:
        try:
            gen_dir_fd = os.open("generations", dir_flags, dir_fd=s_fd)
        except OSError as exc:
            raise HelperError("secret_root/generations missing") from exc
        g_st = os.fstat(gen_dir_fd)
        if (
            (not stat.S_ISDIR(g_st.st_mode))
            or (g_st.st_mode & PRIVATE_MASK)
            or (leaf_uids is not None and g_st.st_uid not in leaf_uids)
        ):
            raise HelperError("secret_root/generations invalid type or non-private permissions")
        try:
            c_st = os.stat("current", dir_fd=s_fd, follow_symlinks=False)
            target = os.readlink("current", dir_fd=s_fd)
        except OSError as exc:
            raise HelperError("secret_root/current missing or unreadable") from exc
        if not stat.S_ISLNK(c_st.st_mode):
            raise HelperError("secret_root/current must be symlink")
        if os.path.isabs(target) or ".." in target.split("/"):
            raise HelperError("secret_root/current target unsafe")
        if not re.fullmatch(r"generations/[0-9a-f]{32}", target):
            raise HelperError("secret_root/current target shape invalid")
        gen_id = target.split("/", 1)[1]
        try:
            sel_fd = os.open(gen_id, dir_flags, dir_fd=gen_dir_fd)
        except OSError as exc:
            raise HelperError("selected secret generation missing") from exc
        d_st = os.fstat(sel_fd)
        if (
            (not stat.S_ISDIR(d_st.st_mode))
            or (d_st.st_mode & PRIVATE_MASK)
            or (leaf_uids is not None and d_st.st_uid not in leaf_uids)
        ):
            raise HelperError("selected secret generation invalid type or permissions")
        try:
            names = sorted(os.listdir(sel_fd))
        except OSError as exc:
            raise HelperError("selected secret generation unlistable") from exc
        expected_names = sorted([*REDIS_IDENTITIES, "generation.json"])
        if names != expected_names:
            raise HelperError("secret generation leaf inventory mismatch")
        try:
            meta_fd = os.open("generation.json", file_flags, dir_fd=sel_fd)
        except OSError as exc:
            raise HelperError("secret generation metadata missing") from exc
        m_st = os.fstat(meta_fd)
        if (not stat.S_ISREG(m_st.st_mode)) or m_st.st_nlink != 1 or (m_st.st_mode & PRIVATE_MASK):
            raise HelperError("secret generation metadata invalid type or permissions")
        if m_st.st_size > 4096 or (leaf_uids is not None and m_st.st_uid not in leaf_uids):
            raise HelperError("secret generation metadata size or owner invalid")
        if expected_uid is not None and m_st.st_uid != expected_uid:
            raise HelperError("secret generation metadata uid mismatch")
        if expected_gid is not None and m_st.st_gid != expected_gid:
            raise HelperError("secret generation metadata gid mismatch")
        meta_raw = os.read(meta_fd, 4097)
        if len(meta_raw) > 4096:
            raise HelperError("secret generation metadata exceeds 4096 bytes")
        try:
            meta = _json_loads_strict(meta_raw.decode("ascii"), "secret metadata")
        except Exception as exc:
            raise HelperError("secret generation metadata invalid JSON") from exc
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
        for ident in REDIS_IDENTITIES:
            lfd: int | None = None
            try:
                lfd = os.open(ident, file_flags, dir_fd=sel_fd)
            except OSError as exc:
                raise HelperError(f"secret leaf {ident} missing") from exc
            try:
                l_st = os.fstat(lfd)
                if (not stat.S_ISREG(l_st.st_mode)) or l_st.st_nlink != 1 or (l_st.st_mode & PRIVATE_MASK):
                    raise HelperError(f"secret leaf {ident} invalid type or non-private permissions")
                if leaf_uids is not None and l_st.st_uid not in leaf_uids:
                    raise HelperError(f"secret leaf {ident} untrusted owner uid={l_st.st_uid}")
                if expected_uid is not None and l_st.st_uid != expected_uid:
                    raise HelperError(f"secret leaf {ident} uid mismatch")
                if expected_gid is not None and l_st.st_gid != expected_gid:
                    raise HelperError(f"secret leaf {ident} gid mismatch")
                lraw = os.read(lfd, 4097)
                if len(lraw) > 4096 or not REDIS_SECRET_RE.match(lraw):
                    raise HelperError(f"secret leaf {ident} invalid format")
            finally:
                os.close(lfd)
        if snapshot_out is not None:
            snapshot_out["secret_root_id"] = s_id
            snapshot_out["secret_sel_id"] = _stat_identity(d_st)
        return {"generation_id": gen_id, "leaf_count": len(REDIS_IDENTITIES)}
    finally:
        if meta_fd is not None:
            os.close(meta_fd)
        if sel_fd is not None:
            os.close(sel_fd)
        if gen_dir_fd is not None:
            os.close(gen_dir_fd)
        os.close(s_fd)


def _validate_deployment_tree(
    auth: dict[str, object],
    runtime: HelperRuntime,
    *,
    need_secret: bool = False,
    need_env: bool = False,
    expected_snapshot: dict[str, object] | None = None,
    after_exec: bool = False,
    failure_status: str = "failure_before_mutation",
) -> tuple[str, str, dict[str, object], dict[str, str] | None, dict[str, object] | None, dict[str, object] | None]:
    dep: dict[str, object] = auth["deployment"]  # type: ignore[assignment]
    bundle_root = str(dep["bundle_root"])
    compose_file = str(dep["compose_file"])
    deployment_root = str(dep["deployment_root"])
    secret_root = str(dep["secret_root"])
    target_env_file = dep["target_env_file"]
    expected_uid = dep["expected_uid"]
    expected_gid = dep["expected_gid"]
    allow_0640 = bool(dep["allow_env_0640"])
    allowed_env = str(target_env_file) if target_env_file else None
    dep_leaf_uids = runtime.accepted_ancestor_uids | runtime.accepted_deployment_uids
    dep_fd, dep_id = _open_deployment_dir_fd(
        deployment_root,
        what="deployment_root",
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        accepted_leaf_uids=dep_leaf_uids,
        deployment_root=deployment_root,
    )
    os.close(dep_fd)
    bundle_snap: dict[str, tuple[int, int]] = {}
    b_clean, c_clean = _validate_bundle_root(
        bundle_root,
        compose_file,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        accepted_deployment_uids=runtime.accepted_deployment_uids,
        deployment_root=deployment_root,
        expected_uid=expected_uid,  # type: ignore[arg-type]
        allowed_env_file=allowed_env,
        snapshot_out=bundle_snap,
    )
    secret_fact: dict[str, object] | None = None
    secret_snap: dict[str, tuple[int, int]] | None = None
    if need_secret:
        secret_snap = {}
        secret_fact = _validate_secret_root(
            secret_root,
            b_clean,
            accepted_ancestor_uids=runtime.accepted_ancestor_uids,
            accepted_deployment_uids=runtime.accepted_deployment_uids,
            deployment_root=deployment_root,
            expected_uid=expected_uid,  # type: ignore[arg-type]
            expected_gid=expected_gid,  # type: ignore[arg-type]
            snapshot_out=secret_snap,
        )
    parsed_env: dict[str, str] | None = None
    env_fact: dict[str, object] | None = None
    env_snap: dict[str, tuple[int, int]] | None = None
    if need_env and target_env_file:
        env_snap = {}
        parsed_env, env_fact = _validate_target_env(
            str(target_env_file),
            accepted_ancestor_uids=runtime.accepted_ancestor_uids,
            accepted_deployment_uids=runtime.accepted_deployment_uids,
            deployment_root=deployment_root,
            expected_uid=expected_uid,  # type: ignore[arg-type]
            expected_gid=expected_gid,  # type: ignore[arg-type]
            allow_0640=allow_0640,
            snapshot_out=env_snap,
        )
    snapshot: dict[str, object] = {
        "deployment_id": dep_id,
        "bundle": bundle_snap,
        "secret": secret_snap,
        "env": env_snap,
    }
    if expected_snapshot is not None and snapshot != expected_snapshot:
        msg = (
            "deployment trust drift detected after subprocess return"
            if after_exec
            else "deployment trust drift detected before subprocess launch"
        )
        raise HelperError(msg, status=failure_status)
    return b_clean, c_clean, snapshot, parsed_env, env_fact, secret_fact


def _run_cmd(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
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
    except subprocess.TimeoutExpired as exc:
        raise HelperError(
            f"child command timed out after {timeout_seconds}s",
            status="unknown_or_ambiguous_outcome",
        ) from exc
    except OSError as exc:
        raise HelperError(
            f"child command failed to start: {exc.__class__.__name__}",
            status="failure_before_mutation",
        ) from exc
    if len(res.stdout) > MAX_SUBPROC_STDOUT or len(res.stderr) > MAX_SUBPROC_STDERR:
        raise HelperError("child output exceeded cap", status="unknown_or_ambiguous_outcome")
    return (
        res.returncode,
        res.stdout.decode("utf-8", errors="replace"),
        res.stderr.decode("utf-8", errors="replace"),
    )


def _project_compose_config(raw_text: str, *, project: str, bundle_root: str) -> dict[str, object]:
    raw = _json_loads_strict(raw_text, "compose-config")
    if not isinstance(raw, dict):
        raise HelperError("compose-config must return JSON object")
    services_in = raw.get("services")
    if not isinstance(services_in, dict):
        raise HelperError("compose-config missing services")
    projected_services: dict[str, object] = {}
    for svc_name, svc_cfg in services_in.items():
        if not isinstance(svc_name, str) or not isinstance(svc_cfg, dict):
            continue
        vols = []
        for v in svc_cfg.get("volumes") or []:
            if isinstance(v, dict):
                vols.append({"type": v.get("type"), "source": v.get("source"), "target": v.get("target")})
        ports = []
        for p in svc_cfg.get("ports") or []:
            if isinstance(p, dict):
                ports.append({"published": p.get("published"), "target": p.get("target"), "protocol": p.get("protocol")})
        nets = svc_cfg.get("networks")
        net_names = sorted(nets) if isinstance(nets, dict) else (list(nets) if isinstance(nets, list) else [])
        entry: dict[str, object] = {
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


def _project_inspect(raw_text: str, *, kind: str) -> list[dict[str, object]]:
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
    net_settings = obj.get("NetworkSettings") if isinstance(obj.get("NetworkSettings"), dict) else {}
    nets_obj = net_settings.get("Networks")
    ports_obj = net_settings.get("Ports")
    labels_obj = cfg.get("Labels") if isinstance(cfg.get("Labels"), dict) else {}
    mounts = []
    for m in obj.get("Mounts") or []:
        if isinstance(m, dict):
            mounts.append({
                "type": m.get("Type"),
                "name": m.get("Name"),
                "source": m.get("Source") or m.get("Name") or "",
                "destination": m.get("Destination"),
            })
    projected_ports: dict[str, object] = {}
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


def _parse_compose_ps(raw_text: str) -> list[dict[str, object]]:
    stripped = raw_text.strip()
    if not stripped:
        return []
    if stripped.startswith("["):
        arr = _json_loads_strict(stripped, "compose ps")
        return [r for r in arr if isinstance(r, dict)] if isinstance(arr, list) else []
    rows = []
    for line in stripped.splitlines():
        line = line.strip()
        if line:
            parsed = _json_loads_strict(line, "compose ps line")
            if isinstance(parsed, dict):
                rows.append(parsed)
    return rows


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req: object, fp: object, code: int, msg: str, headers: object, newurl: str) -> object:
        raise urllib.error.HTTPError(getattr(req, "full_url", ""), code, "redirects disabled", headers, fp)  # type: ignore[arg-type]


def _local_http_call(
    method: str,
    path: str,
    *,
    timeout_seconds: int,
    body_bytes: bytes | None = None,
) -> tuple[int, object]:
    err_status = "unknown_or_ambiguous_outcome" if method == "POST" else "failure_before_mutation"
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
                raise HelperError("local HTTP redirect refused", status=err_status)
            raw = resp.read(MAX_HTTP_BYTES + 1)
            if len(raw) > MAX_HTTP_BYTES:
                raise HelperError("local HTTP body exceeded cap", status=err_status)
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise HelperError("local HTTP invalid UTF-8 response", status=err_status) from exc
            return status, _json_loads_strict(text, "local HTTP response", status=err_status)
    except urllib.error.HTTPError as exc:
        raise HelperError(f"local HTTP failed with status {exc.code}", status=err_status) from exc
    except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as exc:
        raise HelperError(f"local HTTP transport error: {exc.__class__.__name__}", status=err_status) from exc


def _invoking_uid_info() -> tuple[int, int, int]:
    """Capture invoking UID from OS/sudo metadata alongside real UID and effective UID."""
    euid = os.geteuid()
    ruid = os.getuid()
    invoking = ruid
    try:
        with open("/proc/self/loginuid", "r", encoding="ascii") as fh:
            raw = fh.read().strip()
        if raw.isdigit():
            val = int(raw)
            if 0 <= val < (2**32 - 1):
                return val, ruid, euid
    except OSError:
        pass
    sudo_uid = os.environ.get("SUDO_UID")
    if sudo_uid and sudo_uid.isdigit():
        invoking = int(sudo_uid)
    return invoking, ruid, euid


def _read_posture(runtime: HelperRuntime, state_fd: int) -> dict[str, object]:
    try:
        raw = _read_trusted_file_fd(
            state_fd,
            "posture.json",
            what="state_posture",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            exact_mode=0o600,
            max_bytes=MAX_STATE_FILE_BYTES,
        )
    except HelperError as exc:
        if "FileNotFoundError" in str(exc):
            return {
                "schema_version": 1,
                "environment_posture": ENV_POSTURE_CLEAR,
                "interrupted": False,
                "active_authorization_id": None,
                "last_request_id": None,
                "mutation_started": False,
                "redis_write_assumed": False,
            }
        raise
    doc = _json_loads_strict(raw.decode("utf-8"), "state_posture")
    if not isinstance(doc, dict) or "environment_posture" not in doc:
        raise HelperError("state_posture malformed")
    return doc


def _run_with_deployment_trust(
    argv: list[str],
    *,
    op: str,
    auth: dict[str, object],
    runtime: HelperRuntime,
    timeout_s: int,
    need_secret: bool = False,
    need_env: bool = False,
    failure_status: str = "failure_before_mutation",
) -> tuple[int, str, str, str, str]:
    run_cmd = runtime.cmd_runner if callable(runtime.cmd_runner) else _run_cmd
    b_clean, c_clean, snap1, parsed_env, _, _ = _validate_deployment_tree(
        auth,
        runtime,
        need_secret=need_secret,
        need_env=need_env,
        failure_status=failure_status,
    )
    exec_env = _clean_env(parsed_env if need_env else None)
    if callable(runtime.pre_exec_hook):
        runtime.pre_exec_hook(op, list(argv), snap1)
    _validate_deployment_tree(
        auth,
        runtime,
        need_secret=need_secret,
        need_env=need_env,
        expected_snapshot=snap1,
        after_exec=False,
        failure_status=failure_status,
    )
    rc, out, err = run_cmd(argv, env=exec_env, timeout_seconds=timeout_s)
    post_status = (
        "unknown_or_ambiguous_outcome"
        if failure_status != "failure_before_mutation"
        else "failure_before_mutation"
    )
    _validate_deployment_tree(
        auth,
        runtime,
        need_secret=need_secret,
        need_env=need_env,
        expected_snapshot=snap1,
        after_exec=True,
        failure_status=post_status,
    )
    return rc, out, err, b_clean, c_clean


def _execute_operation(
    req: dict[str, object],
    auth: dict[str, object],
    runtime: HelperRuntime,
    posture: dict[str, object],
) -> dict[str, object] | list[dict[str, object]]:
    op = str(req["operation"])
    ops: dict[str, object] = req["operands"]  # type: ignore[assignment]
    dep: dict[str, object] = auth["deployment"]  # type: ignore[assignment]
    timeout_s = int(req["inner_timeout"])  # type: ignore[arg-type]
    run_cmd = runtime.cmd_runner if callable(runtime.cmd_runner) else _run_cmd
    call_http = runtime.http_caller if callable(runtime.http_caller) else _local_http_call
    clean_env = _clean_env()
    docker_bin = runtime.docker_bin

    compose_project = str(dep["compose_project"])
    target_env_file = dep["target_env_file"]

    if op == "authorization-status":
        return {
            "authorization_id": auth["authorization_id"],
            "operation_class": auth["operation_class"],
            "state": auth["state"],
            "consumed_count": len(auth["consumed_request_ids"]),  # type: ignore[arg-type]
            "max_requests": auth["max_requests"],
            "expires_at": auth["expires_at"],
            "mutation_started": auth["mutation_started"],
            "redis_write_assumed": auth["redis_write_assumed"],
            "environment_posture": posture.get("environment_posture", ENV_POSTURE_CLEAR),
        }

    if op == "seal-authorization":
        return {"sealed": True, "authorization_id": auth["authorization_id"]}

    if op == "probe-prerequisites":
        b_clean, _, snap1, _, env_fact, secret_fact = _validate_deployment_tree(
            auth,
            runtime,
            need_secret=True,
            need_env=bool(target_env_file),
            failure_status="prerequisite_block",
        )
        if callable(runtime.pre_exec_hook):
            runtime.pre_exec_hook(op, [docker_bin, "version", "--format", "json"], snap1)
        _validate_deployment_tree(
            auth,
            runtime,
            need_secret=True,
            need_env=bool(target_env_file),
            expected_snapshot=snap1,
            failure_status="prerequisite_block",
        )
        rc_dv, out_dv, _ = run_cmd(
            [docker_bin, "version", "--format", "json"], env=clean_env, timeout_seconds=timeout_s
        )
        if rc_dv != 0:
            raise HelperError("BLOCKED: docker daemon inaccessible", status="prerequisite_block")
        dv = _json_loads_strict(out_dv, "docker version", status="prerequisite_block")
        srv = dv.get("Server") if isinstance(dv, dict) else None
        if not isinstance(srv, dict):
            raise HelperError("BLOCKED: docker server info unavailable", status="prerequisite_block")
        os_name = str(srv.get("Os", "")).lower()
        arch_name = str(srv.get("Arch", "")).lower()
        rc_dc, out_dc, _ = run_cmd(
            [docker_bin, "compose", "version", "--short"], env=clean_env, timeout_seconds=timeout_s
        )
        if rc_dc != 0 or not out_dc.strip():
            raise HelperError("BLOCKED: docker compose v2 unavailable", status="prerequisite_block")
        rc_cf, out_cf, _ = run_cmd(
            [docker_bin, "ps", "-a", "--filter", "name=cloudflared", "--format", "{{.Names}}"],
            env=clean_env,
            timeout_seconds=timeout_s,
        )
        cloudflared_containers = [ln.strip() for ln in out_cf.splitlines() if ln.strip()] if rc_cf == 0 else []
        try:
            http_status, _ = call_http("GET", "/health", timeout_seconds=min(timeout_s, 15))
            local_http: dict[str, object] = {"reachable": True, "status": http_status}
        except HelperError as exc:
            local_http = {"reachable": False, "detail": _sanitize_error(exc)}
        invoking_uid, real_uid, eff_uid = _invoking_uid_info()
        return {
            "python_version": ".".join(str(x) for x in sys.version_info[:3]),
            "uid": real_uid,
            "euid": eff_uid,
            "gid": os.getgid(),
            "invoking_uid": invoking_uid,
            "helper_identity_verified": True,
            "filesystem_trust_verified": True,
            "helper_sha256": req["helper_sha256"],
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
        b_clean, c_clean, snap1, _, _, _ = _validate_deployment_tree(auth, runtime)
        argv = [
            docker_bin, "compose", "--project-name", compose_project,
            "--project-directory", b_clean, "-f", c_clean,
            "config", "--no-interpolate", "--format", "json",
        ]
        rc, out, err, b_clean, _ = _run_with_deployment_trust(
            argv,
            op=op,
            auth=auth,
            runtime=runtime,
            timeout_s=timeout_s,
            failure_status="failure_before_mutation",
        )
        if rc != 0:
            raise HelperError(f"compose config failed rc={rc}: {err[:200]}")
        raw_cfg = _json_loads_strict(out, "compose-config")
        if isinstance(raw_cfg, dict):
            if isinstance(raw_cfg.get("name"), str) and raw_cfg["name"] != compose_project:
                raise HelperError("compose-config project name mismatch with authorization")
            raw_nets = raw_cfg.get("networks")
            if isinstance(raw_nets, dict):
                for net_cfg in raw_nets.values():
                    if (
                        isinstance(net_cfg, dict)
                        and isinstance(net_cfg.get("name"), str)
                        and net_cfg["name"] != dep["network"]
                    ):
                        raise HelperError("compose-config network name mismatch with authorization")
            raw_vols = raw_cfg.get("volumes")
            if isinstance(raw_vols, dict) and isinstance(raw_vols.get("redis_data"), dict):
                vname = raw_vols["redis_data"].get("name")
                if isinstance(vname, str) and vname != dep["redis_volume"]:
                    raise HelperError("compose-config redis_volume name mismatch with authorization")
        return _project_compose_config(out, project=compose_project, bundle_root=b_clean)

    if op in ("compose-ps", "status-query"):
        b_clean, c_clean, _, _, _, _ = _validate_deployment_tree(auth, runtime)
        argv = [
            docker_bin, "compose", "--project-name", compose_project,
            "--project-directory", b_clean, "-f", c_clean,
            "ps", "--format", "json",
        ]
        if op == "status-query":
            argv.append(str(ops["service"]))
        rc, out, err, _, _ = _run_with_deployment_trust(
            argv,
            op=op,
            auth=auth,
            runtime=runtime,
            timeout_s=timeout_s,
            failure_status="failure_before_mutation",
        )
        if rc != 0:
            raise HelperError(f"{op} failed rc={rc}: {err[:200]}")
        rows = _parse_compose_ps(out)
        if op == "status-query":
            if len(rows) != 1:
                raise HelperError("status-query expected exactly one container row")
            row = rows[0]
            cname = str(row.get("Name") or f"{compose_project}-{ops['service']}-1")
            image_ref = row.get("Image")
            if not image_ref and cname:
                irc, iout, _ = run_cmd([docker_bin, "inspect", cname], env=clean_env, timeout_seconds=timeout_s)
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
            for r in rows
        ]

    if op == "inspect":
        kind = str(ops["inspect_kind"])
        target = str(ops["inspect_target"])
        argv = [docker_bin, "inspect", target]
        rc, out, err = run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"docker inspect failed rc={rc}: {err[:200]}")
        return _project_inspect(out, kind=kind)

    if op in ("service-stop", "service-create", "service-up"):
        need_env = op in ("service-create", "service-up")
        if need_env and not target_env_file:
            raise HelperError(
                f"{op} requires validated target_env_file",
                status="failure_after_mutation_started",
            )
        b_clean, c_clean, _, _, _, _ = _validate_deployment_tree(
            auth,
            runtime,
            need_env=need_env,
            failure_status="failure_after_mutation_started",
        )
        base = [
            docker_bin, "compose", "--project-name", compose_project,
            "--project-directory", b_clean, "-f", c_clean,
        ]
        if op == "service-stop":
            argv = [*base, "stop", str(ops["service"])]
        else:
            argv = [*base, "up", "--detach", "--no-deps", "--no-build", "--pull", "never", str(ops["service"])]
        rc, _, err, _, _ = _run_with_deployment_trust(
            argv,
            op=op,
            auth=auth,
            runtime=runtime,
            timeout_s=timeout_s,
            need_env=need_env,
            failure_status="failure_after_mutation_started",
        )
        if rc != 0:
            raise HelperError(
                f"{op} failed rc={rc}: {err[:200]}",
                status="failure_after_mutation_started",
            )
        return {"service": ops["service"], "action": op, "returncode": rc}

    if op == "container-rm":
        argv = [docker_bin, "rm", str(ops["container"])]
        rc, _, err = run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(
                f"container-rm failed rc={rc}: {err[:200]}",
                status="failure_after_mutation_started",
            )
        return {"container": ops["container"], "returncode": rc}

    if op == "redis-healthcheck":
        argv = [docker_bin, "exec", str(ops["container"]), "/bin/sh", "/usr/local/bin/redis-healthcheck.sh"]
        rc, out, err = run_cmd(argv, env=clean_env, timeout_seconds=timeout_s)
        if rc != 0:
            raise HelperError(f"redis-healthcheck failed rc={rc}: {err[:200]}")
        return {"container": ops["container"], "returncode": rc, "healthy": True, "detail": out.strip()[:120]}

    if op == "local-http-get":
        ep = str(ops["local_endpoint"])
        if ep in LOCAL_ENDPOINT_PATHS:
            path = LOCAL_ENDPOINT_PATHS[ep]
        else:
            tid = str(ops["task_id"])
            suffix = {
                "task-result": "result",
                "task-collaboration": "collaboration",
                "task-children": "children",
            }[ep]
            path = f"/api/tasks/{tid}/{suffix}"
        status, body = call_http("GET", path, timeout_seconds=timeout_s)
        return {"status": status, "body": body}

    if op == "local-http-post":
        probe_body = b'{"capability":"general","prompt":"recovery smoke probe"}'
        try:
            status, body = call_http("POST", "/api/tasks", timeout_seconds=timeout_s, body_bytes=probe_body)
        except HelperError as exc:
            raise HelperError(str(exc), status="unknown_or_ambiguous_outcome") from exc
        if status < 200 or status >= 300:
            raise HelperError(f"local HTTP POST failed status={status}", status="unknown_or_ambiguous_outcome")
        if not isinstance(body, dict) or not isinstance(body.get("task_id"), str) or not body["task_id"]:
            raise HelperError("local HTTP POST response missing task_id", status="unknown_or_ambiguous_outcome")
        return {"status": status, "body": body}

    raise HelperError(f"unsupported operation {op}", status="authorization_refusal")


def _attempt_posture_for(mutation_started: bool, redis_write_assumed: bool) -> str:
    if redis_write_assumed:
        return ATTEMPT_REDIS_WRITE_ASSUMED
    if mutation_started:
        return ATTEMPT_MUTATION_STARTED
    return ATTEMPT_READ_ONLY


def _build_response(
    *,
    request_id: str,
    authorization_id: str,
    helper_sha256: str,
    operation: str,
    status: str,
    authorization_state: str,
    attempt_posture: str,
    environment_posture: str,
    audit_id: str,
    result: object,
    error: str | None,
) -> dict[str, object]:
    return {
        "schema_version": RESPONSE_SCHEMA_VERSION,
        "protocol": HELPER_PROTOCOL_VERSION,
        "request_id": request_id,
        "authorization_id": authorization_id,
        "helper_sha256": helper_sha256,
        "operation": operation,
        "status": status,
        "authorization_state": authorization_state,
        "attempt_posture": attempt_posture,
        "environment_posture": environment_posture,
        "audit_id": audit_id,
        "result": result,
        "error": error,
    }


def _write_audit_safe(
    audit_fd: int | None,
    runtime: HelperRuntime,
    *,
    audit_id: str,
    authorization_id: str,
    request_id: str,
    candidate_id: str,
    manifest_sha256: str,
    helper_sha256: str,
    operation: str,
    authorization_decision: str,
    started_at: str,
    finished_at: str,
    result_classification: str,
    posture_before: str,
    posture_after: str,
    retained_lock_state: str,
    response_bytes: bytes,
    error_classification: str | None,
) -> None:
    if audit_fd is None:
        return
    invoking_uid, real_uid, eff_uid = _invoking_uid_info()
    record: dict[str, object] = {
        "schema_version": AUDIT_SCHEMA_VERSION,
        "audit_id": audit_id,
        "authorization_id": authorization_id,
        "request_id": request_id,
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha256,
        "helper_sha256": helper_sha256,
        "operation": operation,
        "authorization_decision": authorization_decision,
        "invoking_uid": invoking_uid,
        "real_uid": real_uid,
        "effective_uid": eff_uid,
        "started_at": started_at,
        "finished_at": finished_at,
        "result_classification": result_classification,
        "mutation_posture_before": posture_before,
        "mutation_posture_after": posture_after,
        "retained_lock_state": retained_lock_state,
        "canonical_response_digest": "sha256:" + hashlib.sha256(response_bytes).hexdigest(),
        "error_classification": error_classification,
    }
    _atomic_write_trusted_json(
        audit_fd,
        f"{audit_id}.json",
        record,
        what="audit_record",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        allow_replace=False,
        runtime=runtime,
    )


def handle_stdin_bytes(raw_stdin: bytes, *, runtime: HelperRuntime) -> tuple[int, bytes]:
    """Process one bounded stdin request under the given HelperRuntime."""
    started_dt = _utc_now(runtime)
    started_at = _format_iso_utc(started_dt)
    audit_id = f"aud-{uuid.uuid4().hex[:24]}"
    ns_fds: dict[str, int] | None = None
    lock_fd: int | None = None

    req_id = ""
    auth_id = ""
    auth_filename = ""
    auth_ref: dict[str, object] | None = None
    posture_doc: dict[str, object] | None = None
    is_mut = False
    cand_id = ""
    manifest_sha = ""
    helper_sha = ""
    op = ""
    raw_nonce = ""
    auth_state = "unknown"
    posture_before = ATTEMPT_READ_ONLY
    posture_after = ATTEMPT_READ_ONLY
    env_posture = ENV_POSTURE_UNKNOWN
    retained_lock_state = "unknown"
    auth_decision = "refused"

    def _emit(
        *,
        status: str,
        result: object = None,
        error: str | None = None,
        exit_code: int = 1,
    ) -> tuple[int, bytes]:
        nonlocal auth_state, env_posture, retained_lock_state
        finished_at = _format_iso_utc(_utc_now(runtime))
        mut_started = is_mut or bool(auth_ref and auth_ref.get("mutation_started"))
        safe_err = _sanitize_error(error, secret_values=(raw_nonce,)) if error else None
        has_audit_dir = bool(ns_fds and "audit" in ns_fds)
        resp_obj = _build_response(
            request_id=req_id,
            authorization_id=auth_id,
            helper_sha256=helper_sha,
            operation=op,
            status=status,
            authorization_state=auth_state,
            attempt_posture=posture_after,
            environment_posture=env_posture,
            audit_id=audit_id if has_audit_dir else "",
            result=result,
            error=safe_err,
        )
        resp_bytes = (
            json.dumps(resp_obj, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
        ).encode("utf-8")
        try:
            audit_fd = ns_fds.get("audit") if ns_fds else None
            _write_audit_safe(
                audit_fd,
                runtime,
                audit_id=audit_id,
                authorization_id=auth_id,
                request_id=req_id,
                candidate_id=cand_id,
                manifest_sha256=manifest_sha,
                helper_sha256=helper_sha,
                operation=op,
                authorization_decision=auth_decision,
                started_at=started_at,
                finished_at=finished_at,
                result_classification=status,
                posture_before=posture_before,
                posture_after=posture_after,
                retained_lock_state=retained_lock_state,
                response_bytes=resp_bytes,
                error_classification=status if safe_err else None,
            )
            return exit_code, resp_bytes
        except (OSError, ValueError, HelperError):
            if status == "success" or mut_started:
                if ns_fds is not None and auth_ref is not None and auth_filename and (
                    mut_started or op == "seal-authorization"
                ):
                    try:
                        auth_ref["state"] = "interrupted"
                        auth_ref["interruption_reason"] = "audit persistence failed"
                        auth_state = "interrupted"
                        _atomic_write_trusted_json(
                            ns_fds["authorizations"],
                            auth_filename,
                            auth_ref,
                            what="authorization_interrupt_audit_fail",
                            trusted_uid=runtime.trusted_uid,
                            trusted_gid=runtime.trusted_gid,
                            allow_replace=True,
                        )
                    except (OSError, ValueError, HelperError):
                        pass
                if ns_fds is not None and posture_doc is not None and (
                    mut_started or op == "seal-authorization"
                ):
                    try:
                        env_posture = ENV_POSTURE_UNRESOLVED
                        retained_lock_state = "interrupted"
                        posture_doc["environment_posture"] = ENV_POSTURE_UNRESOLVED
                        posture_doc["interrupted"] = True
                        _atomic_write_trusted_json(
                            ns_fds["state"],
                            "posture.json",
                            posture_doc,
                            what="state_posture_interrupt_audit_fail",
                            trusted_uid=runtime.trusted_uid,
                            trusted_gid=runtime.trusted_gid,
                            allow_replace=True,
                        )
                    except (OSError, ValueError, HelperError):
                        pass
                fail_status = (
                    "unknown_or_ambiguous_outcome" if mut_started else "failure_before_mutation"
                )
                fail_err = (
                    safe_err or "audit persistence failed; outcome requires human review"
                    if mut_started
                    else "audit persistence failed"
                )
                fail_obj = _build_response(
                    request_id=req_id,
                    authorization_id=auth_id,
                    helper_sha256=helper_sha,
                    operation=op,
                    status=fail_status,
                    authorization_state=auth_state,
                    attempt_posture=posture_after,
                    environment_posture=env_posture,
                    audit_id="",
                    result=None,
                    error=fail_err,
                )
                fail_bytes = (
                    json.dumps(fail_obj, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
                ).encode("utf-8")
                return 1, fail_bytes
            no_audit_obj = _build_response(
                request_id=req_id,
                authorization_id=auth_id,
                helper_sha256=helper_sha,
                operation=op,
                status=status,
                authorization_state=auth_state,
                attempt_posture=posture_after,
                environment_posture=env_posture,
                audit_id="",
                result=None,
                error=safe_err or "audit persistence failed",
            )
            no_audit_bytes = (
                json.dumps(no_audit_obj, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
            ).encode("utf-8")
            return 1, no_audit_bytes

    try:
        ns_fds = _open_state_namespaces(runtime)
        no_follow = getattr(os, "O_NOFOLLOW", 0)
        try:
            lock_flags = os.O_CREAT | os.O_EXCL | os.O_RDWR | no_follow
            lock_fd = os.open("helper.lock", lock_flags, 0o600, dir_fd=ns_fds["state"])
            os.fchmod(lock_fd, 0o600)
        except FileExistsError:
            lock_fd = os.open("helper.lock", os.O_RDWR | no_follow, dir_fd=ns_fds["state"])
        lst = os.fstat(lock_fd)
        if (
            not stat.S_ISREG(lst.st_mode)
            or lst.st_uid != runtime.trusted_uid
            or lst.st_gid != runtime.trusted_gid
            or stat.S_IMODE(lst.st_mode) != 0o600
        ):
            raise HelperError("helper.lock trust check failed", status="prerequisite_block")
        if lst.st_nlink != 1:
            raise HelperError("helper.lock must not be hard-linked", status="prerequisite_block")
        fcntl.flock(lock_fd, fcntl.LOCK_EX)

        helper_sha, _id_doc = _verify_self_identity(runtime, ns_fds["state"])
        posture_doc = _read_posture(runtime, ns_fds["state"])
        env_posture = str(posture_doc.get("environment_posture", ENV_POSTURE_CLEAR))
        retained_lock_state = (
            "interrupted" if posture_doc.get("interrupted") else env_posture
        )

        req = _validate_request_bytes(raw_stdin)
        req_id = str(req["request_id"])
        auth_id = str(req["authorization_id"])
        cand_id = str(req["candidate_id"])
        manifest_sha = str(req["manifest_sha256"])
        op = str(req["operation"])
        raw_nonce = str(req["authorization_nonce"])
        if req["helper_sha256"] != helper_sha:
            raise HelperError("request helper_sha256 mismatch", status="authorization_refusal")

        auth_filename = f"{auth_id}.json"
        auth_bytes = _read_trusted_file_fd(
            ns_fds["authorizations"],
            auth_filename,
            what="authorization_record",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            exact_mode=0o600,
            max_bytes=MAX_STATE_FILE_BYTES,
        )
        auth_doc = _json_loads_strict(
            auth_bytes.decode("utf-8"), "authorization_record", status="authorization_refusal"
        )
        auth = _validate_authorization_record(
            auth_doc, expected_auth_id=auth_id, actual_helper_sha=helper_sha
        )
        auth_ref = auth
        auth_state = str(auth["state"])
        posture_before = _attempt_posture_for(
            bool(auth["mutation_started"]), bool(auth["redis_write_assumed"])
        )
        posture_after = posture_before

        # Verify request binds exact candidate, manifest, nonce, class, and operation
        if auth["candidate_id"] != cand_id:
            raise HelperError("candidate_id mismatch with authorization", status="authorization_refusal")
        if auth["manifest_sha256"] != manifest_sha:
            raise HelperError("manifest_sha256 mismatch with authorization", status="authorization_refusal")
        expected_digest = _compute_nonce_digest(auth_id, str(auth["nonce_salt"]), raw_nonce)
        if not hmac.compare_digest(expected_digest, str(auth["nonce_sha256"])):
            raise HelperError("authorization nonce mismatch", status="authorization_refusal")
        if auth["revoked"] is True or auth_state == "revoked":
            raise HelperError("authorization is revoked", status="authorization_refusal")
        now_dt = _utc_now(runtime)
        nbf_dt = _parse_iso_utc(auth["not_before"], "not_before")
        exp_dt = _parse_iso_utc(auth["expires_at"], "expires_at")
        if now_dt < nbf_dt:
            raise HelperError("authorization not yet valid", status="authorization_refusal")
        if now_dt >= exp_dt:
            auth_state = "expired"
            raise HelperError("authorization expired", status="authorization_refusal")
        if auth_state != "active":
            raise HelperError(f"authorization is {auth_state}", status="authorization_refusal")
        consumed: list[str] = list(auth["consumed_request_ids"])  # type: ignore[arg-type]
        if req_id in consumed:
            raise HelperError("replayed request_id refused", status="authorization_refusal")
        if len(consumed) >= int(auth["max_requests"]):  # type: ignore[arg-type]
            auth_state = "exhausted"
            raise HelperError("authorization request budget exhausted", status="authorization_refusal")
        op_class = str(auth["operation_class"])
        if op not in OPERATION_CLASSES[op_class] or op not in ALLOWED_OPERATIONS:
            raise HelperError(
                f"operation {op} not permitted under authorization class {op_class}",
                status="authorization_refusal",
            )

        # Validate non-path operand bindings against authorization deployment
        ops: dict[str, object] = req["operands"]  # type: ignore[assignment]
        dep: dict[str, object] = auth["deployment"]  # type: ignore[assignment]
        compose_project = str(dep["compose_project"])
        expected_redis_container = str(dep["redis_container"])
        if op in (
            "compose-config",
            "compose-ps",
            "status-query",
            "service-stop",
            "service-create",
            "service-up",
        ) and ops.get("project") != compose_project:
            raise HelperError("operand project mismatch with authorization", status="authorization_refusal")
        if "project" in ops and ops["project"] != compose_project:
            raise HelperError("operand project mismatch with authorization", status="authorization_refusal")
        if op in ("container-rm", "redis-healthcheck") and ops.get("container") != expected_redis_container:
            raise HelperError("container must match exact Redis container", status="authorization_refusal")
        if op == "inspect":
            kind = ops["inspect_kind"]
            target = ops["inspect_target"]
            if kind == "volume" and target != dep["redis_volume"]:
                raise HelperError("inspect volume must match authorized Redis volume", status="authorization_refusal")
            if kind == "container" and target != expected_redis_container:
                raise HelperError("inspect container must match authorized Redis container", status="authorization_refusal")

        is_mut = _is_mutation_operation(op)
        is_redis_write = _is_redis_write_operation(op, ops)
        if is_mut:
            if posture_doc.get("interrupted") is True or env_posture == ENV_POSTURE_UNRESOLVED:
                raise HelperError(
                    "unresolved host mutation posture requires human review",
                    status="prerequisite_block",
                )
            if (
                env_posture == ENV_POSTURE_MUTATION_ACTIVE
                and posture_doc.get("active_authorization_id") != auth_id
            ):
                raise HelperError(
                    "another active mutation posture requires human review",
                    status="prerequisite_block",
                )

        # Crash-consistency ordering:
        # 1) O_EXCL create requests/<request_id>.json BEFORE mutating auth or launching child.
        req_filename = f"{req_id}.json"
        req_record: dict[str, object] = {
            "schema_version": 1,
            "request_id": req_id,
            "authorization_id": auth_id,
            "operation": op,
            "is_mutation": is_mut,
            "status": "accepted_dispatched",
            "started_at": started_at,
            "finished_at": None,
            "audit_id": audit_id,
        }
        _atomic_write_trusted_json(
            ns_fds["requests"],
            req_filename,
            req_record,
            what="request_consumption",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=False,
            runtime=runtime,
        )
        auth_decision = "accepted"

        # 2) Durably consume request_id & set mutation flags in authorization record.
        consumed.append(req_id)
        auth["consumed_request_ids"] = consumed
        if is_mut:
            auth["mutation_started"] = True
        if is_redis_write:
            auth["redis_write_assumed"] = True
        posture_after = _attempt_posture_for(
            bool(auth["mutation_started"]), bool(auth["redis_write_assumed"])
        )
        _atomic_write_trusted_json(
            ns_fds["authorizations"],
            auth_filename,
            auth,
            what="authorization_consume",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=True,
            runtime=runtime,
        )

        # 3) For mutation-capable operations, durably record ACTIVE_MUTATION_HUMAN_REVIEW_REQUIRED
        #    in state/posture.json BEFORE launching any subprocess.
        if is_mut:
            env_posture = ENV_POSTURE_MUTATION_ACTIVE
            retained_lock_state = "active"
            posture_doc = {
                "schema_version": 1,
                "environment_posture": ENV_POSTURE_MUTATION_ACTIVE,
                "interrupted": False,
                "active_authorization_id": auth_id,
                "last_request_id": req_id,
                "mutation_started": bool(auth["mutation_started"]),
                "redis_write_assumed": bool(auth["redis_write_assumed"]),
            }
            _atomic_write_trusted_json(
                ns_fds["state"],
                "posture.json",
                posture_doc,
                what="state_posture",
                trusted_uid=runtime.trusted_uid,
                trusted_gid=runtime.trusted_gid,
                allow_replace=True,
                runtime=runtime,
            )

        # 4) Execute the internal operation.
        try:
            op_result = _execute_operation(req, auth, runtime, posture_doc)
        except HelperError as op_exc:
            fail_status = op_exc.status
            if is_mut and fail_status not in (
                "failure_after_mutation_started",
                "unknown_or_ambiguous_outcome",
            ):
                fail_status = "unknown_or_ambiguous_outcome"
            if is_mut:
                auth["state"] = "interrupted"
                auth["interruption_reason"] = _sanitize_error(op_exc, secret_values=(raw_nonce,))
                auth_state = "interrupted"
                _atomic_write_trusted_json(
                    ns_fds["authorizations"],
                    auth_filename,
                    auth,
                    what="authorization_interrupt",
                    trusted_uid=runtime.trusted_uid,
                    trusted_gid=runtime.trusted_gid,
                    allow_replace=True,
                    runtime=runtime,
                )
                env_posture = ENV_POSTURE_UNRESOLVED
                retained_lock_state = "interrupted"
                posture_doc["environment_posture"] = ENV_POSTURE_UNRESOLVED
                posture_doc["interrupted"] = True
                _atomic_write_trusted_json(
                    ns_fds["state"],
                    "posture.json",
                    posture_doc,
                    what="state_posture_interrupt",
                    trusted_uid=runtime.trusted_uid,
                    trusted_gid=runtime.trusted_gid,
                    allow_replace=True,
                    runtime=runtime,
                )
            elif len(consumed) >= int(auth["max_requests"]):  # type: ignore[arg-type]
                auth["state"] = "exhausted"
                auth_state = "exhausted"
                _atomic_write_trusted_json(
                    ns_fds["authorizations"],
                    auth_filename,
                    auth,
                    what="authorization_exhaust",
                    trusted_uid=runtime.trusted_uid,
                    trusted_gid=runtime.trusted_gid,
                    allow_replace=True,
                    runtime=runtime,
                )
            req_record["status"] = fail_status
            req_record["finished_at"] = _format_iso_utc(_utc_now(runtime))
            _atomic_write_trusted_json(
                ns_fds["requests"],
                req_filename,
                req_record,
                what="request_finalize_error",
                trusted_uid=runtime.trusted_uid,
                trusted_gid=runtime.trusted_gid,
                allow_replace=True,
                runtime=runtime,
            )
            return _emit(status=fail_status, error=str(op_exc), exit_code=1)
        except Exception as exc:  # noqa: BLE001 - fail conservatively on any operation error
            fail_status = "unknown_or_ambiguous_outcome" if is_mut else "failure_before_mutation"
            if is_mut:
                auth["state"] = "interrupted"
                auth["interruption_reason"] = f"unexpected {exc.__class__.__name__}"
                auth_state = "interrupted"
                _atomic_write_trusted_json(
                    ns_fds["authorizations"],
                    auth_filename,
                    auth,
                    what="authorization_interrupt",
                    trusted_uid=runtime.trusted_uid,
                    trusted_gid=runtime.trusted_gid,
                    allow_replace=True,
                    runtime=runtime,
                )
                env_posture = ENV_POSTURE_UNRESOLVED
                retained_lock_state = "interrupted"
                posture_doc["environment_posture"] = ENV_POSTURE_UNRESOLVED
                posture_doc["interrupted"] = True
                _atomic_write_trusted_json(
                    ns_fds["state"],
                    "posture.json",
                    posture_doc,
                    what="state_posture_interrupt",
                    trusted_uid=runtime.trusted_uid,
                    trusted_gid=runtime.trusted_gid,
                    allow_replace=True,
                    runtime=runtime,
                )
            req_record["status"] = fail_status
            req_record["finished_at"] = _format_iso_utc(_utc_now(runtime))
            _atomic_write_trusted_json(
                ns_fds["requests"],
                req_filename,
                req_record,
                what="request_finalize_exc",
                trusted_uid=runtime.trusted_uid,
                trusted_gid=runtime.trusted_gid,
                allow_replace=True,
                runtime=runtime,
            )
            return _emit(status=fail_status, error=f"internal error: {exc.__class__.__name__}", exit_code=1)

        # 5) Finalize success state
        req_record["status"] = "completed"
        req_record["finished_at"] = _format_iso_utc(_utc_now(runtime))
        _atomic_write_trusted_json(
            ns_fds["requests"],
            req_filename,
            req_record,
            what="request_finalize_ok",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=True,
            runtime=runtime,
        )
        if op == "seal-authorization":
            try:
                if op_class == "same_candidate_recovery" and not posture_doc.get("interrupted"):
                    next_posture = dict(posture_doc)
                    next_posture["environment_posture"] = ENV_POSTURE_RECOVERED
                    next_posture["active_authorization_id"] = None
                    _atomic_write_trusted_json(
                        ns_fds["state"],
                        "posture.json",
                        next_posture,
                        what="state_posture_recovered",
                        trusted_uid=runtime.trusted_uid,
                        trusted_gid=runtime.trusted_gid,
                        allow_replace=True,
                        runtime=runtime,
                    )
                    posture_doc = next_posture
                    env_posture = ENV_POSTURE_RECOVERED
                    retained_lock_state = "completed"
                elif op_class == "post_recovery_verification" and not posture_doc.get("interrupted"):
                    next_posture = dict(posture_doc)
                    next_posture["environment_posture"] = ENV_POSTURE_VERIFIED
                    next_posture["active_authorization_id"] = None
                    _atomic_write_trusted_json(
                        ns_fds["state"],
                        "posture.json",
                        next_posture,
                        what="state_posture_verified",
                        trusted_uid=runtime.trusted_uid,
                        trusted_gid=runtime.trusted_gid,
                        allow_replace=True,
                        runtime=runtime,
                    )
                    posture_doc = next_posture
                    env_posture = ENV_POSTURE_VERIFIED
                    retained_lock_state = "verified"
                auth["state"] = "completed"
                auth_state = "completed"
                _atomic_write_trusted_json(
                    ns_fds["authorizations"],
                    auth_filename,
                    auth,
                    what="authorization_seal",
                    trusted_uid=runtime.trusted_uid,
                    trusted_gid=runtime.trusted_gid,
                    allow_replace=True,
                    runtime=runtime,
                )
            except (OSError, ValueError, HelperError) as seal_exc:
                # Never leave verified/recovered posture when sealing failed.
                env_posture = ENV_POSTURE_UNRESOLVED
                retained_lock_state = "interrupted"
                try:
                    posture_doc["environment_posture"] = ENV_POSTURE_UNRESOLVED
                    posture_doc["interrupted"] = True
                    _atomic_write_trusted_json(
                        ns_fds["state"],
                        "posture.json",
                        posture_doc,
                        what="state_posture_seal_fail",
                        trusted_uid=runtime.trusted_uid,
                        trusted_gid=runtime.trusted_gid,
                        allow_replace=True,
                    )
                except (OSError, ValueError, HelperError):
                    pass
                try:
                    auth["state"] = "interrupted"
                    auth["interruption_reason"] = f"sealing failed: {seal_exc.__class__.__name__}"
                    auth_state = "interrupted"
                    _atomic_write_trusted_json(
                        ns_fds["authorizations"],
                        auth_filename,
                        auth,
                        what="authorization_seal_fail",
                        trusted_uid=runtime.trusted_uid,
                        trusted_gid=runtime.trusted_gid,
                        allow_replace=True,
                    )
                except (OSError, ValueError, HelperError):
                    pass
                seal_status = (
                    "unknown_or_ambiguous_outcome"
                    if auth.get("mutation_started")
                    else "failure_before_mutation"
                )
                return _emit(status=seal_status, error=f"authorization sealing failed: {seal_exc}", exit_code=1)
        elif len(consumed) >= int(auth["max_requests"]):  # type: ignore[arg-type]
            auth["state"] = "exhausted"
            auth_state = "exhausted"
            _atomic_write_trusted_json(
                ns_fds["authorizations"],
                auth_filename,
                auth,
                what="authorization_exhaust",
                trusted_uid=runtime.trusted_uid,
                trusted_gid=runtime.trusted_gid,
                allow_replace=True,
                runtime=runtime,
            )
        return _emit(status="success", result=op_result, error=None, exit_code=0)

    except HelperError as exc:
        err_status = exc.status
        if auth_ref is not None and bool(auth_ref.get("mutation_started")) and err_status == "failure_before_mutation":
            err_status = "unknown_or_ambiguous_outcome"
        return _emit(status=err_status, error=str(exc), exit_code=1)
    except Exception as exc:  # noqa: BLE001 - fail closed with bounded JSON frame
        err_status = (
            "unknown_or_ambiguous_outcome"
            if (is_mut or (auth_ref is not None and bool(auth_ref.get("mutation_started"))))
            else "failure_before_mutation"
        )
        return _emit(
            status=err_status,
            error=f"helper failure: {exc.__class__.__name__}",
            exit_code=1,
        )
    finally:
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(lock_fd)
            except OSError:
                pass
        if ns_fds is not None:
            for fd in ns_fds.values():
                try:
                    os.close(fd)
                except OSError:
                    pass


def main() -> int:
    if len(sys.argv) != 1:
        err_resp = _build_response(
            request_id="",
            authorization_id="",
            helper_sha256="",
            operation="",
            status="authorization_refusal",
            authorization_state="unknown",
            attempt_posture=ATTEMPT_READ_ONLY,
            environment_posture=ENV_POSTURE_UNKNOWN,
            audit_id="",
            result=None,
            error="helper accepts no command-line arguments",
        )
        sys.stdout.write(json.dumps(err_resp, sort_keys=True, separators=(",", ":")) + "\n")
        sys.stdout.flush()
        return 1
    raw_stdin = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
    code, out_bytes = handle_stdin_bytes(raw_stdin, runtime=HelperRuntime.production())
    sys.stdout.buffer.write(out_bytes)
    sys.stdout.buffer.flush()
    return code


if __name__ == "__main__":
    raise SystemExit(main())
