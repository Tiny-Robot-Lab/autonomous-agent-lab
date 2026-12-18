"""ADR-0016 Increment 5 M1 safety guards for the pre-production topology migration.

Increment 1 of M1: deterministic, fail-closed judgement of *supplied*
evidence for Strategy A (container volume-to-volume copy). This module
performs no Docker, Redis, SSH, filesystem, or network access, copies
nothing, writes no lock, and never retries or rolls back.

Its judgments are non-authoritative on their own. Only
:mod:`scripts.candidate_preprod_migration_authority` binds them to the durable
migration lock, approved policy, and evidence provenance. A passing function
here does not prove human approval or that anything was observed.

Evidence is untrusted input: every document is a closed schema with exact
types, and a missing, unknown, or ambiguous value refuses the step.
Operational values (log markers, snapshot name, node count, capacity
thresholds) have no defaults; the caller states them.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from scripts.candidate_manifest import RUNTIME_SUPPORT_FILES, ManifestError, validate_hex64
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_REDIS_VOLUME,
    GuardError,
)

WRITER_SERVICES = (
    "orchestrator",
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)
OLD_SERVICES = ("redis", *WRITER_SERVICES)
TARGET_VOLUME_KEY = "redis_data"
REQUIRED_STOP_TIMEOUT_SECONDS = 60
MAINTENANCE_VERIFIED = "maintenance-active-verified"
TARGET_REDIS_CONTAINER = f"/{EXPECTED_COMPOSE_PROJECT}-redis-1"
TARGET_NETWORK = f"{EXPECTED_COMPOSE_PROJECT}_agent_net"
TARGET_DATA_PATH = "/data"

# The redis service of the approved release Compose. These repeat
# ``compose.yaml`` and the constants in ``scripts/candidate_release.py``, which
# cannot be imported here because it needs PyYAML; a test keeps them in step.
TARGET_ENTRYPOINT = ("/bin/sh", "/usr/local/bin/redis-acl-entrypoint.sh")
TARGET_COMMAND = ("redis-server", "--appendonly", "yes")
TARGET_RESTART_POLICY = "unless-stopped"
# The release contract allows no ``user`` key, so the pinned image's default applies.
TARGET_CONFIGURED_USER = ""
TARGET_PLATFORM = ("linux", "arm64")
# The entrypoint drops to this account before it execs redis-server.
REDIS_ACCOUNT = "redis"
REDIS_PROCESS = "redis-server"
TARGET_TMPFS = {"/run/redis": "rw,noexec,nosuid,nodev,size=16m,mode=0750"}
# Container destination -> source leaf below the bundle directory.
TARGET_SUPPORT_MOUNTS = {f"/usr/local/bin/{path.rpartition('/')[2]}": path for path in RUNTIME_SUPPORT_FILES}
# Container destination -> source leaf below the secret root.
TARGET_SECRET_MOUNTS = {
    "/run/secrets/redis_generation": "current/generation.json",
    "/run/secrets/orchestrator": "current/orchestrator",
    "/run/secrets/worker-1": "current/worker-1",
    "/run/secrets/research-agent-1": "current/research-agent-1",
    "/run/secrets/research-agent-2": "current/research-agent-2",
    "/run/secrets/analysis-agent-1": "current/analysis-agent-1",
    "/run/secrets/healthcheck": "current/healthcheck",
}

MAX_CAPTURED_LOG_CHARS = 1024 * 1024
MAX_INVENTORY_NODES = 64
MAX_MANIFEST_CHARS = 4096
_BLOCK = 4096

_CONTAINER_ID_RE = re.compile(r"[0-9a-f]{64}\Z")
_PINNED_IMAGE_RE = re.compile(r"[a-z0-9][a-z0-9._/:\-]{0,200}@sha256:[0-9a-f]{64}\Z")
_SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
# The task lifecycle contract's values; a test keeps the two equal.
TASK_STATUSES = frozenset(
    {
        "pending_dispatch", "pending", "working", "waiting_for_children", "resumable", "recovery_required",
        "completed", "failed", "dispatch_failed", "claim_timed_out", "cancelled",
    }
)  # fmt: skip
_RESTART_POLICIES = frozenset({"no", "always", "unless-stopped", "on-failure"})
_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.\-]{0,127}\Z")
_TIME_RE = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d{1,9})?(?:Z|\+00:00)\Z")
_MANIFEST_LINE_RE = re.compile(r"file ([A-Za-z0-9_.\-]{1,128}) seq ([1-9]\d{0,8}) type ([bih])\Z")


class MigrationGuardError(ValueError):
    """A fail-closed migration guard refusal. Messages never echo evidence values."""


# --- Primitive checks -------------------------------------------------------


def _closed(document: Any, keys: frozenset[str] | set[str], what: str) -> Mapping[str, Any]:
    if not isinstance(document, Mapping) or set(document) != set(keys):
        raise MigrationGuardError(f"{what} must contain exactly: {', '.join(sorted(keys))}")
    return document


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise MigrationGuardError(message)


def _count(value: Any, what: str) -> int:
    _require(type(value) is int and value >= 0, f"{what} must be a non-negative integer")
    return value


def _text(value: Any, what: str) -> str:
    _require(isinstance(value, str) and bool(_ID_RE.fullmatch(value)), f"{what} is not a valid identifier")
    return value


def _time(value: Any, what: str) -> datetime:
    match = _TIME_RE.fullmatch(value) if isinstance(value, str) else None
    _require(match is not None, f"{what} must be an RFC 3339 UTC timestamp")
    fraction = (match.group(2) or "")[:7]
    try:
        return datetime.fromisoformat(match.group(1) + fraction).replace(tzinfo=UTC)
    except ValueError as exc:
        raise MigrationGuardError(f"{what} is not a real timestamp") from exc


def _stopped(document: Any, what: str) -> None:
    state = _closed(document, {"running", "restarting", "paused"}, what)
    _require(all(state[key] is False for key in state), f"{what} is not proven stopped")


def _candidate_field(func: Callable[..., str], value: Any, **kwargs: Any) -> str:
    try:
        return func(value, **kwargs)
    except (ManifestError, GuardError) as exc:
        raise MigrationGuardError(str(exc)) from exc


# --- Explicit policy (no defaults) ------------------------------------------


@dataclass(frozen=True)
class CleanStopPolicy:
    """Redis log markers. The exact strings must be proven against the candidate image."""

    ready_marker: str
    failure_markers: tuple[str, ...]

    def __post_init__(self) -> None:
        markers = (self.ready_marker, *self.failure_markers)
        _require(
            bool(self.failure_markers) and all(isinstance(m, str) and m.strip() for m in markers),
            "clean-stop policy needs a ready marker and at least one failure marker",
        )


@dataclass(frozen=True)
class TopologyPolicy:
    """The snapshot filename and accepted node count for the source volume."""

    snapshot_name: str
    expected_node_count: int

    def __post_init__(self) -> None:
        _text(self.snapshot_name, "snapshot name")
        _require(_count(self.expected_node_count, "expected node count") >= 6, "expected node count is too small")


@dataclass(frozen=True)
class CapacityPolicy:
    rewrite_headroom_floor_bytes: int
    safety_margin_bytes: int
    spare_inodes: int
    max_source_bytes: int

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            _require(_count(value, name) > 0, f"{name} must be positive")


# WP0 record R1 section B: provisional policy thresholds, not host measurements.
WP0_PROVISIONAL_CAPACITY = CapacityPolicy(
    rewrite_headroom_floor_bytes=256 * 1024**2,
    safety_margin_bytes=10 * 1024**3,
    spare_inodes=100_000,
    max_source_bytes=64 * 1024**2,
)


@dataclass(frozen=True)
class TargetPolicy:
    """The approved candidate Redis image, Compose file, and env/tool bindings.

    ``env_sha256`` and ``accepted_defaults`` come together; ``mover_image`` and
    ``verifier_image`` come together. Absent pairs exist only in legacy policies
    written before they existed, which cannot begin a migration.
    """

    redis_image: str
    compose_sha256: str
    env_sha256: str | None = None
    accepted_defaults: tuple[str, ...] | None = None
    mover_image: str | None = None
    verifier_image: str | None = None

    def __post_init__(self) -> None:
        _require((self.env_sha256 is None) == (self.accepted_defaults is None), "env file binding is incomplete")
        _require(
            (self.mover_image is None) == (self.verifier_image is None),
            "mover/verifier image binding is incomplete",
        )
        if self.env_sha256 is not None:
            _candidate_field(validate_hex64, self.env_sha256, field="env file sha256")
            names = self.accepted_defaults
            _require(
                isinstance(names, (list, tuple))
                and all(isinstance(name, str) and name.isidentifier() and name.isascii() for name in names)
                and len(set(names)) == len(names),
                "accepted defaults must be distinct variable names",
            )
            object.__setattr__(self, "accepted_defaults", tuple(names))
        if self.mover_image is not None:
            _require(
                isinstance(self.mover_image, str) and bool(_PINNED_IMAGE_RE.fullmatch(self.mover_image)),
                "mover image must be pinned by sha256 digest",
            )
            _require(
                isinstance(self.verifier_image, str) and bool(_PINNED_IMAGE_RE.fullmatch(self.verifier_image)),
                "verifier image must be pinned by sha256 digest",
            )
        _require(
            isinstance(self.redis_image, str) and bool(_PINNED_IMAGE_RE.fullmatch(self.redis_image)),
            "target redis image must be pinned by sha256 digest",
        )
        _candidate_field(validate_hex64, self.compose_sha256, field="compose sha256")


@dataclass(frozen=True)
class MigrationPolicy:
    clean_stop: CleanStopPolicy
    topology: TopologyPolicy
    capacity: CapacityPolicy
    target: TargetPolicy


# --- Zero writers and source identity ---------------------------------------


def validate_maintenance(evidence: Any) -> None:
    """Maintenance and external denial must be verified before any old-stack change."""
    doc = _closed(evidence, {"maintenance_state", "external_denial_verified"}, "maintenance evidence")
    _require(doc["maintenance_state"] == MAINTENANCE_VERIFIED, "maintenance is not verified active")
    _require(doc["external_denial_verified"] is True, "external denial is not verified")


def validate_writers_stopped(evidence: Any) -> None:
    """Judge the state after writers stop and before Redis stops (WP0 A1)."""
    doc = _closed(
        evidence,
        {"writers", "old_network_running_services", "source_volume_active_attachers"},
        "writer evidence",
    )
    writers = _closed(doc["writers"], set(WRITER_SERVICES), "writer states")
    for name in WRITER_SERVICES:
        _stopped(writers[name], f"writer {name}")
    _require(doc["old_network_running_services"] == ["redis"], "old network must list only redis")
    _require(doc["source_volume_active_attachers"] == ["redis"], "only redis may attach the source volume")


def validate_quiescence(evidence: Any, *, not_before: str) -> None:
    """No task may be executing, judged from a snapshot proven newer than the orchestrator stop.

    The orchestrator is the only writer of claims, so nothing can be claimed or
    completed after it stops. A claim alone is not execution (claim timeouts keep
    it); ``working`` is. Anything unreadable or unknown is refused.
    """
    doc = _closed(evidence, {"orchestrator", "snapshot", "save", "records"}, "quiescence evidence")
    orchestrator = _closed(
        doc["orchestrator"],
        {"container_id", "running", "restarting", "paused", "exit_code", "oom_killed", "finished_at"},
        "orchestrator stop",
    )
    _require(
        isinstance(orchestrator["container_id"], str) and bool(_CONTAINER_ID_RE.fullmatch(orchestrator["container_id"])),
        "orchestrator container id is not a full id",
    )
    _stopped({key: orchestrator[key] for key in ("running", "restarting", "paused")}, "orchestrator")
    _require(
        type(orchestrator["exit_code"]) is int and orchestrator["exit_code"] == 0,
        "orchestrator did not exit with code 0",
    )
    _require(orchestrator["oom_killed"] is False, "orchestrator OOM state is not clean")
    stopped = _time(orchestrator["finished_at"], "orchestrator finished_at")
    _require(stopped >= _time(not_before, "not_before"), "orchestrator stop predates restart suppression")

    snapshot = _closed(doc["snapshot"], {"sha256", "bytes", "created_at_epoch"}, "snapshot identity")
    _require(
        isinstance(snapshot["sha256"], str) and bool(_SHA256_RE.fullmatch(snapshot["sha256"])),
        "snapshot digest is malformed",
    )
    _require(_count(snapshot["bytes"], "snapshot bytes") > 0, "snapshot is empty")
    created = _count(snapshot["created_at_epoch"], "snapshot creation time")
    save = _closed(doc["save"], {"started_at"}, "logged save")
    started = _time(save["started_at"], "save started_at")
    # The file records whole seconds, so it must be created strictly after the second of the stop.
    _require(created > int(stopped.timestamp()), "snapshot does not postdate the orchestrator stop")
    _require(started > stopped, "logged save did not start after the orchestrator stop")
    _require(0 <= created - int(started.timestamp()) <= 1, "snapshot is not the one the logged save wrote")

    records = _closed(
        doc["records"],
        {"dbsize", "claims", "working", "status_counts", "unreadable_claims", "unreadable_statuses"},
        "task records",
    )
    _require(_count(records["dbsize"], "dbsize") > 0, "loaded snapshot is empty")
    _require(_count(records["unreadable_claims"], "unreadable claims") == 0, "a task claim is unreadable")
    _require(_count(records["unreadable_statuses"], "unreadable statuses") == 0, "a task status is unreadable")
    for key in ("claims", "working", "status_counts"):
        _require(isinstance(records[key], Mapping), f"{key} records are malformed")
    _require(set(records["status_counts"]) <= TASK_STATUSES, "a task status is unknown")
    _require(
        all(isinstance(status, str) and status in TASK_STATUSES for status in records["claims"].values()),
        "a claimed task has no readable status",
    )
    _require(
        not records["working"] and not records["status_counts"].get("working")
        and "working" not in records["claims"].values(),
        "a task is still executing",
    )


def validate_source_detached(evidence: Any) -> None:
    """Judge the state after Redis stops: nothing active holds the source (WP0 A3)."""
    doc = _closed(evidence, {"redis", "active_attachers"}, "post-stop evidence")
    _stopped(doc["redis"], "old redis")
    _require(doc["active_attachers"] == [], "source volume still has active or unknown attachers")


@dataclass(frozen=True)
class SourceIdentity:
    """The operator-stated old project and volume identity."""

    project: str
    volume_name: str
    volume_created_at: str

    def __post_init__(self) -> None:
        _text(self.project, "source project")
        _text(self.volume_name, "source volume name")
        _time(self.volume_created_at, "source volume created_at")
        _require(self.project != EXPECTED_COMPOSE_PROJECT, "source project must not be the target project")
        _require(self.volume_name != EXPECTED_RESOLVED_REDIS_VOLUME, "source volume must not be the target volume")


_VOLUME_KEYS = frozenset(
    {"name", "driver", "scope", "options", "compose_project", "compose_volume", "created_at"}
)


def _require_volume(doc: Mapping[str, Any], *, name: str, project: str, what: str) -> None:
    _require(doc["name"] == name, f"{what} volume name does not match")
    _require(doc["driver"] == "local" and doc["scope"] == "local", f"{what} volume driver or scope is not local")
    _require(doc["options"] == {}, f"{what} volume has driver options or they are unknown")
    _require(
        doc["compose_project"] == project and doc["compose_volume"] == TARGET_VOLUME_KEY,
        f"{what} volume Compose labels do not match",
    )
    _time(doc["created_at"], f"{what} volume created_at")


def validate_source_identity(observed: Any, expected: SourceIdentity) -> None:
    doc = _closed(observed, _VOLUME_KEYS, "source volume observation")
    _require_volume(doc, name=expected.volume_name, project=expected.project, what="source")
    _require(doc["created_at"] == expected.volume_created_at, "source volume was recreated or replaced")


# --- Clean stop --------------------------------------------------------------


def validate_clean_stop(evidence: Any, policy: CleanStopPolicy) -> None:
    """Exit 0 and a captured ready-to-exit line are both required (WP0 A2)."""
    doc = _closed(
        evidence,
        {
            "stop_timeout_seconds",
            "log_capture_attached_at",
            "stop_requested_at",
            "finished_at",
            "exit_code",
            "oom_killed",
            "capture_end_reason",
            "captured_log",
        },
        "clean-stop evidence",
    )
    timeout = doc["stop_timeout_seconds"]
    _require(type(timeout) is int and timeout == REQUIRED_STOP_TIMEOUT_SECONDS, "stop timeout must be 60 seconds")
    attached = _time(doc["log_capture_attached_at"], "log_capture_attached_at")
    requested = _time(doc["stop_requested_at"], "stop_requested_at")
    finished = _time(doc["finished_at"], "finished_at")
    _require(attached <= requested, "log capture was not attached before the stop request")
    _require(0 <= (finished - requested).total_seconds() < timeout, "stop did not finish inside the timeout")
    _require(type(doc["exit_code"]) is int and doc["exit_code"] == 0, "redis did not exit with code 0")
    _require(doc["oom_killed"] is False, "redis OOM state is not clean")
    _require(doc["capture_end_reason"] == "container_exited", "log capture ended early or for an unknown reason")
    log = doc["captured_log"]
    _require(isinstance(log, str) and len(log) <= MAX_CAPTURED_LOG_CHARS, "captured log is missing or oversized")
    _require(policy.ready_marker in log, "captured log has no ready-to-exit evidence")
    _require(not any(marker in log for marker in policy.failure_markers), "captured log reports a persistence failure")


# --- Authorized directory topology ------------------------------------------


@dataclass(frozen=True)
class InventorySummary:
    """A validated inventory reduced to what later guards compare."""

    digest: str
    node_count: int
    logical_bytes: int
    block_rounded_file_bytes: int
    directory_allocated_bytes: int


_NODE_KEYS = frozenset(
    {
        "path",
        "type",
        "uid",
        "gid",
        "mode",
        "nlink",
        "device",
        "size",
        "allocated",
        "mtime_ns",
        "sha256",
        "acl_present",
        "xattr_names",
        "xattr_sha256",
    }
)
_DIGEST_FIELDS = ("path", "type", "uid", "gid", "mode", "nlink", "size", "mtime_ns", "sha256")


def _parse_manifest(text: Any) -> dict[str, str]:
    """Return ``{filename: type}`` for one base and contiguous increments only."""
    _require(
        isinstance(text, str) and len(text) <= MAX_MANIFEST_CHARS and text.endswith("\n"),
        "AOF manifest is missing, oversized, or truncated",
    )
    entries: dict[str, str] = {}
    increments: list[int] = []
    for line in text[:-1].split("\n"):
        match = _MANIFEST_LINE_RE.fullmatch(line)
        _require(match is not None, "AOF manifest has an unrecognized line")
        name, sequence, kind = match.group(1), int(match.group(2)), match.group(3)
        _require(name not in entries and kind != "h", "AOF manifest has a duplicate or history entry")
        if kind == "b":
            _require(name.endswith((".base.rdb", ".base.aof")), "AOF base filename is not a base file")
        else:
            _require(name.endswith(".incr.aof"), "AOF increment filename is not an increment file")
            increments.append(sequence)
        entries[name] = kind
    _require(list(entries.values()).count("b") == 1, "AOF manifest must name exactly one base file")
    _require(
        bool(increments) and increments == list(range(increments[0], increments[0] + len(increments))),
        "AOF increments must be present, contiguous, and ordered",
    )
    return entries


def validate_topology(inventory: Any, policy: TopologyPolicy) -> InventorySummary:
    """Validate the closed volume topology (WP0 D). Anything unlisted aborts."""
    doc = _closed(inventory, {"inspection_complete", "nodes", "manifest_name", "manifest_text"}, "inventory")
    _require(doc["inspection_complete"] is True, "inventory inspection is not proven complete")
    nodes = doc["nodes"]
    _require(isinstance(nodes, list) and 0 < len(nodes) <= MAX_INVENTORY_NODES, "inventory is empty or oversized")

    by_path: dict[str, Mapping[str, Any]] = {}
    for raw in nodes:
        node = _closed(raw, _NODE_KEYS, "inventory node")
        path = node["path"]
        _require(isinstance(path, str) and path not in by_path, "inventory path is invalid or duplicated")
        for key in ("uid", "gid", "mode", "nlink", "device", "size", "allocated", "mtime_ns"):
            _count(node[key], f"node {key}")
        # Only proven empty passes: unknown is None and present is non-empty.
        _require(
            node["acl_present"] is False and node["xattr_names"] == [] and node["xattr_sha256"] == {},
            "ACL or xattr present or unknown",
        )
        by_path[path] = node

    manifest_name = _text(doc["manifest_name"], "manifest name")
    _require(manifest_name.endswith(".manifest"), "manifest filename is not a manifest")
    text = doc["manifest_text"]
    entries = _parse_manifest(text)
    manifest_path = f"appendonlydir/{manifest_name}"
    expected_files = {policy.snapshot_name, manifest_path, *(f"appendonlydir/{name}" for name in entries)}
    directories = {".", "appendonlydir"}
    _require(set(by_path) == directories | expected_files, "volume topology does not match the authorized closed set")
    _require(len(by_path) == policy.expected_node_count, "node count differs from the accepted count; human review")
    _require(len({node["device"] for node in by_path.values()}) == 1, "volume spans more than one filesystem")

    for path, node in by_path.items():
        if path in directories:
            _require(node["type"] == "dir" and node["sha256"] is None, "expected a directory")
        else:
            _require(node["type"] == "file", "only regular files are authorized")
            _require(node["nlink"] == 1, "hard-linked file is not authorized")
            _candidate_field(validate_hex64, node["sha256"], field="node sha256")

    manifest_bytes = text.encode("ascii")
    manifest_node = by_path[manifest_path]
    _require(
        manifest_node["size"] == len(manifest_bytes)
        and manifest_node["sha256"] == hashlib.sha256(manifest_bytes).hexdigest(),
        "manifest text does not match the inventoried manifest file",
    )

    files = [by_path[path] for path in expected_files]
    canonical = [{key: by_path[path][key] for key in _DIGEST_FIELDS} for path in sorted(by_path)]
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return InventorySummary(
        digest=hashlib.sha256(encoded).hexdigest(),
        node_count=len(by_path),
        logical_bytes=sum(node["size"] for node in files),
        block_rounded_file_bytes=sum(-(-node["size"] // _BLOCK) * _BLOCK for node in files),
        directory_allocated_bytes=sum(by_path[path]["allocated"] for path in directories),
    )


def validate_post_start_persistence(
    source_inventory: Any, target_inventory: Any, policy: TopologyPolicy
) -> InventorySummary:
    """Verify post-start target persistence preserves AOF continuity after Redis startup.

    While ``appendonly yes`` is active and zero application writers have started,
    Redis may execute a background RDB snapshot that rewrites ``policy.snapshot_name``
    (and updates ``.`` mtime_ns), whereas every AOF file and manifest must remain
    byte-identical to the verified source baseline.
    """
    source_summary = validate_topology(source_inventory, policy)
    target_summary = validate_topology(target_inventory, policy)
    if target_summary.digest == source_summary.digest:
        return target_summary

    _require(
        target_inventory["manifest_name"] == source_inventory["manifest_name"]
        and target_inventory["manifest_text"] == source_inventory["manifest_text"],
        "target persistence does not match source baseline",
    )
    src_nodes = {node["path"]: node for node in source_inventory["nodes"]}
    tgt_nodes = {node["path"]: node for node in target_inventory["nodes"]}

    def _same_digest_fields(left: Mapping[str, Any], right: Mapping[str, Any]) -> bool:
        return all(left[key] == right[key] for key in _DIGEST_FIELDS)

    snapshot_rewritten = not _same_digest_fields(src_nodes[policy.snapshot_name], tgt_nodes[policy.snapshot_name])
    for path, src in src_nodes.items():
        tgt = tgt_nodes[path]
        if path == policy.snapshot_name:
            _require(
                all(tgt[key] == src[key] for key in ("path", "type", "uid", "gid", "mode", "nlink"))
                and tgt["size"] > 0
                and tgt["mtime_ns"] >= src["mtime_ns"],
                "target persistence does not match source baseline",
            )
        elif path == ".":
            if snapshot_rewritten:
                _require(
                    all(tgt[key] == src[key] for key in ("path", "type", "uid", "gid", "mode", "nlink", "size"))
                    and tgt["mtime_ns"] >= src["mtime_ns"],
                    "target persistence does not match source baseline",
                )
            else:
                _require(_same_digest_fields(src, tgt), "target persistence does not match source baseline")
        else:
            _require(_same_digest_fields(src, tgt), "target persistence does not match source baseline")
    return target_summary


# --- Capacity ----------------------------------------------------------------


@dataclass(frozen=True)
class CapacityRequirement:
    required_bytes: int
    required_inodes: int


def validate_capacity(source: InventorySummary, measurement: Any, policy: CapacityPolicy) -> CapacityRequirement:
    """Apply the WP0 B reserve formula to one host measurement."""
    doc = _closed(measurement, {"available_bytes", "free_inodes", "same_filesystem"}, "capacity measurement")
    available = _count(doc["available_bytes"], "available_bytes")
    free_inodes = _count(doc["free_inodes"], "free_inodes")
    _require(doc["same_filesystem"] is True, "source and Docker root are not proven on one filesystem")
    _require(source.logical_bytes <= policy.max_source_bytes, "source exceeds the maximum accepted size")
    headroom = max(4 * source.logical_bytes, policy.rewrite_headroom_floor_bytes)
    requirement = CapacityRequirement(
        required_bytes=source.block_rounded_file_bytes
        + source.directory_allocated_bytes
        + headroom
        + policy.safety_margin_bytes,
        required_inodes=source.node_count + policy.spare_inodes,
    )
    _require(available >= requirement.required_bytes, "available bytes are below the required reserve")
    _require(free_inodes >= requirement.required_inodes, "free inodes are below the required reserve")
    return requirement


def validate_capacity_bound(measurement: Any, policy: CapacityPolicy, *, node_count: int) -> CapacityRequirement:
    """Apply the same reserve to the largest acceptable source, before anything is stopped.

    One extra block per node covers file rounding and directory allocation.
    """
    largest = InventorySummary(
        digest="",
        node_count=node_count,
        logical_bytes=policy.max_source_bytes,
        block_rounded_file_bytes=policy.max_source_bytes + node_count * _BLOCK,
        directory_allocated_bytes=0,
    )
    return validate_capacity(largest, measurement, policy)


# --- Destination identity and empty-volume guards ----------------------------


def validate_candidate_bundle(
    evidence: Any, *, candidate_id: str, manifest_sha256: str, compose_sha256: str, redis_image: str
) -> None:
    """The verified bundle on the host must be exactly the approved candidate."""
    approved = {
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha256,
        "compose_sha256": compose_sha256,
        "redis_image": redis_image,
    }
    doc = _closed(evidence, set(approved), "candidate bundle evidence")
    _require(dict(doc) == approved, "candidate bundle is not the approved candidate")


def validate_target_absent(evidence: Any) -> None:
    doc = _closed(evidence, {"target_volume_exists", "target_project_containers"}, "target absence evidence")
    _require(doc["target_volume_exists"] is False, "target volume exists or its state is unknown")
    _require(doc["target_project_containers"] == [], "target project containers exist or are unknown")


@dataclass(frozen=True)
class TargetIdentity:
    volume_name: str
    volume_created_at: str


def validate_empty_target(observed: Any, *, not_before: str) -> TargetIdentity:
    """A newly created, correctly labelled, provably empty target (before the copy)."""
    keys = _VOLUME_KEYS | {"inspection_complete", "entries", "active_attachers"}
    doc = _closed(observed, keys, "target volume observation")
    _require_volume(doc, name=EXPECTED_RESOLVED_REDIS_VOLUME, project=EXPECTED_COMPOSE_PROJECT, what="target")
    _require(
        _time(doc["created_at"], "target created_at") >= _time(not_before, "not_before"),
        "target volume predates this migration",
    )
    _require(doc["inspection_complete"] is True and doc["entries"] == [], "target volume is not proven empty")
    _require(doc["active_attachers"] == [], "target volume has active or unknown attachers")
    return TargetIdentity(volume_name=doc["name"], volume_created_at=doc["created_at"])


def validate_same_target(observed: Any, identity: TargetIdentity) -> None:
    doc = _closed(observed, _VOLUME_KEYS | {"active_attachers"}, "target volume observation")
    _require_volume(doc, name=identity.volume_name, project=EXPECTED_COMPOSE_PROJECT, what="target")
    _require(doc["created_at"] == identity.volume_created_at, "target volume was recreated or replaced")
    _require(doc["active_attachers"] == [], "target volume has active or unknown attachers")


def _one_container(containers: Any) -> Any:
    _require(isinstance(containers, list) and len(containers) == 1, "expected exactly one target container")
    return containers[0]


def _mounts(doc: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    mounts = doc["mounts"]
    _require(isinstance(mounts, list), "target container mounts are unknown")
    keys = {"type", "name", "source", "destination", "read_write"}
    for mount in mounts:
        _require(isinstance(_closed(mount, keys, "target mount")["destination"], str), "a mount is malformed")
    return sorted(mounts, key=lambda mount: mount["destination"])


def validate_target_sources(containers: Any, *, bundle_dir: str, secret_root: str) -> None:
    """Every bind mount must come from its exact path in the bundle or the secret root."""
    container = _one_container(containers)
    _require(isinstance(container, Mapping) and "mounts" in container, "target container mounts are unknown")
    observed = [(m["destination"], m["source"]) for m in _mounts(container) if m["type"] == "bind"]
    expected = [(dest, f"{bundle_dir}/{leaf}") for dest, leaf in TARGET_SUPPORT_MOUNTS.items()]
    expected += [(dest, f"{secret_root}/{leaf}") for dest, leaf in TARGET_SECRET_MOUNTS.items()]
    _require(observed == sorted(expected), "target bind mount sources are not the approved paths")


def validate_target_platform(containers: Any, *, manifest_digest: str) -> None:
    """The selected platform manifest must be the accepted arm64 one.

    Neither the image index digest nor the local image id can stand in for it.
    """
    container = _one_container(containers)
    platform = container.get("image_manifest") if isinstance(container, Mapping) else None
    validate_platform(platform, manifest_digest=manifest_digest)


def validate_platform(platform: Any, *, manifest_digest: str) -> None:
    """One selected platform manifest: ``linux/arm64`` with exactly the accepted digest."""
    _require(
        isinstance(platform, Mapping) and platform.get("digest") == manifest_digest,
        "target platform manifest is not the accepted arm64 manifest or is unknown",
    )
    _require(
        (platform.get("os"), platform.get("architecture")) == TARGET_PLATFORM, "target platform is not linux/arm64"
    )


def validate_redis_process(observed: Any, *, container_id: str) -> None:
    """One redis-server process of exactly this container, holding the redis account's ids."""
    doc = _closed(
        observed,
        {"container_id", "pid", "start_time", "comm", "uids", "gids", "redis_uid", "redis_gid"},
        "redis process evidence",
    )
    _require(doc["container_id"] == container_id, "redis process evidence is for another container")
    _require(_count(doc["pid"], "redis process pid") > 1, "redis process pid is invalid")
    _require(_count(doc["start_time"], "redis process start time") > 0, "redis process start time is invalid")
    uid = _count(doc["redis_uid"], "redis uid")
    gid = _count(doc["redis_gid"], "redis gid")
    _require(uid > 0 and gid > 0, "the redis account must not be root")
    _require(doc["comm"] == REDIS_PROCESS, "the observed process is not redis-server")
    for ids, expected in ((doc["uids"], uid), (doc["gids"], gid)):
        _require(
            isinstance(ids, list) and len(ids) == 4 and all(type(i) is int and i == expected for i in ids),
            "redis-server does not run as the redis account",
        )


def validate_target_container(
    observed: Any, *, image: str, expected_id: str | None = None
) -> tuple[dict[str, Any], str]:
    """Require exactly the one Compose-created, never-started target Redis container.

    ``observed`` is a target volume observation carrying ``containers``: every
    container that references the volume or belongs to the target project.
    Returns the rest of the observation and the container id.
    """
    _require(isinstance(observed, Mapping) and "containers" in observed, "target containers were not observed")
    doc = _closed(
        _one_container(observed["containers"]),
        {
            "id",
            "name",
            "image",
            "project",
            "service",
            "status",
            "network_mode",
            "networks",
            "entrypoint",
            "command",
            "mounts",
            "tmpfs",
            "privileged",
            "cap_add",
            "security_opt",
            "restart_policy",
            "user",
            "image_manifest",
        },
        "target container observation",
    )
    ident = doc["id"]
    _require(isinstance(ident, str) and bool(_CONTAINER_ID_RE.fullmatch(ident)), "target container id is invalid")
    _require(expected_id is None or ident == expected_id, "target container was recreated or replaced")
    _require(
        (doc["name"], doc["project"], doc["service"]) == (TARGET_REDIS_CONTAINER, EXPECTED_COMPOSE_PROJECT, "redis"),
        "target container is not the target redis",
    )
    _require(doc["image"] == image, "target container does not use the approved image")
    _require(doc["status"] == "created", "target container was already started or its state is unknown")
    _require(doc["network_mode"] == TARGET_NETWORK, "target container is not on the target network")
    _require(doc["networks"] == [TARGET_NETWORK], "target container is attached to other or unknown networks")
    _require(doc["entrypoint"] == list(TARGET_ENTRYPOINT), "target container entrypoint differs")
    _require(doc["command"] == list(TARGET_COMMAND), "target container command differs")
    _require(doc["tmpfs"] == TARGET_TMPFS, "target container tmpfs differs or is unknown")
    _require(doc["privileged"] is False, "target container is privileged or unknown")
    _require(doc["cap_add"] == [], "target container has added or unknown capabilities")
    _require(doc["security_opt"] == [], "target container has unexpected or unknown security options")
    _require(doc["restart_policy"] == TARGET_RESTART_POLICY, "target container restart policy differs")
    _require(doc["user"] == TARGET_CONFIGURED_USER, "target container configured user differs or is unknown")
    platform = _closed(doc["image_manifest"], {"digest", "os", "architecture"}, "target platform manifest")
    _require((platform["os"], platform["architecture"]) == TARGET_PLATFORM, "target platform is not linux/arm64")
    # Exactly one writable volume and the read-only binds: nothing extra, nothing over /data.
    expected = [(TARGET_DATA_PATH, "volume", EXPECTED_RESOLVED_REDIS_VOLUME, True)]
    expected += [(dest, "bind", None, False) for dest in (*TARGET_SUPPORT_MOUNTS, *TARGET_SECRET_MOUNTS)]
    actual = [(m["destination"], m["type"], m["name"], m["read_write"]) for m in _mounts(doc)]
    _require(
        actual == sorted(expected, key=lambda item: item[0]) and all(type(item[3]) is bool for item in actual),
        "target container mounts are not exactly the approved set",
    )
    return {key: value for key, value in observed.items() if key != "containers"}, ident


# --- Judgments used between stages -------------------------------------------


def validate_original_restart_policies(evidence: Any) -> dict[str, str]:
    """Every old service's policy must be known before it may be changed."""
    doc = _closed(evidence, set(OLD_SERVICES), "original restart policies")
    _require(
        all(isinstance(v, str) and v in _RESTART_POLICIES for v in doc.values()),
        "an original restart policy is unknown",
    )
    return dict(doc)


def validate_restart_suppressed(evidence: Any) -> None:
    doc = _closed(evidence, set(OLD_SERVICES), "observed restart policies")
    _require(all(v == "no" for v in doc.values()), "restart suppression is not verified")


def validate_all_writers_stopped(evidence: Any) -> None:
    writers = _closed(evidence, set(WRITER_SERVICES), "writer states")
    for name in WRITER_SERVICES:
        _stopped(writers[name], f"writer {name}")


def validate_verdict(evidence: Any, *, migration_id: str, target: TargetIdentity, source_digest: str) -> None:
    """A verifier result must name this migration, target volume, and baseline."""
    doc = _closed(
        evidence,
        {"verdict", "migration_id", "volume_name", "volume_created_at", "source_digest", "target_digest"},
        "verifier verdict",
    )
    _require(doc["verdict"] == "PASS", "verifier did not pass")
    _require(doc["migration_id"] == migration_id, "verdict belongs to another migration")
    _require(
        (doc["volume_name"], doc["volume_created_at"]) == (target.volume_name, target.volume_created_at),
        "verdict is bound to another target volume",
    )
    _require(doc["source_digest"] == source_digest, "verdict is bound to another source baseline")
    _require(doc["target_digest"] == source_digest, "target does not match the source")


# --- Recovery: rollback eligibility and restart-policy restoration -----------


def validate_original_containers(evidence: Any) -> tuple[dict[str, str], dict[str, str]]:
    """Each old service's container id and restart policy, before either may be changed."""
    doc = _closed(evidence, set(OLD_SERVICES), "original restart policies")
    entries = {name: _closed(value, {"container_id", "restart_policy"}, name) for name, value in doc.items()}
    ids = {name: entry["container_id"] for name, entry in entries.items()}
    _require(
        all(isinstance(v, str) and _ID_RE.fullmatch(v) for v in ids.values()) and len(set(ids.values())) == len(ids),
        "an original container identity is unknown",
    )
    return validate_original_restart_policies({n: e["restart_policy"] for n, e in entries.items()}), ids


@dataclass(frozen=True)
class RecoveryFinding:
    """A judgment only. Being eligible authorizes nothing."""

    rollback_class: str | None
    eligible_for_review: bool
    refusals: tuple[str, ...]


_FLAGS = ("running", "restarting", "paused")


def _is_down(container: Mapping[str, Any]) -> bool:
    return all(container[flag] is False for flag in _FLAGS)


def _recovery_observation(evidence: Any) -> Mapping[str, Any]:
    doc = _closed(
        evidence,
        {
            "host_booted_at",
            "old_services",
            "source_volume",
            "source_attachers",
            "target_volume",
            "target_containers",
            "target_attachers",
        },
        "recovery observation",
    )
    services = _closed(doc["old_services"], set(OLD_SERVICES), "old services")
    for name, service in services.items():
        _closed(service, {"container_id", "restart_policy", *_FLAGS}, name)
        _require(all(type(service[f]) is bool for f in _FLAGS), f"the state of {name} is unknown")
    _require(isinstance(doc["target_containers"], list), "target containers are unknown")
    for container in doc["target_containers"]:
        _closed(container, {"id", "service", "status", *_FLAGS}, "target container")
        _require(all(type(container[f]) is bool for f in _FLAGS), "a target container state is unknown")
    for key in ("source_attachers", "target_attachers"):
        _require(isinstance(doc[key], list), f"{key} are unknown")
    return doc


def _rebooted_since(observation: Mapping[str, Any], created_at: str) -> bool:
    # Boot time has whole seconds, so a boot in the same second counts as later.
    created = _time(created_at, "lock created_at").replace(microsecond=0)
    return _time(observation["host_booted_at"], "host_booted_at") >= created


def judge_recovery(lock: Mapping[str, Any], evidence: Any, source_digest: str | None) -> RecoveryFinding:
    """Contract section 12, from the lock and fresh observation together.

    ``source_digest`` is that of a source inventory taken now, or ``None``.
    Anything missing, contradictory, or unproven is a refusal.
    """
    seen = _recovery_observation(evidence)
    reached = lock["interrupted_from"]
    target_present = bool(
        seen["target_volume"] is not None or seen["target_containers"] or seen["target_attachers"]
    )
    rollback_class = {
        "PRE_MUTATION": "A",
        "MUTATION_STARTED": "C" if target_present or lock["target"] is not None else "B",
        "TARGET_VOLUME_CREATED": "C",
        "REDIS_COPY_STARTED": "C",
        "REDIS_COPY_COMPLETE": "D",
        "TARGET_REDIS_WRITE_ASSUMED": "E",
        "TARGET_APPLICATION_WRITE_ASSUMED": "F",
        "EXTERNAL_RESTORATION_VERIFIED": "F",
    }.get(reached)
    # By application service name: a tool container left on the target is not the application.
    if any(
        c["service"] in WRITER_SERVICES and c["status"] != "created" for c in seen["target_containers"]
    ):
        rollback_class = "F"
    if _rebooted_since(seen, lock["created_at"]):
        rollback_class = "G"

    refusals: list[str] = []

    def check(proven: bool, reason: str) -> None:
        if not proven:
            refusals.append(reason)

    check(rollback_class is not None, "the interrupted state is unknown")
    if rollback_class in ("E", "F", "G"):
        check(False, f"class {rollback_class}: lossless rollback is not presumed; a data-loss assessment is required")

    try:
        validate_source_identity(seen["source_volume"], SourceIdentity(**lock["source"]))
    except MigrationGuardError as exc:
        refusals.append(str(exc))

    services = seen["old_services"]
    policies, ids = lock["original_restart_policies"], lock["original_container_ids"]
    for name, service in services.items():
        check(service["restarting"] is False and service["paused"] is False, f"{name} is restarting or paused")
        if policies is not None:
            check(service["container_id"] == ids[name], f"{name} is not the recorded container")
            check(service["restart_policy"] in ("no", policies[name]), f"{name} has an unexplained restart policy")
    if lock["writers_verified_at"] is not None:
        check(all(_is_down(services[n]) for n in WRITER_SERVICES), "a writer runs after the writers were verified")
    if lock["source_digest"] is not None:
        check(_is_down(services["redis"]), "old redis runs after the source baseline was recorded")
        check(seen["source_attachers"] == [], "the source volume has active attachers")
    else:
        check(set(seen["source_attachers"]) <= {"redis"}, "the source volume has an unexpected attacher")

    if rollback_class in ("A", "B"):
        check(not target_present, "target resources exist although none were recorded")
    if rollback_class in ("C", "D"):
        check(
            lock["source_digest"] is not None and source_digest == lock["source_digest"],
            "the source is not proven unchanged",
        )
        check(
            all(_is_down(c) for c in seen["target_containers"]) and seen["target_attachers"] == [],
            "the target is running or attached",
        )
        recorded = lock["target"]
        if recorded is not None:
            if lock.get("target_removed_at") is not None:
                check(
                    seen["target_volume"] is None
                    and seen["target_containers"] == []
                    and seen["target_attachers"] == [],
                    "target resources exist after authorized target removal",
                )
            else:
                volume = seen["target_volume"]
                check(
                    volume is not None and volume.get("created_at") == recorded["volume_created_at"],
                    "the recorded target volume is missing or replaced",
                )
                check(
                    any(c["id"] == recorded["container_id"] for c in seen["target_containers"]),
                    "the recorded target container is missing or replaced",
                )
    if rollback_class == "D":
        check(
            lock["target"] is not None and all(c["status"] == "created" for c in seen["target_containers"]),
            "the target is not proven never started",
        )
    return RecoveryFinding(rollback_class, rollback_class in ("B", "C", "D") and not refusals, tuple(refusals))


def validate_external_restoration(observed: Any) -> Mapping[str, Any]:
    """Validate independently collected external restoration evidence (M2C)."""
    doc = _closed(
        observed,
        {"maintenance_state", "external_health_ok", "task_submission_ok", "routing_verified"},
        "external restoration evidence",
    )
    _require(doc["maintenance_state"] == "normal", "maintenance mode is not disabled")
    for field in ("external_health_ok", "task_submission_ok", "routing_verified"):
        _require(doc[field] is True, f"external restoration check {field} did not pass")
    return doc


def validate_restorable(lock: Mapping[str, Any], evidence: Any) -> None:
    """What must hold immediately before any restart policy is restored."""
    seen = _recovery_observation(evidence)
    policies, ids = lock["original_restart_policies"], lock["original_container_ids"]
    _require(policies is not None and ids is not None, "no original restart policies are recorded")
    validate_original_restart_policies(policies)
    _require(
        "on-failure" not in policies.values(),
        "an on-failure policy cannot be restored exactly: its retry count was not recorded",
    )
    _require(not _rebooted_since(seen, lock["created_at"]), "the host rebooted; human review is required")
    for name, service in seen["old_services"].items():
        _require(service["container_id"] == ids[name], f"{name} is not the recorded container")
        _require(service["restart_policy"] in ("no", policies[name]), f"{name} has an unexplained restart policy")
        _require(service["restarting"] is False and service["paused"] is False, f"{name} is restarting or paused")
    _require(
        all(_is_down(c) for c in seen["target_containers"]) and seen["target_attachers"] == [],
        "the replacement target is running or attached",
    )


def validate_restored(lock: Mapping[str, Any], before: Any, after: Any) -> None:
    """Every recorded policy reads back, and nothing was started."""
    validate_restorable(lock, after)
    earlier, later = _recovery_observation(before)["old_services"], after["old_services"]
    for name, service in later.items():
        _require(service["restart_policy"] == lock["original_restart_policies"][name], f"{name} was not restored")
        _require(not service["running"] or earlier[name]["running"], f"{name} was started during restoration")


# --- Target Redis health, ordered app startup, and local validation --------


def validate_target_redis_health(observed: Any, *, container_id: str) -> None:
    """Target Redis is healthy, un-restarted, un-paused, and AOF-enabled."""
    doc = _closed(
        observed,
        {
            "container_id",
            "running",
            "restarting",
            "paused",
            "health_status",
            "restart_count",
            "aof_enabled",
        },
        "target redis health evidence",
    )
    _require(doc["container_id"] == container_id, "target redis health is for another container")
    _require(
        doc["running"] is True and doc["restarting"] is False and doc["paused"] is False,
        "target redis is not running cleanly",
    )
    _require(doc["health_status"] == "healthy", "target redis is not healthy")
    _require(type(doc["restart_count"]) is int and doc["restart_count"] == 0, "target redis restarted")
    _require(doc["aof_enabled"] is True, "target redis AOF persistence is not enabled")


def validate_orchestrator_ready(observed: Any) -> None:
    """Collector-bound orchestrator readiness: Docker healthy + local /health ok."""
    doc = _closed(
        observed,
        {
            "container_id",
            "running",
            "restarting",
            "paused",
            "health_status",
            "restart_count",
            "http_status",
            "health_payload_status",
        },
        "target orchestrator readiness evidence",
    )
    _require(
        isinstance(doc["container_id"], str) and bool(_CONTAINER_ID_RE.fullmatch(doc["container_id"])),
        "orchestrator container id is invalid",
    )
    _require(
        doc["running"] is True and doc["restarting"] is False and doc["paused"] is False,
        "target orchestrator is not running cleanly",
    )
    _require(doc["health_status"] == "healthy", "target orchestrator is not healthy")
    _require(type(doc["restart_count"]) is int and doc["restart_count"] == 0, "target orchestrator restarted")
    _require(type(doc["http_status"]) is int and doc["http_status"] == 200, "orchestrator /health did not return 200")
    _require(doc["health_payload_status"] == "ok", "orchestrator /health did not report ok")


def _generation_secret_source(secret_root: str) -> str:
    return f"{secret_root}/{TARGET_SECRET_MOUNTS['/run/secrets/redis_generation']}"


def validate_target_app_containers(
    containers: Any,
    *,
    secret_root: str,
    expected_images: Mapping[str, tuple[str, str]],
    expected_status: str | None = "created",
) -> dict[str, dict[str, Any]]:
    """Validate the five target application containers against candidate digests."""
    _require(isinstance(containers, list), "target application containers are unknown")
    _require(set(expected_images) == set(WRITER_SERVICES), "expected application images are incomplete")
    by_service: dict[str, dict[str, Any]] = {}
    gen_source = _generation_secret_source(secret_root)
    for raw in containers:
        doc = _closed(
            raw,
            {
                "id",
                "project",
                "service",
                "status",
                "image",
                "image_manifest",
                "networks",
                "mounts",
                "restart_policy",
                "running",
                "restarting",
                "paused",
            },
            "target application container",
        )
        service = doc["service"]
        _require(service in WRITER_SERVICES and service not in by_service, "unexpected target application container")
        _require(isinstance(doc["id"], str) and bool(_CONTAINER_ID_RE.fullmatch(doc["id"])), "container id is invalid")
        _require(doc["project"] == EXPECTED_COMPOSE_PROJECT, "container belongs to another project")
        if expected_status is not None:
            _require(doc["status"] == expected_status, f"target {service} has unexpected status")
        expected_ref, expected_arm64 = expected_images[service]
        _require(doc["image"] == expected_ref, f"target {service} image does not match the approved candidate")
        platform = _closed(doc["image_manifest"], {"digest", "os", "architecture"}, f"target {service} platform")
        _require(
            platform["digest"] == expected_arm64,
            f"target {service} arm64 digest does not match the approved candidate",
        )
        _require((platform["os"], platform["architecture"]) == TARGET_PLATFORM, f"target {service} is not linux/arm64")
        _require(doc["networks"] == [TARGET_NETWORK], f"target {service} is not on {TARGET_NETWORK}")
        _require(doc["restart_policy"] == TARGET_RESTART_POLICY, f"target {service} restart policy differs")
        _require(
            all(type(doc[flag]) is bool for flag in _FLAGS),
            f"target {service} runtime flags are unknown",
        )
        mounts = _mounts(doc)
        has_gen = any(
            m["destination"] == "/run/secrets/redis_generation"
            and m["type"] == "bind"
            and m["source"] == gen_source
            and m["read_write"] is False
            for m in mounts
        )
        _require(has_gen, f"target {service} does not mount generation.json read-only")
        by_service[service] = dict(doc)
    _require(set(by_service) == set(WRITER_SERVICES), "not all five target application services exist")
    return by_service


def validate_target_applications(
    observed: Any,
    *,
    redis_container_id: str,
    secret_root: str,
    expected_images: Mapping[str, tuple[str, str]],
) -> None:
    """Local validation before ingress restoration: topology, images, single-writer."""
    doc = _closed(
        observed,
        {"redis_container_id", "containers", "old_writers"},
        "target application validation evidence",
    )
    _require(doc["redis_container_id"] == redis_container_id, "validated redis container differs")
    validate_all_writers_stopped(doc["old_writers"])
    services = validate_target_app_containers(
        doc["containers"],
        secret_root=secret_root,
        expected_images=expected_images,
        expected_status=None,
    )
    for name in WRITER_SERVICES:
        c = services[name]
        _require(
            c["running"] is True and c["restarting"] is False and c["paused"] is False,
            f"target {name} is not running cleanly",
        )


# --- Human-governed rollback execution guards (M2B-P2c) ----------------------


def _require_eligible_finding(finding: RecoveryFinding, allowed_classes: tuple[str, ...], action: str) -> None:
    _require(
        finding.eligible_for_review is True and finding.rollback_class in allowed_classes and not finding.refusals,
        f"{action} is not eligible for this rollback class",
    )


def validate_target_shutdown_eligible(
    lock: Mapping[str, Any], evidence: Any, finding: RecoveryFinding
) -> list[str]:
    """Eligible B-D target shutdown: return container IDs in safe stop order."""
    _require_eligible_finding(finding, ("B", "C", "D"), "target shutdown")
    seen = _recovery_observation(evidence)
    _require(not _rebooted_since(seen, lock["created_at"]), "the host rebooted; human review is required")
    _require(bool(seen["target_containers"]), "no target containers exist to stop")
    order = ("analysis-agent", "research-agent-2", "research-agent", "worker", "orchestrator", "redis")
    rank = {name: idx for idx, name in enumerate(order)}
    ordered = sorted(seen["target_containers"], key=lambda c: (rank.get(c["service"], len(rank)), c["id"]))
    return [c["id"] for c in ordered]


def validate_target_shutdown_verified(evidence: Any) -> None:
    seen = _recovery_observation(evidence)
    _require(
        all(_is_down(c) for c in seen["target_containers"]) and seen["target_attachers"] == [],
        "target containers or attachers remain active",
    )


def validate_target_removable(
    lock: Mapping[str, Any], evidence: Any, finding: RecoveryFinding, source_digest: str | None
) -> tuple[str, list[str]]:
    """Class C/D only: verify target volume identity, inactivity, and source continuity."""
    _require_eligible_finding(finding, ("C", "D"), "target volume removal")
    _require(lock.get("target_removed_at") is None, "target resources were already removed")
    recorded = lock["target"]
    _require(recorded is not None, "no recorded target volume")
    volume_name = recorded["volume_name"]
    _require(
        volume_name == EXPECTED_RESOLVED_REDIS_VOLUME and volume_name != lock["source"]["volume_name"],
        "target volume identity is invalid for removal",
    )
    seen = _recovery_observation(evidence)
    _require(not _rebooted_since(seen, lock["created_at"]), "the host rebooted; human review is required")
    _require(
        lock["source_digest"] is not None and source_digest == lock["source_digest"],
        "the source is not proven unchanged",
    )
    validate_target_shutdown_verified(seen)
    volume = seen["target_volume"]
    _require(
        isinstance(volume, Mapping)
        and volume.get("name") == volume_name
        and volume.get("created_at") == recorded["volume_created_at"],
        "the recorded target volume is missing or replaced",
    )
    return volume_name, [c["id"] for c in seen["target_containers"]]


def validate_target_removed(lock: Mapping[str, Any], evidence: Any) -> None:
    seen = _recovery_observation(evidence)
    _require(seen["target_volume"] is None, "target volume still exists")
    _require(seen["target_containers"] == [], "target containers still exist")
    _require(seen["target_attachers"] == [], "target volume attachers still exist")
    validate_source_identity(seen["source_volume"], SourceIdentity(**lock["source"]))


def validate_rollback_restartable(
    lock: Mapping[str, Any], evidence: Any, finding: RecoveryFinding, source_digest: str | None
) -> None:
    """Classes B-D: verify source authority, mutual exclusion, and old-stack posture."""
    _require_eligible_finding(finding, ("B", "C", "D"), "old-stack restart")
    policies, ids = lock["original_restart_policies"], lock["original_container_ids"]
    _require(policies is not None and ids is not None, "no original container identities are recorded")
    seen = _recovery_observation(evidence)
    _require(not _rebooted_since(seen, lock["created_at"]), "the host rebooted; human review is required")
    validate_source_identity(seen["source_volume"], SourceIdentity(**lock["source"]))
    if finding.rollback_class == "B":
        _require(
            seen["target_volume"] is None and seen["target_containers"] == [],
            "unexpected target resources exist in class B",
        )
    if finding.rollback_class in ("C", "D"):
        _require(
            lock["source_digest"] is not None and source_digest == lock["source_digest"],
            "the source is not proven unchanged",
        )
    validate_target_shutdown_verified(seen)
    for name, service in seen["old_services"].items():
        _require(service["container_id"] == ids[name], f"{name} is not the recorded container")
        _require(service["restarting"] is False and service["paused"] is False, f"{name} is restarting or paused")
        _require(service["restart_policy"] in ("no", policies[name]), f"{name} has an unexplained restart policy")


def validate_old_stack_restarted(lock: Mapping[str, Any], evidence: Any) -> None:
    seen = _recovery_observation(evidence)
    validate_target_shutdown_verified(seen)
    policies, ids = lock["original_restart_policies"], lock["original_container_ids"]
    _require(policies is not None and ids is not None, "no original container identities are recorded")
    for name, service in seen["old_services"].items():
        _require(service["container_id"] == ids[name], f"{name} is not the recorded container")
        _require(
            service["running"] is True and service["restarting"] is False and service["paused"] is False,
            f"{name} is not running cleanly",
        )
        _require(service["restart_policy"] in ("no", policies[name]), f"{name} has an unexplained restart policy")
