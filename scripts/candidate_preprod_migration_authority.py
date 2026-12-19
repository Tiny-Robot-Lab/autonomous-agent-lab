"""ADR-0016 Increment 5 M1 durable migration authority and evidence provenance.

Binds the pure judgments in :mod:`scripts.candidate_preprod_migration_guards`
to a durable migration lock (contract section 9). No Docker, Redis, SSH, or
network access, no copy, no retry, no resume, and no rollback. An interrupted
lock is reopened only by :class:`RecoverySession`, which resumes nothing.

Trust boundary: everything this module believes is a file in one state root
that only the trusted uid (root in real use) can write. That covers
authorization records, consumption markers, the lock, and evidence. A caller
supplies only references (an authorization id with its one-time nonce, and
evidence file names). Nothing is signed: whoever can write as the trusted uid
can forge any of these, and an evidence envelope's ``collector_sha256`` is a
claim by its writer, not attestation that the collector ran.

Policy values and the source identity come from the authorization record and
then the lock, never from the caller.

State layout under the root (all directories 0700, files 0600)::

    migration-lock.json     the lock; never deleted here
    migration-lock.guard    flock target; one live updater
    authorizations/<id>.json
    consumed/<id>.json      created O_EXCL; single use across restarts
    evidence/<name>.json
"""

from __future__ import annotations

import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import stat
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import Enum
from pathlib import PurePosixPath
from typing import Any, Self

from scripts import candidate_preprod_migration_guards as guards
from scripts import tiny_agent_lab_preprod_recovery_helper as helper
from scripts.candidate_manifest import ManifestError, validate_candidate_id, validate_hex64
from scripts.candidate_preprod_migration_guards import MigrationGuardError
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_REDIS_VOLUME,
    GuardError,
    validate_lock_holder,
)

SCHEMA_VERSION = 1
LOCK_NAME = "migration-lock.json"
GUARD_NAME = "migration-lock.guard"
SUBDIRECTORIES = ("authorizations", "consumed", "evidence")
# Contract section 9: never the production lock tree or the recovery helper state.
FORBIDDEN_STATE_ROOTS = ("/opt/tiny-agent-lab", "/var/lib/tiny-agent-lab-preprod-recovery")

MAX_RECORD_BYTES = helper.MAX_STATE_FILE_BYTES
# A captured log of the guard's maximum size, plus JSON escaping and envelope.
MAX_EVIDENCE_BYTES = 4 * guards.MAX_CAPTURED_LOG_CHARS
# D12: external maintenance-denial observations are at most five minutes old.
MAX_MAINTENANCE_AGE = timedelta(seconds=300)

CORE_EVIDENCE_KINDS = frozenset(
    {
        "candidate-bundle",
        "maintenance",
        "target-absence",
        "original-restart-policies",
        "observed-restart-policies",
        "quiescence",
        "recovery-observation",
        "writers",
        "clean-stop",
        "detached",
        "source-volume",
        "source-inventory",
        "capacity",
        "empty-target",
        "verifier-verdict",
        "writers-stopped",
        "target-volume",
        "target-inventory",
        "redis-process",
    }
)
APPLICATION_EVIDENCE_KINDS = frozenset(
    {"target-redis-health", "target-orchestrator-ready", "target-application-validation"}
)
INGRESS_EVIDENCE_KINDS = frozenset({"external-restoration"})
EVIDENCE_KINDS = CORE_EVIDENCE_KINDS | APPLICATION_EVIDENCE_KINDS | INGRESS_EVIDENCE_KINDS

_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_\-]{0,63}\Z")


class MutationAction(Enum):
    """Separately authorized actions (WP0 R1 section F). None implies another."""

    M2B_MIGRATION = "m2b-migration"
    RESTART_SUPPRESSION = "restart-suppression"
    RESTART_RESTORATION = "restart-restoration"
    TARGET_SHUTDOWN = "target-shutdown"
    TARGET_VOLUME_REMOVAL = "target-volume-removal"
    INGRESS_RESTORATION = "ingress-restoration"
    BIND_EXTERNAL_RESTORATION_COLLECTOR = "bind-external-restoration-collector"
    ROLLBACK = "rollback"
    RECOVERY_SESSION = "recovery-session"


class MigrationState(Enum):
    PRE_MUTATION = "PRE_MUTATION"
    MUTATION_STARTED = "MUTATION_STARTED"
    TARGET_VOLUME_CREATED = "TARGET_VOLUME_CREATED"
    REDIS_COPY_STARTED = "REDIS_COPY_STARTED"
    REDIS_COPY_COMPLETE = "REDIS_COPY_COMPLETE"
    TARGET_REDIS_WRITE_ASSUMED = "TARGET_REDIS_WRITE_ASSUMED"
    TARGET_APPLICATION_WRITE_ASSUMED = "TARGET_APPLICATION_WRITE_ASSUMED"
    EXTERNAL_RESTORATION_VERIFIED = "EXTERNAL_RESTORATION_VERIFIED"
    INTERRUPTED_HUMAN_REVIEW_REQUIRED = "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


@dataclass(frozen=True)
class AuthorizationReference:
    """Points at a stored authorization. It grants nothing by itself."""

    authorization_id: str
    nonce: str


def _fail(condition: bool, message: str) -> None:
    if not condition:
        raise MigrationGuardError(message)


def _name(value: Any, what: str) -> str:
    _fail(isinstance(value, str) and bool(_NAME_RE.fullmatch(value)), f"{what} is not a valid name")
    return value


def _canonical_sha256(document: Any) -> str:
    encoded = json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def format_timestamp(moment: datetime) -> str:
    _fail(moment.utcoffset() == timedelta(0), "clock must return UTC")
    return moment.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _read_clock(clock: Callable[[], datetime]) -> datetime:
    """Refuse anything but an aware UTC time before it is compared or persisted."""
    moment = clock()
    _fail(isinstance(moment, datetime) and moment.utcoffset() == timedelta(0), "clock must return UTC")
    return moment


# --- Trusted storage (reuses the recovery helper's hardened primitives) ------


@dataclass(frozen=True)
class MigrationStore:
    """One trusted state root. Every parameter is explicit; nothing is defaulted."""

    state_root: str
    trusted_uid: int
    trusted_gid: int
    accepted_ancestor_uids: frozenset[int]

    def __post_init__(self) -> None:
        root = PurePosixPath(self.state_root)
        _fail(root.is_absolute() and str(root) == self.state_root, "state root must be a normalized absolute path")
        _fail(
            not any(root.is_relative_to(forbidden) for forbidden in FORBIDDEN_STATE_ROOTS),
            "state root collides with the production or recovery state",
        )

    @contextmanager
    def directory(self, subdirectory: str | None = None) -> Iterator[int]:
        path = self.state_root if subdirectory is None else f"{self.state_root}/{subdirectory}"
        try:
            fd = helper._open_trusted_dir_fd(
                path,
                what="migration_state",
                trusted_uid=self.trusted_uid,
                trusted_gid=self.trusted_gid,
                accepted_ancestor_uids=self.accepted_ancestor_uids,
                exact_mode=0o700,
            )
        except (helper.HelperError, OSError) as exc:
            raise MigrationGuardError("migration state directory is not trusted") from exc
        try:
            yield fd
        finally:
            os.close(fd)

    def exists(self, subdirectory: str | None, filename: str) -> bool:
        with self.directory(subdirectory) as fd:
            try:
                os.stat(filename, dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                return False
            except OSError as exc:
                raise MigrationGuardError("migration state is unreadable") from exc
            return True

    def read(self, subdirectory: str | None, filename: str, *, max_bytes: int) -> tuple[Any, str]:
        """Return ``(document, sha256 of the exact bytes)`` from a trusted file."""
        with self.directory(subdirectory) as fd:
            try:
                raw = helper._read_trusted_file_fd(
                    fd,
                    filename,
                    what="migration_record",
                    trusted_uid=self.trusted_uid,
                    trusted_gid=self.trusted_gid,
                    exact_mode=0o600,
                    max_bytes=max_bytes,
                )
                document = helper._json_loads_strict(raw.decode("utf-8"), "migration_record")
            except (helper.HelperError, OSError, ValueError) as exc:
                raise MigrationGuardError("migration record is missing, untrusted, or malformed") from exc
        return document, hashlib.sha256(raw).hexdigest()

    def write(self, subdirectory: str | None, filename: str, document: dict[str, Any]) -> None:
        """Durably create one record (``O_EXCL``). An existing record is never overwritten."""
        self._write(subdirectory, filename, document, replace=False)

    def _replace_lock(self, document: dict[str, Any]) -> None:
        """Atomic replacement, for lock state transitions only."""
        self._write(None, LOCK_NAME, document, replace=True)

    def _write_evidence(self, dir_fd: int, filename: str, document: dict[str, Any]) -> None:
        if not filename or "/" in filename or filename in (".", "..") or "\x00" in filename:
            raise MigrationGuardError("migration record could not be written durably")
        encoded = (
            json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n"
        ).encode("utf-8")
        if len(encoded) > MAX_EVIDENCE_BYTES:
            raise MigrationGuardError("migration record could not be written durably")
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(filename, flags, 0o600, dir_fd=dir_fd)
        try:
            os.fchmod(fd, 0o600)
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_uid != self.trusted_uid or st.st_gid != self.trusted_gid:
                raise MigrationGuardError("migration record could not be written durably")
            view = memoryview(encoded)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise OSError("short write")
                view = view[written:]
            os.fsync(fd)
        except Exception:
            try:
                os.unlink(filename, dir_fd=dir_fd)
            except OSError:
                pass
            raise
        finally:
            os.close(fd)
        helper._fsync_dir_fd(dir_fd, "migration_record")

    def _write(self, subdirectory: str | None, filename: str, document: dict[str, Any], *, replace: bool) -> None:
        with self.directory(subdirectory) as fd:
            try:
                if subdirectory == "evidence" and not replace:
                    self._write_evidence(fd, filename, document)
                    return
                helper._atomic_write_trusted_json(
                    fd,
                    filename,
                    document,
                    what="migration_record",
                    trusted_uid=self.trusted_uid,
                    trusted_gid=self.trusted_gid,
                    allow_replace=replace,
                )
            except (helper.HelperError, OSError, ValueError) as exc:
                raise MigrationGuardError("migration record could not be written durably") from exc

    def acquire_updater(self) -> int:
        """Take the single-updater flock; the caller closes the returned fd."""
        with self.directory() as dir_fd:
            try:
                fd = os.open(GUARD_NAME, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600, dir_fd=dir_fd)
            except OSError as exc:
                raise MigrationGuardError("migration lock guard cannot be opened") from exc
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(fd)
            raise MigrationGuardError("another migration updater is active") from exc
        return fd


# --- Policy, source, and authorization records -------------------------------


@dataclass(frozen=True)
class ApprovedPolicy:
    guard: guards.MigrationPolicy
    max_evidence_age: timedelta
    collectors: Mapping[str, str]
    sha256: str


def parse_policy(document: Any) -> ApprovedPolicy:
    """Parse the approved policy block. Every value is required."""
    doc = guards._closed(document, {"clean_stop", "topology", "capacity", "target", "evidence"}, "policy")
    clean = guards._closed(doc["clean_stop"], {"ready_marker", "failure_markers"}, "clean-stop policy")
    _fail(isinstance(clean["failure_markers"], list), "failure markers must be a list")
    topology = guards._closed(doc["topology"], {"snapshot_name", "expected_node_count"}, "topology policy")
    capacity = guards._closed(
        doc["capacity"],
        {"rewrite_headroom_floor_bytes", "safety_margin_bytes", "spare_inodes", "max_source_bytes"},
        "capacity policy",
    )
    keys = {"redis_image", "compose_sha256"}
    binding = {"env_sha256", "accepted_defaults"}
    if isinstance(doc["target"], Mapping) and binding & doc["target"].keys():
        keys |= binding
    image_binding = {"mover_image", "verifier_image"}
    if isinstance(doc["target"], Mapping) and image_binding & doc["target"].keys():
        keys |= image_binding
    target = guards._closed(doc["target"], keys, "target policy")
    _fail(all(value is not None for value in target.values()), "target policy has an empty value")
    evidence = guards._closed(doc["evidence"], {"max_age_seconds", "collectors"}, "evidence policy")
    age = evidence["max_age_seconds"]
    _fail(type(age) is int and 0 < age <= 86_400, "evidence max age must be 1..86400 seconds")
    raw_collectors = evidence["collectors"]
    _fail(
        isinstance(raw_collectors, Mapping)
        and CORE_EVIDENCE_KINDS <= set(raw_collectors) <= EVIDENCE_KINDS,
        "evidence collectors do not match the approved set",
    )
    collectors = dict(raw_collectors)
    for digest in collectors.values():
        guards._candidate_field(validate_hex64, digest, field="collector sha256")
    return ApprovedPolicy(
        guard=guards.MigrationPolicy(
            clean_stop=guards.CleanStopPolicy(clean["ready_marker"], tuple(clean["failure_markers"])),
            topology=guards.TopologyPolicy(**topology),
            capacity=guards.CapacityPolicy(**capacity),
            target=guards.TargetPolicy(**target),
        ),
        max_evidence_age=timedelta(seconds=age),
        collectors=dict(collectors),
        sha256=_canonical_sha256(doc),
    )


def parse_source(document: Any) -> guards.SourceIdentity:
    doc = guards._closed(document, {"project", "volume_name", "volume_created_at"}, "source identity")
    return guards.SourceIdentity(**doc)


AUTHORIZATION_KEYS = frozenset(
    {
        "schema_version",
        "authorization_id",
        "action",
        "migration_id",
        "candidate_id",
        "manifest_sha256",
        "holder",
        "issued_at",
        "expires_at",
        "nonce_salt",
        "nonce_sha256",
        "source",
        "policy",
    }
)


# Recovery authorizations are also bound to the lock revision the human reviewed.
REVISION_BOUND_ACTIONS = frozenset(
    {
        MutationAction.RECOVERY_SESSION.value,
        MutationAction.RESTART_RESTORATION.value,
        MutationAction.TARGET_SHUTDOWN.value,
        MutationAction.TARGET_VOLUME_REMOVAL.value,
        MutationAction.INGRESS_RESTORATION.value,
        MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR.value,
        MutationAction.ROLLBACK.value,
    }
)


def validate_authorization_record(document: Any) -> Mapping[str, Any]:
    action = str(document.get("action")) if isinstance(document, Mapping) else ""
    bound = action in REVISION_BOUND_ACTIONS
    bind_collector = action == MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR.value
    keys = AUTHORIZATION_KEYS | ({"lock_revision"} if bound else set()) | ({"collector_sha256"} if bind_collector else set())
    doc = guards._closed(document, keys, "authorization record")
    _fail(not bound or type(doc["lock_revision"]) is int, "authorization lock revision is invalid")
    if bind_collector:
        guards._candidate_field(validate_hex64, doc["collector_sha256"], field="collector sha256")
    _fail(doc["schema_version"] == SCHEMA_VERSION, "authorization schema version is unsupported")
    _name(doc["authorization_id"], "authorization id")
    _fail(doc["action"] in {action.value for action in MutationAction}, "authorization action is unknown")
    _name(doc["migration_id"], "migration id")
    guards._candidate_field(validate_candidate_id, doc["candidate_id"])
    guards._candidate_field(validate_hex64, doc["manifest_sha256"], field="manifest_sha256")
    try:
        validate_lock_holder(doc["holder"])
    except (GuardError, ManifestError) as exc:
        raise MigrationGuardError("authorization holder is invalid") from exc
    issued = guards._time(doc["issued_at"], "authorization issued_at")
    _fail(guards._time(doc["expires_at"], "authorization expires_at") > issued, "authorization window is empty")
    _fail(isinstance(doc["nonce_salt"], str) and bool(doc["nonce_salt"]), "authorization salt is missing")
    guards._candidate_field(validate_hex64, doc["nonce_sha256"], field="nonce_sha256")
    parse_source(doc["source"])
    parse_policy(doc["policy"])
    return doc


def _load_authorization(
    store: MigrationStore, reference: Any, action: MutationAction, now: datetime
) -> tuple[Mapping[str, Any], str]:
    """Verify a stored authorization. Does not consume it."""
    _fail(isinstance(reference, AuthorizationReference), f"{action.value} requires an authorization reference")
    ident = _name(reference.authorization_id, "authorization id")
    document, digest = store.read("authorizations", f"{ident}.json", max_bytes=MAX_RECORD_BYTES)
    doc = validate_authorization_record(document)
    _fail(doc["authorization_id"] == ident, "authorization record does not match its name")
    _fail(isinstance(reference.nonce, str) and bool(reference.nonce), "authorization nonce is missing")
    presented = helper._compute_nonce_digest(ident, doc["nonce_salt"], reference.nonce)
    _fail(hmac.compare_digest(presented, doc["nonce_sha256"]), "authorization nonce does not match")
    _fail(doc["action"] == action.value, f"authorization does not cover {action.value}")
    _fail(
        guards._time(doc["issued_at"], "issued_at") <= now < guards._time(doc["expires_at"], "expires_at"),
        "authorization is not yet valid or has expired",
    )
    _fail(not store.exists("consumed", f"{ident}.json"), "authorization was already used")
    return doc, digest


def _consume(store: MigrationStore, doc: Mapping[str, Any], digest: str, now: datetime) -> None:
    """Burn the authorization before anything relies on it (``O_EXCL``)."""
    store.write(
        "consumed",
        f"{doc['authorization_id']}.json",
        {
            "authorization_id": doc["authorization_id"],
            "action": doc["action"],
            "migration_id": doc["migration_id"],
            "record_sha256": digest,
            "consumed_at": format_timestamp(now),
        },
    )


# --- Evidence provenance -----------------------------------------------------


def _load_evidence(
    store: MigrationStore,
    name: Any,
    kind: str,
    *,
    migration_id: str,
    policy: ApprovedPolicy,
    not_before: datetime,
    now: datetime,
) -> tuple[Any, str]:
    """Return ``(payload, file digest)`` for one fresh envelope from the pinned collector."""
    filename = f"{_name(name, f'{kind} evidence name')}.json"
    document, digest = store.read("evidence", filename, max_bytes=MAX_EVIDENCE_BYTES)
    doc = guards._closed(
        document,
        {"schema_version", "kind", "migration_id", "collector_sha256", "observed_at", "payload"},
        f"{kind} evidence envelope",
    )
    _fail(doc["schema_version"] == SCHEMA_VERSION, f"{kind} evidence schema version is unsupported")
    _fail(doc["kind"] == kind, f"{kind} evidence has another kind")
    _fail(doc["migration_id"] == migration_id, f"{kind} evidence belongs to another migration")
    _fail(
        kind in policy.collectors and doc["collector_sha256"] == policy.collectors[kind],
        f"{kind} evidence collector is not approved",
    )
    observed = guards._time(doc["observed_at"], f"{kind} observed_at")
    _fail(observed >= not_before, f"{kind} evidence predates the step that needs it")
    _fail(observed <= now, f"{kind} evidence is from the future")
    max_age = min(policy.max_evidence_age, MAX_MAINTENANCE_AGE) if kind == "maintenance" else policy.max_evidence_age
    _fail(now - observed <= max_age, f"{kind} evidence is stale")
    return doc["payload"], digest


# --- The durable lock --------------------------------------------------------

_LOCK_KEYS = frozenset(
    {
        "schema_version",
        "revision",
        "migration_id",
        "candidate_id",
        "manifest_sha256",
        "holder",
        "source",
        "policy",
        "policy_sha256",
        "state",
        "interrupted_from",
        "created_at",
        "updated_at",
        "mutation_authorized_at",
        "authorization_ids",
        "evidence_digests",
        "session_sha256",
        "original_restart_policies",
        "original_container_ids",
        "quiescence_verified_at",
        "writers_verified_at",
        "source_digest",
        "target",
        "target_process_digest",
        "target_removed_at",
        "policy_amendment",
    }
)
_OPTIONAL_LOCK_KEYS = frozenset({"target_removed_at", "policy_amendment"})


def _validate_policy_amendment(store: MigrationStore, record: Mapping[str, Any]) -> None:
    raw_meta = record.get("policy_amendment")
    if raw_meta is None:
        return
    meta = guards._closed(
        raw_meta,
        {
            "audit_file",
            "audit_sha256",
            "previous_policy_sha256",
            "new_policy_sha256",
            "collector_kind",
            "collector_sha256",
        },
        "migration lock policy_amendment",
    )
    _fail(isinstance(meta["audit_file"], str) and bool(meta["audit_file"]), "policy amendment audit_file is invalid")
    guards._candidate_field(validate_hex64, meta["audit_sha256"], field="audit sha256")
    guards._candidate_field(validate_hex64, meta["previous_policy_sha256"], field="previous policy sha256")
    guards._candidate_field(validate_hex64, meta["new_policy_sha256"], field="new policy sha256")
    _fail(meta["collector_kind"] == "external-restoration", "policy amendment collector_kind is invalid")
    guards._candidate_field(validate_hex64, meta["collector_sha256"], field="collector sha256")
    audit_doc, audit_sha = store.read(None, meta["audit_file"], max_bytes=MAX_RECORD_BYTES)
    _fail(audit_sha == meta["audit_sha256"], "policy amendment audit digest mismatch")
    audit = guards._closed(
        audit_doc,
        {
            "schema_version",
            "migration_id",
            "candidate_id",
            "manifest_sha256",
            "previous_revision",
            "new_revision",
            "previous_policy_sha256",
            "new_policy_sha256",
            "collector_kind",
            "collector_sha256",
            "authorization_id",
            "authorization_sha256",
            "amended_at",
        },
        "policy amendment audit",
    )
    _fail(audit["schema_version"] == SCHEMA_VERSION, "policy amendment audit schema version is unsupported")
    _fail(audit["migration_id"] == record["migration_id"], "policy amendment audit migration_id mismatch")
    _fail(audit["candidate_id"] == record["candidate_id"], "policy amendment audit candidate_id mismatch")
    _fail(audit["manifest_sha256"] == record["manifest_sha256"], "policy amendment audit manifest_sha256 mismatch")
    _fail(
        type(audit["previous_revision"]) is int
        and type(audit["new_revision"]) is int
        and audit["new_revision"] == audit["previous_revision"] + 1
        and audit["new_revision"] <= record["revision"],
        "policy amendment audit revision mismatch",
    )
    _fail(
        meta["audit_file"] == f"policy-amendment-rev{audit['new_revision']}-{audit['authorization_sha256'][:16]}.json",
        "policy amendment audit_file name mismatch",
    )
    _fail(
        audit["previous_policy_sha256"] == meta["previous_policy_sha256"]
        and audit["new_policy_sha256"] == meta["new_policy_sha256"] == record["policy_sha256"]
        and audit["previous_policy_sha256"] != audit["new_policy_sha256"],
        "policy amendment audit policy_sha256 mismatch",
    )
    _fail(
        audit["collector_kind"] == meta["collector_kind"] == "external-restoration"
        and audit["collector_sha256"] == meta["collector_sha256"]
        and record["policy"]["evidence"]["collectors"].get("external-restoration") == meta["collector_sha256"],
        "policy amendment audit collector mismatch",
    )
    _name(audit["authorization_id"], "authorization id")
    _fail(audit["authorization_id"] in record["authorization_ids"], "policy amendment authorization is not recorded")
    guards._candidate_field(validate_hex64, audit["authorization_sha256"], field="authorization sha256")
    guards._time(audit["amended_at"], "policy amendment amended_at")


def read_migration_lock(store: MigrationStore) -> dict[str, Any] | None:
    """Read-only. ``None`` means no lock file; anything defective raises."""
    if not store.exists(None, LOCK_NAME):
        return None
    record, _ = store.read(None, LOCK_NAME, max_bytes=MAX_RECORD_BYTES)
    if not isinstance(record, Mapping) or not (_LOCK_KEYS - _OPTIONAL_LOCK_KEYS) <= set(record) <= _LOCK_KEYS:
        raise MigrationGuardError("migration lock must contain expected keys")
    _fail(record["schema_version"] == SCHEMA_VERSION, "migration lock schema version is unsupported")
    _fail(type(record["revision"]) is int and record["revision"] >= 1, "migration lock revision is invalid")
    _fail(record["state"] in {state.value for state in MigrationState}, "migration lock state is unknown")
    _fail(parse_policy(record["policy"]).sha256 == record["policy_sha256"], "migration lock policy was altered")
    if record.get("target_removed_at") is not None:
        guards._time(record["target_removed_at"], "migration lock target_removed_at")
    _validate_policy_amendment(store, record)
    return record


def _advance(store: MigrationStore, record: Mapping[str, Any], now: datetime, **changes: Any) -> dict[str, Any]:
    updated = {**record, **changes, "revision": record["revision"] + 1, "updated_at": format_timestamp(now)}
    store._replace_lock(updated)
    return updated


def _mark_interrupted(store: MigrationStore, now: datetime) -> dict[str, Any]:
    # Read the disk record: a write that failed after its rename may have landed,
    # and the rollback class depends on the furthest state reached.
    record = read_migration_lock(store)
    _fail(record is not None, "there is no migration lock to interrupt")
    interrupted = MigrationState.INTERRUPTED_HUMAN_REVIEW_REQUIRED.value
    if record["state"] == interrupted:
        return record
    return _advance(store, record, now, state=interrupted, interrupted_from=record["state"])


def recover_after_interruption(store: MigrationStore, *, clock: Callable[[], datetime]) -> dict[str, Any]:
    """After a restart, record the interruption. This never resumes anything."""
    fd = store.acquire_updater()
    try:
        return _mark_interrupted(store, _read_clock(clock))
    finally:
        os.close(fd)


class DurableMigrationSession:
    """Exact-next transitions, each written durably before the method returns.

    Obtain one only through :meth:`begin`. The lock stores the digest of a
    token held only in that process's memory, so a migration cannot be resumed:
    after a restart, :func:`recover_after_interruption` records the interruption
    and only :class:`RecoverySession` may reopen the lock. Any failure after the lock exists
    records ``INTERRUPTED_HUMAN_REVIEW_REQUIRED`` and ends the session.
    """

    def __init__(
        self, store: MigrationStore, clock: Callable[[], datetime], guard_fd: int, revision: int, token: str
    ) -> None:
        self._token = token
        self._store = store
        self._clock = clock
        self._guard_fd: int | None = guard_fd
        self._revision = revision
        self._last_digest = ""

    def close(self) -> None:
        if self._guard_fd is not None:
            os.close(self._guard_fd)
            self._guard_fd = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @classmethod
    def begin(
        cls,
        store: MigrationStore,
        *,
        clock: Callable[[], datetime],
        authorization: AuthorizationReference,
        candidate_bundle: str,
        maintenance: str,
        target_absence: str,
        capacity: str,
        verify_environment: Callable[[guards.TargetPolicy], None],
    ) -> Self:
        """Create the lock and enter ``MUTATION_STARTED``.

        A refusal before the lock is created changes nothing and leaves the
        authorization unused.
        """
        guard_fd = store.acquire_updater()
        token = secrets.token_urlsafe(32)
        created = False
        try:
            _fail(not store.exists(None, LOCK_NAME), "a migration lock already exists; human review is required")
            now = _read_clock(clock)
            auth, auth_digest = _load_authorization(store, authorization, MutationAction.M2B_MIGRATION, now)
            policy = parse_policy(auth["policy"])
            issued = guards._time(auth["issued_at"], "issued_at")
            load = {
                "migration_id": auth["migration_id"],
                "policy": policy,
                "not_before": issued,
                "now": now,
            }
            maintenance_payload, first = _load_evidence(store, maintenance, "maintenance", **load)
            absence_payload, second = _load_evidence(store, target_absence, "target-absence", **load)
            capacity_payload, third = _load_evidence(store, capacity, "capacity", **load)
            bundle_payload, fourth = _load_evidence(store, candidate_bundle, "candidate-bundle", **load)
            guards.validate_candidate_bundle(
                bundle_payload,
                candidate_id=auth["candidate_id"],
                manifest_sha256=auth["manifest_sha256"],
                compose_sha256=policy.guard.target.compose_sha256,
                redis_image=policy.guard.target.redis_image,
            )
            guards.validate_maintenance(maintenance_payload)
            guards.validate_target_absent(absence_payload)
            guards.validate_capacity_bound(
                capacity_payload, policy.guard.capacity, node_count=policy.guard.topology.expected_node_count
            )
            _fail(policy.guard.target.env_sha256 is not None, "authorization does not bind an env file")
            _fail(
                policy.guard.target.mover_image is not None and policy.guard.target.verifier_image is not None,
                "authorization does not bind mover and verifier images",
            )
            _fail(
                APPLICATION_EVIDENCE_KINDS <= policy.collectors.keys(),
                "authorization does not bind target application collectors",
            )
            verify_environment(policy.guard.target)

            record = {
                "schema_version": SCHEMA_VERSION,
                "revision": 1,
                "migration_id": auth["migration_id"],
                "candidate_id": auth["candidate_id"],
                "manifest_sha256": auth["manifest_sha256"],
                "holder": auth["holder"],
                "source": dict(auth["source"]),
                "policy": dict(auth["policy"]),
                "policy_sha256": policy.sha256,
                "state": MigrationState.PRE_MUTATION.value,
                "interrupted_from": None,
                "created_at": format_timestamp(now),
                "updated_at": format_timestamp(now),
                "mutation_authorized_at": auth["issued_at"],
                "authorization_ids": [auth["authorization_id"]],
                "evidence_digests": [first, second, third, fourth],
                "session_sha256": hashlib.sha256(token.encode()).hexdigest(),
                "original_restart_policies": None,
                "original_container_ids": None,
                "quiescence_verified_at": None,
                "writers_verified_at": None,
                "source_digest": None,
                "target": None,
                "target_process_digest": None,
                "target_removed_at": None,
            }
            store.write(None, LOCK_NAME, record)
            created = True
            _consume(store, auth, auth_digest, now)
            record = _advance(store, record, _read_clock(clock), state=MigrationState.MUTATION_STARTED.value)
        except BaseException as failure:
            try:
                if created:
                    _mark_interrupted(store, _read_clock(clock))
            except Exception:  # noqa: BLE001 - must not mask the original failure
                failure.add_note("the interruption could not be recorded; human review is required")
            finally:
                os.close(guard_fd)
            raise
        return cls(store, clock, guard_fd, record["revision"], token)

    @property
    def state(self) -> MigrationState:
        record = read_migration_lock(self._store)
        _fail(record is not None, "migration lock disappeared")
        return MigrationState(record["state"])

    def _step(
        self,
        required: MigrationState,
        action: Callable[[dict[str, Any], ApprovedPolicy, Callable[[str, str], Any], datetime], dict[str, Any]],
    ) -> None:
        _fail(self._guard_fd is not None, "migration session has ended; human review is required")
        try:
            record = read_migration_lock(self._store)
            _fail(record is not None and record["revision"] == self._revision, "migration lock changed underneath")
            _fail(
                record["session_sha256"] == hashlib.sha256(self._token.encode()).hexdigest(),
                "this process did not begin the migration",
            )
            _fail(record["state"] == required.value, f"step requires {required.value}")
            policy = parse_policy(record["policy"])
            now = _read_clock(self._clock)
            consumed = list(record["evidence_digests"])
            since = guards._time(record["updated_at"], "lock updated_at")

            def take(name: str, kind: str) -> Any:
                payload, digest = _load_evidence(
                    self._store,
                    name,
                    kind,
                    migration_id=record["migration_id"],
                    policy=policy,
                    not_before=since,
                    now=now,
                )
                _fail(digest not in consumed, f"{kind} evidence was already used")
                consumed.append(digest)
                self._last_digest = digest
                return payload

            changes = action(record, policy, take, now)
            changes["evidence_digests"] = consumed
            self._revision = _advance(self._store, record, now, **changes)["revision"]
        except BaseException as failure:
            self._abandon(failure)
            raise

    def _abandon(self, failure: BaseException) -> None:
        """Record the interruption and end the session. The caller re-raises."""
        try:
            _mark_interrupted(self._store, _read_clock(self._clock))
        except Exception:  # noqa: BLE001 - must not mask the original failure
            failure.add_note("the interruption could not be recorded; human review is required")
        finally:
            self.close()

    def authorize_restart_suppression(
        self, *, authorization: AuthorizationReference, original_restart_policies: str
    ) -> None:
        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["original_restart_policies"] is None, "restart suppression is already authorized")
            auth, digest = _load_authorization(
                self._store, authorization, MutationAction.RESTART_SUPPRESSION, now
            )
            for field in ("migration_id", "candidate_id", "manifest_sha256", "source"):
                _fail(auth[field] == record[field], f"authorization is bound to a different {field}")
            _fail(parse_policy(auth["policy"]).sha256 == policy.sha256, "authorization approves a different policy")
            payload = take(original_restart_policies, "original-restart-policies")
            original, container_ids = guards.validate_original_containers(payload)
            _consume(self._store, auth, digest, now)
            return {
                "original_restart_policies": original,
                "original_container_ids": container_ids,
                "authorization_ids": [*record["authorization_ids"], auth["authorization_id"]],
            }

        self._step(MigrationState.MUTATION_STARTED, action)

    def revalidate_maintenance(self, *, maintenance: str) -> None:
        """Re-verify fresh maintenance evidence before a consequential transition."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            guards.validate_maintenance(take(maintenance, "maintenance"))
            return {}

        self._step(MigrationState.MUTATION_STARTED, action)

    def accept_quiescence(self, *, quiescence: str) -> None:
        """Must have returned before the caller asks any agent to stop."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["original_restart_policies"] is not None, "restart suppression was not authorized")
            _fail(record["quiescence_verified_at"] is None, "quiescence is already verified")
            guards.validate_quiescence(take(quiescence, "quiescence"), not_before=record["updated_at"])
            return {"quiescence_verified_at": format_timestamp(now)}

        self._step(MigrationState.MUTATION_STARTED, action)

    def accept_stopped_writers(self, *, restart_policies: str, writers: str) -> None:
        """WP0 A1. Must have returned before the caller asks Redis to stop."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["original_restart_policies"] is not None, "restart suppression was not authorized")
            _fail(record["quiescence_verified_at"] is not None, "quiescence was not verified before the writer stop")
            _fail(record["writers_verified_at"] is None, "writers are already verified")
            guards.validate_restart_suppressed(take(restart_policies, "observed-restart-policies"))
            guards.validate_writers_stopped(take(writers, "writers"))
            return {"writers_verified_at": format_timestamp(now)}

        self._step(MigrationState.MUTATION_STARTED, action)

    def accept_quiesced_source(
        self,
        *,
        clean_stop: str,
        detached: str,
        source_volume: str,
        inventory: str,
        capacity: str,
    ) -> None:
        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["writers_verified_at"] is not None, "writers were not verified before the redis stop")
            _fail(record["source_digest"] is None, "source baseline is already recorded")
            stop = take(clean_stop, "clean-stop")
            guards.validate_clean_stop(stop, policy.guard.clean_stop)
            _fail(
                guards._time(stop["stop_requested_at"], "stop_requested_at")
                >= guards._time(record["writers_verified_at"], "writers_verified_at"),
                "redis stop was requested before the writers were verified",
            )
            guards.validate_source_detached(take(detached, "detached"))
            guards.validate_source_identity(take(source_volume, "source-volume"), parse_source(record["source"]))
            summary = guards.validate_topology(take(inventory, "source-inventory"), policy.guard.topology)
            guards.validate_capacity(summary, take(capacity, "capacity"), policy.guard.capacity)
            return {"source_digest": summary.digest}

        self._step(MigrationState.MUTATION_STARTED, action)

    def record_target_created(self, *, empty_target: str) -> None:
        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["source_digest"] is not None, "no accepted source baseline")
            volume, container_id = guards.validate_target_container(
                take(empty_target, "empty-target"), image=policy.guard.target.redis_image
            )
            target = guards.validate_empty_target(volume, not_before=record["mutation_authorized_at"])
            return {
                "state": MigrationState.TARGET_VOLUME_CREATED.value,
                "target": {
                    "project": EXPECTED_COMPOSE_PROJECT,
                    "volume_name": EXPECTED_RESOLVED_REDIS_VOLUME,
                    "volume_created_at": target.volume_created_at,
                    "container_id": container_id,
                },
            }

        self._step(MigrationState.MUTATION_STARTED, action)

    def record_copy_started(self) -> None:
        """Record the single copy attempt. This module does not perform it.

        Mandatory controller requirement: call this, and have it return, BEFORE
        the mover begins. Call :meth:`record_copy_verified` only AFTER observing
        mover exit code 0; this module does not receive or check that code. If
        the mover fails or execution stops, call neither again: close the
        session and run :func:`recover_after_interruption`.
        """

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            return {"state": MigrationState.REDIS_COPY_STARTED.value}

        self._step(MigrationState.TARGET_VOLUME_CREATED, action)

    def record_copy_verified(self, *, verdict: str, source_inventory: str, detached: str) -> None:
        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            guards.validate_source_detached(take(detached, "detached"))
            after = guards.validate_topology(take(source_inventory, "source-inventory"), policy.guard.topology)
            _fail(after.digest == record["source_digest"], "source changed during the transfer")
            guards.validate_verdict(
                take(verdict, "verifier-verdict"),
                migration_id=record["migration_id"],
                target=_target(record),
                source_digest=after.digest,
            )
            return {"state": MigrationState.REDIS_COPY_COMPLETE.value}

        self._step(MigrationState.REDIS_COPY_STARTED, action)

    def assume_target_write(
        self,
        *,
        maintenance: str,
        writers_stopped: str,
        detached: str,
        target_volume: str,
        target_inventory: str,
        capacity: str,
    ) -> None:
        """Empty-volume start guard. The state is durable before Redis may be started."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            guards.validate_maintenance(take(maintenance, "maintenance"))
            guards.validate_all_writers_stopped(take(writers_stopped, "writers-stopped"))
            guards.validate_source_detached(take(detached, "detached"))
            volume, _ = guards.validate_target_container(
                take(target_volume, "target-volume"),
                image=policy.guard.target.redis_image,
                expected_id=record["target"]["container_id"],
            )
            guards.validate_same_target(volume, _target(record))
            fresh = guards.validate_topology(take(target_inventory, "target-inventory"), policy.guard.topology)
            _fail(fresh.digest == record["source_digest"], "target changed after verification")
            guards.validate_capacity(fresh, take(capacity, "capacity"), policy.guard.capacity)
            return {"state": MigrationState.TARGET_REDIS_WRITE_ASSUMED.value}

        self._step(MigrationState.REDIS_COPY_COMPLETE, action)

    def record_target_process(self, *, redis_process: str) -> None:
        """Record, once, that the started redis-server ran as the redis account.

        Changes no state. Returning means the digest was read back from the
        durable lock; anything else interrupts the migration. It says nothing
        about Redis health, and stops nothing.
        """
        recorded: list[str] = []

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["target_process_digest"] is None, "the redis process is already recorded")
            payload = take(redis_process, "redis-process")
            guards.validate_redis_process(payload, container_id=record["target"]["container_id"])
            recorded.append(self._last_digest)  # of exactly the bytes that were judged
            return {"target_process_digest": self._last_digest}

        self._step(MigrationState.TARGET_REDIS_WRITE_ASSUMED, action)
        try:
            record = read_migration_lock(self._store)
            _fail(
                record is not None
                and record["state"] == MigrationState.TARGET_REDIS_WRITE_ASSUMED.value
                and record["target_process_digest"] == recorded[0],
                "the redis process evidence is not durably recorded",
            )
        except BaseException as failure:
            self._abandon(failure)
            raise

    def _source_inventory_for_digest(
        self, record: Mapping[str, Any], topology: guards.TopologyPolicy
    ) -> Mapping[str, Any]:
        expected_digest = record["source_digest"]
        recorded_envelopes = set(record["evidence_digests"])
        with self._store.directory("evidence") as fd:
            names = sorted(name for name in os.listdir(fd) if name.endswith(".json"))
        for name in names:
            doc, envelope_digest = self._store.read("evidence", name, max_bytes=MAX_EVIDENCE_BYTES)
            if (
                envelope_digest not in recorded_envelopes
                or not isinstance(doc, Mapping)
                or doc.get("kind") != "source-inventory"
                or doc.get("migration_id") != record["migration_id"]
            ):
                continue
            payload = doc.get("payload")
            if guards.validate_topology(payload, topology).digest == expected_digest:
                return payload
        raise MigrationGuardError("source persistence baseline evidence is missing")

    def assume_application_write(
        self, *, maintenance: str, writers_stopped: str, redis_health: str, target_inventory: str
    ) -> None:
        """Record ``TARGET_APPLICATION_WRITE_ASSUMED`` before any target app writer starts."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            _fail(record["target_process_digest"] is not None, "the target redis process is not recorded")
            guards.validate_maintenance(take(maintenance, "maintenance"))
            guards.validate_all_writers_stopped(take(writers_stopped, "writers-stopped"))
            guards.validate_target_redis_health(
                take(redis_health, "target-redis-health"),
                container_id=record["target"]["container_id"],
            )
            source_inv = self._source_inventory_for_digest(record, policy.guard.topology)
            guards.validate_post_start_persistence(
                source_inv,
                take(target_inventory, "target-inventory"),
                policy.guard.topology,
            )
            return {"state": MigrationState.TARGET_APPLICATION_WRITE_ASSUMED.value}

        self._step(MigrationState.TARGET_REDIS_WRITE_ASSUMED, action)

    def record_orchestrator_ready(self, *, readiness: str) -> None:
        """Record collector-bound orchestrator readiness before starting remaining agents."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            guards.validate_orchestrator_ready(take(readiness, "target-orchestrator-ready"))
            return {}

        self._step(MigrationState.TARGET_APPLICATION_WRITE_ASSUMED, action)

    def record_target_applications(
        self,
        *,
        validation: str,
        redis_health: str,
        target_inventory: str,
        secret_root: str,
        expected_images: Mapping[str, tuple[str, str]],
    ) -> None:
        """Record local validation of the ordered target stack and Redis continuity."""

        def action(record: dict, policy: ApprovedPolicy, take: Callable, now: datetime) -> dict[str, Any]:
            guards.validate_target_redis_health(
                take(redis_health, "target-redis-health"),
                container_id=record["target"]["container_id"],
            )
            guards.validate_topology(take(target_inventory, "target-inventory"), policy.guard.topology)
            guards.validate_target_applications(
                take(validation, "target-application-validation"),
                redis_container_id=record["target"]["container_id"],
                secret_root=secret_root,
                expected_images=expected_images,
            )
            return {}

        self._step(MigrationState.TARGET_APPLICATION_WRITE_ASSUMED, action)


def _target(record: Mapping[str, Any]) -> guards.TargetIdentity:
    target = record["target"]
    _fail(target is not None, "no recorded target volume")
    return guards.TargetIdentity(target["volume_name"], target["volume_created_at"])


# --- Recovery session --------------------------------------------------------


@dataclass(frozen=True)
class RestorationPlan:
    """What one consumed authorization allows: these policies on these containers."""

    migration_id: str
    original_restart_policies: Mapping[str, str]
    container_ids: Mapping[str, str]


@dataclass(frozen=True)
class TargetShutdownPlan:
    """What one consumed TARGET_SHUTDOWN authorization allows."""

    migration_id: str
    container_ids: tuple[str, ...]


@dataclass(frozen=True)
class TargetRemovalPlan:
    """What one consumed TARGET_VOLUME_REMOVAL authorization allows."""

    migration_id: str
    volume_name: str
    container_ids: tuple[str, ...]


@dataclass(frozen=True)
class OldStackRestartPlan:
    """What one consumed ROLLBACK authorization allows."""

    migration_id: str
    container_ids: Mapping[str, str]
    original_restart_policies: Mapping[str, str]


class RecoverySession:
    """An interrupted lock, reopened for human-governed recovery.

    The lock stays ``INTERRUPTED_HUMAN_REVIEW_REQUIRED`` and keeps
    ``interrupted_from``: nothing is resumed. Each step appends to the lock and
    writes a ``recovery-record``, which no migration step accepts. Any refusal
    is recorded and ends the session; another attempt needs a new human
    authorization. Nothing here changes Docker.
    """

    def __init__(
        self, store: MigrationStore, clock: Callable[[], datetime], guard_fd: int, revision: int, ident: str
    ) -> None:
        self._store = store
        self._clock = clock
        self._guard_fd: int | None = guard_fd
        self._revision = revision
        self._authorization_id = ident
        self._finding: guards.RecoveryFinding | None = None
        self._before: Any = None
        self._restoration_used = False
        self._target_shutdown_used = False
        self._target_shutdown_pending = False
        self._target_removal_used = False
        self._target_removal_pending = False
        self._rollback_used = False
        self._rollback_pending = False

    def close(self) -> None:
        if self._guard_fd is not None:
            os.close(self._guard_fd)
            self._guard_fd = None

    @classmethod
    def reopen(
        cls, store: MigrationStore, *, clock: Callable[[], datetime], authorization: AuthorizationReference
    ) -> Self:
        """A refusal before the authorization is consumed changes nothing."""
        guard_fd = store.acquire_updater()
        try:
            record = read_migration_lock(store)
            _fail(record is not None, "there is no migration lock to reopen")
            _fail(
                record["state"] == MigrationState.INTERRUPTED_HUMAN_REVIEW_REQUIRED.value,
                "only an interrupted migration can be reopened",
            )
            now = _read_clock(clock)
            auth, digest = _load_bound(store, authorization, MutationAction.RECOVERY_SESSION, record, now)
            _consume(store, auth, digest, now)
            record = _advance(
                store, record, now, authorization_ids=[*record["authorization_ids"], auth["authorization_id"]]
            )
            session = cls(store, clock, guard_fd, record["revision"], auth["authorization_id"])
            session._record("reopened", {"interrupted_from": record["interrupted_from"]}, [])
        except BaseException:
            os.close(guard_fd)
            raise
        return session

    def _lock(self) -> dict[str, Any]:
        _fail(self._guard_fd is not None, "recovery session has ended; human review is required")
        record = read_migration_lock(self._store)
        _fail(record is not None and record["revision"] == self._revision, "migration lock changed underneath")
        return record

    def _record(self, event: str, details: Mapping[str, Any], digests: list[str], **changes: Any) -> str:
        """Write one durable recovery record and reference it, and ``digests``, from the lock."""
        record = self._lock()
        now = _read_clock(self._clock)
        name = f"recovery-record-{secrets.token_hex(8)}"
        self._store.write(
            "evidence",
            f"{name}.json",
            {
                "schema_version": SCHEMA_VERSION,
                "kind": "recovery-record",
                "migration_id": record["migration_id"],
                "recorded_at": format_timestamp(now),
                "payload": {
                    "event": event,
                    "recovery_authorization_id": self._authorization_id,
                    "lock_revision_before": record["revision"],
                    "human_review_required": True,
                    "authorizes_execution": False,
                    **details,
                },
            },
        )
        _, written = self._store.read("evidence", f"{name}.json", max_bytes=MAX_EVIDENCE_BYTES)
        changes["evidence_digests"] = [*record["evidence_digests"], *digests, written]
        self._revision = _advance(self._store, record, now, **changes)["revision"]
        return name

    def refuse(self, stage: str, failure: BaseException) -> None:
        """Keep why this session stopped, then end it. The caller re-raises."""
        if self._guard_fd is None:
            return  # already recorded and ended
        try:
            self._record("refused", {"stage": stage, "reason": str(failure) or type(failure).__name__}, [])
        except Exception:  # noqa: BLE001 - must not mask the original failure
            failure.add_note("the recovery refusal could not be recorded; human review is required")
        finally:
            self.close()

    def _observed(self, record: Mapping[str, Any], name: str, kind: str, now: datetime) -> tuple[Any, str]:
        payload, digest = _load_evidence(
            self._store,
            name,
            kind,
            migration_id=record["migration_id"],
            policy=parse_policy(record["policy"]),
            not_before=guards._time(record["updated_at"], "lock updated_at"),
            now=now,
        )
        _fail(digest not in record["evidence_digests"], f"{kind} evidence was already used")
        return payload, digest

    def reconcile(self, *, observation: str, source_inventory: str | None) -> guards.RecoveryFinding:
        """Judge the lock against fresh observation. Refusals are recorded, then raised."""
        try:
            _fail(self._finding is None, "this session is already reconciled")
            record = self._lock()
            now = _read_clock(self._clock)
            payload, digest = self._observed(record, observation, "recovery-observation", now)
            digests, source_digest = [digest], None
            if source_inventory is not None:
                inventory, second = self._observed(record, source_inventory, "source-inventory", now)
                topology = parse_policy(record["policy"]).guard.topology
                source_digest = guards.validate_topology(inventory, topology).digest
                digests.append(second)
            finding = guards.judge_recovery(record, payload, source_digest)
            self._record(
                "reconciled",
                {
                    "rollback_class": finding.rollback_class,
                    "eligible_for_review": finding.eligible_for_review,
                    "refusals": list(finding.refusals),
                    "observation": observation,
                    "source_inventory": source_inventory,
                },
                digests,
            )
            self._finding = finding
        except BaseException as failure:
            self.refuse("reconcile", failure)
            raise
        if finding.refusals:
            self.close()
            raise MigrationGuardError("recovery is refused: " + "; ".join(finding.refusals))
        return finding

    def authorize_restart_restoration(
        self, *, authorization: AuthorizationReference, observation: str
    ) -> RestorationPlan:
        """Consume the separate restoration authorization. It is durable before this returns."""
        try:
            _fail(
                self._finding is not None and self._finding.eligible_for_review,
                "restoration requires an eligible reconciliation in this session",
            )
            _fail(not self._restoration_used, "restoration was already authorized in this session")
            self._restoration_used = True
            record = self._lock()
            now = _read_clock(self._clock)
            auth, auth_digest = _load_bound(
                self._store, authorization, MutationAction.RESTART_RESTORATION, record, now
            )
            payload, digest = self._observed(record, observation, "recovery-observation", now)
            guards.validate_restorable(record, payload)
            _consume(self._store, auth, auth_digest, now)
            plan = RestorationPlan(
                record["migration_id"],
                dict(record["original_restart_policies"]),
                dict(record["original_container_ids"]),
            )
            self._record(
                "restoration-authorized",
                {
                    "restoration_authorization_id": auth["authorization_id"],
                    "original_restart_policies": dict(plan.original_restart_policies),
                    "container_ids": dict(plan.container_ids),
                    "observation": observation,
                },
                [digest],
                authorization_ids=[*record["authorization_ids"], auth["authorization_id"]],
            )
            self._before = payload
        except BaseException as failure:
            self.refuse("authorize-restoration", failure)
            raise
        return plan

    def record_restoration(self, *, observation: str) -> None:
        """Verify the readback. Returning means all six policies are durably proven restored."""
        try:
            _fail(self._before is not None, "no restoration was authorized")
            before, self._before = self._before, None
            record = self._lock()
            payload, digest = self._observed(record, observation, "recovery-observation", _read_clock(self._clock))
            guards.validate_restored(record, before, payload)
            self._record("restoration-verified", {"observation": observation}, [digest])
        except BaseException as failure:
            self.refuse("verify-restoration", failure)
            raise

    def authorize_target_shutdown(
        self, *, authorization: AuthorizationReference, observation: str
    ) -> TargetShutdownPlan:
        """Consume TARGET_SHUTDOWN authorization for eligible Classes B-D."""
        try:
            _fail(self._finding is not None, "target shutdown requires reconciliation in this session")
            _fail(not self._target_shutdown_used, "target shutdown was already authorized in this session")
            self._target_shutdown_used = True
            record = self._lock()
            now = _read_clock(self._clock)
            auth, auth_digest = _load_bound(store=self._store, reference=authorization, action=MutationAction.TARGET_SHUTDOWN, record=record, now=now)
            payload, digest = self._observed(record, observation, "recovery-observation", now)
            container_ids = guards.validate_target_shutdown_eligible(record, payload, self._finding)
            _consume(self._store, auth, auth_digest, now)
            plan = TargetShutdownPlan(record["migration_id"], tuple(container_ids))
            self._record(
                "target-shutdown-authorized",
                {
                    "shutdown_authorization_id": auth["authorization_id"],
                    "container_ids": list(plan.container_ids),
                    "observation": observation,
                },
                [digest],
                authorization_ids=[*record["authorization_ids"], auth["authorization_id"]],
            )
            self._target_shutdown_pending = True
        except BaseException as failure:
            self.refuse("authorize-target-shutdown", failure)
            raise
        return plan

    def record_target_shutdown(self, *, observation: str) -> None:
        try:
            _fail(self._target_shutdown_pending, "no target shutdown was authorized")
            self._target_shutdown_pending = False
            record = self._lock()
            payload, digest = self._observed(record, observation, "recovery-observation", _read_clock(self._clock))
            guards.validate_target_shutdown_verified(payload)
            self._record("target-shutdown-verified", {"observation": observation}, [digest])
        except BaseException as failure:
            self.refuse("verify-target-shutdown", failure)
            raise

    def authorize_target_removal(
        self, *, authorization: AuthorizationReference, observation: str, source_inventory: str
    ) -> TargetRemovalPlan:
        """Consume TARGET_VOLUME_REMOVAL authorization for eligible Classes C/D."""
        try:
            _fail(self._finding is not None, "target removal requires reconciliation in this session")
            _fail(not self._target_removal_used, "target removal was already authorized in this session")
            self._target_removal_used = True
            record = self._lock()
            now = _read_clock(self._clock)
            auth, auth_digest = _load_bound(
                self._store, authorization, MutationAction.TARGET_VOLUME_REMOVAL, record, now
            )
            payload, digest = self._observed(record, observation, "recovery-observation", now)
            inv, inv_digest = self._observed(record, source_inventory, "source-inventory", now)
            source_digest = guards.validate_topology(inv, parse_policy(record["policy"]).guard.topology).digest
            volume_name, container_ids = guards.validate_target_removable(
                record, payload, self._finding, source_digest
            )
            _consume(self._store, auth, auth_digest, now)
            plan = TargetRemovalPlan(record["migration_id"], volume_name, tuple(container_ids))
            self._record(
                "target-removal-authorized",
                {
                    "removal_authorization_id": auth["authorization_id"],
                    "volume_name": plan.volume_name,
                    "container_ids": list(plan.container_ids),
                    "observation": observation,
                    "source_inventory": source_inventory,
                },
                [digest, inv_digest],
                authorization_ids=[*record["authorization_ids"], auth["authorization_id"]],
            )
            self._target_removal_pending = True
        except BaseException as failure:
            self.refuse("authorize-target-removal", failure)
            raise
        return plan

    def record_target_removal(self, *, observation: str) -> None:
        try:
            _fail(self._target_removal_pending, "no target removal was authorized")
            self._target_removal_pending = False
            record = self._lock()
            now = _read_clock(self._clock)
            payload, digest = self._observed(record, observation, "recovery-observation", now)
            guards.validate_target_removed(record, payload)
            self._record(
                "target-removal-verified",
                {"observation": observation},
                [digest],
                target_removed_at=format_timestamp(now),
            )
        except BaseException as failure:
            self.refuse("verify-target-removal", failure)
            raise

    def authorize_old_stack_restart(
        self, *, authorization: AuthorizationReference, observation: str, source_inventory: str | None
    ) -> OldStackRestartPlan:
        """Consume ROLLBACK authorization to restart the 6 pinned old containers (Classes B-D)."""
        try:
            _fail(self._finding is not None, "old-stack restart requires reconciliation in this session")
            _fail(not self._rollback_used, "old-stack restart was already authorized in this session")
            self._rollback_used = True
            record = self._lock()
            now = _read_clock(self._clock)
            auth, auth_digest = _load_bound(self._store, authorization, MutationAction.ROLLBACK, record, now)
            payload, digest = self._observed(record, observation, "recovery-observation", now)
            digests, source_digest = [digest], None
            if source_inventory is not None:
                inv, inv_digest = self._observed(record, source_inventory, "source-inventory", now)
                source_digest = guards.validate_topology(inv, parse_policy(record["policy"]).guard.topology).digest
                digests.append(inv_digest)
            guards.validate_rollback_restartable(record, payload, self._finding, source_digest)
            _consume(self._store, auth, auth_digest, now)
            plan = OldStackRestartPlan(
                record["migration_id"],
                dict(record["original_container_ids"]),
                dict(record["original_restart_policies"]),
            )
            self._record(
                "old-stack-restart-authorized",
                {
                    "rollback_authorization_id": auth["authorization_id"],
                    "container_ids": dict(plan.container_ids),
                    "observation": observation,
                    "source_inventory": source_inventory,
                },
                digests,
                authorization_ids=[*record["authorization_ids"], auth["authorization_id"]],
            )
            self._rollback_pending = True
        except BaseException as failure:
            self.refuse("authorize-old-stack-restart", failure)
            raise
        return plan

    def record_old_stack_restart(self, *, observation: str) -> None:
        try:
            _fail(self._rollback_pending, "no old-stack restart was authorized")
            self._rollback_pending = False
            record = self._lock()
            payload, digest = self._observed(record, observation, "recovery-observation", _read_clock(self._clock))
            guards.validate_old_stack_restarted(record, payload)
            self._record("old-stack-restart-verified", {"observation": observation}, [digest])
        except BaseException as failure:
            self.refuse("verify-old-stack-restart", failure)
            raise


def _load_bound(
    store: MigrationStore,
    reference: AuthorizationReference,
    action: MutationAction,
    record: Mapping[str, Any],
    now: datetime,
) -> tuple[Mapping[str, Any], str]:
    """A recovery authorization, bound to exactly this lock at exactly this revision."""
    auth, digest = _load_authorization(store, reference, action, now)
    for field in ("migration_id", "candidate_id", "manifest_sha256", "source"):
        _fail(auth[field] == record[field], f"authorization is bound to a different {field}")
    _fail(parse_policy(auth["policy"]).sha256 == record["policy_sha256"], "authorization approves a different policy")
    _fail(auth["lock_revision"] == record["revision"], "authorization is for another lock revision")
    return auth, digest


def verify_external_restoration(
    store: MigrationStore,
    *,
    clock: Callable[[], datetime],
    authorization: AuthorizationReference,
    external_restoration: str,
) -> dict[str, Any]:
    """Advance ``TARGET_APPLICATION_WRITE_ASSUMED`` to ``EXTERNAL_RESTORATION_VERIFIED`` (M2C).

    Requires a fresh, revision-bound ``INGRESS_RESTORATION`` authorization and
    independently collected ``external-restoration`` evidence. Any validation
    failure refuses without consuming the authorization or advancing the lock.
    """
    guard_fd = store.acquire_updater()
    try:
        record = read_migration_lock(store)
        _fail(record is not None, "no migration lock exists")
        _fail(
            record["state"] == MigrationState.TARGET_APPLICATION_WRITE_ASSUMED.value
            and record["interrupted_from"] is None,
            "external restoration requires TARGET_APPLICATION_WRITE_ASSUMED",
        )
        now = _read_clock(clock)
        auth, auth_digest = _load_bound(
            store, authorization, MutationAction.INGRESS_RESTORATION, record, now
        )
        policy = parse_policy(record["policy"])
        _fail(
            INGRESS_EVIDENCE_KINDS <= policy.collectors.keys(),
            "policy does not bind external restoration collector",
        )
        not_before = guards._time(record["updated_at"], "lock updated_at")
        payload, ev_digest = _load_evidence(
            store,
            external_restoration,
            "external-restoration",
            migration_id=record["migration_id"],
            policy=policy,
            not_before=not_before,
            now=now,
        )
        _fail(ev_digest not in record["evidence_digests"], "external-restoration evidence was already used")
        guards.validate_external_restoration(payload)
        _consume(store, auth, auth_digest, now)
        return _advance(
            store,
            record,
            now,
            state=MigrationState.EXTERNAL_RESTORATION_VERIFIED.value,
            authorization_ids=[*record["authorization_ids"], auth["authorization_id"]],
            evidence_digests=[*record["evidence_digests"], ev_digest],
        )
    finally:
        os.close(guard_fd)


def bind_external_restoration_collector(
    store: MigrationStore,
    *,
    clock: Callable[[], datetime],
    authorization: AuthorizationReference,
    collector_sha256: str,
) -> dict[str, Any]:
    """Amend an active M2B lock to bind ``external-restoration`` collector before M2C.

    Requires a fresh, revision-bound ``BIND_EXTERNAL_RESTORATION_COLLECTOR``
    authorization carrying the exact ``collector_sha256``. Consumes the
    authorization, writes an immutable audit record, and atomically advances
    the lock.
    """
    guards._candidate_field(validate_hex64, collector_sha256, field="collector sha256")
    guard_fd = store.acquire_updater()
    try:
        record = read_migration_lock(store)
        _fail(record is not None, "no migration lock exists")
        _fail(
            record["state"] == MigrationState.TARGET_APPLICATION_WRITE_ASSUMED.value
            and record["interrupted_from"] is None,
            "collector binding requires TARGET_APPLICATION_WRITE_ASSUMED",
        )
        _fail(record.get("policy_amendment") is None, "external restoration collector is already amended")
        current_policy = parse_policy(record["policy"])
        _fail(
            "external-restoration" not in current_policy.collectors,
            "external restoration collector is already bound",
        )
        now = _read_clock(clock)
        auth, auth_digest = _load_bound(
            store, authorization, MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR, record, now
        )
        _fail(auth["collector_sha256"] == collector_sha256, "authorization collector_sha256 does not match")
        new_policy = json.loads(json.dumps(record["policy"]))
        new_policy["evidence"]["collectors"]["external-restoration"] = collector_sha256
        new_policy_sha256 = parse_policy(new_policy).sha256
        new_revision = record["revision"] + 1
        audit_filename = f"policy-amendment-rev{new_revision}-{auth_digest[:16]}.json"
        audit_doc = {
            "schema_version": SCHEMA_VERSION,
            "migration_id": record["migration_id"],
            "candidate_id": record["candidate_id"],
            "manifest_sha256": record["manifest_sha256"],
            "previous_revision": record["revision"],
            "new_revision": new_revision,
            "previous_policy_sha256": record["policy_sha256"],
            "new_policy_sha256": new_policy_sha256,
            "collector_kind": "external-restoration",
            "collector_sha256": collector_sha256,
            "authorization_id": auth["authorization_id"],
            "authorization_sha256": auth_digest,
            "amended_at": format_timestamp(now),
        }
        _consume(store, auth, auth_digest, now)
        store.write(None, audit_filename, audit_doc)
        _, audit_sha256 = store.read(None, audit_filename, max_bytes=MAX_RECORD_BYTES)
        return _advance(
            store,
            record,
            now,
            policy=new_policy,
            policy_sha256=new_policy_sha256,
            authorization_ids=[*record["authorization_ids"], auth["authorization_id"]],
            policy_amendment={
                "audit_file": audit_filename,
                "audit_sha256": audit_sha256,
                "previous_policy_sha256": record["policy_sha256"],
                "new_policy_sha256": new_policy_sha256,
                "collector_kind": "external-restoration",
                "collector_sha256": collector_sha256,
            },
        )
    finally:
        os.close(guard_fd)
