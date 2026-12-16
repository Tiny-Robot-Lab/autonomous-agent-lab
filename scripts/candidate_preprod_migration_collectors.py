"""ADR-0016 Increment 5 M1 Increment 4: evidence collectors.

Implements the controller's observation interfaces over
:class:`~scripts.candidate_preprod_migration_docker.IsolatedDocker`. A
collector observes, writes one envelope into the authority ``evidence``
directory, and returns its name. It never reads or writes the lock or an
authorization, and it decides nothing: the authority judges every payload.
The one judge here is :class:`VolumeVerifier`, which reads both volumes itself
and takes nothing from the mover. :class:`BundleCollector` also refuses, before
any mutation, a candidate this host cannot run.

:class:`QuiescenceCollector` waits for the old Redis to write its own snapshot
and reads a copy of it; it connects to no live store.

Not collected here: maintenance and external denial (mechanism not chosen), so
the caller must supply that observer. :class:`CleanStopCapture` is the one
collector that changes anything, because the log it needs disappears when
Redis stops and so it must own the stop.

Besides the bundle files there are two host reads, both as root on the Linux
host of the Docker daemon and both through ``/proc/<pid>``:
:func:`redis_process_identity` after the target start, and the log capture. The
capture holds a read-only handle on the Redis log, reached through
``/proc/<pid>/root``, from before the stop until after the exit. A
follower inside the container is killed with it and loses the final lines. The quiescence check reads the same log
through the same handle, before Redis is stopped.
"""

from __future__ import annotations

import base64
import hashlib
import json
import os
import re
import secrets
import stat
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

from scripts import candidate_preprod_migration_authority as authority
from scripts import candidate_preprod_migration_docker as docker_boundary
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_snapshot as snapshot
from scripts.candidate_manifest import (
    MANIFEST_FILE_NAME,
    RELEASE_COMPOSE_FILE_NAME,
    ManifestError,
    compute_manifest_sha256,
    load_manifest_file,
)
from scripts.candidate_preprod_migration_docker import IsolatedDocker, VolumeMount
from scripts.candidate_preprod_migration_guards import MigrationGuardError
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_REDIS_VOLUME,
)

REDIS_LOG_PATH = "/run/redis/replay-integrity.log"
_PROC = "/proc"
# The candidate entrypoint creates the log as root, so the redis user cannot replace it.
_LOG_OWNER_UID = 0
# Room the log needs for shutdown lines before it would exceed the guard's limit.
_SHUTDOWN_HEADROOM = 64 * 1024
_CONTAINER_ID_RE = re.compile(r"[0-9a-f]{64}\Z")
_PROCESS_FORMAT = "{{.Id}}|{{.State.Pid}}|{{.State.Running}}|{{.State.StartedAt}}|{{.RestartCount}}"
# How long the entrypoint may take to exec redis-server. Waiting repeats no action.
_REDIS_EXEC_TIMEOUT_SECONDS = 30
_REDIS_EXEC_POLL_SECONDS = 0.5
# How long to wait for Redis to write a snapshot on its own schedule (300 s with 100 changes).
SNAPSHOT_TIMEOUT_SECONDS = 600
_SNAPSHOT_POLL_SECONDS = 5
_INSPECTION_TIMEOUT_SECONDS = 90
# Docker bind-mounts this from its own root directory, even without a network.
DOCKER_ROOT_WITNESS = "/etc/hosts"
_PROBE_SOURCE = Path(__file__).with_name("candidate_preprod_migration_probe.py").read_bytes()
_PROJECT_LABEL = "com.docker.compose.project"
_SERVICE_LABEL = "com.docker.compose.service"


def tool_sha256() -> str:
    """Digest an operator approves as ``collector_sha256``. A claim, not attestation."""
    digest = hashlib.sha256()
    for path in (__file__, docker_boundary.__file__, snapshot.__file__):
        digest.update(Path(path).read_bytes())
    digest.update(_PROBE_SOURCE)
    return digest.hexdigest()


@dataclass(frozen=True)
class MigrationScope:
    """The closed set of resources one migration may name. No field has a default."""

    migration_id: str
    old_project: str
    old_network: str
    source_volume: str
    snapshot_name: str
    verifier_image: str

    def __post_init__(self) -> None:
        for name in ("migration_id", "old_project", "old_network", "source_volume", "snapshot_name"):
            docker_boundary.require_name(getattr(self, name), name)
        docker_boundary.require_pinned(self.verifier_image)
        if self.old_project == EXPECTED_COMPOSE_PROJECT or self.source_volume == self.target_volume:
            raise MigrationGuardError("source resources must differ from the target resources")

    @property
    def target_volume(self) -> str:
        return EXPECTED_RESOLVED_REDIS_VOLUME


class EvidenceSink:
    """Writes observation envelopes, and nothing else, into the authority directory."""

    def __init__(self, store: authority.MigrationStore, migration_id: str, clock: Callable[[], datetime]) -> None:
        self._store = store
        self._migration_id = migration_id
        self.clock = clock
        self._tool = tool_sha256()

    def now(self) -> str:
        return authority.format_timestamp(self.clock())

    def emit(self, kind: str, payload: Any) -> str:
        if kind not in authority.EVIDENCE_KINDS:
            raise MigrationGuardError("unknown evidence kind")
        return self._write(kind, payload)

    def preserve(self, label: str, payload: Any) -> str:
        """Keep a record of a refusal for human review. No step accepts it as evidence."""
        if label in authority.EVIDENCE_KINDS:
            raise MigrationGuardError("a diagnostic record must not carry an evidence kind")
        return self._write(label, payload)

    def _write(self, kind: str, payload: Any) -> str:
        name = f"{kind}-{secrets.token_hex(8)}"
        self._store.write(
            "evidence",
            f"{name}.json",
            {
                "schema_version": authority.SCHEMA_VERSION,
                "kind": kind,
                "migration_id": self._migration_id,
                "collector_sha256": self._tool,
                "observed_at": self.now(),
                "payload": payload,
            },
        )
        return name


# --- Candidate bundle --------------------------------------------------------


def canonical_directory(value: str, what: str) -> str:
    """An absolute, normalized, real directory with no symlink anywhere in its path."""
    path = PurePosixPath(value)
    if not (path.is_absolute() and str(path) == value and os.path.realpath(value) == value and os.path.isdir(value)):
        raise MigrationGuardError(f"{what} is not a canonical directory")
    return value


def _bundle_file(path: str) -> Path:
    if os.path.realpath(path) != path or not os.path.isfile(path):
        raise MigrationGuardError("a candidate bundle file is missing or is not a plain file")
    return Path(path)


def verified_manifest(bundle_dir: str) -> dict[str, Any]:
    """The bundle's manifest, once its files are verified against it.

    This shows internal consistency only. The caller decides whether it is the
    approved candidate.
    """
    canonical_directory(bundle_dir, "bundle directory")
    try:
        manifest = load_manifest_file(_bundle_file(f"{bundle_dir}/{MANIFEST_FILE_NAME}"))
    except ManifestError as exc:
        raise MigrationGuardError("candidate manifest is invalid") from exc
    listed = {RELEASE_COMPOSE_FILE_NAME: manifest["release_compose_sha256"], **manifest["files"]}
    for relative, digest in listed.items():
        try:
            content = _bundle_file(f"{bundle_dir}/{relative}").read_bytes()
        except OSError as exc:
            raise MigrationGuardError("a candidate bundle file cannot be read") from exc
        if hashlib.sha256(content).hexdigest() != digest:
            raise MigrationGuardError("a candidate bundle file does not match the manifest")
    return manifest


def bundle_identities(manifest: dict[str, Any]) -> dict[str, str]:
    redis = manifest["redis"]
    return {
        "candidate_id": manifest["candidate_id"],
        "manifest_sha256": compute_manifest_sha256(manifest),
        "compose_sha256": manifest["release_compose_sha256"],
        "redis_image": f"{redis['repository']}@{redis['index_digest']}",
    }


def bundle_app_images(manifest: dict[str, Any]) -> dict[str, tuple[str, str]]:
    """Map each ``WRITER_SERVICES`` entry to ``(pinned_ref, linux_arm64_digest)``."""
    images = manifest["images"]
    mapping = {
        "orchestrator": images["orchestrator"],
        "worker": images["worker"],
        "research-agent": images["research_agent"],
        "research-agent-2": images["research_agent"],
        "analysis-agent": images["analysis_agent"],
    }
    return {
        service: (f"{entry['repository']}@{entry['index_digest']}", entry["linux_arm64_digest"])
        for service, entry in mapping.items()
    }


# --- Shared observations -----------------------------------------------------


def _active(container: dict[str, Any]) -> bool:
    return not (container["running"] is False and container["restarting"] is False and container["paused"] is False)


def _service(container: dict[str, Any]) -> str:
    return (container["labels"] or {}).get(_SERVICE_LABEL) or container["name"].lstrip("/")


def _state(container: dict[str, Any]) -> dict[str, Any]:
    return {key: container[key] for key in ("running", "restarting", "paused")}


def active_attachers(docker: IsolatedDocker, volume: str) -> list[str]:
    return sorted(_service(c) for c in docker.containers(f"volume={volume}") if _active(c))


def volume_identity(docker: IsolatedDocker, name: str) -> dict[str, Any]:
    raw = docker.volume(name)
    labels = raw["labels"] or {}
    return {
        "name": raw["name"],
        "driver": raw["driver"],
        "scope": raw["scope"],
        "options": raw["options"] or {},  # Docker reports null for no driver options
        "compose_project": labels.get(_PROJECT_LABEL),
        "compose_volume": labels.get("com.docker.compose.volume"),
        "created_at": raw["created_at"],
    }


def _target_container(c: dict[str, Any], descriptor: Any) -> dict[str, Any]:
    """Project one inspection. ``None`` means unknown, which the guard refuses."""
    host = c.get("host_config")
    host = host if isinstance(host, dict) else None
    networks = c.get("networks")
    return {
        "id": c["id"],
        "name": c["name"],
        "image": c["image"],
        "project": (c["labels"] or {}).get(_PROJECT_LABEL),
        "service": (c["labels"] or {}).get(_SERVICE_LABEL),
        "status": c["status"],
        "network_mode": c["network_mode"],
        "networks": sorted(networks) if isinstance(networks, dict) else None,
        "entrypoint": c.get("config_entrypoint"),
        "command": c.get("config_cmd"),
        "mounts": [
            {
                "type": m.get("Type"),
                "name": m.get("Name"),
                # A volume's mountpoint is not reported; only bind sources are judged.
                "source": m.get("Source") if m.get("Type") == "bind" else None,
                "destination": m.get("Destination"),
                "read_write": m.get("RW"),
            }
            for m in c["mounts"]
        ],
        # Docker omits or nulls these when there are none.
        "tmpfs": None if host is None else host.get("Tmpfs") or {},
        "privileged": None if host is None else host.get("Privileged"),
        "cap_add": None if host is None else host.get("CapAdd") or [],
        "security_opt": None if host is None else host.get("SecurityOpt") or [],
        "restart_policy": c["restart_policy"],
        "user": c.get("config_user"),
        "image_manifest": _platform(descriptor),
    }


def _platform(descriptor: Any) -> dict[str, Any] | None:
    platform = descriptor.get("platform") if isinstance(descriptor, dict) else None
    if not isinstance(platform, dict):
        return None
    return {
        "digest": descriptor.get("digest"),
        "os": platform.get("os"),
        "architecture": platform.get("architecture"),
    }


def target_containers_active(docker: IsolatedDocker, volume: str) -> bool:
    """Whether anything in the target project or on its volume is up, or cannot be shown down."""
    return any(
        _active(c)
        for value in (f"volume={volume}", f"label={_PROJECT_LABEL}={EXPECTED_COMPOSE_PROJECT}")
        for c in docker.containers(value)
    )


def target_containers(docker: IsolatedDocker, volume: str) -> list[dict[str, Any]]:
    """Every container, running or not, that references the volume or is in the target project."""
    found = {
        c["id"]: c
        for value in (f"volume={volume}", f"label={_PROJECT_LABEL}={EXPECTED_COMPOSE_PROJECT}")
        for c in docker.containers(value)
    }
    return [_target_container(c, docker.image_manifest(ident)) for ident, c in sorted(found.items())]


def target_project_containers(docker: IsolatedDocker) -> list[dict[str, Any]]:
    """Every target-project application container in ``WRITER_SERVICES``."""
    found = docker.containers(f"label={_PROJECT_LABEL}={EXPECTED_COMPOSE_PROJECT}")
    apps = [c for c in found if _service(c) in guards.WRITER_SERVICES]
    result: list[dict[str, Any]] = []
    for c in sorted(apps, key=lambda item: item["id"]):
        projected = _target_container(c, docker.image_manifest(c["id"]))
        result.append(
            {
                "id": projected["id"],
                "project": projected["project"],
                "service": projected["service"],
                "status": projected["status"],
                "image": projected["image"],
                "image_manifest": projected["image_manifest"],
                "networks": projected["networks"],
                "mounts": projected["mounts"],
                "restart_policy": projected["restart_policy"],
                **_state(c),
            }
        )
    return result


def target_observation(docker: IsolatedDocker, volume: str) -> dict[str, Any]:
    return {
        **volume_identity(docker, volume),
        "active_attachers": active_attachers(docker, volume),
        "containers": target_containers(docker, volume),
    }


def old_services(docker: IsolatedDocker, scope: MigrationScope) -> dict[str, dict[str, Any]]:
    """Exactly one container for each of the six old services, or a refusal."""
    found = docker.containers(f"label={_PROJECT_LABEL}={scope.old_project}")
    services = {_service(c): c for c in found}
    if len(found) != len(guards.OLD_SERVICES) or set(services) != set(guards.OLD_SERVICES):
        raise MigrationGuardError("old project does not hold exactly one container per expected service")
    return services


def _probe(docker: IsolatedDocker, scope: MigrationScope, role: str, mounts: list, args: list[str]) -> Any:
    code, out = docker.run_once(
        migration_id=scope.migration_id,
        role=role,
        image=scope.verifier_image,
        entrypoint="python3",
        args=["-I", "-B", "-", *args],
        mounts=mounts,
        stdin=_PROBE_SOURCE,
    )
    if code != 0:
        raise MigrationGuardError(f"{role} probe failed")
    try:
        return json.loads(out)
    except ValueError as exc:
        raise MigrationGuardError(f"{role} probe output is malformed") from exc


def _read_volume(docker: IsolatedDocker, scope: MigrationScope, role: str, volume: str, args: list[str]) -> Any:
    before = volume_identity(docker, volume)
    result = _probe(docker, scope, role, [VolumeMount(volume, "/src", True)], args)
    if volume_identity(docker, volume) != before:
        raise MigrationGuardError("volume changed identity while it was inspected")
    return result


# --- Controller interfaces ---------------------------------------------------


class _Collector:
    def __init__(self, docker: IsolatedDocker, scope: MigrationScope, sink: EvidenceSink) -> None:
        self._docker = docker
        self._scope = scope
        self._sink = sink

    @property
    def verifier_image(self) -> str:
        return self._scope.verifier_image


class BundleCollector(_Collector):
    """Observed before any mutation, so that an unusable candidate stops nothing.

    It refuses, without writing evidence, a bundle whose files do not match its
    manifest or an engine that cannot show the manifest's arm64 image locally.
    The authority then judges the reported identities. The platform result is
    not part of the evidence.
    """

    def __init__(self, docker: IsolatedDocker, scope: MigrationScope, sink: EvidenceSink, bundle_dir: str) -> None:
        super().__init__(docker, scope, sink)
        self._bundle_dir = bundle_dir

    def candidate_bundle(self) -> str:
        manifest = verified_manifest(self._bundle_dir)
        identities = bundle_identities(manifest)
        descriptor = self._docker.selected_manifest(
            migration_id=self._scope.migration_id, image=identities["redis_image"]
        )
        guards.validate_platform(_platform(descriptor), manifest_digest=manifest["redis"]["linux_arm64_digest"])
        return self._sink.emit("candidate-bundle", identities)


class DockerDeploymentObserver(_Collector):
    def __init__(
        self, docker: IsolatedDocker, scope: MigrationScope, sink: EvidenceSink, maintenance: Callable[[], str]
    ) -> None:
        super().__init__(docker, scope, sink)
        self.maintenance = maintenance

    def target_absence(self) -> str:
        project = self._docker.containers(f"label={_PROJECT_LABEL}={EXPECTED_COMPOSE_PROJECT}")
        return self._sink.emit(
            "target-absence",
            {
                "target_volume_exists": self._scope.target_volume in self._docker.volume_names(),
                "target_project_containers": sorted(_service(c) for c in project),
            },
        )

    def _restart_policies(self, kind: str) -> str:
        services = old_services(self._docker, self._scope)
        return self._sink.emit(kind, {name: c["restart_policy"] for name, c in services.items()})

    def original_restart_policies(self) -> str:
        services = old_services(self._docker, self._scope)
        return self._sink.emit(
            "original-restart-policies",
            {n: {"container_id": c["id"], "restart_policy": c["restart_policy"]} for n, c in services.items()},
        )

    def observed_restart_policies(self) -> str:
        return self._restart_policies("observed-restart-policies")

    def _writer_states(self) -> dict[str, Any]:
        services = old_services(self._docker, self._scope)
        return {name: _state(services[name]) for name in guards.WRITER_SERVICES}

    def writers(self) -> str:
        network = self._docker.containers(f"network={self._scope.old_network}")
        return self._sink.emit(
            "writers",
            {
                "writers": self._writer_states(),
                "old_network_running_services": sorted(_service(c) for c in network if _active(c)),
                "source_volume_active_attachers": active_attachers(self._docker, self._scope.source_volume),
            },
        )

    def detached(self) -> str:
        redis = old_services(self._docker, self._scope)["redis"]
        return self._sink.emit(
            "detached",
            {
                "redis": _state(redis),
                "active_attachers": active_attachers(self._docker, self._scope.source_volume),
            },
        )

    def writers_stopped(self) -> str:
        return self._sink.emit("writers-stopped", self._writer_states())


class DockerVolumeCollector(_Collector):
    def source_volume(self) -> str:
        return self._sink.emit("source-volume", volume_identity(self._docker, self._scope.source_volume))

    def empty_target(self) -> str:
        target = self._scope.target_volume
        observed = target_observation(self._docker, target)  # before our own probe attaches
        listing = _read_volume(self._docker, self._scope, "empty-target", target, ["entries", "/src"])
        return self._sink.emit("empty-target", {**observed, **listing})

    def target_volume(self) -> str:
        target = self._scope.target_volume
        return self._sink.emit("target-volume", target_observation(self._docker, target))


class DockerInventoryCollector(_Collector):
    def _inventory(self, kind: str, volume: str) -> str:
        args = ["inventory", self._scope.snapshot_name, "/src"]
        (result,) = _read_volume(self._docker, self._scope, kind, volume, args)
        return self._sink.emit(kind, result)

    def source_inventory(self) -> str:
        return self._inventory("source-inventory", self._scope.source_volume)

    def target_inventory(self) -> str:
        return self._inventory("target-inventory", self._scope.target_volume)

    def capacity(self) -> str:
        args = ["capacity", "/src", DOCKER_ROOT_WITNESS]
        result = _read_volume(self._docker, self._scope, "capacity", self._scope.source_volume, args)
        return self._sink.emit("capacity", result)


class VolumeVerifier(_Collector):
    """Read-only judge: reads both volumes in its own container, apart from the mover."""

    def __init__(
        self, docker: IsolatedDocker, scope: MigrationScope, sink: EvidenceSink, topology: guards.TopologyPolicy
    ) -> None:
        super().__init__(docker, scope, sink)
        self._topology = topology

    def verdict(self) -> str:
        source, target = self._scope.source_volume, self._scope.target_volume
        identity = volume_identity(self._docker, target)
        volume_identity(self._docker, source)  # a missing volume must not be created by the mount
        trees = _probe(
            self._docker,
            self._scope,
            "verifier",
            [VolumeMount(source, "/src", True), VolumeMount(target, "/dst", True)],
            ["inventory", self._scope.snapshot_name, "/src", "/dst"],
        )
        if volume_identity(self._docker, target) != identity:
            raise MigrationGuardError("target volume changed identity during verification")
        before, after = (guards.validate_topology(tree, self._topology) for tree in trees)
        return self._sink.emit(
            "verifier-verdict",
            {
                "verdict": "PASS" if before == after else "FAIL",
                "migration_id": self._scope.migration_id,
                "volume_name": target,
                "volume_created_at": identity["created_at"],
                "source_digest": before.digest,
                "target_digest": after.digest,
            },
        )


def _on_linux_as_root() -> bool:
    return sys.platform == "linux" and os.geteuid() == 0


def _read_at(directory: int, name: str) -> str:
    with os.fdopen(os.open(name, os.O_RDONLY, dir_fd=directory), encoding="utf-8", errors="replace") as handle:
        return handle.read()


def _open_redis_log(container_id: str, pid: int) -> int:
    """Return a read-only fd for :data:`REDIS_LOG_PATH` inside the container that owns ``pid``.

    Takes an identity, never a path. Every lookup goes through one handle on
    ``/proc/<pid>``, which stays bound to that process, so a reused PID cannot
    be substituted. Below the container root no symlink is followed.
    """
    log = PurePosixPath(REDIS_LOG_PATH)
    log_dir = str(log.parent)
    opened: list[int] = []
    try:
        opened.append(os.open(f"{_PROC}/{pid}", os.O_RDONLY | os.O_DIRECTORY))
        process = opened[0]
        _require_container_process(process, container_id)
        mounts = [
            line.split()
            for line in _read_at(process, "mountinfo").splitlines()
            if line.split()[4] == log_dir or line.split()[4].startswith(f"{log_dir}/")
        ]
        if len(mounts) != 1 or mounts[0][4] != log_dir or mounts[0][mounts[0].index("-") + 1] != "tmpfs":
            raise MigrationGuardError("redis log directory is not exactly one tmpfs mount")
        # "root" is the kernel's reference to the container filesystem and must be followed.
        opened.append(os.open("root", os.O_RDONLY | os.O_DIRECTORY, dir_fd=process))
        for part in log.parent.parts[1:]:
            opened.append(os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=opened[-1]))
        fd = os.open(log.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=opened[-1])
        opened.append(fd)
        info = os.fstat(fd)
        if not (
            stat.S_ISREG(info.st_mode)
            and info.st_nlink == 1
            and info.st_uid == _LOG_OWNER_UID
            and not info.st_mode & stat.S_IWOTH
            and f"{os.major(info.st_dev)}:{os.minor(info.st_dev)}" == mounts[0][2]
        ):
            raise MigrationGuardError("redis log is not the expected file on that tmpfs")
        return opened.pop()
    except (OSError, IndexError, ValueError) as exc:
        if isinstance(exc, MigrationGuardError):
            raise
        raise MigrationGuardError("redis log could not be opened safely") from exc
    finally:
        for descriptor in opened:
            os.close(descriptor)


def require_process_access() -> None:
    if not _on_linux_as_root():
        raise MigrationGuardError("process inspection needs root on the Linux Docker host")


def _running_process(docker: IsolatedDocker, container_id: str) -> tuple[int, str]:
    """``(host pid, start time)`` of exactly this running container."""
    out = docker.text("inspect", "--type", "container", "--format", _PROCESS_FORMAT, container_id)
    fields = out.strip().split("|")
    if len(fields) != 5 or fields[0] != container_id or fields[2] != "true" or not fields[1].isdigit():
        raise MigrationGuardError("redis process could not be identified")
    if int(fields[1]) <= 1:
        raise MigrationGuardError("redis process could not be identified")
    return int(fields[1]), fields[3]


def _require_container_process(process: int, container_id: str) -> None:
    if not re.search(rf"(?<![0-9a-f]){container_id}(?![0-9a-f])", _read_at(process, "cgroup")):
        raise MigrationGuardError("redis process does not belong to the expected container")


def _restart_count(docker: IsolatedDocker, container_id: str) -> str:
    out = docker.text("inspect", "--type", "container", "--format", _PROCESS_FORMAT, container_id)
    return out.strip().split("|")[-1]


def _process_status(process: int) -> tuple[int, str, list[int], list[int]]:
    """``(start time, name, uids, gids)``; the start time is field 22 of ``stat``, in clock ticks."""
    start_time = int(_read_at(process, "stat").rsplit(")", 1)[1].split()[19])
    status = dict(line.split(":", 1) for line in _read_at(process, "status").splitlines() if ":" in line)
    uids = [int(value) for value in status["Uid"].split()]
    gids = [int(value) for value in status["Gid"].split()]
    return start_time, _read_at(process, "comm").strip(), uids, gids


def redis_process_identity(docker: IsolatedDocker, container_id: str) -> dict[str, Any] | None:
    """One observation of the container's main process; ``None`` until it is redis-server.

    Read from the host, through one handle on ``/proc/<pid>``, so a reused pid
    cannot answer. The process must be unchanged after the reads, and Docker
    must not have restarted the container. The expected ids are those of the
    redis account in the container's own ``/etc/passwd``.
    """
    running = _running_process(docker, container_id)
    opened: list[int] = []
    try:
        opened.append(os.open(f"{_PROC}/{running[0]}", os.O_RDONLY | os.O_DIRECTORY))
        process = opened[0]
        _require_container_process(process, container_id)
        first = _process_status(process)
        start_time, comm, uids, gids = first
        if comm != guards.REDIS_PROCESS:
            return None
        opened.append(os.open("root", os.O_RDONLY | os.O_DIRECTORY, dir_fd=process))
        opened.append(os.open("etc", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=opened[-1]))
        opened.append(os.open("passwd", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=opened[-1]))
        with os.fdopen(opened.pop(), encoding="utf-8", errors="replace") as handle:
            accounts = [line.split(":") for line in handle.read().splitlines()]
        ((redis_uid, redis_gid),) = [(int(a[2]), int(a[3])) for a in accounts if a[0] == guards.REDIS_ACCOUNT]
        if (
            _process_status(process) != first
            or _running_process(docker, container_id) != running
            or _restart_count(docker, container_id) != "0"
        ):
            raise MigrationGuardError("the redis process changed or was restarted")
    except MigrationGuardError:
        raise
    except (OSError, KeyError, IndexError, ValueError) as exc:
        raise MigrationGuardError("redis process identity could not be read") from exc
    finally:
        for descriptor in opened:
            os.close(descriptor)
    return {
        "container_id": container_id,
        "pid": running[0],
        "start_time": start_time,
        "comm": comm,
        "uids": uids,
        "gids": gids,
        "redis_uid": redis_uid,
        "redis_gid": redis_gid,
    }


class TargetProcessCollector(_Collector):
    """After the start: what is actually running in the target container."""

    def __init__(
        self,
        docker: IsolatedDocker,
        scope: MigrationScope,
        sink: EvidenceSink,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(docker, scope, sink)
        self._monotonic = monotonic
        self._sleep = sleep

    def redis_process(self, container_id: str) -> str:
        require_process_access()
        deadline = self._monotonic() + _REDIS_EXEC_TIMEOUT_SECONDS
        while (observed := redis_process_identity(self._docker, container_id)) is None:
            if self._monotonic() >= deadline:
                raise MigrationGuardError("redis-server was not observed; the target may still be running")
            self._sleep(_REDIS_EXEC_POLL_SECONDS)
        return self._sink.emit("redis-process", observed)


def _default_orchestrator_health() -> tuple[int, str]:
    """Query the loopback orchestrator ``/health`` endpoint defined in compose.yaml."""
    try:
        with urllib.request.urlopen("http://127.0.0.1:8080/health", timeout=3) as resp:
            status = getattr(resp, "status", resp.getcode())
            body = json.loads(resp.read(4096).decode("utf-8"))
            if isinstance(body, dict) and isinstance(body.get("status"), str):
                return int(status), body["status"]
            return int(status), "invalid"
    except (urllib.error.URLError, OSError, ValueError):
        return 0, "unreachable"


def _parse_restart_count(raw: str) -> int:
    try:
        return int(raw)
    except ValueError as exc:
        raise MigrationGuardError("container restart count is malformed") from exc


def _aof_enabled(cmd: Any) -> bool:
    if not isinstance(cmd, list):
        return False
    for idx, token in enumerate(cmd[:-1]):
        if token == "--appendonly" and cmd[idx + 1] == "yes":
            return True
    return False


class TargetApplicationCollector(_Collector):
    """Target Redis health, orchestrator readiness, and local validation."""

    def __init__(
        self,
        docker: IsolatedDocker,
        scope: MigrationScope,
        sink: EvidenceSink,
        *,
        secret_root: str,
        check_orchestrator_health: Callable[[], tuple[int, str]] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(docker, scope, sink)
        self._secret_root = canonical_directory(secret_root, "secret root")
        self._check_orchestrator_health = check_orchestrator_health or _default_orchestrator_health
        self._monotonic = monotonic
        self._sleep = sleep

    @property
    def secret_root(self) -> str:
        return self._secret_root

    def _container_health(self, container_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
        containers = self._docker.containers(f"id={container_id}")
        if len(containers) != 1 or containers[0]["id"] != container_id:
            raise MigrationGuardError("target container was not found")
        c = containers[0]
        health = self._docker.text(
            "inspect", "--type", "container", "--format", "{{if .State.Health}}{{.State.Health.Status}}{{end}}",
            container_id,
        ).strip()  # fmt: skip
        restarts = _parse_restart_count(_restart_count(self._docker, container_id))
        return (
            {
                **_state(c),
                "health_status": health or "unknown",
                "restart_count": restarts,
            },
            c,
        )

    def target_redis_health(self, container_id: str) -> str:
        deadline = self._monotonic() + _REDIS_EXEC_TIMEOUT_SECONDS
        state, raw = self._container_health(container_id)
        while state["health_status"] != "healthy":
            if state["running"] is not True or state["restarting"] is not False or state["paused"] is True:
                raise MigrationGuardError("target redis stopped or paused before becoming healthy")
            if self._monotonic() >= deadline:
                raise MigrationGuardError("target redis did not become healthy within timeout")
            self._sleep(_REDIS_EXEC_POLL_SECONDS)
            state, raw = self._container_health(container_id)
        return self._sink.emit(
            "target-redis-health",
            {
                "container_id": container_id,
                **state,
                "aof_enabled": _aof_enabled(raw.get("config_cmd")),
            },
        )

    def orchestrator_ready(self) -> str:
        deadline = self._monotonic() + _REDIS_EXEC_TIMEOUT_SECONDS
        while True:
            apps = {c["service"]: c for c in target_project_containers(self._docker)}
            orch = apps.get("orchestrator")
            if orch is None:
                raise MigrationGuardError("target orchestrator container was not found")
            state, _ = self._container_health(orch["id"])
            if state["running"] is not True or state["restarting"] is not False or state["paused"] is True:
                raise MigrationGuardError("target orchestrator stopped or paused before becoming ready")
            http_status, payload_status = self._check_orchestrator_health()
            if state["health_status"] == "healthy" and http_status == 200 and payload_status == "ok":
                return self._sink.emit(
                    "target-orchestrator-ready",
                    {
                        "container_id": orch["id"],
                        **state,
                        "http_status": http_status,
                        "health_payload_status": payload_status,
                    },
                )
            if self._monotonic() >= deadline:
                raise MigrationGuardError("target orchestrator did not become ready within timeout")
            self._sleep(_REDIS_EXEC_POLL_SECONDS)

    def target_application_validation(self, redis_container_id: str) -> str:
        services = old_services(self._docker, self._scope)
        old_writers = {name: _state(services[name]) for name in guards.WRITER_SERVICES}
        return self._sink.emit(
            "target-application-validation",
            {
                "redis_container_id": redis_container_id,
                "containers": target_project_containers(self._docker),
                "old_writers": old_writers,
            },
        )


def _read_log(fd: int) -> bytes:
    """Read from the start, stopping once past the guard's limit."""
    data = b""
    while len(data) <= guards.MAX_CAPTURED_LOG_CHARS and (chunk := os.pread(fd, 65536, len(data))):
        data += chunk
    return data


class QuiescenceCollector(_Collector):
    """With the orchestrator stopped, report a later snapshot and the task records in it.

    It reads the running Redis log as :class:`CleanStopCapture` does, and reads
    the source volume only through a read-only mount in a one-shot container. It
    changes nothing in the old stack, waits once, inspects once, and preserves a
    record of any refusal.
    """

    def __init__(
        self,
        docker: IsolatedDocker,
        scope: MigrationScope,
        sink: EvidenceSink,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        super().__init__(docker, scope, sink)
        self._monotonic = monotonic
        self._sleep = sleep
        self._attempted = False
        self._records: Any = None

    def quiescence(self, redis_image: str) -> str:
        if self._attempted:
            raise MigrationGuardError("quiescence was already observed once")
        self._attempted = True
        observed: dict[str, Any] = {}
        try:
            payload = self._collect(redis_image, observed)
        except MigrationGuardError as refusal:
            try:
                self._sink.preserve("quiescence-refusal", {"reason": str(refusal), **observed})
            except MigrationGuardError:
                refusal.add_note("the refusal record could not be written")
            raise
        self._records = payload["records"]
        return self._sink.emit("quiescence", payload)

    def preserve_refusal(self, observation: str, reason: str, interruption: Mapping[str, Any]) -> None:
        """Record why the authority refused ``observation``, naming any task it showed as working."""
        records = self._records if isinstance(self._records, dict) else {}
        working = records.get("working")
        self._sink.preserve(
            "quiescence-refusal",
            {
                "reason": reason,
                "evidence": observation,
                "working_task_ids": sorted(working) if isinstance(working, dict) else [],
                "interruption": dict(interruption),
            },
        )

    def _orchestrator(self) -> dict[str, Any]:
        container = old_services(self._docker, self._scope)["orchestrator"]
        fields = ("running", "restarting", "paused", "exit_code", "oom_killed", "finished_at")
        return {"container_id": container["id"], **{key: container[key] for key in fields}}

    def _collect(self, redis_image: str, observed: dict[str, Any]) -> dict[str, Any]:
        require_process_access()
        orchestrator = observed["orchestrator"] = self._orchestrator()
        if orchestrator["running"] is not False or orchestrator["restarting"] is not False:
            raise MigrationGuardError("the orchestrator is not stopped")
        stopped = guards._time(orchestrator["finished_at"], "orchestrator finished_at")
        redis = old_services(self._docker, self._scope)["redis"]
        data = [m.get("Name") for m in redis["mounts"] if m.get("Destination") == "/data"]
        if redis["running"] is not True or data != [self._scope.source_volume]:
            raise MigrationGuardError("old redis is not running on the source volume")
        source = volume_identity(self._docker, self._scope.source_volume)
        process = _running_process(self._docker, redis["id"])
        fd = _open_redis_log(redis["id"], process[0])
        try:

            def saves() -> list[datetime]:
                log = _read_log(fd)
                if len(log) > guards.MAX_CAPTURED_LOG_CHARS:
                    raise MigrationGuardError("redis log is too large to read")
                # Only a save started in a later second can write a file that proves it.
                return [
                    at
                    for at in snapshot.completed_saves(log.decode("utf-8", "replace"))
                    if int(at.timestamp()) > int(stopped.timestamp())
                ]

            deadline = self._monotonic() + SNAPSHOT_TIMEOUT_SECONDS
            while not saves():
                if _running_process(self._docker, redis["id"]) != process:
                    raise MigrationGuardError("redis process changed while waiting for a snapshot")
                if self._monotonic() >= deadline:
                    raise MigrationGuardError("no snapshot started after the orchestrator stop within the limit")
                self._sleep(_SNAPSHOT_POLL_SECONDS)

            report = observed["inspection"] = self._inspect(redis_image)
            try:
                created = snapshot.rdb_created_at(base64.b64decode(report["header"], validate=True))
                identity = {"sha256": report["sha256"], "bytes": report["bytes"], "created_at_epoch": created}
                records = report["records"]
            except (KeyError, TypeError, ValueError) as exc:
                raise MigrationGuardError("snapshot inspection output is malformed") from exc
            matching = [at for at in saves() if 0 <= created - int(at.timestamp()) <= 1]
        finally:
            os.close(fd)
        if len(matching) != 1:
            raise MigrationGuardError("the inspected snapshot cannot be tied to a save that followed the stop")
        if (
            self._orchestrator() != orchestrator
            or _running_process(self._docker, redis["id"]) != process
            or volume_identity(self._docker, self._scope.source_volume) != source
        ):
            raise MigrationGuardError("the old stack changed during the quiescence check")
        return {
            "orchestrator": orchestrator,
            "snapshot": identity,
            "save": {"started_at": authority.format_timestamp(matching[0])},
            "records": records,
        }

    def _inspect(self, redis_image: str) -> dict[str, Any]:
        args, script = snapshot.inspection_invocation(self._scope.snapshot_name)
        code, out = self._docker.run_once(
            migration_id=self._scope.migration_id,
            role="quiescence",
            image=redis_image,
            entrypoint="sh",
            args=args,
            mounts=[VolumeMount(self._scope.source_volume, "/src", True)],
            tmpfs={snapshot.SCRATCH_PATH: snapshot.SCRATCH_OPTIONS},
            stdin=script,
            timeout=_INSPECTION_TIMEOUT_SECONDS,
        )
        if code != 0:
            raise MigrationGuardError(f"snapshot inspection failed with exit code {code}")
        try:
            report = json.loads(out)
        except ValueError as exc:
            raise MigrationGuardError("snapshot inspection output is malformed") from exc
        if not isinstance(report, dict):
            raise MigrationGuardError("snapshot inspection output is malformed")
        return report


class CleanStopCapture(_Collector):
    """Hold the Redis log open, stop Redis once, and report what was seen.

    ``stop_redis`` is the controller action; ``clean_stop`` then reports it.
    """

    def __init__(self, docker: IsolatedDocker, scope: MigrationScope, sink: EvidenceSink) -> None:
        super().__init__(docker, scope, sink)
        self._attempted = False
        self._observed: dict[str, Any] | None = None

    def stop_redis(self) -> None:
        if self._attempted:
            raise MigrationGuardError("redis stop was already attempted")
        self._attempted = True
        redis = old_services(self._docker, self._scope)["redis"]
        data = [m.get("Name") for m in redis["mounts"] if m.get("Destination") == "/data"]
        if redis["running"] is not True or data != [self._scope.source_volume]:
            raise MigrationGuardError("old redis is not running on the source volume")
        if not _on_linux_as_root():
            raise MigrationGuardError("redis log capture needs root on the Linux Docker host")
        ident = redis["id"]
        if not _CONTAINER_ID_RE.fullmatch(ident):
            raise MigrationGuardError("redis container id is not a full id")
        process = _running_process(self._docker, ident)
        fd = _open_redis_log(ident, process[0])
        try:
            initial = _read_log(fd)
            if not 0 < len(initial) <= guards.MAX_CAPTURED_LOG_CHARS - _SHUTDOWN_HEADROOM:
                raise MigrationGuardError("redis log is empty or too large to capture; redis was not stopped")
            if _running_process(self._docker, ident) != process:
                raise MigrationGuardError("redis process changed while the log was opened")
            attached, requested = self._sink.now(), self._sink.now()
            timeout = guards.REQUIRED_STOP_TIMEOUT_SECONDS
            self._docker.text("stop", "-t", str(timeout), ident, timeout=timeout + 30)
            (after,) = self._docker.containers(f"id={ident}")
            try:
                final, info = _read_log(fd), os.fstat(fd)
                complete = len(final) == info.st_size and info.st_nlink == 1 and final.startswith(initial)
            except OSError:
                final, complete = b"", False
        finally:
            os.close(fd)
        exited = after["running"] is False and after["restarting"] is False
        self._observed = {
            "stop_timeout_seconds": guards.REQUIRED_STOP_TIMEOUT_SECONDS,
            "log_capture_attached_at": attached,
            "stop_requested_at": requested,
            "finished_at": after["finished_at"],
            "exit_code": after["exit_code"],
            "oom_killed": after["oom_killed"],
            "capture_end_reason": "container_exited" if exited and complete else "unknown",
            "captured_log": final.decode("utf-8", "replace"),
        }

    def clean_stop(self) -> str:
        if self._observed is None:
            raise MigrationGuardError("no observed redis stop to report")
        observed, self._observed = self._observed, None
        return self._sink.emit("clean-stop", observed)


# --- Recovery ----------------------------------------------------------------


def host_booted_at() -> str:
    """This host's boot time, from the kernel's ``btime``."""
    try:
        lines = (Path(_PROC) / "stat").read_text().splitlines()
        (seconds,) = [int(line.split()[1]) for line in lines if line.startswith("btime ")]
        return authority.format_timestamp(datetime.fromtimestamp(seconds, UTC))
    except (OSError, ValueError, IndexError) as exc:
        raise MigrationGuardError("host boot time cannot be read") from exc


class RecoveryCollector(_Collector):
    """Read-only: what Docker holds now, for reconciliation and restoration."""

    def recovery_state(self) -> str:
        require_process_access()  # the boot time must be that of the Docker host
        docker, target = self._docker, self._scope.target_volume
        services = old_services(docker, self._scope)
        attached = {
            c["id"]: c
            for value in (f"volume={target}", f"label={_PROJECT_LABEL}={EXPECTED_COMPOSE_PROJECT}")
            for c in docker.containers(value)
        }
        return self._sink.emit(
            "recovery-observation",
            {
                "host_booted_at": host_booted_at(),
                "old_services": {
                    name: {"container_id": c["id"], "restart_policy": c["restart_policy"], **_state(c)}
                    for name, c in services.items()
                },
                "source_volume": volume_identity(docker, self._scope.source_volume),
                "source_attachers": active_attachers(docker, self._scope.source_volume),
                "target_volume": volume_identity(docker, target) if target in docker.volume_names() else None,
                "target_containers": [
                    {"id": ident, "service": _service(c), "status": c["status"], **_state(c)}
                    for ident, c in sorted(attached.items())
                ],
                "target_attachers": active_attachers(docker, target),
            },
        )
