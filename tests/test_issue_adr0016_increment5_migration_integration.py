"""ADR-0016 Increment 5 M1 Increment 4: collectors, mover, and Docker boundary.

No Docker or Redis runs. ``SimulatedDocker`` answers the CLI calls from an
in-memory world, volumes and the host's ``/proc`` entry for Redis are temporary
directories, the real probe source runs on them in a subprocess, and ``cp`` is
simulated by ``copytree``. This shows
how the adapters, controller, and authority fit together. It proves nothing
about Docker, GNU cp, Redis, or a host.
"""

from __future__ import annotations

import ast
import base64
import hashlib
import itertools
import json
import os
import shutil
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from typing import IO, Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_docker as boundary
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_mover as mover
from scripts import candidate_preprod_migration_probe as probe
from scripts import candidate_preprod_migration_source as source
from scripts import candidate_preprod_migration_target as target
from scripts.candidate_manifest import RUNTIME_SUPPORT_FILES, compute_manifest_sha256
from tests.test_candidate_bundle_contracts import make_manifest
from tests.test_issue_adr0016_increment5_migration_authority import (
    CREATED,
    MAINTENANCE,
    MIGRATION_ID,
    POLICY,
    READY,
    REDIS_IMAGE,
    Harness,
    root,  # noqa: F401 - pytest fixture
)

SOURCE_VOLUME = "old-synthetic_redis_data"
TARGET_VOLUME = "autonomous-agent-lab_redis_data"
VERIFIER_IMAGE = "docker.io/library/python@sha256:" + "ef" * 32
# os.listxattr is Linux-only; without it the probe reports "unknown" and the guards refuse.
XATTR_SHIM = b"import os\nif not hasattr(os, 'listxattr'): os.listxattr = lambda fd: []\n"


REDIS_PID = 4242
TARGET_PID = 5252
ARM64_MANIFEST = make_manifest()["redis"]["linux_arm64_digest"]
STARTUP_LINE = b"synthetic redis started\n"
COMPOSE_FILE = b"synthetic compose file\n"
SUPPORT_FILE = b"synthetic support file\n"


def _bundle_manifest() -> dict[str, Any]:
    digest = hashlib.sha256(SUPPORT_FILE).hexdigest()
    manifest = make_manifest(
        release_compose_sha256=hashlib.sha256(COMPOSE_FILE).hexdigest(),
        files=dict.fromkeys(RUNTIME_SUPPORT_FILES, digest),
    )
    repository, _, index = REDIS_IMAGE.partition("@")
    manifest["redis"].update(repository=repository, index_digest=index)
    manifest["rollback"].update(redis_index_digest=index, redis_acl_template_sha256=digest)
    return manifest


def _id(service: str) -> str:
    return hashlib.sha256(service.encode()).hexdigest()


class LossyFollower:
    """A follower inside the container: killed with it before it reads the last lines."""

    def poll(self) -> int | None:
        return None

    def wait(self, timeout: float) -> int:
        return 137

    def kill(self) -> None:
        pass


class SimulatedDocker:
    def __init__(self, harness: Harness, base: Path) -> None:
        self.h = harness
        self.base = base
        self.commands: list[list[str]] = []
        self.volumes: dict[str, dict[str, Any]] = {}
        self.containers: dict[str, dict[str, Any]] = {}
        self.cp_exit = 0
        self.endpoint = "unix:///synthetic.sock"
        self.removal_works = True
        # (command, container id) pairs that fail, or succeed without taking effect.
        self.failing: set[tuple[str, str]] = set()
        self.ineffective: set[tuple[str, str]] = set()
        # Containers that ignore SIGTERM and are killed when the stop times out.
        self.stubborn: set[str] = set()
        self.audit_override: dict[str, Any] = {}
        self.shutdown_lines = f"{READY}\n".encode()
        self.saves_after_stop = True
        self.snapshot_created = harness.now
        self.records: dict[str, Any] = {
            "dbsize": 3,
            "claims": {},
            "working": {},
            "status_counts": {"completed": 1},
            "unreadable_claims": 0,
            "unreadable_statuses": 0,
        }
        base.mkdir()
        # The started target's main process, as /proc would show it.
        self.redis_process = {"comm": "redis-server", "uid": 999, "gid": 1000}
        # What the engine reports for the local image; ``absent`` means never pulled.
        self.image_absent = False
        self.image_platform: Any = {"digest": ARM64_MANIFEST, "platform": {"os": "linux", "architecture": "arm64"}}
        (base / "hosts").write_text("synthetic\n")
        self.bundle = base / "bundle"
        self.secret_root = base / "secrets"  # left empty: no secret file is ever opened
        (self.bundle / "runtime-support").mkdir(parents=True)
        self.secret_root.mkdir()
        (self.bundle / "compose.release.yaml").write_bytes(COMPOSE_FILE)
        (self.bundle / "candidate-manifest.json").write_text(json.dumps(_bundle_manifest()))
        for name in RUNTIME_SUPPORT_FILES:
            (self.bundle / name).write_bytes(SUPPORT_FILE)
        self.add_volume(SOURCE_VOLUME, "old-synthetic", CREATED)
        self._populate(base / SOURCE_VOLUME)
        for service in guards.OLD_SERVICES:
            mounts = []
            if service == "redis":
                mounts = [{"Type": "volume", "Name": SOURCE_VOLUME, "Destination": "/data", "RW": True}]
            self.containers[f"old-{service}"] = self._container(
                f"old-{service}",
                labels={"com.docker.compose.project": "old-synthetic", "com.docker.compose.service": service},
                mounts=mounts,
                running=True,
                restart_policy="unless-stopped",
            )
            self.containers[f"old-{service}"]["id"] = _id(service)
        self.log = self._host_process()

    # --- host ------------------------------------------------------------

    def _host_process(self) -> Path:
        """The parts of ``/proc/<redis pid>`` that the log capture reads."""
        process = self.base / "proc" / str(REDIS_PID)
        log = process / "root" / "run" / "redis" / "replay-integrity.log"
        log.parent.mkdir(parents=True)
        log.write_bytes(STARTUP_LINE)
        log.chmod(0o660)
        (process / "cgroup").write_text(f"0::/system.slice/docker-{_id('redis')}.scope\n")
        device = log.stat().st_dev
        (process / "mountinfo").write_text(
            f"402 392 {os.major(device)}:{os.minor(device)} / /run/redis rw,nosuid - tmpfs tmpfs rw\n"
        )
        return log

    def _find(self, ref: str) -> dict[str, Any]:
        return self.containers.get(ref) or next(c for c in self.containers.values() if c["id"] == ref)

    # --- world -----------------------------------------------------------

    def add_volume(self, name: str, project: str, created: str) -> None:
        (self.base / name).mkdir()
        labels = {"com.docker.compose.project": project, "com.docker.compose.volume": "redis_data"}
        self.volumes[name] = {
            "name": name, "driver": "local", "scope": "local", "options": None,
            "labels": labels, "created_at": created,
        }  # fmt: skip

    def _populate(self, volume: Path) -> None:
        aof = volume / "appendonlydir"
        aof.mkdir()
        (volume / "dump.rdb").write_bytes(b"synthetic-rdb")
        (aof / "a.1.base.rdb").write_bytes(b"synthetic-base")
        (aof / "a.1.incr.aof").write_bytes(b"synthetic-incr")
        (aof / "a.manifest").write_text("file a.1.base.rdb seq 1 type b\nfile a.1.incr.aof seq 1 type i\n")

    def _container(self, ident: str, **over: Any) -> dict[str, Any]:
        return {
            "id": ident, "name": f"/{ident}", "image": "synthetic", "labels": {}, "running": False,
            "restarting": False, "paused": False, "status": "created", "exit_code": 0, "oom_killed": False,
            "finished_at": "0001-01-01T00:00:00Z", "restart_policy": "no", "network_mode": "old-net",
            "privileged": False, "readonly_rootfs": False, "cap_add": None, "cap_drop": None,
            "security_opt": None, "mounts": [], "host_config": {"Privileged": False, "CapAdd": None},
            "config_entrypoint": None, "config_cmd": None, "networks": {}, "config_user": "", **over,
        }  # fmt: skip

    # --- CLI -------------------------------------------------------------

    def docker(self) -> boundary.IsolatedDocker:
        return boundary.IsolatedDocker(
            binary="/synthetic/docker", config_dir="/synthetic/config", context="synthetic",
            run=self.run, spawn=self.spawn,
        )  # fmt: skip

    def run(self, argv: Any, stdin: bytes, timeout: int) -> tuple[int, bytes, bytes]:
        assert list(argv[:5]) == ["/synthetic/docker", "--config", "/synthetic/config", "--context", "synthetic"]
        args = list(argv[5:])
        self.commands.append(args)
        if args[0] == "create" and "--entrypoint" not in args and self.image_absent:
            return 1, b"", b"synthetic: no such image"
        if (args[0], args[-1]) in self.failing:
            return 1, b"", b"synthetic: command failed"
        if (args[0], args[-1]) in self.ineffective:
            return 0, b"", b""
        return 0, getattr(self, f"_{args[0]}")(args[1:], stdin).encode(), b""

    def _context(self, args: list[str], stdin: bytes) -> str:
        return self.endpoint

    def _volume(self, args: list[str], stdin: bytes) -> str:
        if args[0] == "ls":
            return "\n".join(self.volumes)
        return json.dumps(self.volumes[args[-1]])

    def _ps(self, args: list[str], stdin: bytes) -> str:
        found = list(self.containers.values())
        for value in (args[i + 1] for i, item in enumerate(args) if item == "--filter"):
            key, _, wanted = value.partition("=")
            if key == "name":
                found = [c for c in found if c["name"] == wanted.strip("^$")]
            elif key == "id":
                found = [c for c in found if c["id"] == wanted]
            elif key == "volume":
                found = [c for c in found if any(m.get("Name") == wanted for m in c["mounts"])]
            elif key == "network":
                found = [c for c in found if c["network_mode"] == wanted]
            else:
                label, _, expected = wanted.partition("=")
                found = [c for c in found if c["labels"].get(label) == expected]
        return "\n".join(c["id"] for c in found)

    def _inspect(self, args: list[str], stdin: bytes) -> str:
        at = args.index("--format")
        found = [self._find(ref) for ref in args[at + 2 :]]
        if args[at + 1] == collectors._PROCESS_FORMAT:
            pid = TARGET_PID if found[0]["id"] == _id("target-redis") else REDIS_PID
            restarts = self.redis_process.get("restarts", 0) if pid == TARGET_PID else 0
            return f"{found[0]['id']}|{pid}|{str(found[0]['running']).lower()}|{CREATED}|{restarts}"
        if args[at + 1] == "{{json .ImageManifestDescriptor}}":
            return json.dumps(found[0].get("image_manifest"))
        return "\n".join(json.dumps(container) for container in found)

    def _create(self, args: list[str], stdin: bytes) -> str:
        if "--entrypoint" not in args:  # the image check: created, read, removed, never started
            name = args[args.index("--name") + 1]
            self.containers[name] = self._container(name, image=args[-1], image_manifest=self.image_platform)
            return name

        def values(flag: str) -> list[str]:
            return [args[i + 1] for i, item in enumerate(args) if item == flag]

        mounts = []
        for spec in values("--mount"):
            fields = dict(part.partition("=")[::2] for part in spec.split(","))
            mounts.append(
                {"Type": "volume", "Name": fields["src"], "Destination": fields["dst"], "RW": "readonly" not in fields}
            )
        name = values("--name")[0]
        image_at = next(i for i, item in enumerate(args) if "@sha256:" in item)
        live = self._container(
            name, image=args[image_at], network_mode="none", readonly_rootfs=True, cap_drop=["ALL"],
            cap_add=[f"CAP_{c}" for c in values("--cap-add")], security_opt=values("--security-opt"),
            mounts=mounts, command=[values("--entrypoint")[0], *args[image_at + 1 :]],
            host_config={"Tmpfs": dict(v.split(":", 1) for v in values("--tmpfs")) or None},
        )  # fmt: skip
        self.containers[name] = {**live, **self.audit_override}
        return name

    def _target_process(self, container_id: str) -> None:
        process = self.base / "proc" / str(TARGET_PID)
        (process / "root" / "etc").mkdir(parents=True)
        owner = self.redis_process.get("owner", container_id)
        (process / "cgroup").write_text(f"0::/system.slice/docker-{owner}.scope\n")
        (process / "stat").write_text(f"{TARGET_PID} (redis-server) S " + "0 " * 18 + "987654 0\n")
        (process / "comm").write_text(f"{self.redis_process['comm']}\n")
        ids = {key: "\t".join([str(self.redis_process[key])] * 4) for key in ("uid", "gid")}
        (process / "status").write_text(f"Name:\tsynthetic\nUid:\t{ids['uid']}\nGid:\t{ids['gid']}\n")
        (process / "root" / "etc" / "passwd").write_text(
            "root:x:0:0:root:/root:/bin/sh\n"
            f"{self.redis_process.get('account', 'redis')}:x:999:1000::/data:/bin/sh\n"
        )

    def _compose(self, args: list[str], stdin: bytes) -> str:
        """``create redis``: an empty labelled volume and one never-started container."""
        self.add_volume(TARGET_VOLUME, "autonomous-agent-lab", self.h.stamp())
        self.containers["target-redis"] = self._container(
            "autonomous-agent-lab-redis-1",
            id=_id("target-redis"),
            image=REDIS_IMAGE,
            labels={"com.docker.compose.project": "autonomous-agent-lab", "com.docker.compose.service": "redis"},
            network_mode="autonomous-agent-lab_agent_net",
            restart_policy="unless-stopped",
            image_manifest={"digest": ARM64_MANIFEST, "platform": {"os": "linux", "architecture": "arm64"}},
            networks={"autonomous-agent-lab_agent_net": {}},
            config_entrypoint=list(guards.TARGET_ENTRYPOINT),
            config_cmd=list(guards.TARGET_COMMAND),
            host_config={"Privileged": False, "CapAdd": None, "Tmpfs": dict(guards.TARGET_TMPFS)},
            mounts=[
                {"Type": "volume", "Name": TARGET_VOLUME, "Destination": "/data", "RW": True},
                *(
                    {"Type": "bind", "Source": f"{base}/{leaf}", "Destination": destination, "RW": False}
                    for base, expected in (
                        (self.bundle, guards.TARGET_SUPPORT_MOUNTS),
                        (self.secret_root, guards.TARGET_SECRET_MOUNTS),
                    )
                    for destination, leaf in expected.items()
                ),
            ],
        )
        return ""

    def _start(self, args: list[str], stdin: bytes) -> str:
        container = self._find(args[-1])
        if "command" not in container:  # the target, started by id
            container.update(running=True, status="running")
            self._target_process(container["id"])
            return args[-1]
        paths = {m["Destination"]: str(self.base / m["Name"]) for m in container["mounts"]}
        paths[collectors.DOCKER_ROOT_WITNESS] = str(self.base / "hosts")
        program, *rest = container["command"]
        out = ""
        if program == "sh":
            out = self._inspection(Path(paths["/src"]) / rest[2])
        elif program == "python3":
            done = subprocess.run(
                [sys.executable, "-I", "-B", "-", *(paths.get(item, item) for item in rest[3:])],
                input=XATTR_SHIM + stdin.replace(b"from __future__ import annotations", b""),
                capture_output=True,
                check=True,
            )
            out = done.stdout.decode()
        else:
            assert (program, rest) == ("cp", [*mover.COPY_FLAGS, "/src/.", "/dst/"])
            if self.cp_exit == 0:
                shutil.copytree(paths["/src"], paths["/dst"], dirs_exist_ok=True)
        container.update(status="exited", exit_code=self.cp_exit if program == "cp" else 0)
        return out

    def _inspection(self, dump: Path) -> str:
        """Stands in for the script that loads the copy into a private Redis."""
        created = str(int(self.snapshot_created.timestamp())).encode()
        header = b"REDIS0012\xfa\x05ctime\xc2" + int(created).to_bytes(4, "little") + b"\xfe\x00"
        content = dump.read_bytes()
        return json.dumps(
            {
                "sha256": hashlib.sha256(content).hexdigest(),
                "bytes": len(content),
                "header": base64.b64encode(header).decode(),
                "records": self.records,
            }
        )

    def _rm(self, args: list[str], stdin: bytes) -> str:
        if self.removal_works:
            self.containers.pop(args[-1], None)
        return ""

    def _events(self, args: list[str], stdin: bytes) -> str:
        ident = next(a.removeprefix("container=") for a in args if a.startswith("container="))
        sent = ["15", "9"] if ident in self.stubborn else ["15"]
        return "\n".join(json.dumps({"Actor": {"Attributes": {"signal": s}}}) for s in sent)

    def _update(self, args: list[str], stdin: bytes) -> str:
        assert args[0] == "--restart" and len(args) == 3
        self._find(args[-1])["restart_policy"] = args[1]
        return args[-1]

    def _stop(self, args: list[str], stdin: bytes) -> str:
        if args[-1] == _id("redis"):
            with self.log.open("ab") as log:  # the same file the collector already holds open
                log.write(self.shutdown_lines)
        elif args[-1] == _id("orchestrator") and self.saves_after_stop:
            self.snapshot_created = self.h.now + timedelta(seconds=3)
            with self.log.open("ab") as log:
                stamp = self.snapshot_created.strftime("%d %b %Y %H:%M:%S.%f")[:-3]
                log.write(
                    f"1:M {stamp} * Background saving started by pid 9\n"
                    f"9:C {stamp} * DB saved on disk\n"
                    f"1:M {stamp} * Background saving terminated with success\n".encode()
                )
        self._find(args[-1]).update(running=False, status="exited", finished_at=self.h.stamp(1))
        if args[-1] in self.stubborn:
            self._find(args[-1])["exit_code"] = 137
        return args[-1]


    def spawn(self, argv: Any, output: IO[bytes]) -> LossyFollower:
        """Delivers only what the log held when the follower attached."""
        self.commands.append(list(argv[5:]))
        output.write(self.log.read_bytes())
        output.flush()
        return LossyFollower()


class Actions:
    """The runtime adapters, composed as one controller ``actions`` object."""

    def __init__(
        self, world: SimulatedDocker, capture: collectors.CleanStopCapture, sink: collectors.EvidenceSink
    ) -> None:
        old = source.OldStackRuntime(world.docker(), _scope(), sink)
        self.suppress_restarts = old.suppress_restarts
        self.stop_orchestrator = old.stop_orchestrator
        self.stop_agents = old.stop_agents
        self.stop_redis = capture.stop_redis
        runtime = _target_runtime(world)
        self.verify_environment = runtime.verify_environment
        self.create_target_volume = runtime.create_target_volume
        self.start_target_redis = runtime.start_target_redis
        self.create_target_applications = runtime.create_target_applications
        self.start_target_orchestrator = runtime.start_target_orchestrator
        self.start_target_applications = runtime.start_target_applications
        self.secret_root = runtime.secret_root
        self._runtime = runtime

    @property
    def expected_app_images(self) -> dict[str, tuple[str, str]]:
        return self._runtime.expected_app_images


@pytest.fixture
def harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", frozenset({0, os.getuid()}))
    return built


@pytest.fixture
def world(harness: Harness, monkeypatch: pytest.MonkeyPatch) -> SimulatedDocker:
    built = SimulatedDocker(harness, harness.path.parent / "volumes")
    monkeypatch.setattr(collectors, "_PROC", str(built.base / "proc"))
    monkeypatch.setattr(collectors, "_LOG_OWNER_UID", os.getuid())
    monkeypatch.setattr(collectors, "_on_linux_as_root", lambda: True)
    return built


def _env_file(world: SimulatedDocker, text: str | None = None, *, mode: int = 0o600) -> Path:
    """A protected env file like the host's, holding nothing but what a test needs."""
    path = world.base / "protected.env"
    if text is not None or not path.exists():
        path.write_text(text if text is not None else f"TINY_AGENT_LAB_REDIS_SECRET_ROOT={world.secret_root}\n")
    os.chmod(path, mode)
    os.chown(path, -1, os.getgid())
    return path


def _env_digest(world: SimulatedDocker) -> str:
    return hashlib.sha256(_env_file(world).read_bytes()).hexdigest()


def _target_runtime(world: SimulatedDocker, **over: Any) -> target.ComposeTargetRuntime:
    path = over.pop("env_file", None) or _env_file(world)
    arguments = {
        "bundle_dir": str(world.bundle),
        "env_file": str(path),
        "env_uid": os.getuid(),
        "env_gid": os.getgid(),
        "secret_root": str(world.secret_root),
        **over,
    }
    return target.ComposeTargetRuntime(world.docker(), **arguments)


def _scope() -> collectors.MigrationScope:
    return collectors.MigrationScope(
        MIGRATION_ID, "old-synthetic", "old-net", SOURCE_VOLUME, "dump.rdb", VERIFIER_IMAGE
    )


def _migrate(harness: Harness, world: SimulatedDocker) -> controller.MigrationController:
    docker, scope = world.docker(), _scope()
    sink = collectors.EvidenceSink(harness.store, MIGRATION_ID, harness.clock)
    capture = collectors.CleanStopCapture(docker, scope, sink)
    providers = controller.EvidenceProviders(
        collectors.DockerDeploymentObserver(
            docker, scope, sink, lambda: harness.evidence("maintenance", MAINTENANCE,
                                                          collector_sha256=collectors.tool_sha256())
        ),
        capture,
        collectors.DockerVolumeCollector(docker, scope, sink),
        collectors.DockerInventoryCollector(docker, scope, sink),
        collectors.VolumeVerifier(docker, scope, sink, guards.TopologyPolicy("dump.rdb", 6)),
        collectors.BundleCollector(docker, scope, sink, str(world.bundle)),
        collectors.TargetProcessCollector(
            docker, scope, sink, monotonic=itertools.count(step=10).__next__, sleep=lambda _: None
        ),
        collectors.QuiescenceCollector(
            docker, scope, sink, monotonic=itertools.count(step=100).__next__, sleep=lambda _: None
        ),
    )  # fmt: skip
    policy = {
        **POLICY,
        "target": {
            "redis_image": REDIS_IMAGE,
            "compose_sha256": hashlib.sha256(COMPOSE_FILE).hexdigest(),
            "env_sha256": _env_digest(world),
            "accepted_defaults": [],
            "mover_image": mover.MOVER_IMAGE,
            "verifier_image": VERIFIER_IMAGE,
        },
        "evidence": {
            "max_age_seconds": 120,
            "collectors": dict.fromkeys(auth.EVIDENCE_KINDS, collectors.tool_sha256()),
        },
    }
    run = controller.MigrationController(
        authority_dir=str(harness.path),
        clock=harness.clock,
        evidence=providers,
        actions=Actions(world, capture, sink),
        mover=mover.StrategyAMover(docker, scope),
    )
    manifest = _bundle_manifest()
    approved = {
        "policy": policy,
        "candidate_id": manifest["candidate_id"],
        "manifest_sha256": compute_manifest_sha256(manifest),
    }
    run.grants = {  # type: ignore[attr-defined]
        "migration_authorization": harness.grant(auth.MutationAction.M2B_MIGRATION, **approved),
        "restart_authorization": harness.grant(auth.MutationAction.RESTART_SUPPRESSION, **approved),
    }
    return run


def _temporary(world: SimulatedDocker) -> list[str]:
    return [name for name in world.containers if name.startswith("tal-m1-")]


def test_representative_workflow_starts_the_audited_target_container(harness: Harness, world: SimulatedDocker) -> None:
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
        assert harness.on_disk()["state"] == "REDIS_COPY_COMPLETE"
        run.start_target()

    assert harness.on_disk()["state"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert world.containers["target-redis"]["status"] == "running"
    assert ["start", _id("target-redis")] in world.commands
    assert [c[-6:] for c in world.commands if c[0] == "compose"] == [
        ["create", "--pull", "never", "--no-build", "--no-recreate", "redis"]
    ]
    assert (world.base / TARGET_VOLUME / "appendonlydir" / "a.1.incr.aof").read_bytes() == b"synthetic-incr"
    assert not _temporary(world)
    creates = [c for c in world.commands if c[0] == "create"]
    for command in creates:
        assert command[command.index("--network") + 1] == "none"
        assert command[command.index("--pull") + 1] == "never"
    mounts = [c for command in creates for c in command if c.startswith("type=volume")]
    assert all(m.endswith(",readonly") for m in mounts if f"src={SOURCE_VOLUME}," in m)
    writable = [m for m in mounts if not m.endswith(",readonly")]
    assert writable == [f"type=volume,src={TARGET_VOLUME},dst=/dst,volume-nocopy"]
    record = harness.on_disk()
    (observed,) = (harness.path / "evidence").glob("redis-process-*")
    payload = json.loads(observed.read_text())["payload"]
    assert (payload["container_id"], payload["pid"], payload["start_time"]) == (_id("target-redis"), TARGET_PID, 987654)
    assert record["target_process_digest"] == hashlib.sha256(observed.read_bytes()).hexdigest()


def _agents_running(world: SimulatedDocker) -> bool:
    agents = [name for name in guards.WRITER_SERVICES if name != "orchestrator"]
    return all(world.containers[f"old-{name}"]["running"] for name in agents)


@pytest.mark.parametrize(
    "change, message",
    [
        (lambda w: setattr(w, "saves_after_stop", False), "no snapshot started"),
        (lambda w: w.records.update(working={"t1": True}, status_counts={"working": 1}), "still executing"),
        (lambda w: w.records.update(unreadable_claims=1), "claim is unreadable"),
    ],
    ids=["no-newer-snapshot", "working-task", "unreadable-record"],
)
def test_quiescence_that_is_not_proven_leaves_the_agents_running(
    harness: Harness, world: SimulatedDocker, change, message: str
) -> None:
    change(world)
    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError, match=message):
        run.run_copy(**run.grants)

    assert _agents_running(world) and world.containers["old-redis"]["running"]
    assert harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    evidence = {path.name.rpartition("-")[0] for path in (harness.path / "evidence").glob("quiescence*")}
    judged = set() if message == "no snapshot started" else {"quiescence"}
    assert evidence == {"quiescence-refusal", *judged}


def test_a_working_task_refusal_records_its_reason_for_this_migration(
    harness: Harness, world: SimulatedDocker
) -> None:
    """Regression for TOM-ADR0016-I5-M1-ISO-WP2-INT-002: the reason was not kept (FU-1)."""
    world.records.update(working={"t1": True}, status_counts={"working": 1})

    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError, match="still executing"):
        run.run_copy(**run.grants)

    (preserved,) = (harness.path / "evidence").glob("quiescence-refusal-*")
    saved = json.loads(preserved.read_text())
    lock = harness.on_disk()
    assert (saved["kind"], saved["migration_id"]) == ("quiescence-refusal", lock["migration_id"])
    payload = saved["payload"]
    assert (payload["reason"], payload["working_task_ids"]) == ("a task is still executing", ["t1"])
    assert (harness.path / "evidence" / f"{payload['evidence']}.json").exists()
    assert payload["interruption"] == {
        key: lock[key] for key in ("state", "interrupted_from", "revision", "updated_at")
    }
    assert lock["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    stopped = [c[-1] for c in world.commands if c[0] == "stop"]
    assert stopped == [_id("orchestrator")] and _agents_running(world)


def test_the_snapshot_is_read_only_from_a_read_only_mount_without_a_network(
    harness: Harness, world: SimulatedDocker
) -> None:
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)

    (create,) = [c for c in world.commands if c[0] == "create" and "sh" in c]
    mounts = [create[n + 1] for n, item in enumerate(create) if item == "--mount"]
    assert mounts == [f"type=volume,src={SOURCE_VOLUME},dst=/src,volume-nocopy,readonly"]
    assert ["--network", "none"] == create[create.index("--network") :][:2]
    assert "--cap-add" not in create and create[create.index("--tmpfs") + 1].startswith("/data:")


def test_a_container_recreated_after_the_copy_is_never_started(harness: Harness, world: SimulatedDocker) -> None:
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
        world.containers["target-redis"]["id"] = _id("recreated")
        with pytest.raises(guards.MigrationGuardError, match="recreated"):
            run.start_target()
    record = harness.on_disk()
    assert (record["state"], record["interrupted_from"]) == (
        "INTERRUPTED_HUMAN_REVIEW_REQUIRED",
        "REDIS_COPY_COMPLETE",
    )
    assert not any(c[0] == "start" and c[1] != "--attach" for c in world.commands)


def _issued(world: SimulatedDocker) -> list[str]:
    """Compose creates and target starts that reached Docker."""
    return [c[0] for c in world.commands if c[0] == "compose" or (c[0] == "start" and c[1] != "--attach")]


@pytest.mark.parametrize(
    ("name", "fault"),
    [
        ("candidate-manifest.json", "changed"),
        ("compose.release.yaml", "changed"),
        (RUNTIME_SUPPORT_FILES[0], "changed"),
        (RUNTIME_SUPPORT_FILES[1], "missing"),
        (RUNTIME_SUPPORT_FILES[2], "symlink"),
    ],
)
def test_an_invalid_bundle_stops_nothing_and_consumes_nothing(
    harness: Harness, world: SimulatedDocker, name: str, fault: str
) -> None:
    path = world.bundle / name
    if fault == "changed":
        path.write_text(path.read_text().replace("123456789", "987654321") + "\n")
    else:
        path.unlink()
    if fault == "symlink":  # same bytes, reached through a link
        (world.base / "elsewhere").write_bytes(SUPPORT_FILE)
        path.symlink_to(world.base / "elsewhere")
    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError):
        run.run_copy(**run.grants)
    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())
    assert all(c["running"] and c["restart_policy"] == "unless-stopped" for c in world.containers.values())
    assert not _issued(world) and not any(c[0] in ("stop", "update") for c in world.commands)


def test_the_runtime_still_verifies_the_bundle_before_compose(world: SimulatedDocker) -> None:
    runtime = _target_runtime(world)
    manifest = _bundle_manifest()
    request = controller.TargetCreateRequest(
        manifest["candidate_id"],
        compute_manifest_sha256(manifest),
        manifest["release_compose_sha256"],
        REDIS_IMAGE,
        _env_digest(world),
        (),
    )
    (world.bundle / RUNTIME_SUPPORT_FILES[0]).write_bytes(b"changed after the lock\n")
    with pytest.raises(guards.MigrationGuardError, match="does not match the manifest"):
        runtime.create_target_volume(request)
    assert not _issued(world)


@pytest.mark.parametrize(
    ("fault", "message"),
    [
        ("support-file", "does not match the manifest"),
        ("secret-source", "approved paths"),
        ("no-host-config", "unknown"),
        ("malformed-host-config", "unknown"),
    ],
)
def test_a_change_after_the_copy_prevents_the_start(
    harness: Harness, world: SimulatedDocker, fault: str, message: str
) -> None:
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
        container = world.containers["target-redis"]
        if fault == "support-file":
            (world.bundle / RUNTIME_SUPPORT_FILES[1]).write_bytes(b"changed\n")
        elif fault == "secret-source":
            mount = next(m for m in container["mounts"] if m["Destination"] == "/run/secrets/orchestrator")
            mount["Source"] = f"{world.secret_root}/current/healthcheck"
        else:
            container["host_config"] = None if fault == "no-host-config" else "malformed"
        with pytest.raises(guards.MigrationGuardError, match=message):
            run.start_target()
    assert harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert _issued(world) == ["compose"]


@pytest.mark.parametrize(
    "fault", ["image-absent", "classic-store", "other-arm64-digest", "amd64"]
)
def test_an_engine_that_cannot_show_the_arm64_image_stops_nothing(
    harness: Harness, world: SimulatedDocker, fault: str
) -> None:
    if fault == "image-absent":
        world.image_absent = True
    elif fault == "classic-store":
        world.image_platform = None
    elif fault == "other-arm64-digest":
        world.image_platform["digest"] = "sha256:" + "0" * 64
    else:
        world.image_platform["platform"]["architecture"] = "amd64"
    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError):
        run.run_copy(**run.grants)
    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())
    assert not list((harness.path / "evidence").glob("candidate-bundle-*"))
    assert all(c["running"] and c["restart_policy"] == "unless-stopped" for c in world.containers.values())
    assert not _temporary(world) and not _issued(world)
    assert not any(c[0] in ("start", "stop", "update") for c in world.commands)


def test_another_arm64_manifest_is_refused_before_anything_is_copied(
    harness: Harness, world: SimulatedDocker, monkeypatch: pytest.MonkeyPatch
) -> None:
    compose = world._compose

    def other_platform(args: list[str], stdin: bytes) -> str:
        out = compose(args, stdin)
        world.containers["target-redis"]["image_manifest"]["digest"] = "sha256:" + "0" * 64
        return out

    monkeypatch.setattr(world, "_compose", other_platform)
    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError, match="arm64 manifest"):
        run.run_copy(**run.grants)
    assert harness.on_disk()["interrupted_from"] == "MUTATION_STARTED"
    assert not any("cp" in c for c in world.commands)


@pytest.mark.parametrize(
    ("process", "message"),
    [
        ({"comm": "redis-server", "uid": 0, "gid": 0}, "redis account"),
        ({"comm": "redis-acl-entry", "uid": 0, "gid": 0}, "was not observed"),
        ({"comm": "redis-server", "uid": 1001, "gid": 1000}, "redis account"),
        ({"comm": "redis-server", "uid": 999, "gid": 1000, "owner": "0" * 64}, "expected container"),
        ({"comm": "redis-server", "uid": 999, "gid": 1000, "account": "other"}, "could not be read"),
        ({"comm": "redis-server", "uid": 999, "gid": 1000, "restarts": 1}, "changed or was restarted"),
    ],
    ids=[
        "runs-as-root", "no-effective-user-evidence", "another-uid", "another-container", "no-redis-account",
        "restarted",
    ],
)
def test_an_unproven_effective_user_interrupts_without_stopping_the_target(
    harness: Harness, world: SimulatedDocker, process: dict, message: str
) -> None:
    world.redis_process = process
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
        with pytest.raises(guards.MigrationGuardError, match=message):
            run.start_target()
    record = harness.on_disk()
    assert record["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert record["target_process_digest"] is None
    assert world.containers["target-redis"]["running"] is True  # left for the human decision
    assert _issued(world) == ["compose", "start"]


@pytest.mark.parametrize("changed", ["_process_status", "_running_process"])
def test_a_process_that_changes_while_it_is_observed_is_refused(
    harness: Harness, world: SimulatedDocker, monkeypatch: pytest.MonkeyPatch, changed: str
) -> None:
    observe = getattr(collectors, changed)
    seen: list = []

    def another_incarnation(*args: Any) -> tuple:
        value = observe(*args)
        if args[-1] != _id("target-redis") and changed == "_running_process":
            return value
        seen.append(value)
        return value if len(seen) == 1 else (value[0] + 1, *value[1:])

    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
        monkeypatch.setattr(collectors, changed, another_incarnation)
        with pytest.raises(guards.MigrationGuardError, match="changed or was restarted"):
            run.start_target()
    record = harness.on_disk()
    assert record["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert record["target_process_digest"] is None
    assert not list((harness.path / "evidence").glob("redis-process-*"))


def test_a_symlinked_or_relative_secret_root_is_refused(world: SimulatedDocker) -> None:
    link = world.base / "secrets-link"
    link.symlink_to(world.secret_root)
    for refused in (str(link), "secrets"):
        with pytest.raises(guards.MigrationGuardError, match="canonical"):
            _target_runtime(world, secret_root=refused)


def test_a_nonzero_mover_exit_is_preserved_as_an_interrupted_copy(harness: Harness, world: SimulatedDocker) -> None:
    world.cp_exit = 1
    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError, match="exit code 0"):
        run.run_copy(**run.grants)
    record = harness.on_disk()
    assert (record["state"], record["interrupted_from"]) == (
        "INTERRUPTED_HUMAN_REVIEW_REQUIRED",
        "REDIS_COPY_STARTED",
    )
    assert TARGET_VOLUME in world.volumes and not _temporary(world)
    assert sum(c[0] == "create" and "cp" in c for c in world.commands) == 1


def test_unverified_cleanup_and_a_weakened_container_fail_closed(world: SimulatedDocker) -> None:
    docker = world.docker()

    def run() -> None:
        docker.run_once(
            migration_id=MIGRATION_ID, role="probe", image=VERIFIER_IMAGE, entrypoint="python3",
            args=["-I", "-B", "-", "entries", "/src"],
            mounts=[boundary.VolumeMount(SOURCE_VOLUME, "/src", True)], stdin=b"pass",
        )  # fmt: skip

    for weakened in ({"network_mode": "bridge"}, {"restart_policy": "always"}):
        world.audit_override = weakened
        with pytest.raises(guards.MigrationGuardError, match="isolated configuration"):
            run()
        assert not _temporary(world) and not any(c[0] == "start" for c in world.commands)

    world.audit_override, world.removal_works = {}, False
    with pytest.raises(guards.MigrationGuardError, match="could not be removed"):
        run()


def test_remote_contexts_unpinned_images_and_foreign_names_are_refused(world: SimulatedDocker) -> None:
    for name in ("python:3.12", "python@sha256:abc"):
        with pytest.raises(guards.MigrationGuardError, match="pinned"):
            boundary.require_pinned(name)
    with pytest.raises(guards.MigrationGuardError, match="differ"):
        collectors.MigrationScope(MIGRATION_ID, "old", "net", TARGET_VOLUME, "dump.rdb", VERIFIER_IMAGE)

    request = controller.CopyRequest(MIGRATION_ID, "another-volume", TARGET_VOLUME, CREATED, mover.MOVER_IMAGE)
    with pytest.raises(guards.MigrationGuardError, match="outside the configured"):
        mover.StrategyAMover(world.docker(), _scope()).run(request)

    world.endpoint = "ssh://synthetic-host"
    with pytest.raises(guards.MigrationGuardError, match="local unix socket"):
        world.docker()


def _capture(harness: Harness, world: SimulatedDocker) -> collectors.CleanStopCapture:
    sink = collectors.EvidenceSink(harness.store, MIGRATION_ID, harness.clock)
    return collectors.CleanStopCapture(world.docker(), _scope(), sink)


def _judge(harness: Harness, capture: collectors.CleanStopCapture) -> str:
    """Return the captured log after the unchanged guard has judged the evidence."""
    envelope = json.loads((harness.path / "evidence" / f"{capture.clean_stop()}.json").read_text())
    guards.validate_clean_stop(envelope["payload"], guards.CleanStopPolicy(READY, ("failed",)))
    return envelope["payload"]["captured_log"]


def test_shutdown_lines_are_read_through_the_held_handle(harness: Harness, world: SimulatedDocker) -> None:
    # Regression, TOM-ADR0016-I5-M1-ISO-REAL-001: an in-container follower was killed
    # with the container and delivered only what existed before the stop.
    capture = _capture(harness, world)
    capture.stop_redis()
    assert _judge(harness, capture) == (STARTUP_LINE + world.shutdown_lines).decode()
    assert not any(c[0] == "exec" for c in world.commands)


def test_a_wrong_process_or_redirected_log_leaves_redis_running(
    harness: Harness, world: SimulatedDocker, monkeypatch: pytest.MonkeyPatch
) -> None:
    process = world.log.parents[3]
    cgroup, mountinfo = (process / "cgroup").read_text(), (process / "mountinfo").read_text()

    def refused(match: str) -> None:
        with pytest.raises(guards.MigrationGuardError, match=match):
            _capture(harness, world).stop_redis()
        assert world.containers["old-redis"]["running"] is True
        assert not any(c[0] == "stop" for c in world.commands)

    (process / "cgroup").write_text(f"0::/system.slice/docker-{_id('worker')}.scope\n")
    refused("does not belong")
    (process / "cgroup").write_text(cgroup)

    for altered in (
        mountinfo.replace("- tmpfs", "- overlay"),
        mountinfo + mountinfo.replace("/run/redis ", "/run/redis/replay-integrity.log "),
    ):
        (process / "mountinfo").write_text(altered)
        refused("exactly one tmpfs")
    (process / "mountinfo").write_text(mountinfo)

    real = world.log.with_name("real.log")
    world.log.rename(real)
    world.log.symlink_to(real)
    refused("opened safely")
    world.log.unlink()
    os.mkfifo(world.log)
    refused("not the expected file")
    world.log.unlink()
    real.rename(world.log)

    monkeypatch.setattr(collectors, "_on_linux_as_root", lambda: False)
    refused("root on the Linux Docker host")


def test_a_missing_marker_or_incomplete_capture_is_refused(harness: Harness, world: SimulatedDocker) -> None:
    world.shutdown_lines = b"synthetic: no readiness statement\n"
    capture = _capture(harness, world)
    capture.stop_redis()
    with pytest.raises(guards.MigrationGuardError, match="no ready-to-exit"):
        _judge(harness, capture)

    world.containers["old-redis"].update(running=True)
    world.log.write_bytes(STARTUP_LINE)
    stop = world._stop

    def truncating_stop(args: list[str], stdin: bytes) -> str:
        world.log.write_bytes(b"")  # the bytes seen before the stop are gone
        return stop(args, stdin)

    world._stop = truncating_stop  # type: ignore[method-assign]
    capture = _capture(harness, world)
    capture.stop_redis()
    with pytest.raises(guards.MigrationGuardError, match="ended early or for an unknown reason"):
        _judge(harness, capture)


def test_collectors_and_mover_never_touch_authority_state() -> None:
    for module in (collectors, mover, boundary, target):
        tree = ast.parse(Path(module.__file__).read_text())
        used = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
        assert not used & {
            "_replace_lock", "_advance", "read_migration_lock", "DurableMigrationSession", "MutationAction",
        }  # fmt: skip


def _fake_xattrs(monkeypatch: pytest.MonkeyPatch, listing: Any, read: Any) -> None:
    # raising=False: neither call exists on macOS.
    monkeypatch.setattr(probe.os, "listxattr", listing, raising=False)
    monkeypatch.setattr(probe.os, "getxattr", read, raising=False)


def _oserror(*_: object) -> Any:
    raise OSError("synthetic")


def test_the_probe_reports_xattr_value_digests_and_never_values(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    values = {"user.synthetic": b"SYNTHETIC-VALUE-1", "system.posix_acl_access": b"\x02\x00\x00\x00"}
    _fake_xattrs(monkeypatch, lambda fd: list(values), lambda fd, name: values[name])
    node = probe.inventory(str(tmp_path), "dump.rdb")["nodes"][0]
    assert node["acl_present"] is True
    assert node["xattr_names"] == ["system.posix_acl_access", "user.synthetic"]
    assert node["xattr_sha256"] == {name: hashlib.sha256(value).hexdigest() for name, value in values.items()}
    assert "SYNTHETIC-VALUE-1" not in json.dumps(node)

    first = node["xattr_sha256"]["user.synthetic"]
    values["user.synthetic"] = b"SYNTHETIC-VALUE-2"
    changed = probe.inventory(str(tmp_path), "dump.rdb")["nodes"][0]
    assert changed["xattr_names"] == node["xattr_names"]
    assert changed["xattr_sha256"]["user.synthetic"] != first


@pytest.mark.parametrize(
    ("listing", "read", "expected"),
    [
        (lambda fd: [], _oserror, (False, [], {})),
        (_oserror, _oserror, (None, None, None)),
        (lambda fd: ["user.synthetic"], _oserror, (None, None, None)),
    ],
    ids=["proven-empty", "listing-failure", "value-read-failure"],
)
def test_the_probe_separates_proven_empty_from_unknown(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, listing: Any, read: Any, expected: tuple
) -> None:
    _fake_xattrs(monkeypatch, listing, read)
    node = probe.inventory(str(tmp_path), "dump.rdb")["nodes"][0]
    assert (node["acl_present"], node["xattr_names"], node["xattr_sha256"]) == expected
