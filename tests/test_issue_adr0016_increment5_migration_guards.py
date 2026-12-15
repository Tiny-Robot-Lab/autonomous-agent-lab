"""ADR-0016 Increment 5 M1 Increment 1: migration safety guards.

All evidence here is synthetic. These tests show how the guards judge
supplied evidence; they prove nothing about Docker, Redis, or a host.
"""

from __future__ import annotations

import copy
import hashlib
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import yaml
from agent_contracts.lifecycle import TaskLifecycleStatus

from scripts import candidate_preprod_migration_guards as mig
from scripts import candidate_preprod_migration_snapshot as snapshot
from scripts import candidate_release
from scripts.candidate_preprod_recovery import STOP_ORDER
from tests.test_issue_adr0016_increment5_migration_authority import TARGET_CONTAINER

CREATED = "2030-01-01T00:00:00Z"
READY = "SYNTHETIC ready to exit"
FAILED = "SYNTHETIC persistence error"

SOURCE = mig.SourceIdentity(project="old-synthetic", volume_name="old-synthetic_redis_data", volume_created_at=CREATED)
POLICY = mig.MigrationPolicy(
    clean_stop=mig.CleanStopPolicy(ready_marker=READY, failure_markers=(FAILED,)),
    topology=mig.TopologyPolicy(snapshot_name="dump.rdb", expected_node_count=6),
    target=mig.TargetPolicy("docker.io/library/redis@sha256:" + "12" * 32, "56" * 32),
    capacity=mig.WP0_PROVISIONAL_CAPACITY,
)
BASE = "appendonly.aof.1.base.rdb"
INCR = "appendonly.aof.1.incr.aof"
MANIFEST_NAME = "appendonly.aof.manifest"
MANIFEST_TEXT = f"file {BASE} seq 1 type b\nfile {INCR} seq 1 type i\n"

STOPPED = {"running": False, "restarting": False, "paused": False}
WRITERS = {
    "writers": {name: dict(STOPPED) for name in mig.WRITER_SERVICES},
    "old_network_running_services": ["redis"],
    "source_volume_active_attachers": ["redis"],
}
DETACHED = {"redis": dict(STOPPED), "active_attachers": []}
CLEAN_STOP = {
    "stop_timeout_seconds": 60,
    "log_capture_attached_at": "2030-01-02T00:00:00Z",
    "stop_requested_at": "2030-01-02T00:00:01.000000001Z",
    "finished_at": "2030-01-02T00:00:02.123456789Z",
    "exit_code": 0,
    "oom_killed": False,
    "capture_end_reason": "container_exited",
    "captured_log": f"SYNTHETIC shutting down\n{READY}\n",
}
CAPACITY = {"available_bytes": 200 * 1024**3, "free_inodes": 1_000_000, "same_filesystem": True}
MAINTENANCE = {"maintenance_state": "maintenance-active-verified", "external_denial_verified": True}
ABSENT = {"target_volume_exists": False, "target_project_containers": []}
SOURCE_VOLUME = {
    "name": SOURCE.volume_name,
    "driver": "local",
    "scope": "local",
    "options": {},
    "compose_project": SOURCE.project,
    "compose_volume": "redis_data",
    "created_at": CREATED,
}
TARGET_VOLUME = {
    **SOURCE_VOLUME,
    "name": "autonomous-agent-lab_redis_data",
    "compose_project": "autonomous-agent-lab",
    "created_at": "2030-01-02T00:00:03Z",
    "active_attachers": [],
}
EMPTY_TARGET = {**TARGET_VOLUME, "inspection_complete": True, "entries": []}


def _node(path: str, *, directory: bool = False, size: int = 100, content: bytes | None = None) -> dict[str, Any]:
    data = content if content is not None else path.encode()
    return {
        "path": path,
        "type": "dir" if directory else "file",
        "uid": 999,
        "gid": 1000,
        "mode": 0o755 if directory else 0o644,
        "nlink": 2 if directory else 1,
        "device": 7,
        "size": 4096 if directory else (len(content) if content is not None else size),
        "allocated": 4096,
        "mtime_ns": 1_000_000_001,
        "sha256": None if directory else hashlib.sha256(data).hexdigest(),
        "acl_present": False,
        "xattr_names": [],
        "xattr_sha256": {},
    }


def _inventory() -> dict[str, Any]:
    return {
        "inspection_complete": True,
        "nodes": [
            _node(".", directory=True),
            _node("appendonlydir", directory=True),
            _node("dump.rdb", size=95_719),
            _node(f"appendonlydir/{BASE}", size=89),
            _node(f"appendonlydir/{INCR}", size=11_373_110),
            _node(f"appendonlydir/{MANIFEST_NAME}", content=MANIFEST_TEXT.encode()),
        ],
        "manifest_name": MANIFEST_NAME,
        "manifest_text": MANIFEST_TEXT,
    }


def _summary() -> mig.InventorySummary:
    return mig.validate_topology(_inventory(), POLICY.topology)


def test_writer_set_matches_the_recovery_stop_order() -> None:
    assert mig.WRITER_SERVICES == STOP_ORDER


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("exit_code", 137),
        ("exit_code", None),
        ("exit_code", False),
        ("oom_killed", None),
        ("stop_timeout_seconds", 10),
        ("finished_at", "2030-01-02T00:02:00Z"),
        ("log_capture_attached_at", "2030-01-02T00:00:05Z"),
        ("capture_end_reason", "unknown"),
        ("captured_log", ""),
        ("captured_log", f"{FAILED}\n{READY}\n"),
    ],
)
def test_clean_stop_rejects_missing_or_ambiguous_evidence(key: str, value: object) -> None:
    mig.validate_clean_stop(CLEAN_STOP, POLICY.clean_stop)
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_clean_stop({**CLEAN_STOP, key: value}, POLICY.clean_stop)


def test_writer_and_identity_guards_reject_unknown_or_foreign_state() -> None:
    running = copy.deepcopy(WRITERS)
    running["writers"]["worker"]["restarting"] = None
    missing = copy.deepcopy(WRITERS)
    del missing["writers"]["analysis-agent"]
    extra_member = {**WRITERS, "old_network_running_services": ["redis", "debug"]}
    for evidence in (running, missing, extra_member):
        with pytest.raises(mig.MigrationGuardError):
            mig.validate_writers_stopped(evidence)
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_source_detached({**DETACHED, "active_attachers": None})
    for change in ({"name": "other"}, {"options": None}, {"created_at": "2030-01-01T00:00:01Z"}):
        with pytest.raises(mig.MigrationGuardError):
            mig.validate_source_identity({**SOURCE_VOLUME, **change}, SOURCE)
    with pytest.raises(mig.MigrationGuardError):
        replace(SOURCE, volume_name="autonomous-agent-lab_redis_data")


@pytest.mark.parametrize(
    "change",
    [
        {"entries": ["appendonlydir"]},
        {"entries": None},
        {"inspection_complete": False},
        {"created_at": "2030-01-01T00:00:00Z"},
        {"compose_project": "old-synthetic"},
        {"active_attachers": ["redis"]},
    ],
)
def test_target_must_be_new_correct_and_provably_empty(change: dict[str, Any]) -> None:
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_empty_target({**EMPTY_TARGET, **change}, not_before="2030-01-02T00:00:00Z")


@pytest.mark.parametrize(
    "extra",
    [
        _node("appendonlydir/empty", directory=True),
        _node("other", directory=True),
        _node("appendonlydir/temp-rewriteaof-1.aof"),
        {**_node("socket"), "type": "socket"},
    ],
)
def test_topology_rejects_anything_outside_the_closed_set(extra: dict[str, Any]) -> None:
    inventory = _inventory()
    inventory["nodes"].append(extra)
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_topology(inventory, POLICY.topology)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("nlink", 2),
        ("acl_present", None),
        ("acl_present", True),
        ("xattr_names", None),
        ("xattr_names", ["user.synthetic"]),
        ("xattr_sha256", None),
        ("xattr_sha256", []),
        ("xattr_sha256", {"user.synthetic": "0" * 64}),
        ("device", 8),
        ("type", "symlink"),
    ],
)
def test_topology_rejects_unsafe_node_attributes(key: str, value: object) -> None:
    inventory = _inventory()
    inventory["nodes"][2][key] = value
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_topology(inventory, POLICY.topology)


def test_topology_rejects_a_node_without_xattr_value_evidence() -> None:
    inventory = _inventory()
    del inventory["nodes"][2]["xattr_sha256"]
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_topology(inventory, POLICY.topology)


@pytest.mark.parametrize(
    "text",
    [
        "",
        MANIFEST_TEXT.rstrip("\n"),
        MANIFEST_TEXT.replace(f"file {INCR}", "file ../escape.incr.aof"),
        MANIFEST_TEXT + "file appendonly.aof.3.incr.aof seq 3 type i\n",
        MANIFEST_TEXT.replace("type i", "type h"),
    ],
)
def test_topology_rejects_a_defective_manifest(text: str) -> None:
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_topology({**_inventory(), "manifest_text": text}, POLICY.topology)


def test_capacity_applies_the_reserve_formula_and_stops_below_it() -> None:
    summary = _summary()
    requirement = mig.validate_capacity(summary, CAPACITY, mig.WP0_PROVISIONAL_CAPACITY)
    assert requirement.required_bytes == (
        summary.block_rounded_file_bytes + 8192 + 256 * 1024**2 + 10 * 1024**3
    )
    assert requirement.required_inodes == 100_006
    exact = {**CAPACITY, "available_bytes": requirement.required_bytes, "free_inodes": 100_006}
    mig.validate_capacity(summary, exact, mig.WP0_PROVISIONAL_CAPACITY)
    for change in (
        {"available_bytes": requirement.required_bytes - 1},
        {"free_inodes": 100_005},
        {"same_filesystem": None},
        {"available_bytes": None},
    ):
        with pytest.raises(mig.MigrationGuardError):
            mig.validate_capacity(summary, {**exact, **change}, mig.WP0_PROVISIONAL_CAPACITY)
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_capacity(
            replace(summary, logical_bytes=64 * 1024**2 + 1), CAPACITY, mig.WP0_PROVISIONAL_CAPACITY
        )


CONTAINER = TARGET_CONTAINER
_DATA, *_BINDS = CONTAINER["mounts"]
_SCRIPT = next(m for m in _BINDS if m["destination"] == "/usr/local/bin/redis-acl-entrypoint.sh")
_EXTRA = {"type": "bind", "name": None, "source": "/synthetic/extra", "destination": "/opt/extra", "read_write": False}


def _with_mounts(*mounts: dict) -> list:
    return [{**CONTAINER, "mounts": list(mounts)}]


@pytest.mark.parametrize(
    "containers",
    [
        [],
        [CONTAINER, CONTAINER],
        [{**CONTAINER, "id": "78" * 32}],
        [{**CONTAINER, "status": "exited"}],
        [{**CONTAINER, "image": "docker.io/library/redis@sha256:" + "99" * 32}],
        _with_mounts(*_BINDS),
        _with_mounts(_DATA, *_BINDS, {**_EXTRA, "destination": "/data/appendonlydir", "read_write": True}),
        _with_mounts(_DATA, *({**m, "read_write": True} if m is _SCRIPT else m for m in _BINDS)),
        _with_mounts(_DATA, *_BINDS, _EXTRA),
        [{**CONTAINER, "entrypoint": ["/bin/sh"]}],
        [{**CONTAINER, "command": ["redis-server"]}],
        [{**CONTAINER, "tmpfs": {**CONTAINER["tmpfs"], "/data/appendonlydir": "rw"}}],
        [{**CONTAINER, "networks": [*CONTAINER["networks"], "other"]}],
        [{**CONTAINER, "privileged": True}],
        [{**CONTAINER, "cap_add": ["SYS_ADMIN"]}],
        [{**CONTAINER, "security_opt": ["seccomp=unconfined"]}],
        [{**CONTAINER, "restart_policy": "always"}],
        [{**CONTAINER, "user": "root"}],
        [{**CONTAINER, "image_manifest": {**CONTAINER["image_manifest"], "architecture": "amd64"}}],
        [{**CONTAINER, "image_manifest": None}],
    ],
    ids=[
        "none", "two", "recreated", "already-started", "other-image", "no-data-volume",
        "writable-bind-over-appendonlydir", "writable-support-script", "extra-mount",
        "entrypoint", "command", "tmpfs", "network", "privileged", "capability",
        "security-option", "restart-policy", "configured-user", "amd64-platform", "unknown-platform",
    ],
)  # fmt: skip
def test_only_the_audited_never_started_container_is_accepted(containers: list) -> None:
    accepted = {"containers": [CONTAINER]}
    mig.validate_target_container(accepted, image=POLICY.target.redis_image, expected_id=CONTAINER["id"])
    with pytest.raises(mig.MigrationGuardError):
        mig.validate_target_container(
            {"containers": containers}, image=POLICY.target.redis_image, expected_id=CONTAINER["id"]
        )


def test_bind_sources_must_be_the_exact_approved_paths() -> None:
    approved = {"bundle_dir": "/synthetic", "secret_root": "/synthetic"}
    mig.validate_target_sources([CONTAINER], **approved)
    for wrong in ({"secret_root": "/elsewhere"}, {"bundle_dir": "/elsewhere"}):
        with pytest.raises(mig.MigrationGuardError, match="approved paths"):
            mig.validate_target_sources([CONTAINER], **{**approved, **wrong})


def test_the_expected_container_shape_repeats_the_release_compose_contract() -> None:
    root = Path(__file__).resolve().parents[1]
    redis = yaml.safe_load((root / "compose.yaml").read_text())["services"]["redis"]
    assert tuple(redis["entrypoint"]) == mig.TARGET_ENTRYPOINT
    assert tuple(redis["command"]) == mig.TARGET_COMMAND
    assert redis["tmpfs"] == [f"{path}:{options}" for path, options in mig.TARGET_TMPFS.items()]
    assert redis["networks"] == ["agent_net"]
    assert redis["restart"] == mig.TARGET_RESTART_POLICY
    assert not {"user", "security_opt", "privileged", "cap_add", "platform", "init"} & set(redis)
    volumes = [entry.split(":") for entry in redis["volumes"]]
    assert [v for v in volumes if v[0] == "redis_data"] == [["redis_data", mig.TARGET_DATA_PATH]]
    binds = {v[1]: (v[0].rpartition("/")[2], v[2]) for v in volumes if v[0] != "redis_data"}
    assert binds == {d: (leaf.rpartition("/")[2], "ro") for d, leaf in mig.TARGET_SUPPORT_MOUNTS.items()}
    assert mig.TARGET_SECRET_MOUNTS == {
        f"/run/secrets/{target}": candidate_release.REDIS_SECRET_LEAVES[source]
        for source, target in candidate_release.RELEASE_SERVICE_SECRETS["redis"].items()
    }


def test_the_capacity_precheck_is_no_weaker_than_the_post_shutdown_check() -> None:
    exact = mig.validate_capacity(_summary(), CAPACITY, POLICY.capacity)
    bound = mig.validate_capacity_bound(CAPACITY, POLICY.capacity, node_count=POLICY.topology.expected_node_count)
    assert bound.required_bytes >= exact.required_bytes
    assert bound.required_inodes >= exact.required_inodes


def test_the_task_statuses_are_those_of_the_lifecycle_contract() -> None:
    assert mig.TASK_STATUSES == {status.value for status in TaskLifecycleStatus}


def test_only_successfully_finished_saves_are_reported() -> None:
    log = "\n".join(
        f"{pid}:{role} 14 Dec 2026 08:{clock} * {text}"
        for pid, role, clock, text in (
            (1, "M", "00:00.000", "Background saving started by pid 7"),
            (1, "M", "00:00.100", "Background saving error"),
            (1, "M", "05:00.000", "Background saving started by pid 8"),
            (1, "M", "05:00.100", "Background saving terminated with success"),
            (1, "M", "10:00.000", "Background saving started by pid 9"),
        )
    )
    assert snapshot.completed_saves(log) == [datetime(2026, 12, 14, 8, 5, tzinfo=UTC)]


def test_the_creation_time_is_read_from_the_snapshot_header() -> None:
    header = b"REDIS0012\xfa\x09redis-ver\x067.4.12\xfa\x05ctime\xc2" + (1765700000).to_bytes(4, "little")
    assert snapshot.rdb_created_at(header + b"\xfe") == 1765700000
    for unreadable in (b"", b"REDIS0012\xfe", header[:-2], b"NOTRDB012" + header[9:]):
        with pytest.raises(mig.MigrationGuardError, match="creation time"):
            snapshot.rdb_created_at(unreadable)


def _observation(**changes: dict) -> dict:
    observed = {
        "orchestrator": {
            "container_id": "0c" * 32,
            "running": False,
            "restarting": False,
            "paused": False,
            "exit_code": 0,
            "oom_killed": False,
            "finished_at": "2026-12-14T08:10:23.660000Z",
        },
        "snapshot": {"sha256": "5d" * 32, "bytes": 10, "created_at_epoch": 1797236117},
        "save": {"started_at": "2026-12-14T08:15:17.011000Z"},
        "records": {
            "dbsize": 32,
            "claims": {"t1": "claim_timed_out"},
            "working": {},
            "status_counts": {"claim_timed_out": 1, "completed": 2},
            "unreadable_claims": 0,
            "unreadable_statuses": 0,
        },
    }
    for key, value in changes.items():
        observed[key] = {**observed[key], **value}
    return observed


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"snapshot": {"created_at_epoch": 1797235823}}, "postdate"),
        ({"snapshot": {"created_at_epoch": 1797236120}}, "logged save wrote"),
        ({"records": {"dbsize": 0}}, "empty"),
        ({"records": {"claims": {"t1": ""}}}, "no readable status"),
        ({"records": {"claims": {"t1": "working"}}}, "still executing"),
        ({"records": {"status_counts": {"busy": 1}}}, "unknown"),
        ({"records": {"unreadable_statuses": 1}}, "status is unreadable"),
    ],
    ids=["stale", "another-save", "empty", "orphan-claim", "working-claim", "unknown-status", "unreadable"],
)
def test_quiescence_is_refused_without_proof(changes: dict, message: str) -> None:
    mig.validate_quiescence(_observation(), not_before="2026-12-14T08:10:00.000000Z")
    with pytest.raises(mig.MigrationGuardError, match=message):
        mig.validate_quiescence(_observation(**changes), not_before="2026-12-14T08:10:00.000000Z")
