"""ADR-0016 Increment 5 M1 Increment 2: durable authority and evidence provenance.

Everything runs in a temporary state root owned by the test user. Evidence is
synthetic: these tests show what the authority accepts and persists, not that
any collector, Docker, or Redis behaves as described.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
import itertools
import json
import os
import shutil
import stat
import tempfile
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_admin as admin
from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_mover as mover

MIGRATION_ID = "mig-synthetic-1"
CANDIDATE_ID = "cand-001"
MANIFEST_SHA = "ab" * 32
COLLECTOR = "cd" * 32
HOLDER = "synthetic@synthetic-host:migrate"
CREATED = "2030-01-01T00:00:00Z"
READY = "SYNTHETIC ready to exit"
SOURCE = {"project": "old-synthetic", "volume_name": "old-synthetic_redis_data", "volume_created_at": CREATED}
REDIS_IMAGE = "docker.io/library/redis@sha256:" + "12" * 32
CONTAINER_ID = "34" * 32
TARGET_CONTAINER = {
    "id": CONTAINER_ID,
    "name": "/autonomous-agent-lab-redis-1",
    "image": REDIS_IMAGE,
    "project": "autonomous-agent-lab",
    "service": "redis",
    "status": "created",
    "network_mode": "autonomous-agent-lab_agent_net",
    "networks": ["autonomous-agent-lab_agent_net"],
    "entrypoint": list(guards.TARGET_ENTRYPOINT),
    "command": list(guards.TARGET_COMMAND),
    "tmpfs": dict(guards.TARGET_TMPFS),
    "privileged": False,
    "cap_add": [],
    "security_opt": [],
    "restart_policy": "unless-stopped",
    "user": "",
    "image_manifest": {"digest": "sha256:" + "ab" * 32, "os": "linux", "architecture": "arm64"},
    "mounts": [
        {
            "type": "volume", "name": "autonomous-agent-lab_redis_data", "source": None,
            "destination": "/data", "read_write": True,
        },
        *(
            {"type": "bind", "name": None, "source": f"/synthetic/{leaf}", "destination": dest, "read_write": False}
            for dest, leaf in {**guards.TARGET_SUPPORT_MOUNTS, **guards.TARGET_SECRET_MOUNTS}.items()
        ),
    ],
}
POLICY = {
    "clean_stop": {"ready_marker": READY, "failure_markers": ["SYNTHETIC persistence error"]},
    "topology": {"snapshot_name": "dump.rdb", "expected_node_count": 6},
    "capacity": {
        "rewrite_headroom_floor_bytes": 256 * 1024**2,
        "safety_margin_bytes": 10 * 1024**3,
        "spare_inodes": 100_000,
        "max_source_bytes": 64 * 1024**2,
    },
    "target": {
        "redis_image": REDIS_IMAGE,
        "compose_sha256": "56" * 32,
        "env_sha256": "9a" * 32,
        "accepted_defaults": [],
        "mover_image": mover.MOVER_IMAGE,
        "verifier_image": "docker.io/library/python@sha256:" + "ef" * 32,
    },
    "evidence": {"max_age_seconds": 120, "collectors": dict.fromkeys(auth.EVIDENCE_KINDS, COLLECTOR)},
}
REDIS_PROCESS = {
    "container_id": CONTAINER_ID,
    "pid": 5252,
    "start_time": 987654,
    "comm": "redis-server",
    "uids": [999] * 4,
    "gids": [1000] * 4,
    "redis_uid": 999,
    "redis_gid": 1000,
}
BUNDLE = {
    "candidate_id": CANDIDATE_ID,
    "manifest_sha256": MANIFEST_SHA,
    "compose_sha256": POLICY["target"]["compose_sha256"],
    "redis_image": REDIS_IMAGE,
}
MANIFEST_TEXT = "file a.1.base.rdb seq 1 type b\nfile a.1.incr.aof seq 1 type i\n"
STOPPED = {"running": False, "restarting": False, "paused": False}
WRITERS_STOPPED = {
    "writers": dict.fromkeys(guards.WRITER_SERVICES, STOPPED),
    "old_network_running_services": ["redis"],
    "source_volume_active_attachers": ["redis"],
}
TARGET_ABSENT = {"target_volume_exists": False, "target_project_containers": []}
MAINTENANCE = {"maintenance_state": "maintenance-active-verified", "external_denial_verified": True}


def _safe(path: Path) -> bool:
    real = Path(os.path.realpath(path))
    return not any(os.stat(p).st_mode & (stat.S_IWGRP | stat.S_IWOTH) for p in (real, *real.parents))


@pytest.fixture
def root(tmp_path: Path) -> Iterator[Path]:
    """A directory with no group or world writable ancestor (Linux /tmp is not one)."""
    if _safe(tmp_path):
        yield Path(os.path.realpath(tmp_path))
        return
    base = Path(os.path.realpath(os.environ.get("RUNNER_TEMP") or Path.home()))
    if not _safe(base):
        pytest.fail("no temporary directory with trusted ancestors")
    created = Path(tempfile.mkdtemp(prefix="tal-migration-", dir=base))
    try:
        yield created
    finally:
        shutil.rmtree(created, ignore_errors=True)


def _quiescence(stamp: Any, **records: Any) -> dict[str, Any]:
    """A qualifying observation: stop, then a save started two seconds later."""
    stopped, saved = stamp(), stamp(2)
    return {
        "orchestrator": {
            "container_id": "0c" * 32,
            **STOPPED,
            "exit_code": 0,
            "oom_killed": False,
            "finished_at": stopped,
        },
        "snapshot": {
            "sha256": "5d" * 32,
            "bytes": 1024,
            "created_at_epoch": int(datetime.fromisoformat(saved).timestamp()),
        },
        "save": {"started_at": saved},
        "records": {
            "dbsize": 3,
            "claims": {},
            "working": {},
            "status_counts": {"completed": 1},
            "unreadable_claims": 0,
            "unreadable_statuses": 0,
            **records,
        },
    }


def originals(policy: str = "unless-stopped") -> dict:
    return {n: {"container_id": f"old-{n}-id", "restart_policy": policy} for n in guards.OLD_SERVICES}


class Harness:
    """Synthetic operator and collectors around one real on-disk state root."""

    def __init__(self, root: Path) -> None:
        self.path = root / "state"
        self.store = auth.MigrationStore(
            str(self.path), os.getuid(), os.getgid(), frozenset({0, os.getuid()})
        )
        os.chown(root, -1, os.getgid())
        admin.initialize_state_root(self.store)
        self.now = datetime(2030, 1, 2, tzinfo=UTC)
        self.names = itertools.count(1)

    def clock(self) -> datetime:
        self.now += timedelta(seconds=1)
        return self.now

    def stamp(self, offset: int = 0) -> str:
        return auth.format_timestamp(self.now + timedelta(seconds=offset))

    def grant(self, action: auth.MutationAction, ident: str | None = None, **over: Any) -> auth.AuthorizationReference:
        fields: dict[str, Any] = {
            "authorization_id": ident or f"auth-{action.value}",
            "action": action,
            "migration_id": MIGRATION_ID,
            "candidate_id": CANDIDATE_ID,
            "manifest_sha256": MANIFEST_SHA,
            "holder": HOLDER,
            "issued_at": self.stamp(),
            "expires_at": self.stamp(3600),
            "source": SOURCE,
            "policy": POLICY,
        }
        if action.value in auth.REVISION_BOUND_ACTIONS:
            fields["lock_revision"] = 1
        fields.update(over)
        return admin.issue_authorization(self.store, **fields)

    def evidence(self, kind: str, payload: Any, /, **over: Any) -> str:
        name = f"e{next(self.names)}"
        document = {
            "schema_version": 1,
            "kind": kind,
            "migration_id": MIGRATION_ID,
            "collector_sha256": COLLECTOR,
            "observed_at": self.stamp(),
            "payload": payload,
        }
        document.update(over)
        self.store.write("evidence", f"{name}.json", document)
        return name

    def begin(
        self, reference: auth.AuthorizationReference | None = None, **bundle: str
    ) -> auth.DurableMigrationSession:
        reference = reference or self.grant(auth.MutationAction.M2B_MIGRATION)
        return auth.DurableMigrationSession.begin(
            self.store,
            clock=self.clock,
            authorization=reference,
            candidate_bundle=self.evidence("candidate-bundle", {**BUNDLE, **bundle}),
            maintenance=self.evidence("maintenance", MAINTENANCE),
            target_absence=self.evidence("target-absence", TARGET_ABSENT),
            capacity=self.capacity(),
            verify_environment=lambda _: None,
        )

    def suppress(self, session: auth.DurableMigrationSession) -> None:
        session.authorize_restart_suppression(
            authorization=self.grant(auth.MutationAction.RESTART_SUPPRESSION),
            original_restart_policies=self.evidence(
                "original-restart-policies", originals()
            ),
        )

    def quiesce(
        self, session: auth.DurableMigrationSession, *, inventory: dict[str, Any] | None = None, **stop_changes: Any
    ) -> None:
        session.accept_quiescence(quiescence=self.evidence("quiescence", _quiescence(self.stamp)))
        session.accept_stopped_writers(
            restart_policies=self.evidence("observed-restart-policies", dict.fromkeys(guards.OLD_SERVICES, "no")),
            writers=self.evidence("writers", WRITERS_STOPPED),
        )
        stop = {
            "stop_timeout_seconds": 60,
            "log_capture_attached_at": self.stamp(),
            "stop_requested_at": self.stamp(),
            "finished_at": self.stamp(),
            "exit_code": 0,
            "oom_killed": False,
            "capture_end_reason": "container_exited",
            "captured_log": f"{READY}\n",
            **stop_changes,
        }
        session.accept_quiesced_source(
            clean_stop=self.evidence("clean-stop", stop),
            detached=self.detached(),
            source_volume=self.evidence(
                "source-volume",
                _volume(SOURCE["volume_name"], SOURCE["project"], CREATED),
            ),
            inventory=self.evidence("source-inventory", inventory or _inventory()),
            capacity=self.capacity(),
        )

    def detached(self) -> str:
        return self.evidence("detached", {"redis": STOPPED, "active_attachers": []})

    def capacity(self) -> str:
        return self.evidence(
            "capacity", {"available_bytes": 200 * 1024**3, "free_inodes": 1_000_000, "same_filesystem": True}
        )

    def copy_started(self) -> tuple[auth.DurableMigrationSession, str]:
        session = self.begin()
        self.suppress(session)
        self.quiesce(session)
        created = self.stamp()
        session.record_target_created(
            empty_target=self.evidence(
                "empty-target",
                {**_target_volume(created), "inspection_complete": True, "entries": []},
            )
        )
        session.record_copy_started()
        return session, created

    def write_assumed(self) -> auth.DurableMigrationSession:
        session, created = self.copy_started()
        session.record_copy_verified(
            verdict=self.evidence("verifier-verdict", _verdict(created)),
            source_inventory=self.evidence("source-inventory", _inventory()),
            detached=self.detached(),
        )
        session.assume_target_write(
            maintenance=self.evidence("maintenance", MAINTENANCE),
            writers_stopped=self.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
            detached=self.detached(),
            target_volume=self.evidence("target-volume", _target_volume(created)),
            target_inventory=self.evidence("target-inventory", _inventory()),
            capacity=self.capacity(),
        )
        return session

    def on_disk(self) -> dict[str, Any]:
        return json.loads((self.path / auth.LOCK_NAME).read_text())


def _volume(name: str, project: str, created: str) -> dict[str, Any]:
    return {
        "name": name,
        "driver": "local",
        "scope": "local",
        "options": {},
        "compose_project": project,
        "compose_volume": "redis_data",
        "created_at": created,
    }


def _target_volume(created: str) -> dict[str, Any]:
    volume = _volume("autonomous-agent-lab_redis_data", "autonomous-agent-lab", created)
    return {**volume, "active_attachers": [], "containers": [TARGET_CONTAINER]}


def _inventory() -> dict[str, Any]:
    def node(path: str, data: bytes | None) -> dict[str, Any]:
        return {
            "path": path,
            "type": "dir" if data is None else "file",
            "uid": 999,
            "gid": 1000,
            "mode": 0o755 if data is None else 0o644,
            "nlink": 2 if data is None else 1,
            "device": 7,
            "size": 4096 if data is None else len(data),
            "allocated": 4096,
            "mtime_ns": 1,
            "sha256": None if data is None else hashlib.sha256(data).hexdigest(),
            "acl_present": False,
            "xattr_names": [],
            "xattr_sha256": {},
        }

    return {
        "inspection_complete": True,
        "nodes": [
            node(".", None),
            node("appendonlydir", None),
            node("dump.rdb", b"rdb"),
            node("appendonlydir/a.1.base.rdb", b"base"),
            node("appendonlydir/a.1.incr.aof", b"incr"),
            node("appendonlydir/a.manifest", MANIFEST_TEXT.encode()),
        ],
        "manifest_name": "a.manifest",
        "manifest_text": MANIFEST_TEXT,
    }


@pytest.fixture
def harness(root: Path) -> Harness:
    return Harness(root)


def _verdict(created: str) -> dict[str, str]:
    digest = guards.validate_topology(_inventory(), guards.TopologyPolicy("dump.rdb", 6)).digest
    return {
        "verdict": "PASS",
        "migration_id": MIGRATION_ID,
        "volume_name": "autonomous-agent-lab_redis_data",
        "volume_created_at": created,
        "source_digest": digest,
        "target_digest": digest,
    }


def test_representative_workflow_is_durable_at_each_boundary(harness: Harness) -> None:
    session, created = harness.copy_started()
    assert harness.on_disk()["state"] == "REDIS_COPY_STARTED"

    session.record_copy_verified(
        verdict=harness.evidence("verifier-verdict", _verdict(created)),
        source_inventory=harness.evidence("source-inventory", _inventory()),
        detached=harness.detached(),
    )
    session.assume_target_write(
        maintenance=harness.evidence("maintenance", MAINTENANCE),
        writers_stopped=harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
        detached=harness.detached(),
        target_volume=harness.evidence("target-volume", _target_volume(created)),
        target_inventory=harness.evidence("target-inventory", _inventory()),
        capacity=harness.capacity(),
    )
    session.close()

    record = harness.on_disk()
    assert record["state"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert record["original_restart_policies"] == dict.fromkeys(guards.OLD_SERVICES, "unless-stopped")
    assert record["authorization_ids"] == ["auth-m2b-migration", "auth-restart-suppression"]
    assert stat.S_IMODE((harness.path / auth.LOCK_NAME).stat().st_mode) == 0o600


@pytest.mark.parametrize("defect", ["nonce", "expired", "future", "action", "mode", "symlink", "forged-object"])
def test_an_untrusted_or_mismatched_authorization_creates_no_lock(harness: Harness, defect: str) -> None:
    over: dict[str, Any] = {}
    if defect == "expired":
        over = {"issued_at": harness.stamp(-100), "expires_at": harness.stamp(-10)}
    if defect == "future":
        over = {"issued_at": harness.stamp(500), "expires_at": harness.stamp(600)}
    action = auth.MutationAction.ROLLBACK if defect == "action" else auth.MutationAction.M2B_MIGRATION
    reference: Any = harness.grant(action, "grant-1", **over)
    record = harness.path / "authorizations" / "grant-1.json"
    if defect == "nonce":
        reference = auth.AuthorizationReference("grant-1", "guessed")
    if defect == "mode":
        os.chmod(record, 0o644)
    if defect == "symlink":
        moved = record.rename(harness.path / "moved.json")
        record.symlink_to(moved)
    if defect == "forged-object":
        reference = auth.AuthorizationReference("never-issued", "nonce")

    with pytest.raises(guards.MigrationGuardError):
        harness.begin(reference)
    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())


def test_single_use_survives_a_restart_and_removal_of_the_lock(harness: Harness) -> None:
    reference = harness.grant(auth.MutationAction.M2B_MIGRATION)
    harness.begin(reference).close()
    with pytest.raises(guards.MigrationGuardError, match="already exists"):
        harness.begin(reference)
    (harness.path / auth.LOCK_NAME).unlink()  # a human archiving the lock
    with pytest.raises(guards.MigrationGuardError, match="already used"):
        harness.begin(reference)


def test_only_one_updater_is_live_and_a_restart_cannot_resume(harness: Harness) -> None:
    session = harness.begin()
    with pytest.raises(guards.MigrationGuardError, match="another migration updater"):
        auth.recover_after_interruption(harness.store, clock=harness.clock)
    session.close()  # the process ends

    assert harness.on_disk()["state"] == "MUTATION_STARTED"
    record = auth.recover_after_interruption(harness.store, clock=harness.clock)
    assert record["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert record["interrupted_from"] == "MUTATION_STARTED"
    assert auth.recover_after_interruption(harness.store, clock=harness.clock) == record
    with pytest.raises(guards.MigrationGuardError, match="already exists"):
        harness.begin(harness.grant(auth.MutationAction.M2B_MIGRATION, "second"))


@pytest.mark.parametrize(
    ("over", "message"),
    [
        ({"collector_sha256": "ee" * 32}, "collector"),
        ({"migration_id": "mig-other"}, "another migration"),
        ({"kind": "capacity"}, "another kind"),
        ({"observed_at": "2030-01-01T23:00:00Z"}, "predates"),
        ({"observed_at": "2030-01-03T00:00:00Z"}, "future"),
    ],
)
def test_evidence_without_provenance_or_freshness_interrupts(
    harness: Harness, over: dict[str, str], message: str
) -> None:
    session = harness.begin()
    reference = harness.grant(auth.MutationAction.RESTART_SUPPRESSION)
    name = harness.evidence("original-restart-policies", originals("no"), **over)
    with pytest.raises(guards.MigrationGuardError, match=message):
        session.authorize_restart_suppression(authorization=reference, original_restart_policies=name)
    assert harness.on_disk()["interrupted_from"] == "MUTATION_STARTED"
    with pytest.raises(guards.MigrationGuardError, match="session has ended"):
        session.record_copy_started()


def test_stale_and_reused_evidence_is_refused(harness: Harness) -> None:
    session = harness.begin()
    name = harness.evidence("original-restart-policies", originals("no"))
    harness.now += timedelta(seconds=121)
    with pytest.raises(guards.MigrationGuardError, match="stale"):
        session.authorize_restart_suppression(
            authorization=harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
            original_restart_policies=name,
        )


def _evidence_digest(harness: Harness, name: str) -> str:
    return hashlib.sha256((harness.path / "evidence" / f"{name}.json").read_bytes()).hexdigest()


def _assert_process_refused(harness: Harness, session: auth.DurableMigrationSession, name: str, message: str) -> None:
    with pytest.raises(guards.MigrationGuardError, match=message):
        session.record_target_process(redis_process=name)
    record = harness.on_disk()
    assert record["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert record["target_process_digest"] is None
    with pytest.raises(guards.MigrationGuardError, match="session has ended"):
        session.record_target_process(redis_process=name)


def test_the_redis_process_evidence_is_durably_bound_to_the_lock(harness: Harness) -> None:
    with harness.write_assumed() as session:
        assert harness.on_disk()["target_process_digest"] is None
        name = harness.evidence("redis-process", REDIS_PROCESS)
        session.record_target_process(redis_process=name)
    record = harness.on_disk()
    assert record["state"] == "TARGET_REDIS_WRITE_ASSUMED"  # no new state
    assert record["target_process_digest"] == _evidence_digest(harness, name)
    assert record["target_process_digest"] in record["evidence_digests"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"container_id": "56" * 32}, "another container"),
        ({"uids": [0] * 4}, "redis account"),
        ({"gids": [1000, 1000, 0, 1000]}, "redis account"),
        ({"uids": [999]}, "redis account"),
        ({"redis_uid": 0}, "must not be root"),
        ({"comm": "setpriv"}, "not redis-server"),
        ({"pid": 1}, "pid is invalid"),
        ({"start_time": 0}, "start time is invalid"),
        ({"start_time": None}, "start time"),
    ],
)
def test_contradictory_process_evidence_is_refused(harness: Harness, change: dict, message: str) -> None:
    session = harness.write_assumed()
    name = harness.evidence("redis-process", {**REDIS_PROCESS, **change})
    _assert_process_refused(harness, session, name, message)


@pytest.mark.parametrize(
    ("defect", "message"),
    [
        ("incomplete", "redis process evidence"),
        ("collector", "collector is not approved"),
        ("other-migration", "another migration"),
        ("before-the-write", "predates"),
        ("stale", "stale"),
    ],
)
def test_unusable_process_evidence_is_refused(harness: Harness, defect: str, message: str) -> None:
    early = harness.evidence("redis-process", REDIS_PROCESS)
    session = harness.write_assumed()
    payload = {key: value for key, value in REDIS_PROCESS.items() if key != "start_time"}
    name = {
        "incomplete": lambda: harness.evidence("redis-process", payload),
        "collector": lambda: harness.evidence("redis-process", REDIS_PROCESS, collector_sha256="0" * 64),
        "other-migration": lambda: harness.evidence("redis-process", REDIS_PROCESS, migration_id="earlier"),
        "before-the-write": lambda: early,
        "stale": lambda: harness.evidence("redis-process", REDIS_PROCESS),
    }[defect]()
    if defect == "stale":
        harness.now += timedelta(seconds=121)
    _assert_process_refused(harness, session, name, message)


def test_the_redis_process_is_recorded_only_once(harness: Harness) -> None:
    session = harness.write_assumed()
    name = harness.evidence("redis-process", REDIS_PROCESS)
    session.record_target_process(redis_process=name)
    with pytest.raises(guards.MigrationGuardError, match="already recorded"):
        session.record_target_process(redis_process=name)
    record = harness.on_disk()
    assert record["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert record["target_process_digest"] == _evidence_digest(harness, name)


@pytest.mark.parametrize("failure", ["write-raises", "write-is-lost"])
def test_success_is_not_reported_unless_the_record_is_durable(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    session = harness.write_assumed()
    replace = auth.MigrationStore._replace_lock

    def defective(store: auth.MigrationStore, document: dict) -> None:
        if document["state"] != "TARGET_REDIS_WRITE_ASSUMED" or document["target_process_digest"] is None:
            replace(store, document)  # the interruption record still works
        elif failure == "write-raises":
            raise guards.MigrationGuardError("migration record could not be written durably")

    monkeypatch.setattr(auth.MigrationStore, "_replace_lock", defective)
    name = harness.evidence("redis-process", REDIS_PROCESS)
    _assert_process_refused(harness, session, name, "durabl")


def test_one_evidence_file_cannot_satisfy_two_steps(harness: Harness) -> None:
    session, created = harness.copy_started()
    verdict = harness.evidence("verifier-verdict", _verdict(created))
    after = harness.evidence("source-inventory", _inventory())
    # Stamped at the instant of the next step, so freshness alone would accept it twice.
    detached = harness.evidence("detached", {"redis": STOPPED, "active_attachers": []}, observed_at=harness.stamp(1))
    session.record_copy_verified(verdict=verdict, source_inventory=after, detached=detached)
    with pytest.raises(guards.MigrationGuardError, match="already used"):
        session.assume_target_write(
            maintenance=harness.evidence("maintenance", MAINTENANCE),
            writers_stopped=harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
            detached=detached,
            target_volume=harness.evidence("target-volume", _target_volume(created)),
            target_inventory=harness.evidence("target-inventory", _inventory()),
            capacity=harness.capacity(),
        )
    assert harness.on_disk()["interrupted_from"] == "REDIS_COPY_COMPLETE"


def test_constructing_a_session_over_an_existing_lock_cannot_resume_it(harness: Harness) -> None:
    harness.begin().close()
    revision = harness.on_disk()["revision"]
    intruder = auth.DurableMigrationSession(
        harness.store, harness.clock, harness.store.acquire_updater(), revision, "guessed"
    )
    with pytest.raises(guards.MigrationGuardError, match="did not begin"):
        intruder.record_copy_started()
    assert harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


def test_a_failure_inside_begin_after_the_lock_exists_is_recorded(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_: object, **__: object) -> None:
        raise guards.MigrationGuardError("synthetic consumption failure")

    monkeypatch.setattr(auth, "_consume", refuse)
    with pytest.raises(guards.MigrationGuardError, match="synthetic"):
        harness.begin()
    assert harness.on_disk()["interrupted_from"] == "PRE_MUTATION"


@pytest.mark.parametrize("site", ["begin", "step"])
def test_a_failed_interruption_record_does_not_mask_the_original_failure(
    harness: Harness, monkeypatch: pytest.MonkeyPatch, site: str
) -> None:
    def fail_original(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    def fail_recording(*_: object, **__: object) -> None:
        raise guards.MigrationGuardError("synthetic recording failure")

    session = harness.begin() if site == "step" else None
    monkeypatch.setattr(auth, "_consume" if session is None else "_advance", fail_original)
    monkeypatch.setattr(auth, "_mark_interrupted", fail_recording)

    with pytest.raises(KeyboardInterrupt) as caught:
        if session is None:
            harness.begin()
        else:
            harness.suppress(session)

    assert any("could not be recorded" in note for note in caught.value.__notes__)
    assert harness.on_disk()["state"] == ("PRE_MUTATION" if session is None else "MUTATION_STARTED")
    os.close(harness.store.acquire_updater())  # the updater guard was released


def test_policy_comes_only_from_the_approved_record(harness: Harness) -> None:
    for method in (auth.DurableMigrationSession.begin, auth.DurableMigrationSession.accept_quiesced_source):
        assert not {"policy", "source"} & set(inspect.signature(method).parameters)

    session = harness.begin()
    harness.suppress(session)
    with pytest.raises(guards.MigrationGuardError, match="ready-to-exit"):
        harness.quiesce(session, captured_log="Redis is now ready to exit, bye bye...\n")


def test_a_changed_snapshot_identity_is_rejected(harness: Harness) -> None:
    session = harness.begin()
    harness.suppress(session)
    changed = _inventory()
    next(node for node in changed["nodes"] if node["path"] == "dump.rdb")["path"] = "other.rdb"
    with pytest.raises(guards.MigrationGuardError, match="closed set"):
        harness.quiesce(session, inventory=changed)
    assert harness.on_disk()["source_digest"] is None


def test_a_changed_node_count_is_rejected(harness: Harness) -> None:
    session = harness.begin()
    harness.suppress(session)
    # A second increment is a well-formed topology, so only the approved count refuses it.
    changed = _inventory()
    text = MANIFEST_TEXT + "file a.2.incr.aof seq 2 type i\n"
    manifest = next(node for node in changed["nodes"] if node["path"] == "appendonlydir/a.manifest")
    manifest.update(size=len(text), sha256=hashlib.sha256(text.encode()).hexdigest())
    changed["nodes"].append({**changed["nodes"][-2], "path": "appendonlydir/a.2.incr.aof"})
    changed["manifest_text"] = text
    with pytest.raises(guards.MigrationGuardError, match="node count differs"):
        harness.quiesce(session, inventory=changed)
    assert harness.on_disk()["source_digest"] is None


def test_a_second_authorization_cannot_change_the_approved_policy(harness: Harness) -> None:
    session = harness.begin()
    weaker = {**POLICY, "clean_stop": {"ready_marker": "x", "failure_markers": ["y"]}}
    with pytest.raises(guards.MigrationGuardError, match="different policy"):
        session.authorize_restart_suppression(
            authorization=harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=weaker),
            original_restart_policies=harness.evidence(
                "original-restart-policies", originals("no")
            ),
        )


def test_a_copy_must_be_verified_against_the_persisted_baseline(harness: Harness) -> None:
    session, created = harness.copy_started()
    with pytest.raises(guards.MigrationGuardError, match="target does not match"):
        session.record_copy_verified(
            verdict=harness.evidence("verifier-verdict", {**_verdict(created), "target_digest": "0" * 64}),
            source_inventory=harness.evidence("source-inventory", _inventory()),
            detached=harness.detached(),
        )
    assert harness.on_disk()["interrupted_from"] == "REDIS_COPY_STARTED"


def test_a_failed_lock_write_ends_the_session(harness: Harness, monkeypatch: pytest.MonkeyPatch) -> None:
    session = harness.begin()
    harness.suppress(session)

    def refuse(*_: object, **__: object) -> None:
        raise OSError("synthetic replace failure")

    with monkeypatch.context() as patched:
        patched.setattr(os, "replace", refuse)
        with pytest.raises(guards.MigrationGuardError):
            harness.quiesce(session)
    with pytest.raises(guards.MigrationGuardError, match="session has ended"):
        session.record_copy_started()
    assert harness.on_disk()["source_digest"] is None


@pytest.mark.parametrize("bad", [datetime(2030, 1, 2, 1), None])
def test_an_unusable_clock_fails_closed(harness: Harness, bad: datetime | None) -> None:
    reference = harness.grant(auth.MutationAction.M2B_MIGRATION)
    with pytest.raises(guards.MigrationGuardError, match="clock must return UTC"):
        auth.DurableMigrationSession.begin(
            harness.store,
            clock=lambda: bad,
            authorization=reference,
            maintenance="unread",
            target_absence="unread",
            capacity="unread",
            candidate_bundle="unread",
            verify_environment=lambda _: None,
        )
    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())

    session = harness.begin(reference)
    revision = harness.on_disk()["revision"]
    session._clock = lambda: bad
    with pytest.raises(guards.MigrationGuardError, match="clock must return UTC"):
        harness.suppress(session)  # valid in this state, so the clock is what fails
    # No time can be stamped, so the lock is untouched; the session is still dead.
    assert harness.on_disk()["revision"] == revision
    with pytest.raises(guards.MigrationGuardError, match="session has ended"):
        session.record_copy_started()
    record = auth.recover_after_interruption(harness.store, clock=harness.clock)
    assert record["interrupted_from"] == "MUTATION_STARTED"


@pytest.mark.parametrize("key", ["candidate_id", "manifest_sha256", "compose_sha256", "redis_image"])
def test_another_bundle_refuses_before_the_lock_and_keeps_the_authorization(harness: Harness, key: str) -> None:
    reference = harness.grant(auth.MutationAction.M2B_MIGRATION)
    other = "docker.io/library/redis@sha256:" + "99" * 32 if key == "redis_image" else "99" * 32
    with pytest.raises(guards.MigrationGuardError, match="not the approved candidate"):
        harness.begin(reference, **{key: other})
    assert auth.read_migration_lock(harness.store) is None
    harness.begin(reference).close()  # still unused


def test_the_public_write_cannot_overwrite_authoritative_records(harness: Harness) -> None:
    session = harness.begin()
    name = harness.evidence("writers", {})
    for subdirectory, filename in ((None, auth.LOCK_NAME), ("evidence", f"{name}.json")):
        path = harness.path / (subdirectory or "") / filename
        before = path.read_bytes()
        with pytest.raises(guards.MigrationGuardError):
            harness.store.write(subdirectory, filename, {"forged": True})
        with pytest.raises(TypeError):
            harness.store.write(subdirectory, filename, {"forged": True}, replace=True)
        assert path.read_bytes() == before
    session.close()


def test_state_root_and_policy_refusals(harness: Harness) -> None:
    for forbidden in ("/opt/tiny-agent-lab/operations", "/var/lib/tiny-agent-lab-preprod-recovery/state", "rel"):
        with pytest.raises(guards.MigrationGuardError):
            auth.MigrationStore(forbidden, 0, 0, frozenset({0}))
    incomplete = {**POLICY, "evidence": {"max_age_seconds": 120, "collectors": {"writers": COLLECTOR}}}
    with pytest.raises(guards.MigrationGuardError):
        harness.grant(auth.MutationAction.M2B_MIGRATION, "bad", policy=incomplete)


def test_the_controller_side_never_imports_the_issuing_side() -> None:
    tree = ast.parse(Path(auth.__file__).read_text())
    imported = {
        name
        for node in ast.walk(tree)
        if isinstance(node, (ast.Import, ast.ImportFrom))
        for name in [getattr(node, "module", None), *(alias.name for alias in node.names)]
        if name
    }
    assert not any("migration_admin" in name for name in imported)


# --- WP2 closure: maintenance intake and illegal transitions ----------------------


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {"maintenance_state": "maintenance-active-verified"},
        {**MAINTENANCE, "external_denial_verified": False},
        {**MAINTENANCE, "maintenance_state": "maintenance-requested"},
    ],
    ids=["absent", "partial", "denial-unverified", "not-yet-active"],
)
def test_unproven_maintenance_creates_no_lock_and_keeps_the_authorization(
    harness: Harness, payload: dict | None
) -> None:
    reference = harness.grant(auth.MutationAction.M2B_MIGRATION)
    name = "never-collected" if payload is None else harness.evidence("maintenance", payload)

    with pytest.raises(guards.MigrationGuardError):
        auth.DurableMigrationSession.begin(
            harness.store,
            clock=harness.clock,
            authorization=reference,
            candidate_bundle=harness.evidence("candidate-bundle", BUNDLE),
            maintenance=name,
            target_absence=harness.evidence("target-absence", TARGET_ABSENT),
            capacity=harness.capacity(),
            verify_environment=lambda _: None,
        )

    assert auth.read_migration_lock(harness.store) is None
    assert not list((harness.path / "consumed").iterdir())


@pytest.mark.parametrize(
    ("step", "evidence"),
    [
        ("record_copy_started", {}),
        ("record_copy_verified", dict.fromkeys(("verdict", "source_inventory", "detached"), "unread")),
        ("record_target_process", {"redis_process": "unread"}),
    ],
)
def test_a_step_out_of_order_is_refused_and_interrupts(harness: Harness, step: str, evidence: dict) -> None:
    session = harness.begin()
    with pytest.raises(guards.MigrationGuardError, match="step requires"):
        getattr(session, step)(**evidence)
    record = harness.on_disk()
    assert (record["state"], record["interrupted_from"]) == (
        "INTERRUPTED_HUMAN_REVIEW_REQUIRED",
        "MUTATION_STARTED",
    )


def test_clean_stop_evidence_above_256kib_is_written_and_read_durably(harness: Harness) -> None:
    large_log = ("R" * (300 * 1024)) + "\n" + READY + "\n"
    name = harness.evidence(
        "clean-stop",
        {
            "stop_timeout_seconds": guards.REQUIRED_STOP_TIMEOUT_SECONDS,
            "log_capture_attached_at": "2026-12-18T04:00:00Z",
            "stop_requested_at": "2026-12-18T04:00:01Z",
            "finished_at": "2026-12-18T04:00:02Z",
            "exit_code": 0,
            "oom_killed": False,
            "capture_end_reason": "container_exited",
            "captured_log": large_log,
        },
    )
    loaded, _ = harness.store.read("evidence", f"{name}.json", max_bytes=auth.MAX_EVIDENCE_BYTES)
    assert len(loaded["payload"]["captured_log"]) > auth.MAX_RECORD_BYTES
    assert READY in loaded["payload"]["captured_log"]


def test_evidence_exceeding_max_evidence_bytes_fails_closed(harness: Harness) -> None:
    oversized = {"kind": "clean-stop", "payload": {"captured_log": "X" * auth.MAX_EVIDENCE_BYTES}}
    with pytest.raises(guards.MigrationGuardError, match="migration record could not be written durably"):
        harness.store.write("evidence", "oversized.json", oversized)
    assert not (harness.path / "evidence" / "oversized.json").exists()


def test_non_evidence_authority_records_retain_state_file_limit(harness: Harness) -> None:
    oversized_auth = {"padding": "A" * auth.MAX_RECORD_BYTES}
    for subdir, filename in (("authorizations", "oversized-auth.json"), (None, "oversized-lock.json")):
        with pytest.raises(guards.MigrationGuardError, match="migration record could not be written durably"):
            harness.store.write(subdir, filename, oversized_auth)
        target = (harness.path / subdir / filename) if subdir else (harness.path / filename)
        assert not target.exists()


def test_existing_evidence_file_write_fails_closed_without_overwrite(harness: Harness) -> None:
    doc = {"schema_version": 1, "kind": "maintenance", "payload": {"ok": True}}
    harness.store.write("evidence", "immutable.json", doc)
    with pytest.raises(guards.MigrationGuardError, match="migration record could not be written durably"):
        harness.store.write("evidence", "immutable.json", {"schema_version": 1, "kind": "maintenance", "payload": {"ok": False}})
    loaded, _ = harness.store.read("evidence", "immutable.json", max_bytes=auth.MAX_EVIDENCE_BYTES)
    assert loaded["payload"] == {"ok": True}


def test_evidence_write_unlinks_incomplete_file_even_if_close_also_fails(
    harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_fsync = auth.os.fsync
    real_close = auth.os.close
    target_fd: list[int] = []
    real_open = auth.os.open

    def tracking_open(path, flags, mode=0o777, *, dir_fd=None):
        fd = real_open(path, flags, mode, dir_fd=dir_fd)
        if path == "double-fault.json":
            target_fd.append(fd)
        return fd

    def failing_fsync(fd: int) -> None:
        if fd in target_fd:
            raise OSError("simulated fsync failure")
        real_fsync(fd)

    def failing_close(fd: int) -> None:
        real_close(fd)
        if fd in target_fd:
            raise OSError("simulated close failure")

    monkeypatch.setattr(auth.os, "open", tracking_open)
    monkeypatch.setattr(auth.os, "fsync", failing_fsync)
    monkeypatch.setattr(auth.os, "close", failing_close)

    with pytest.raises(guards.MigrationGuardError, match="migration record could not be written durably"):
        harness.store.write("evidence", "double-fault.json", {"schema_version": 1, "kind": "clean-stop"})
    assert not (harness.path / "evidence" / "double-fault.json").exists()
