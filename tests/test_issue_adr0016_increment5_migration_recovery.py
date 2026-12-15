"""ADR-0016 Increment 5 M1 WP2-2 and WP2-3: recovery reopening and restoration.

No Docker runs: the recovery controller talks to ``SimulatedDocker`` and a
synthetic ``/proc/stat``. These tests show what is judged, recorded, asked of
Docker, and refused. They prove nothing about Docker or a host.
"""

# ruff: noqa: F811 - pytest fixtures are imported and then named as parameters
from __future__ import annotations

import itertools
import json
import os
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_source as source
from tests.test_issue_adr0016_increment5_migration_authority import MIGRATION_ID, Harness, root  # noqa: F401
from tests.test_issue_adr0016_increment5_migration_integration import (
    SOURCE_VOLUME,
    TARGET_VOLUME,
    SimulatedDocker,
    _id,
    _migrate,
    _scope,
    harness,  # noqa: F401
    world,  # noqa: F401
)

Fault = Callable[[controller.MigrationController], None]


def _boot(world: SimulatedDocker, moment: float) -> None:
    (world.base / "proc" / "stat").write_text(f"cpu 0 0 0 0\nbtime {int(moment)}\n")


def _fail(*_: object, **__: object) -> None:
    raise guards.MigrationGuardError("synthetic interruption")


def _interrupted(harness: Harness, world: SimulatedDocker, at: str) -> controller.MigrationController:
    """Run a real migration attempt and induce a failure at one seam."""
    _boot(world, harness.now.timestamp() - 3600)
    run = _migrate(harness, world)
    target: Any = run._actions if at in {"create_target_volume", "stop_agents", "stop_redis"} else run._mover
    setattr(target, "run" if at == "mover" else at, _fail)
    with run, pytest.raises(guards.MigrationGuardError, match="synthetic interruption"):
        run.run_copy(**run.grants)
    return run


def _grant(harness: Harness, run: controller.MigrationController, action: auth.MutationAction, **over: Any):
    lock = harness.on_disk()
    ident = over.pop("ident", f"{action.value}-{lock['revision']}")
    fields = {
        "policy": lock["policy"],
        "candidate_id": lock["candidate_id"],
        "manifest_sha256": lock["manifest_sha256"],
        "lock_revision": lock["revision"],
        **over,
    }
    return harness.grant(action, ident, **fields)


def _recovery(harness: Harness, world: SimulatedDocker) -> controller.RecoveryController:
    docker, scope = world.docker(), _scope()
    sink = collectors.EvidenceSink(harness.store, MIGRATION_ID, harness.clock)
    return controller.RecoveryController(
        authority_dir=str(harness.path),
        clock=harness.clock,
        observer=collectors.RecoveryCollector(docker, scope, sink),
        inventory=collectors.DockerInventoryCollector(docker, scope, sink),
        actions=source.OldStackRuntime(docker, scope, sink),
    )


def _reopened(harness: Harness, world: SimulatedDocker, run: controller.MigrationController):
    recovery = _recovery(harness, world)
    recovery.reopen(_grant(harness, run, auth.MutationAction.RECOVERY_SESSION))
    return recovery


def _records(harness: Harness, label: str = "recovery-record") -> list[dict[str, Any]]:
    found = [json.loads(p.read_text()) for p in (harness.path / "evidence").glob(f"{label}-*.json")]
    return sorted((r["payload"] for r in found), key=lambda p: p.get("lock_revision_before", 0))


def _restore_authorization(harness: Harness, run: controller.MigrationController, **over: Any):
    return _grant(harness, run, auth.MutationAction.RESTART_RESTORATION, **over)


def _updates(world: SimulatedDocker, since: int) -> list[list[str]]:
    """Mutations of existing containers. The read-only probe starts only its own temporary one."""
    return [
        c
        for c in world.commands[since:]
        if c[0] in {"update", "stop"} or (c[0] == "start" and not c[-1].startswith("tal-m1-"))
    ]


def _policies(world: SimulatedDocker) -> set[str]:
    return {world.containers[f"old-{n}"]["restart_policy"] for n in guards.OLD_SERVICES}


# --- Reopening -----------------------------------------------------------------


def test_reopening_appends_to_the_lock_without_rewriting_it(harness: Harness, world: SimulatedDocker) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    before = harness.on_disk()

    with _reopened(harness, world, run):
        after = harness.on_disk()
        with pytest.raises(guards.MigrationGuardError, match="another migration updater"):
            auth.recover_after_interruption(harness.store, clock=harness.clock)

    assert after["revision"] == before["revision"] + 2  # the authorization, then the record of it
    assert after["authorization_ids"][:-1] == before["authorization_ids"]
    assert after["evidence_digests"][:-1] == before["evidence_digests"]
    changed = {key for key in before if before[key] != after[key]}
    assert changed == {"revision", "updated_at", "authorization_ids", "evidence_digests"}
    (record,) = _records(harness)
    assert record["event"] == "reopened" and record["authorizes_execution"] is False


@pytest.mark.parametrize(
    ("over", "message"),
    [
        ({"lock_revision": 1}, "another lock revision"),
        ({"migration_id": "mig-other"}, "different migration_id"),
        ({"manifest_sha256": "99" * 32}, "different manifest_sha256"),
    ],
)
def test_a_mismatched_recovery_authorization_changes_nothing(
    harness: Harness, world: SimulatedDocker, over: dict[str, Any], message: str
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    before = harness.on_disk()
    reference = _grant(harness, run, auth.MutationAction.RECOVERY_SESSION, **over)

    with _recovery(harness, world) as recovery, pytest.raises(guards.MigrationGuardError, match=message):
        recovery.reopen(reference)
    assert harness.on_disk() == before
    assert not (harness.path / "consumed" / f"{reference.authorization_id}.json").exists()


def test_another_action_cannot_reopen_and_a_recovery_authorization_is_single_use(
    harness: Harness, world: SimulatedDocker
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    with _recovery(harness, world) as recovery, pytest.raises(guards.MigrationGuardError, match="does not cover"):
        recovery.reopen(_restore_authorization(harness, run))

    reference = _grant(harness, run, auth.MutationAction.RECOVERY_SESSION)
    with _recovery(harness, world) as recovery:
        recovery.reopen(reference)
    with _recovery(harness, world) as recovery, pytest.raises(guards.MigrationGuardError, match="already used"):
        recovery.reopen(reference)


def test_only_an_interrupted_and_readable_lock_reopens(harness: Harness, world: SimulatedDocker) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    reference = _grant(harness, run, auth.MutationAction.RECOVERY_SESSION)
    path = harness.path / auth.LOCK_NAME
    lock = harness.on_disk()

    path.write_text(json.dumps({**lock, "state": "MUTATION_STARTED"}))
    with _recovery(harness, world) as recovery, pytest.raises(guards.MigrationGuardError, match="only an interrupted"):
        recovery.reopen(reference)
    path.write_text("{")
    with _recovery(harness, world) as recovery, pytest.raises(guards.MigrationGuardError, match="malformed"):
        recovery.reopen(reference)


def test_an_interruption_during_reopening_leaves_the_lock_interrupted(
    harness: Harness, world: SimulatedDocker, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    reference = _grant(harness, run, auth.MutationAction.RECOVERY_SESSION)

    def killed(*_: object, **__: object) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(auth.RecoverySession, "_record", killed)
    with _recovery(harness, world) as recovery, pytest.raises(KeyboardInterrupt):
        recovery.reopen(reference)

    lock = harness.on_disk()
    assert (lock["state"], lock["interrupted_from"]) == ("INTERRUPTED_HUMAN_REVIEW_REQUIRED", "MUTATION_STARTED")
    assert lock["authorization_ids"][-1] == reference.authorization_id  # burned, so not reusable
    auth.recover_after_interruption(harness.store, clock=harness.clock)  # the updater guard was released


# --- Reconciliation: each class of record section 2.3 --------------------------


@pytest.mark.parametrize(
    ("at", "reached", "rollback_class"),
    [
        ("create_target_volume", "MUTATION_STARTED", "B"),
        ("mover", "REDIS_COPY_STARTED", "C"),
    ],
)
def test_a_proven_interruption_is_eligible_for_review_only(
    harness: Harness, world: SimulatedDocker, at: str, reached: str, rollback_class: str
) -> None:
    run = _interrupted(harness, world, at)
    mark = len(world.commands)
    with _reopened(harness, world, run) as recovery:
        finding = recovery.reconcile()

    assert (finding.rollback_class, finding.eligible_for_review, finding.refusals) == (rollback_class, True, ())
    record = _records(harness)[-1]
    assert (record["event"], record["rollback_class"]) == ("reconciled", rollback_class)
    assert record["human_review_required"] is True and record["authorizes_execution"] is False
    assert harness.on_disk()["interrupted_from"] == reached
    assert _updates(world, mark) == []


def test_a_verified_and_never_started_copy_is_class_d(harness: Harness, world: SimulatedDocker) -> None:
    _boot(world, harness.now.timestamp() - 3600)
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
    auth.recover_after_interruption(harness.store, clock=harness.clock)

    with _reopened(harness, world, run) as recovery:
        finding = recovery.reconcile()
    assert (finding.rollback_class, finding.refusals) == ("D", ())


def test_class_a_is_reported_only(harness: Harness, world: SimulatedDocker, monkeypatch: pytest.MonkeyPatch) -> None:
    _boot(world, harness.now.timestamp() - 3600)
    run = _migrate(harness, world)
    with monkeypatch.context() as patched:
        patched.setattr(auth, "_consume", _fail)
        with run, pytest.raises(guards.MigrationGuardError, match="synthetic"):
            run.run_copy(**run.grants)

    with _reopened(harness, world, run) as recovery:
        finding = recovery.reconcile()
        assert (finding.rollback_class, finding.eligible_for_review, finding.refusals) == ("A", False, ())
        with pytest.raises(guards.MigrationGuardError, match="eligible reconciliation"):
            recovery.restore_restart_policies(_restore_authorization(harness, run))


def _target_started(world: SimulatedDocker) -> None:
    world.containers["target-redis"]["status"] = "exited"


def _application_ran(world: SimulatedDocker) -> None:
    world.containers["target-orchestrator"] = world._container(
        "target-orchestrator",
        labels={"com.docker.compose.project": "autonomous-agent-lab", "com.docker.compose.service": "orchestrator"},
        status="exited",
    )


def _lose_target_volume(world: SimulatedDocker) -> None:
    del world.volumes[TARGET_VOLUME]


@pytest.mark.parametrize(
    ("at", "change", "rollback_class", "reason"),
    [
        ("mover", lambda w: (w.base / SOURCE_VOLUME / "dump.rdb").write_bytes(b"changed-rdbx"), "C", "unchanged"),
        ("mover", lambda w: w.containers["target-redis"].update(running=True), "C", "running or attached"),
        ("mover", _lose_target_volume, "C", "missing or replaced"),
        ("mover", _application_ran, "F", "class F"),
        ("mover", lambda w: w.containers["old-worker"].update(running=True), "C", "writer runs"),
        ("mover", lambda w: w.volumes[SOURCE_VOLUME].update(created_at="2031-01-01T00:00:00Z"), "C", "recreated"),
        ("create_target_volume", lambda w: w.containers["old-worker"].update(id="0" * 64), "B", "recorded container"),
        ("create_target_volume", lambda w: w.containers["old-worker"].update(restart_policy="always"), "B",
         "unexplained restart policy"),
        ("create_target_volume", lambda w: w.containers["old-redis"].update(running=True), "B", "after the source"),
    ],
    ids=[
        "source-changed", "target-running", "target-volume-gone", "class-f", "writer-restarted", "source-replaced",
        "container-replaced", "foreign-policy", "redis-restarted",
    ],
)  # fmt: skip
def test_contradictory_or_unproven_evidence_is_refused_and_recorded(
    harness: Harness, world: SimulatedDocker, at: str, change: Callable, rollback_class: str, reason: str
) -> None:
    run = _interrupted(harness, world, at)
    change(world)
    with _reopened(harness, world, run) as recovery:
        with pytest.raises(guards.MigrationGuardError, match=reason):
            recovery.reconcile()
        with pytest.raises(guards.MigrationGuardError, match="no live recovery session"):
            recovery.restore_restart_policies(_restore_authorization(harness, run))

    record = _records(harness)[-1]
    assert (record["rollback_class"], record["eligible_for_review"]) == (rollback_class, False)
    assert any(reason in item for item in record["refusals"])


def test_a_target_that_was_started_is_not_class_d(harness: Harness, world: SimulatedDocker) -> None:
    _boot(world, harness.now.timestamp() - 3600)
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
    auth.recover_after_interruption(harness.store, clock=harness.clock)
    _target_started(world)

    with _reopened(harness, world, run) as recovery, pytest.raises(guards.MigrationGuardError, match="never started"):
        recovery.reconcile()


def test_an_assumed_target_write_is_class_e_and_refused(harness: Harness, world: SimulatedDocker) -> None:
    _boot(world, harness.now.timestamp() - 3600)
    with _migrate(harness, world) as run:
        run.run_copy(**run.grants)
        run.start_target()
    auth.recover_after_interruption(harness.store, clock=harness.clock)

    with _reopened(harness, world, run) as recovery, pytest.raises(guards.MigrationGuardError, match="class E"):
        recovery.reconcile()


def test_a_reboot_since_the_lock_is_class_g(harness: Harness, world: SimulatedDocker) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    _boot(world, harness.now.timestamp())
    with _reopened(harness, world, run) as recovery, pytest.raises(guards.MigrationGuardError, match="class G"):
        recovery.reconcile()


def test_an_unreadable_observation_is_refused_and_recorded(harness: Harness, world: SimulatedDocker) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    (world.base / "proc" / "stat").unlink()
    with _reopened(harness, world, run) as recovery, pytest.raises(guards.MigrationGuardError, match="boot time"):
        recovery.reconcile()
    assert _records(harness)[-1]["event"] == "refused"
    assert "boot time" in _records(harness)[-1]["reason"]


# --- Restart-policy restoration ------------------------------------------------


def test_restoration_reapplies_the_six_recorded_policies_and_starts_nothing(
    harness: Harness, world: SimulatedDocker
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    assert _policies(world) == {"no"}
    running = {name: c["running"] for name, c in world.containers.items()}

    with _reopened(harness, world, run) as recovery:
        recovery.reconcile()
        mark = len(world.commands)
        recovery.restore_restart_policies(_restore_authorization(harness, run))

    expected = [["update", "--restart", "unless-stopped", _id(n)] for n in guards.OLD_SERVICES]
    assert _updates(world, mark) == expected
    assert _policies(world) == {"unless-stopped"}
    assert {name: c["running"] for name, c in world.containers.items()} == running
    outcomes = _records(harness, "restart-restoration")
    assert sorted(o["service"] for o in outcomes) == sorted(guards.OLD_SERVICES)
    assert {o["outcome"] for o in outcomes} == {"restored"}
    events = [r["event"] for r in _records(harness)]
    assert events == ["reopened", "reconciled", "restoration-authorized", "restoration-verified"]
    assert harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


@pytest.mark.parametrize(
    ("over", "message"),
    [({"lock_revision": 1}, "another lock revision"), ({"ident": "reused"}, "already used")],
)
def test_restoration_needs_its_own_unused_authorization_for_this_revision(
    harness: Harness, world: SimulatedDocker, over: dict[str, Any], message: str
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    with _reopened(harness, world, run) as recovery:
        recovery.reconcile()
        reference = _restore_authorization(harness, run, **over)
        if message == "already used":
            (harness.path / "consumed" / "reused.json").write_text("{}")
        mark = len(world.commands)
        with pytest.raises(guards.MigrationGuardError, match=message):
            recovery.restore_restart_policies(reference)
    assert _updates(world, mark) == [] and _policies(world) == {"no"}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda w: w.containers["target-redis"].update(running=True), "running or attached"),
        (lambda w: w.containers["target-redis"].update(running=None), "state is unknown"),
        (lambda w: w.containers["old-worker"].update(id="0" * 64), "not the recorded container"),
        (lambda w: w.containers.pop("old-worker"), "exactly one container"),
    ],
    ids=["target-running", "target-unknown", "container-replaced", "container-missing"],
)
def test_restoration_refuses_before_any_update(
    harness: Harness, world: SimulatedDocker, change: Callable, message: str
) -> None:
    run = _interrupted(harness, world, "mover")
    with _reopened(harness, world, run) as recovery:
        recovery.reconcile()
        reference = _restore_authorization(harness, run)
        change(world)
        mark = len(world.commands)
        with pytest.raises(guards.MigrationGuardError, match=message):
            recovery.restore_restart_policies(reference)
    assert _updates(world, mark) == []
    assert not (harness.path / "consumed" / f"{reference.authorization_id}.json").exists()


@pytest.mark.parametrize("fault", ["failing", "ineffective"])
def test_a_partial_restoration_is_recorded_and_not_retried(
    harness: Harness, world: SimulatedDocker, fault: str
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    getattr(world, fault).add(("update", _id("worker")))
    with _reopened(harness, world, run) as recovery:
        recovery.reconcile()
        mark = len(world.commands)
        with pytest.raises(guards.MigrationGuardError):
            recovery.restore_restart_policies(_restore_authorization(harness, run))

    attempted = [c[-1] for c in _updates(world, mark)]
    assert attempted == [_id("redis"), _id("orchestrator"), _id("worker")]  # once each, then stop
    outcomes = {o["service"]: o["outcome"] for o in _records(harness, "restart-restoration")}
    assert outcomes == {"redis": "restored", "orchestrator": "restored", "worker": "failed"}
    assert _records(harness)[-1]["event"] == "refused"
    assert world.containers["old-worker"]["restart_policy"] == "no"


def test_a_leftover_mover_container_is_not_taken_for_the_target_application(
    harness: Harness, world: SimulatedDocker
) -> None:
    """A controller killed mid-copy can leave its own exited container on the target."""
    run = _interrupted(harness, world, "mover")
    world.containers["leftover"] = world._container(
        "tal-m1-mig-synthetic-1-mover-9",
        status="exited",
        mounts=[{"Type": "volume", "Name": TARGET_VOLUME, "Destination": "/dst", "RW": True}],
    )
    with _reopened(harness, world, run) as recovery:
        assert recovery.reconcile().rollback_class == "C"


@pytest.mark.parametrize(
    ("policy", "message"),
    [(None, "no original restart policies"), ("sometimes", "policy is unknown"), ("on-failure", "retry count")],
)
def test_restoration_refuses_a_missing_unknown_or_lossy_recorded_policy(
    harness: Harness, world: SimulatedDocker, policy: str | None, message: str
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    lock = harness.on_disk()
    recorded = None if policy is None else {**lock["original_restart_policies"], "worker": policy}
    (harness.path / auth.LOCK_NAME).write_text(json.dumps({**lock, "original_restart_policies": recorded}))

    with _reopened(harness, world, run) as recovery:
        recovery.reconcile()
        mark = len(world.commands)
        with pytest.raises(guards.MigrationGuardError, match=message):
            recovery.restore_restart_policies(_restore_authorization(harness, run))
    assert _updates(world, mark) == []


# --- WP2 closure: recovery order and faults at every durable write ----------------


@pytest.mark.parametrize(
    ("done", "refused", "message"),
    [
        ([], "restore", "eligible reconciliation"),
        (["reconcile"], "reconcile", "already reconciled"),
        (["reconcile", "restore"], "restore", "already authorized"),
    ],
    ids=["restore-before-reconcile", "reconcile-twice", "restore-twice"],
)
def test_a_recovery_step_out_of_order_is_refused_without_updates(
    harness: Harness, world: SimulatedDocker, done: list[str], refused: str, message: str
) -> None:
    run = _interrupted(harness, world, "create_target_volume")
    with _reopened(harness, world, run) as recovery:

        def step(name: str, ident: str) -> None:
            if name == "reconcile":
                recovery.reconcile()
            else:
                recovery.restore_restart_policies(_restore_authorization(harness, run, ident=ident))

        for name in done:
            step(name, "first")
        mark = len(world.commands)
        with pytest.raises(guards.MigrationGuardError, match=message):
            step(refused, "second")
    assert _updates(world, mark) == []


def _changes(world: SimulatedDocker, since: int) -> list[list[str]]:
    """Commands that create, start, stop or change something. Cleanup removal is not one."""
    return [
        c
        for c in world.commands[since:]
        if c[0] in {"update", "stop", "start", "create", "compose"} or c[:2] == ["volume", "create"]
    ]


def _fail_one_fsync(base: Path, monkeypatch: pytest.MonkeyPatch, phase: str, nth: int) -> bool:
    """Fail the ``nth`` fsync of one fresh flow. False once the flow has no ``nth`` fsync."""
    real_fsync = os.fsync
    base.mkdir(mode=0o700)
    harness = Harness(base)
    world = SimulatedDocker(harness, base / "volumes")
    monkeypatch.setattr(collectors, "_PROC", str(world.base / "proc"))
    if phase == "migration":
        run = _migrate(harness, world)
    else:
        run = _interrupted(harness, world, "create_target_volume")
    start, calls, failed_at = len(world.commands), itertools.count(1), []

    def faulty(fd: int) -> None:
        if next(calls) == nth:
            failed_at.append(len(world.commands))
            raise OSError("synthetic fsync failure")
        real_fsync(fd)

    def flow() -> None:
        if phase == "migration":
            with run:
                run.run_copy(**run.grants)
                run.start_target()
            return
        with _reopened(harness, world, run) as recovery:
            recovery.reconcile()
            recovery.restore_restart_policies(_restore_authorization(harness, run))

    with monkeypatch.context() as patched:
        patched.setattr(os, "fsync", faulty)
        try:
            flow()
            reported_success = True
        except guards.MigrationGuardError:
            reported_success = False
    if not failed_at:
        assert reported_success and nth > 10  # every write of the flow has been failed once
        return False

    assert not reported_success, f"fsync {nth} failed and success was still reported"
    assert _changes(world, failed_at[0]) == [], f"fsync {nth}"
    lock = auth.read_migration_lock(harness.store)
    if lock is None:
        assert _updates(world, start) == [], f"fsync {nth}"  # nothing was done without a lock
    elif phase == "migration":
        assert lock["state"] in {"PRE_MUTATION", "INTERRUPTED_HUMAN_REVIEW_REQUIRED"}, f"fsync {nth}"
    else:
        assert lock["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED", f"fsync {nth}"
        assert lock["interrupted_from"] == "MUTATION_STARTED", f"fsync {nth}"
    shutil.rmtree(base)
    return True


@pytest.mark.parametrize("phase", ["migration", "recovery"])
def test_a_failed_fsync_at_any_write_stops_without_further_docker_changes(
    root: Path, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    """Fail the first fsync, then the second, and so on until the flow has no more of them."""
    for name, value in (("TRUSTED_UID", os.getuid()), ("TRUSTED_GID", os.getgid())):
        monkeypatch.setattr(controller, name, value)
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", frozenset({0, os.getuid()}))
    monkeypatch.setattr(collectors, "_LOG_OWNER_UID", os.getuid())
    monkeypatch.setattr(collectors, "_on_linux_as_root", lambda: True)

    nth = 1
    while _fail_one_fsync(root / str(nth), monkeypatch, phase, nth):
        nth += 1
