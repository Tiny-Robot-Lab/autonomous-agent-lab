"""ADR-0016 Increment 5 M2B-P2c: human-governed rollback execution."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_source as source
from scripts import candidate_preprod_migration_target as target
from tests.test_issue_adr0016_increment5_migration_authority import (
    CONTAINER_ID,
    CREATED,
    MIGRATION_ID,
    STOPPED,
    Harness,
    _inventory,
    _target_volume,
    _verdict,
    root,  # noqa: F401 - pytest fixture
)
from tests.test_issue_adr0016_increment5_migration_controller import Fakes

RUNNING = {"running": True, "restarting": False, "paused": False}


@pytest.fixture
def p2c_harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", built.store.accepted_ancestor_uids)
    return built


def _obs(
    *,
    boot: str = "2020-01-01T00:00:00Z",
    old_running: bool = False,
    old_policy: str = "no",
    target_vol: dict[str, Any] | None = None,
    target_containers: list[dict[str, Any]] | None = None,
    target_attachers: list[str] | None = None,
) -> dict[str, Any]:
    state = RUNNING if old_running else STOPPED
    return {
        "host_booted_at": boot,
        "old_services": {
            n: {"container_id": f"old-{n}-id", "restart_policy": old_policy, **state}
            for n in guards.OLD_SERVICES
        },
        "source_volume": {
            "name": "old-synthetic_redis_data",
            "driver": "local",
            "scope": "local",
            "options": {},
            "compose_project": "old-synthetic",
            "compose_volume": "redis_data",
            "created_at": CREATED,
        },
        "source_attachers": ["redis"] if old_running else [],
        "target_volume": target_vol,
        "target_containers": [] if target_containers is None else target_containers,
        "target_attachers": [] if target_attachers is None else target_attachers,
    }


def _interrupted_class_d(harness: Harness) -> str:
    session, created = harness.copy_started()
    session.record_copy_verified(
        verdict=harness.evidence("verifier-verdict", _verdict(created)),
        source_inventory=harness.evidence("source-inventory", _inventory()),
        detached=harness.detached(),
    )
    session.close()
    auth.recover_after_interruption(harness.store, clock=harness.clock)
    return created


def test_rollback_authorizations_are_revision_bound_and_single_use(p2c_harness: Harness) -> None:
    created = _interrupted_class_d(p2c_harness)
    rev = p2c_harness.on_disk()["revision"]
    reopen_auth = p2c_harness.grant(auth.MutationAction.RECOVERY_SESSION, lock_revision=rev)
    session = auth.RecoverySession.reopen(p2c_harness.store, clock=p2c_harness.clock, authorization=reopen_auth)
    rev2 = p2c_harness.on_disk()["revision"]

    obs_name = p2c_harness.evidence(
        "recovery-observation",
        _obs(
            target_vol=_target_volume(created),
            target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "created", **STOPPED}],
        ),
    )
    inv_name = p2c_harness.evidence("source-inventory", _inventory())
    session.reconcile(observation=obs_name, source_inventory=inv_name)
    rev3 = p2c_harness.on_disk()["revision"]

    # Wrong lock revision is refused without consuming or mutating.
    stale_auth = p2c_harness.grant(auth.MutationAction.ROLLBACK, lock_revision=rev2)
    with pytest.raises(guards.MigrationGuardError, match="lock revision"):
        session.authorize_old_stack_restart(
            authorization=stale_auth,
            observation=p2c_harness.evidence("recovery-observation", _obs(target_vol=_target_volume(created))),
            source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
        )
    assert p2c_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"

    # Reusing a consumed ROLLBACK authorization fails closed in a fresh session.
    reopen2 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    reopen2.reconcile(
        observation=p2c_harness.evidence(
            "recovery-observation",
            _obs(
                target_vol=_target_volume(created),
                target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "created", **STOPPED}],
            ),
        ),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    rb_auth = p2c_harness.grant(
        auth.MutationAction.ROLLBACK,
        ident=f"auth-{next(p2c_harness.names)}",
        lock_revision=p2c_harness.on_disk()["revision"],
    )
    reopen2.authorize_old_stack_restart(
        authorization=rb_auth,
        observation=p2c_harness.evidence("recovery-observation", _obs(target_vol=_target_volume(created))),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    reopen2.record_old_stack_restart(
        observation=p2c_harness.evidence("recovery-observation", _obs(old_running=True, target_vol=_target_volume(created)))
    )
    reopen2.close()

    reopen3 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    reopen3.reconcile(
        observation=p2c_harness.evidence(
            "recovery-observation",
            _obs(
                target_vol=_target_volume(created),
                target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "created", **STOPPED}],
            ),
        ),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    with pytest.raises(guards.MigrationGuardError, match="already used"):
        reopen3.authorize_old_stack_restart(
            authorization=rb_auth,
            observation=p2c_harness.evidence("recovery-observation", _obs(target_vol=_target_volume(created))),
            source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
        )
    assert rev3 > rev


def test_rollback_and_removal_refuse_unsupported_classes_active_target_and_source_mismatch(
    p2c_harness: Harness,
) -> None:
    created = _interrupted_class_d(p2c_harness)
    rev = p2c_harness.on_disk()["revision"]
    session = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(auth.MutationAction.RECOVERY_SESSION, lock_revision=rev),
    )
    session.reconcile(
        observation=p2c_harness.evidence(
            "recovery-observation",
            _obs(
                target_vol=_target_volume(created),
                target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "created", **STOPPED}],
            ),
        ),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )

    # Source digest mismatch refuses target removal.
    changed_inv = _inventory()
    changed_inv["nodes"][0]["size"] += 5
    with pytest.raises(guards.MigrationGuardError, match="unchanged"):
        session.authorize_target_removal(
            authorization=p2c_harness.grant(
                auth.MutationAction.TARGET_VOLUME_REMOVAL, lock_revision=p2c_harness.on_disk()["revision"]
            ),
            observation=p2c_harness.evidence("recovery-observation", _obs(target_vol=_target_volume(created))),
            source_inventory=p2c_harness.evidence("source-inventory", changed_inv),
        )

    # Active target container refuses old-stack restart.
    session2 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    session2.reconcile(
        observation=p2c_harness.evidence(
            "recovery-observation",
            _obs(
                target_vol=_target_volume(created),
                target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "created", **STOPPED}],
            ),
        ),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    with pytest.raises(guards.MigrationGuardError, match="target containers or attachers"):
        session2.authorize_old_stack_restart(
            authorization=p2c_harness.grant(
                auth.MutationAction.ROLLBACK, lock_revision=p2c_harness.on_disk()["revision"]
            ),
            observation=p2c_harness.evidence(
                "recovery-observation",
                _obs(
                    target_vol=_target_volume(created),
                    target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "running", **RUNNING}],
                ),
            ),
            source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
        )


def test_class_b_allows_rollback_without_target_removal_and_without_restoration(p2c_harness: Harness) -> None:
    session = p2c_harness.begin()
    session.authorize_restart_suppression(
        authorization=p2c_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
        original_restart_policies=p2c_harness.evidence(
            "original-restart-policies",
            {n: {"container_id": f"old-{n}-id", "restart_policy": "unless-stopped"} for n in guards.OLD_SERVICES},
        ),
    )
    session.close()
    auth.recover_after_interruption(p2c_harness.store, clock=p2c_harness.clock)

    rec = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION, lock_revision=p2c_harness.on_disk()["revision"]
        ),
    )
    finding = rec.reconcile(
        observation=p2c_harness.evidence("recovery-observation", _obs()),
        source_inventory=None,
    )
    assert finding.rollback_class == "B"

    # Target removal is restricted to Classes C/D.
    with pytest.raises(guards.MigrationGuardError, match="not eligible"):
        rec.authorize_target_removal(
            authorization=p2c_harness.grant(
                auth.MutationAction.TARGET_VOLUME_REMOVAL, lock_revision=p2c_harness.on_disk()["revision"]
            ),
            observation=p2c_harness.evidence("recovery-observation", _obs()),
            source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
        )

    # Class B refuses ROLLBACK if unexpected target resources exist.
    with pytest.raises(guards.MigrationGuardError, match="unexpected target resources"):
        guards.validate_rollback_restartable(
            p2c_harness.on_disk(),
            _obs(target_vol=_target_volume(CREATED)),
            finding,
            None,
        )

    # New session: ROLLBACK succeeds directly in Class B without RESTART_RESTORATION.
    rec2 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    rec2.reconcile(observation=p2c_harness.evidence("recovery-observation", _obs()), source_inventory=None)
    plan = rec2.authorize_old_stack_restart(
        authorization=p2c_harness.grant(auth.MutationAction.ROLLBACK, lock_revision=p2c_harness.on_disk()["revision"]),
        observation=p2c_harness.evidence("recovery-observation", _obs()),
        source_inventory=None,
    )
    assert set(plan.container_ids) == set(guards.OLD_SERVICES)
    rec2.record_old_stack_restart(observation=p2c_harness.evidence("recovery-observation", _obs(old_running=True)))
    rec2.close()


def test_runtimes_stop_remove_target_and_start_old_stack_in_order(p2c_harness: Harness) -> None:
    base = p2c_harness.path.parent
    bundle = base / "bundle"
    bundle.mkdir()
    secret_root = base / "secrets"
    secret_root.mkdir()
    env_file = base / "protected.env"
    env_file.write_text(f"TINY_AGENT_LAB_REDIS_SECRET_ROOT={secret_root}\n")
    env_file.chmod(0o600)

    class StubDocker:
        def __init__(self) -> None:
            self.cmds: list[tuple[str, ...]] = []
            self.volumes = {"old-synthetic_redis_data", target.EXPECTED_RESOLVED_REDIS_VOLUME}
            self.target = {
                CONTAINER_ID: {
                    "id": CONTAINER_ID,
                    "name": "/autonomous-agent-lab-redis-1",
                    "labels": {"com.docker.compose.project": target.EXPECTED_COMPOSE_PROJECT, "com.docker.compose.service": "redis"},
                    "running": True,
                    "restarting": False,
                    "paused": False,
                    "restart_policy": "unless-stopped",
                    "mounts": [],
                }
            }
            self.old = {
                n: {
                    "id": f"old-{n}-id",
                    "name": f"/old-{n}-1",
                    "labels": {"com.docker.compose.project": "old-synthetic", "com.docker.compose.service": n},
                    "running": False,
                    "restarting": False,
                    "paused": False,
                    "restart_policy": "no",
                    "mounts": [{"Name": "old-synthetic_redis_data", "Destination": "/data"}] if n == "redis" else [],
                }
                for n in guards.OLD_SERVICES
            }

        def volume_names(self) -> set[str]:
            return set(self.volumes)

        def containers(self, flt: str) -> list[dict[str, Any]]:
            if flt == f"label=com.docker.compose.project={target.EXPECTED_COMPOSE_PROJECT}":
                return list(self.target.values())
            if flt == "label=com.docker.compose.project=old-synthetic":
                return list(self.old.values())
            return []

        def text(self, *args: str, timeout: int = 30) -> str:
            self.cmds.append(args)
            if args[0] == "stop":
                self.target[args[-1]]["running"] = False
            elif args[0] == "rm":
                self.target.pop(args[1])
            elif args[0] == "volume" and args[1] == "rm":
                self.volumes.remove(args[2])
            elif args[0] == "start":
                for c in self.old.values():
                    if c["id"] == args[1]:
                        c["running"] = True
            return ""

    docker = StubDocker()
    scope = collectors.MigrationScope(
        MIGRATION_ID, "old-synthetic", "old-net", "old-synthetic_redis_data", "dump.rdb", Fakes.verifier_image
    )
    sink = collectors.EvidenceSink(p2c_harness.store, MIGRATION_ID, p2c_harness.clock)
    tgt = target.ComposeTargetRuntime(
        docker,  # type: ignore[arg-type]
        bundle_dir=str(bundle),
        env_file=str(env_file),
        env_uid=os.getuid(),
        env_gid=os.getgid(),
        secret_root=str(secret_root),
    )
    src = source.OldStackRuntime(docker, scope, sink)  # type: ignore[arg-type]

    tgt.stop_target_containers(auth.TargetShutdownPlan(MIGRATION_ID, (CONTAINER_ID,)))
    tgt.remove_target_resources(auth.TargetRemovalPlan(MIGRATION_ID, target.EXPECTED_RESOLVED_REDIS_VOLUME, (CONTAINER_ID,)))
    assert "old-synthetic_redis_data" in docker.volumes
    assert target.EXPECTED_RESOLVED_REDIS_VOLUME not in docker.volumes

    old_ids = {n: f"old-{n}-id" for n in guards.OLD_SERVICES}
    rogue_src = source.OldStackRuntime(docker, scope, sink)  # type: ignore[arg-type]
    with pytest.raises(guards.MigrationGuardError, match="not the one that was authorized"):
        rogue_src.start_old_stack(
            auth.OldStackRestartPlan(
                MIGRATION_ID,
                {**old_ids, "redis": "rogue-running-redis-id"},
                dict.fromkeys(guards.OLD_SERVICES, "unless-stopped"),
            )
        )
    assert docker.cmds == [c for c in docker.cmds if c[0] != "start"]

    src.start_old_stack(
        auth.OldStackRestartPlan(
            MIGRATION_ID,
            old_ids,
            dict.fromkeys(guards.OLD_SERVICES, "unless-stopped"),
        )
    )
    started = [c[1] for c in docker.cmds if c[0] == "start"]
    assert started == [old_ids[n] for n in guards.OLD_SERVICES]


def test_recovery_controller_executes_stop_remove_and_restart_and_refuses_class_e(p2c_harness: Harness) -> None:
    created = _interrupted_class_d(p2c_harness)
    calls: list[str] = []
    state = {"target_running": False, "target_removed": False, "old_running": False}

    class Obs:
        def recovery_state(self) -> str:
            tvol = None if state["target_removed"] else _target_volume(created)
            tcons = (
                []
                if state["target_removed"]
                else [
                    {
                        "id": CONTAINER_ID,
                        "service": "redis",
                        "status": "running" if state["target_running"] else "created",
                        **(RUNNING if state["target_running"] else STOPPED),
                    }
                ]
            )
            return p2c_harness.evidence(
                "recovery-observation",
                _obs(old_running=state["old_running"], target_vol=tvol, target_containers=tcons),
            )

    class Inv:
        def source_inventory(self) -> str:
            return p2c_harness.evidence("source-inventory", _inventory())

    class Act:
        def restore_restart_policies(self, plan: auth.RestorationPlan) -> None:
            calls.append("restore")

        def stop_target_containers(self, plan: auth.TargetShutdownPlan) -> None:
            calls.append("stop_target")
            state["target_running"] = False

        def remove_target_resources(self, plan: auth.TargetRemovalPlan) -> None:
            calls.append("remove_target")
            state["target_removed"] = True

        def start_old_stack(self, plan: auth.OldStackRestartPlan) -> None:
            calls.append("start_old")
            state["old_running"] = True

    act = Act()
    ctrl = controller.RecoveryController(
        authority_dir=str(p2c_harness.path),
        clock=p2c_harness.clock,
        observer=Obs(),
        inventory=Inv(),
        actions=act,
        rollback_actions=act,
    )
    ctrl.reopen(
        p2c_harness.grant(auth.MutationAction.RECOVERY_SESSION, lock_revision=p2c_harness.on_disk()["revision"])
    )
    assert ctrl.reconcile().rollback_class == "D"
    ctrl.stop_target(
        p2c_harness.grant(auth.MutationAction.TARGET_SHUTDOWN, lock_revision=p2c_harness.on_disk()["revision"])
    )
    ctrl.remove_target(
        p2c_harness.grant(auth.MutationAction.TARGET_VOLUME_REMOVAL, lock_revision=p2c_harness.on_disk()["revision"])
    )
    ctrl.restart_old_stack(
        p2c_harness.grant(auth.MutationAction.ROLLBACK, lock_revision=p2c_harness.on_disk()["revision"])
    )
    ctrl.close()
    assert calls == ["stop_target", "remove_target", "start_old"]
    assert p2c_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


def test_class_e_refuses_shutdown_removal_and_rollback_with_zero_mutations(p2c_harness: Harness) -> None:
    session, created = p2c_harness.copy_started()
    session.record_copy_verified(
        verdict=p2c_harness.evidence("verifier-verdict", _verdict(created)),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
        detached=p2c_harness.detached(),
    )
    session.assume_target_write(
        maintenance=p2c_harness.evidence("maintenance", {"maintenance_state": "maintenance-active-verified", "external_denial_verified": True}),
        writers_stopped=p2c_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
        detached=p2c_harness.detached(),
        target_volume=p2c_harness.evidence("target-volume", _target_volume(created)),
        target_inventory=p2c_harness.evidence("target-inventory", _inventory()),
        capacity=p2c_harness.capacity(),
    )
    session.close()
    auth.recover_after_interruption(p2c_harness.store, clock=p2c_harness.clock)

    mutated: list[str] = []

    class Obs:
        def recovery_state(self) -> str:
            return p2c_harness.evidence(
                "recovery-observation",
                _obs(
                    target_vol=_target_volume(created),
                    target_containers=[{"id": CONTAINER_ID, "service": "redis", "status": "exited", **STOPPED}],
                ),
            )

    class Inv:
        def source_inventory(self) -> str:
            return p2c_harness.evidence("source-inventory", _inventory())

    class MutatingAct:
        def restore_restart_policies(self, plan: auth.RestorationPlan) -> None:
            mutated.append("restore")

        def stop_target_containers(self, plan: auth.TargetShutdownPlan) -> None:
            mutated.append("stop_target")

        def remove_target_resources(self, plan: auth.TargetRemovalPlan) -> None:
            mutated.append("remove_target")

        def start_old_stack(self, plan: auth.OldStackRestartPlan) -> None:
            mutated.append("start_old")

    act = MutatingAct()
    ctrl = controller.RecoveryController(
        authority_dir=str(p2c_harness.path),
        clock=p2c_harness.clock,
        observer=Obs(),
        inventory=Inv(),
        actions=act,
        rollback_actions=act,
    )
    ctrl.reopen(
        p2c_harness.grant(auth.MutationAction.RECOVERY_SESSION, lock_revision=p2c_harness.on_disk()["revision"])
    )
    with pytest.raises(guards.MigrationGuardError, match="class E"):
        ctrl.reconcile()

    for action, method in (
        (auth.MutationAction.TARGET_SHUTDOWN, ctrl.stop_target),
        (auth.MutationAction.TARGET_VOLUME_REMOVAL, ctrl.remove_target),
        (auth.MutationAction.ROLLBACK, ctrl.restart_old_stack),
    ):
        with pytest.raises(guards.MigrationGuardError, match="no live recovery session"):
            method(p2c_harness.grant(action, lock_revision=p2c_harness.on_disk()["revision"]))

    assert mutated == []
    assert p2c_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert p2c_harness.on_disk()["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"


def test_class_d_remove_target_allows_subsequent_restore_and_restart_old_stack(p2c_harness: Harness) -> None:
    created = _interrupted_class_d(p2c_harness)
    assert p2c_harness.on_disk()["target_removed_at"] is None
    inv_digest = guards.validate_topology(_inventory(), guards.TopologyPolicy(snapshot_name="dump.rdb", expected_node_count=6)).digest

    # 1. Remove target in Session 1 -> sets target_removed_at.
    rec1 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    t_cons = [{"id": p2c_harness.on_disk()["target"]["container_id"], "service": "redis", "status": "created", **STOPPED}]
    f1 = rec1.reconcile(
        observation=p2c_harness.evidence(
            "recovery-observation", _obs(target_vol=_target_volume(created), target_containers=t_cons)
        ),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    assert f1.rollback_class == "D" and f1.eligible_for_review
    rec1.authorize_target_removal(
        authorization=p2c_harness.grant(
            auth.MutationAction.TARGET_VOLUME_REMOVAL,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
        observation=p2c_harness.evidence(
            "recovery-observation", _obs(target_vol=_target_volume(created), target_containers=t_cons)
        ),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    rec1.record_target_removal(observation=p2c_harness.evidence("recovery-observation", _obs()))
    rec1.close()
    assert p2c_harness.on_disk()["target_removed_at"] is not None

    # 2. Subsequent restore-restarts succeeds with target absent.
    rec2 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    f2 = rec2.reconcile(
        observation=p2c_harness.evidence("recovery-observation", _obs()),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    assert f2.rollback_class == "D" and f2.eligible_for_review and f2.refusals == ()
    rec2.authorize_restart_restoration(
        authorization=p2c_harness.grant(
            auth.MutationAction.RESTART_RESTORATION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
        observation=p2c_harness.evidence("recovery-observation", _obs()),
    )
    rec2.record_restoration(
        observation=p2c_harness.evidence("recovery-observation", _obs(old_policy="unless-stopped"))
    )
    rec2.close()

    # 3. Subsequent restart-old-stack succeeds with target absent.
    rec3 = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    f3 = rec3.reconcile(
        observation=p2c_harness.evidence("recovery-observation", _obs(old_policy="unless-stopped")),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    assert f3.rollback_class == "D" and f3.eligible_for_review
    rec3.authorize_old_stack_restart(
        authorization=p2c_harness.grant(
            auth.MutationAction.ROLLBACK,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
        observation=p2c_harness.evidence("recovery-observation", _obs(old_policy="unless-stopped")),
        source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
    )
    rec3.record_old_stack_restart(
        observation=p2c_harness.evidence(
            "recovery-observation", _obs(old_running=True, old_policy="unless-stopped")
        )
    )
    rec3.close()

    # 4. Replay / duplicate remove-target and stale revision refuse.
    with pytest.raises(guards.MigrationGuardError, match="already removed"):
        guards.validate_target_removable(p2c_harness.on_disk(), _obs(), f3, inv_digest)
    with pytest.raises(guards.MigrationGuardError, match="another lock revision"):
        auth.RecoverySession.reopen(
            p2c_harness.store,
            clock=p2c_harness.clock,
            authorization=p2c_harness.grant(
                auth.MutationAction.RECOVERY_SESSION,
                ident=f"auth-{next(p2c_harness.names)}",
                lock_revision=1,
            ),
        )


def test_unexpected_target_disappearance_and_class_f_g_still_refuse(p2c_harness: Harness) -> None:
    _interrupted_class_d(p2c_harness)
    # Without target_removed_at, missing target refuses fail-closed.
    rec = auth.RecoverySession.reopen(
        p2c_harness.store,
        clock=p2c_harness.clock,
        authorization=p2c_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(p2c_harness.names)}",
            lock_revision=p2c_harness.on_disk()["revision"],
        ),
    )
    with pytest.raises(guards.MigrationGuardError, match="recorded target volume is missing"):
        rec.reconcile(
            observation=p2c_harness.evidence("recovery-observation", _obs()),
            source_inventory=p2c_harness.evidence("source-inventory", _inventory()),
        )

    # Class F and Class G remain refused even if target_removed_at is set.
    inv_digest = guards.validate_topology(_inventory(), guards.TopologyPolicy(snapshot_name="dump.rdb", expected_node_count=6)).digest
    lock_f = {
        **p2c_harness.on_disk(),
        "interrupted_from": "TARGET_APPLICATION_WRITE_ASSUMED",
        "target_removed_at": p2c_harness.stamp(10),
    }
    f_finding = guards.judge_recovery(lock_f, _obs(), inv_digest)
    assert f_finding.rollback_class == "F" and not f_finding.eligible_for_review

    lock_g = {**p2c_harness.on_disk(), "target_removed_at": p2c_harness.stamp(10)}
    g_obs = _obs(boot=p2c_harness.stamp(1))
    g_finding = guards.judge_recovery(lock_g, g_obs, inv_digest)
    assert g_finding.rollback_class == "G" and not g_finding.eligible_for_review


def test_read_migration_lock_target_removed_at_validation_and_historical_compat(p2c_harness: Harness) -> None:
    _interrupted_class_d(p2c_harness)
    base_lock = p2c_harness.on_disk()
    assert base_lock["target_removed_at"] is None
    assert auth.read_migration_lock(p2c_harness.store) is not None

    # Historical lock without target_removed_at remains accepted.
    historical = dict(base_lock)
    historical.pop("target_removed_at")
    p2c_harness.store._replace_lock(historical)
    assert auth.read_migration_lock(p2c_harness.store) == historical

    # Valid RFC3339 UTC timestamp is accepted.
    valid = {**base_lock, "target_removed_at": p2c_harness.stamp(5)}
    p2c_harness.store._replace_lock(valid)
    assert auth.read_migration_lock(p2c_harness.store) == valid

    # Malformed timestamps or non-string types fail closed.
    for bad in ("not-a-timestamp", "", True, 123, "2026-12-17T05:08:21"):
        p2c_harness.store._replace_lock({**base_lock, "target_removed_at": bad})
        with pytest.raises(guards.MigrationGuardError, match="target_removed_at"):
            auth.read_migration_lock(p2c_harness.store)
