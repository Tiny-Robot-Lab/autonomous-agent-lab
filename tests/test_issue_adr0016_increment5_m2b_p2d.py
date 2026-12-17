"""ADR-0016 Increment 5 M2B-P2d: minimal human-governed operator CLI."""

from __future__ import annotations

import io
import json
import os
import stat
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_cli as cli
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_maintenance as maintenance
from tests.test_issue_adr0016_increment5_m2b_p2ab import FakeAppCollector
from tests.test_issue_adr0016_increment5_m2b_p2c import STOPPED, _interrupted_class_d, _obs
from tests.test_issue_adr0016_increment5_migration_authority import (
    HOLDER,
    MIGRATION_ID,
    POLICY,
    SOURCE,
    Harness,
    _inventory,
    _target_volume,
    root,  # noqa: F401 - pytest fixture
)
from tests.test_issue_adr0016_increment5_migration_controller import Fakes


@pytest.fixture
def cli_harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", built.store.accepted_ancestor_uids)
    return built


def _write_0600(path: Path, data: dict[str, Any]) -> str:
    path.write_text(json.dumps(data))
    path.chmod(0o600)
    return str(path)


def _config_file(base: Path) -> str:
    bundle = base / "bundle"
    bundle.mkdir(exist_ok=True)
    secret_root = base / "secrets"
    secret_root.mkdir(exist_ok=True)
    env_file = base / "protected.env"
    env_file.write_text(f"TINY_AGENT_LAB_REDIS_SECRET_ROOT={secret_root}\n")
    env_file.chmod(0o600)
    return _write_0600(
        base / "config.json",
        {
            "docker_binary": "/usr/bin/docker",
            "docker_config_dir": str(base),
            "docker_context": "default",
            "migration_id": MIGRATION_ID,
            "old_project": "old-synthetic",
            "old_network": "old-net",
            "source_volume": "old-synthetic_redis_data",
            "snapshot_name": "dump.rdb",
            "verifier_image": Fakes.verifier_image,
            "bundle_dir": str(bundle),
            "env_file": str(env_file),
            "env_uid": os.getuid(),
            "env_gid": os.getgid(),
            "secret_root": str(secret_root),
        },
    )


def _auth_ref_file(path: Path, ref: auth.AuthorizationReference) -> str:
    return _write_0600(path, {"authorization_id": ref.authorization_id, "nonce": ref.nonce})


def test_init_status_issue_auth_and_trusted_file_refusals(
    root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]  # noqa: F811
) -> None:
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", frozenset({0, os.getuid()}))

    auth_dir = str(root / "state")
    assert cli.main(["init-state-root", "--authority-dir", auth_dir]) == 0
    assert json.loads(capsys.readouterr().out)["initialized"] is True

    # Status on empty root has no lock and leaks no secrets.
    assert cli.main(["status", "--authority-dir", auth_dir]) == 0
    assert json.loads(capsys.readouterr().out) == {"present": False}

    # issue-auth writes 0600 reference file and never prints nonce.
    req_path = root / "req.json"
    ref_out = root / "mig-ref.json"
    _write_0600(
        req_path,
        {
            "authorization_id": "auth-m2b-cli-1",
            "action": "m2b-migration",
            "migration_id": MIGRATION_ID,
            "candidate_id": "cand-001",
            "manifest_sha256": "ab" * 32,
            "holder": HOLDER,
            "issued_at": "2030-01-02T00:00:00Z",
            "expires_at": "2030-01-02T01:00:00Z",
            "source": SOURCE,
            "policy": POLICY,
        },
    )
    assert (
        cli.main(
            [
                "issue-auth",
                "--authority-dir",
                auth_dir,
                "--action",
                "m2b-migration",
                "--request-file",
                str(req_path),
                "--reference-out",
                str(ref_out),
            ]
        )
        == 0
    )
    out = capsys.readouterr().out
    saved = json.loads(ref_out.read_text())
    assert saved["nonce"] not in out
    assert POLICY["target"]["env_sha256"] not in out
    assert stat.S_IMODE(ref_out.stat().st_mode) == 0o600

    # Refuses non-0600 or symlinked request file and mismatched --action.
    req_path.chmod(0o644)
    assert (
        cli.main(
            [
                "issue-auth",
                "--authority-dir",
                auth_dir,
                "--action",
                "m2b-migration",
                "--request-file",
                str(req_path),
                "--reference-out",
                str(root / "mig-ref-2.json"),
            ]
        )
        == 1
    )
    assert "untrusted" in capsys.readouterr().err

    req_path.chmod(0o600)
    assert (
        cli.main(
            [
                "issue-auth",
                "--authority-dir",
                auth_dir,
                "--action",
                "rollback",
                "--request-file",
                str(req_path),
                "--reference-out",
                str(root / "mig-ref-3.json"),
            ]
        )
        == 1
    )
    assert "does not match --action" in capsys.readouterr().err


def test_record_maintenance_and_status_interruption_boundaries(
    cli_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    observed_at = cli_harness.stamp(0)
    assert (
        cli.main(
            [
                "record-maintenance",
                "--authority-dir",
                str(cli_harness.path),
                "--migration-id",
                MIGRATION_ID,
                "--observed-at",
                observed_at,
                "--state",
                guards.MAINTENANCE_VERIFIED,
                "--external-denial-verified",
                "true",
            ],
            clock=cli_harness.clock,
        )
        == 0
    )
    payload = json.loads(capsys.readouterr().out)
    env_doc, _ = cli_harness.store.read("evidence", f"{payload['evidence_name']}.json", max_bytes=auth.MAX_EVIDENCE_BYTES)
    assert env_doc["observed_at"] == observed_at
    assert env_doc["collector_sha256"] == maintenance.maintenance_collector_sha256()

    # Stale (>300 s) maintenance fails closed.
    assert (
        cli.main(
            [
                "record-maintenance",
                "--authority-dir",
                str(cli_harness.path),
                "--migration-id",
                MIGRATION_ID,
                "--observed-at",
                cli_harness.stamp(-350),
                "--state",
                guards.MAINTENANCE_VERIFIED,
                "--external-denial-verified",
                "true",
            ],
            clock=cli_harness.clock,
        )
        == 1
    )
    assert "stale" in capsys.readouterr().err


def test_migrate_requires_explicit_stop_after_and_honors_boundaries(
    cli_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg_path = _config_file(cli_harness.path.parent)
    mig_ref = _auth_ref_file(cli_harness.path.parent / "mig.json", cli_harness.grant(auth.MutationAction.M2B_MIGRATION))
    rst_ref = _auth_ref_file(
        cli_harness.path.parent / "rst.json", cli_harness.grant(auth.MutationAction.RESTART_SUPPRESSION)
    )

    # Missing --stop-after must be refused by argparse (never defaults to full migration).
    with pytest.raises(SystemExit):
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--migration-auth-file",
                mig_ref,
                "--restart-auth-file",
                rst_ref,
                "--maintenance-names",
                "m1",
            ]
        )

    def build_fake_mig(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        fakes = Fakes(cli_harness)
        apps = FakeAppCollector(fakes, cli_harness)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--migration-auth-file",
                mig_ref,
                "--restart-auth-file",
                rst_ref,
                "--maintenance-names",
                "m1",
                "--stop-after",
                "copy",
            ],
            clock=cli_harness.clock,
            build_migration=build_fake_mig,
        )
        == 0
    )
    res = json.loads(capsys.readouterr().out)
    assert res["stopped_after"] == "copy"
    assert res["state"] == "REDIS_COPY_COMPLETE"


def test_migrate_stop_after_target_apps_stops_at_application_write_assumed(
    cli_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    cfg_path = _config_file(cli_harness.path.parent)
    mig_ref = _auth_ref_file(cli_harness.path.parent / "mig.json", cli_harness.grant(auth.MutationAction.M2B_MIGRATION))
    rst_ref = _auth_ref_file(
        cli_harness.path.parent / "rst.json", cli_harness.grant(auth.MutationAction.RESTART_SUPPRESSION)
    )

    def build_fake_mig(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        fakes = Fakes(cli_harness)
        apps = FakeAppCollector(fakes, cli_harness)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--migration-auth-file",
                mig_ref,
                "--restart-auth-file",
                rst_ref,
                "--maintenance-names",
                "m1",
                "--stop-after",
                "target-apps",
            ],
            clock=cli_harness.clock,
            build_migration=build_fake_mig,
        )
        == 0
    )
    res = json.loads(capsys.readouterr().out)
    assert res["stopped_after"] == "target-apps"
    assert res["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"


def test_recover_reconcile_and_single_action_revision_and_eligibility_safeguards(
    cli_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    created = _interrupted_class_d(cli_harness)
    cfg_path = _config_file(cli_harness.path.parent)
    rev = cli_harness.on_disk()["revision"]

    state = {"target_removed": False, "old_running": False}
    executed: list[str] = []

    class Obs:
        def recovery_state(self) -> str:
            tvol = None if state["target_removed"] else _target_volume(created)
            tcons = (
                []
                if state["target_removed"]
                else [{"id": cli_harness.on_disk()["target"]["container_id"], "service": "redis", "status": "created", **STOPPED}]
            )
            return cli_harness.evidence(
                "recovery-observation",
                _obs(old_running=state["old_running"], target_vol=tvol, target_containers=tcons),
            )

    class Inv:
        def source_inventory(self) -> str:
            return cli_harness.evidence("source-inventory", _inventory())

    class Act:
        def restore_restart_policies(self, plan: auth.RestorationPlan) -> None:
            executed.append("restore")

        def stop_target_containers(self, plan: auth.TargetShutdownPlan) -> None:
            executed.append("stop_target")

        def remove_target_resources(self, plan: auth.TargetRemovalPlan) -> None:
            executed.append("remove_target")
            state["target_removed"] = True

        def start_old_stack(self, plan: auth.OldStackRestartPlan) -> None:
            executed.append("start_old")
            state["old_running"] = True

    def build_rec(authority_dir: str, cfg: Any, clock: Any) -> controller.RecoveryController:
        act = Act()
        return controller.RecoveryController(
            authority_dir=authority_dir,
            clock=clock,
            observer=Obs(),
            inventory=Inv(),
            actions=act,
            rollback_actions=act,
        )

    # 1. Reconcile reports Class D.
    reopen1 = _auth_ref_file(
        cli_harness.path.parent / "reopen1.json",
        cli_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(cli_harness.names)}",
            lock_revision=rev,
        ),
    )
    assert (
        cli.main(
            [
                "recover-reconcile",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--reopen-auth-file",
                reopen1,
            ],
            clock=cli_harness.clock,
            build_recovery=build_rec,
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["rollback_class"] == "D"

    # 2. Expected revision mismatch refuses without consuming or mutating.
    cur_rev = cli_harness.on_disk()["revision"]
    reopen2 = _auth_ref_file(
        cli_harness.path.parent / "reopen2.json",
        cli_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(cli_harness.names)}",
            lock_revision=cur_rev,
        ),
    )
    rem_auth = _auth_ref_file(
        cli_harness.path.parent / "rem.json",
        cli_harness.grant(
            auth.MutationAction.TARGET_VOLUME_REMOVAL,
            ident=f"auth-{next(cli_harness.names)}",
            lock_revision=cur_rev + 3,
        ),
    )
    assert (
        cli.main(
            [
                "recover-action",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--reopen-auth-file",
                reopen2,
                "--action",
                "remove-target",
                "--action-auth-file",
                rem_auth,
                "--expected-revision",
                str(cur_rev + 99),
            ],
            clock=cli_harness.clock,
            build_recovery=build_rec,
        )
        == 1
    )
    assert "expected-revision" in capsys.readouterr().err
    assert executed == []

    # 3. Single action executes remove-target only (no automatic chaining to restart-old-stack).
    assert (
        cli.main(
            [
                "recover-action",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--reopen-auth-file",
                reopen2,
                "--action",
                "remove-target",
                "--action-auth-file",
                rem_auth,
                "--expected-revision",
                str(cur_rev),
            ],
            clock=cli_harness.clock,
            build_recovery=build_rec,
        )
        == 0
    )
    out = json.loads(capsys.readouterr().out)
    assert out["action"] == "remove-target"
    assert executed == ["remove_target"]


def test_record_maintenance_refuses_unverified_external_denial_and_sanitizes_unexpected_error(
    cli_harness: Harness, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        cli.main(
            [
                "record-maintenance",
                "--authority-dir",
                str(cli_harness.path),
                "--migration-id",
                MIGRATION_ID,
                "--observed-at",
                cli_harness.stamp(0),
                "--state",
                guards.MAINTENANCE_VERIFIED,
                "--external-denial-verified",
                "false",
            ],
            clock=cli_harness.clock,
        )
        == 1
    )
    assert "external denial" in capsys.readouterr().err
    assert list((cli_harness.path / "evidence").iterdir()) == []
    assert auth.read_migration_lock(cli_harness.store) is None

    def boom(_authority_dir: str) -> Any:
        raise RuntimeError("/secret/path/nonce-leak-12345")

    monkeypatch.setattr(auth, "read_migration_lock", boom)
    assert cli.main(["status", "--authority-dir", str(cli_harness.path)]) == 1
    err = capsys.readouterr().err
    assert "unexpected CLI failure (RuntimeError)" in err
    assert "nonce-leak-12345" not in err
    assert "/secret/path" not in err


def test_recover_action_refuses_remove_target_on_class_b_with_zero_mutation(
    cli_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    session = cli_harness.begin()
    session.authorize_restart_suppression(
        authorization=cli_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
        original_restart_policies=cli_harness.evidence(
            "original-restart-policies",
            {n: {"container_id": f"old-{n}-id", "restart_policy": "unless-stopped"} for n in guards.OLD_SERVICES},
        ),
    )
    session.close()
    auth.recover_after_interruption(cli_harness.store, clock=cli_harness.clock)

    cfg_path = _config_file(cli_harness.path.parent)
    rev = cli_harness.on_disk()["revision"]
    executed: list[str] = []

    class Obs:
        def recovery_state(self) -> str:
            return cli_harness.evidence("recovery-observation", _obs())

    class Inv:
        def source_inventory(self) -> str:
            return cli_harness.evidence("source-inventory", _inventory())

    class Act:
        def restore_restart_policies(self, plan: auth.RestorationPlan) -> None:
            executed.append("restore")

        def stop_target_containers(self, plan: auth.TargetShutdownPlan) -> None:
            executed.append("stop_target")

        def remove_target_resources(self, plan: auth.TargetRemovalPlan) -> None:
            executed.append("remove_target")

        def start_old_stack(self, plan: auth.OldStackRestartPlan) -> None:
            executed.append("start_old")

    def build_rec(authority_dir: str, cfg: Any, clock: Any) -> controller.RecoveryController:
        act = Act()
        return controller.RecoveryController(
            authority_dir=authority_dir,
            clock=clock,
            observer=Obs(),
            inventory=Inv(),
            actions=act,
            rollback_actions=act,
        )

    reopen_auth = _auth_ref_file(
        cli_harness.path.parent / "reopen-b.json",
        cli_harness.grant(
            auth.MutationAction.RECOVERY_SESSION,
            ident=f"auth-{next(cli_harness.names)}",
            lock_revision=rev,
        ),
    )
    rem_auth = _auth_ref_file(
        cli_harness.path.parent / "rem-b.json",
        cli_harness.grant(
            auth.MutationAction.TARGET_VOLUME_REMOVAL,
            ident=f"auth-{next(cli_harness.names)}",
            lock_revision=rev + 3,
        ),
    )
    assert (
        cli.main(
            [
                "recover-action",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--reopen-auth-file",
                reopen_auth,
                "--action",
                "remove-target",
                "--action-auth-file",
                rem_auth,
                "--expected-revision",
                str(rev),
            ],
            clock=cli_harness.clock,
            build_recovery=build_rec,
        )
        == 1
    )
    assert "not eligible" in capsys.readouterr().err
    assert executed == []


def _maint_policy() -> dict[str, Any]:
    policy = json.loads(json.dumps(POLICY))
    policy["evidence"]["collectors"]["maintenance"] = maintenance.maintenance_collector_sha256()
    return policy


def _gate_fakes(
    harness: Harness,
    maint_names: list[str] | tuple[str, ...],
) -> tuple[Fakes, FakeAppCollector]:
    class GateFakes(Fakes):
        def maintenance(self) -> str:
            return reader()

    reader = cli._maintenance_reader(harness.store, MIGRATION_ID, maint_names)
    fakes = GateFakes(harness)
    return fakes, FakeAppCollector(fakes, harness)


def test_migrate_prerecorded_maintenance_predating_transition_fails_closed(
    cli_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    def advancing_clock() -> datetime:
        cli_harness.now += timedelta(seconds=1)
        return cli_harness.now

    cli_harness.clock = advancing_clock  # type: ignore[assignment]
    policy = _maint_policy()
    cfg_path = _config_file(cli_harness.path.parent)
    mig_ref = _auth_ref_file(
        cli_harness.path.parent / "mig-pre.json",
        cli_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy),
    )
    rst_ref = _auth_ref_file(
        cli_harness.path.parent / "rst-pre.json",
        cli_harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=policy),
    )
    pre_recorded = [
        maintenance.record_maintenance_evidence(
            cli_harness.store,
            migration_id=MIGRATION_ID,
            observed_at=auth.format_timestamp(cli_harness.now),
            maintenance_state=guards.MAINTENANCE_VERIFIED,
            external_denial_verified=True,
            clock=advancing_clock,
        )
        for _ in range(4)
    ]

    def build_mig(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        fakes, apps = _gate_fakes(cli_harness, maint_names)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--migration-auth-file",
                mig_ref,
                "--restart-auth-file",
                rst_ref,
                "--maintenance-names",
                *pre_recorded,
                "--stop-after",
                "target-apps",
            ],
            clock=advancing_clock,
            build_migration=build_mig,
        )
        == 1
    )
    assert "maintenance evidence predates the step that needs it" in capsys.readouterr().err
    lock = cli_harness.on_disk()
    assert lock["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert lock["interrupted_from"] == "MUTATION_STARTED"


def test_migrate_on_demand_maintenance_gates_succeed_and_eof_fails_closed(
    cli_harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    policy = _maint_policy()
    cfg_path = _config_file(cli_harness.path.parent)
    mig_ref = _auth_ref_file(
        cli_harness.path.parent / "mig-eof.json",
        cli_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy),
    )
    rst_ref = _auth_ref_file(
        cli_harness.path.parent / "rst-eof.json",
        cli_harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=policy),
    )
    m1 = maintenance.record_maintenance_evidence(
        cli_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=auth.format_timestamp(cli_harness.clock()),
        maintenance_state=guards.MAINTENANCE_VERIFIED,
        external_denial_verified=True,
        clock=cli_harness.clock,
    )

    def build_mig(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        fakes, apps = _gate_fakes(cli_harness, maint_names)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    monkeypatch.setattr(cli.sys, "stdin", io.StringIO(""))
    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--migration-auth-file",
                mig_ref,
                "--restart-auth-file",
                rst_ref,
                "--maintenance-names",
                m1,
                "--stop-after",
                "target-apps",
            ],
            clock=cli_harness.clock,
            build_migration=build_mig,
        )
        == 1
    )
    err = capsys.readouterr().err
    assert '"awaiting": "maintenance"' in err
    assert "no maintenance evidence provided for this step" in err
    assert cli_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"

    # Fresh harness: on-demand gate input succeeds across all transitions to target-apps.
    ok_root = cli_harness.path.parent / "ok"
    ok_root.mkdir()
    ok_harness = Harness(ok_root)

    def ok_clock() -> datetime:
        ok_harness.now += timedelta(seconds=1)
        return ok_harness.now

    ok_harness.clock = ok_clock  # type: ignore[assignment]
    ok_cfg = _config_file(ok_root)
    ok_mig = _auth_ref_file(
        ok_root / "mig-ok.json", ok_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy)
    )
    ok_rst = _auth_ref_file(
        ok_root / "rst-ok.json", ok_harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=policy)
    )
    gate1 = maintenance.record_maintenance_evidence(
        ok_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=auth.format_timestamp(ok_clock()),
        maintenance_state=guards.MAINTENANCE_VERIFIED,
        external_denial_verified=True,
        clock=ok_clock,
    )

    class OnDemandStdin:
        def readline(self) -> str:
            observed = auth.format_timestamp(ok_clock())
            name = maintenance.record_maintenance_evidence(
                ok_harness.store,
                migration_id=MIGRATION_ID,
                observed_at=observed,
                maintenance_state=guards.MAINTENANCE_VERIFIED,
                external_denial_verified=True,
                clock=ok_clock,
            )
            return f"{name}\n"

    def build_ok(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        fakes, apps = _gate_fakes(ok_harness, maint_names)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    monkeypatch.setattr(cli.sys, "stdin", OnDemandStdin())
    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(ok_harness.path),
                "--config-file",
                ok_cfg,
                "--migration-auth-file",
                ok_mig,
                "--restart-auth-file",
                ok_rst,
                "--maintenance-names",
                gate1,
                "--stop-after",
                "target-apps",
            ],
            clock=ok_clock,
            build_migration=build_ok,
        )
        == 0
    )
    captured = capsys.readouterr()
    res = json.loads(captured.out)
    assert res["stopped_after"] == "target-apps"
    assert res["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    prompts = [json.loads(line) for line in captured.err.strip().splitlines()]
    assert len(prompts) == 3
    assert all(p["awaiting"] == "maintenance" and "not_before" in p for p in prompts)


def test_migrate_malformed_stdin_maintenance_name_fails_closed(
    cli_harness: Harness,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    policy = _maint_policy()
    cfg_path = _config_file(cli_harness.path.parent)
    mig_ref = _auth_ref_file(
        cli_harness.path.parent / "mig-bad.json",
        cli_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy),
    )
    rst_ref = _auth_ref_file(
        cli_harness.path.parent / "rst-bad.json",
        cli_harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=policy),
    )
    m1 = maintenance.record_maintenance_evidence(
        cli_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=auth.format_timestamp(cli_harness.clock()),
        maintenance_state=guards.MAINTENANCE_VERIFIED,
        external_denial_verified=True,
        clock=cli_harness.clock,
    )

    def build_mig(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        fakes, apps = _gate_fakes(cli_harness, maint_names)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    monkeypatch.setattr(cli.sys, "stdin", io.StringIO("../escape\n"))
    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(cli_harness.path),
                "--config-file",
                cfg_path,
                "--migration-auth-file",
                mig_ref,
                "--restart-auth-file",
                rst_ref,
                "--maintenance-names",
                m1,
                "--stop-after",
                "target-apps",
            ],
            clock=cli_harness.clock,
            build_migration=build_mig,
        )
        == 1
    )
    err = capsys.readouterr().err
    assert '"awaiting": "maintenance"' in err
    assert "maintenance evidence name" in err
    lock = cli_harness.on_disk()
    assert lock["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert lock["interrupted_from"] == "MUTATION_STARTED"


def test_migrate_without_maintenance_names_uses_on_demand_default(
    root: Path,  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    ok_root = root / "zero-names"
    ok_root.mkdir()
    ok_harness = Harness(ok_root)
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", ok_harness.store.accepted_ancestor_uids)
    policy = _maint_policy()

    def ok_clock() -> datetime:
        ok_harness.now += timedelta(seconds=1)
        return ok_harness.now

    ok_harness.clock = ok_clock  # type: ignore[assignment]
    ok_cfg = _config_file(ok_root)
    ok_mig = _auth_ref_file(
        ok_root / "mig-zero.json", ok_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy)
    )
    ok_rst = _auth_ref_file(
        ok_root / "rst-zero.json", ok_harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=policy)
    )

    class OnDemandStdin:
        def readline(self) -> str:
            observed = auth.format_timestamp(ok_clock())
            name = maintenance.record_maintenance_evidence(
                ok_harness.store,
                migration_id=MIGRATION_ID,
                observed_at=observed,
                maintenance_state=guards.MAINTENANCE_VERIFIED,
                external_denial_verified=True,
                clock=ok_clock,
            )
            return f"{name}\n"

    def build_ok(
        authority_dir: str, cfg: Any, maint_names: Any, clock: Any
    ) -> controller.MigrationController:
        assert tuple(maint_names) == ()
        fakes, apps = _gate_fakes(ok_harness, maint_names)
        providers = controller.EvidenceProviders(
            fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
        )
        return controller.MigrationController(
            authority_dir=authority_dir, clock=clock, evidence=providers, actions=fakes, mover=fakes
        )

    monkeypatch.setattr(cli.sys, "stdin", OnDemandStdin())
    assert (
        cli.main(
            [
                "migrate",
                "--authority-dir",
                str(ok_harness.path),
                "--config-file",
                ok_cfg,
                "--migration-auth-file",
                ok_mig,
                "--restart-auth-file",
                ok_rst,
                "--stop-after",
                "target-apps",
            ],
            clock=ok_clock,
            build_migration=build_ok,
        )
        == 0
    )
    captured = capsys.readouterr()
    res = json.loads(captured.out)
    assert res["stopped_after"] == "target-apps"
    assert res["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    prompts = [json.loads(line) for line in captured.err.strip().splitlines()]
    assert len(prompts) == 4
    assert prompts[0]["awaiting"] == "maintenance" and "not_before" not in prompts[0]
    assert all(p["awaiting"] == "maintenance" and "not_before" in p for p in prompts[1:])
