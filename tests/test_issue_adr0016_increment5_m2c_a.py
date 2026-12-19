"""ADR-0016 Increment 5 M2C-A: bounded ingress restoration authority and CLI."""

from __future__ import annotations

import json
import os
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_cli as cli
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from tests.test_issue_adr0016_increment5_m2b_p2ab import FakeAppCollector
from tests.test_issue_adr0016_increment5_m2b_p2c import STOPPED, _obs
from tests.test_issue_adr0016_increment5_migration_authority import (
    MIGRATION_ID,
    POLICY,
    Harness,
    _inventory,
    root,  # noqa: F401 - pytest fixture
)
from tests.test_issue_adr0016_increment5_migration_controller import Fakes


@pytest.fixture
def m2c_harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", built.store.accepted_ancestor_uids)
    return built


def _m2c_policy(*, include_ingress: bool = True) -> dict[str, Any]:
    policy = json.loads(json.dumps(POLICY))
    if include_ingress:
        policy["evidence"]["collectors"]["external-restoration"] = cli.external_restoration_collector_sha256()
    else:
        policy["evidence"]["collectors"].pop("external-restoration", None)
    return policy


def _reach_target_apps(harness: Harness, *, include_ingress: bool = True) -> dict[str, Any]:
    policy = _m2c_policy(include_ingress=include_ingress)
    fakes = Fakes(harness)
    apps = FakeAppCollector(fakes, harness)
    providers = controller.EvidenceProviders(
        fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps
    )
    with controller.MigrationController(
        authority_dir=str(harness.path),
        clock=harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    ) as run:
        run.run_copy(
            migration_authorization=harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy),
            restart_authorization=harness.grant(auth.MutationAction.RESTART_SUPPRESSION, policy=policy),
        )
        run.start_target()
        run.start_applications()
    lock = harness.on_disk()
    assert lock["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    return policy


def _auth_file(path: Path, ref: auth.AuthorizationReference) -> str:
    path.write_text(json.dumps({"authorization_id": ref.authorization_id, "nonce": ref.nonce}))
    path.chmod(0o600)
    return str(path)


def test_m2c_valid_external_restoration_advances_lock_and_preserves_class_f(
    m2c_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    policy = _reach_target_apps(m2c_harness)
    lock_before = m2c_harness.on_disk()
    rev_before = lock_before["revision"]

    m2c_harness.now += timedelta(seconds=2)
    observed_at = m2c_harness.stamp()
    assert (
        cli.main(
            [
                "record-external-restoration",
                "--authority-dir",
                str(m2c_harness.path),
                "--migration-id",
                MIGRATION_ID,
                "--observed-at",
                observed_at,
                "--maintenance-state",
                "normal",
                "--external-health-ok",
                "true",
                "--task-submission-ok",
                "true",
                "--routing-verified",
                "true",
            ],
            clock=m2c_harness.clock,
        )
        == 0
    )
    ev_out = json.loads(capsys.readouterr().out)
    assert ev_out["kind"] == "external-restoration"

    auth_ref = _auth_file(
        m2c_harness.path.parent / "ingress-auth.json",
        m2c_harness.grant(
            auth.MutationAction.INGRESS_RESTORATION,
            ident="auth-ingress-001",
            policy=policy,
            lock_revision=rev_before,
        ),
    )
    assert (
        cli.main(
            [
                "restore-ingress",
                "--authority-dir",
                str(m2c_harness.path),
                "--ingress-auth-file",
                auth_ref,
                "--external-restoration-name",
                ev_out["evidence_name"],
            ],
            clock=m2c_harness.clock,
        )
        == 0
    )
    res = json.loads(capsys.readouterr().out)
    assert res["state"] == "EXTERNAL_RESTORATION_VERIFIED"
    assert res["revision"] == rev_before + 1
    assert res["interrupted_from"] is None

    lock_after = m2c_harness.on_disk()
    assert lock_after["candidate_id"] == lock_before["candidate_id"]
    assert lock_after["manifest_sha256"] == lock_before["manifest_sha256"]
    assert "auth-ingress-001" in lock_after["authorization_ids"]
    assert (m2c_harness.path / "consumed" / "auth-ingress-001.json").exists()

    # Re-entry from EXTERNAL_RESTORATION_VERIFIED refuses fail-closed.
    m2c_harness.now += timedelta(seconds=1)
    ev2 = cli.record_external_restoration_evidence(
        m2c_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=m2c_harness.stamp(),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=m2c_harness.clock,
    )
    auth2 = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-002",
        policy=policy,
        lock_revision=lock_after["revision"],
    )
    with pytest.raises(guards.MigrationGuardError, match="TARGET_APPLICATION_WRITE_ASSUMED"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=auth2, external_restoration=ev2
        )

    # Class F safety posture is preserved for EXTERNAL_RESTORATION_VERIFIED.
    inv_digest = guards.validate_topology(_inventory(), guards.TopologyPolicy(snapshot_name="dump.rdb", expected_node_count=6)).digest
    f_lock = {**lock_after, "state": "INTERRUPTED_HUMAN_REVIEW_REQUIRED", "interrupted_from": "EXTERNAL_RESTORATION_VERIFIED"}
    t_cons = [{"id": lock_after["target"]["container_id"], "service": "redis", "status": "running", **STOPPED}]
    finding = guards.judge_recovery(f_lock, _obs(target_containers=t_cons), inv_digest)
    assert finding.rollback_class == "F" and not finding.eligible_for_review


def test_m2c_invalid_paths_refuse_without_consuming_auth_or_advancing_lock(
    m2c_harness: Harness, capsys: pytest.CaptureFixture[str]
) -> None:
    policy = _reach_target_apps(m2c_harness)
    rev = m2c_harness.on_disk()["revision"]

    # 1. Incomplete external verification fails closed at intake and never advances lock.
    for bad_flags in (
        ["--maintenance-state", "maintenance-active-verified", "--external-health-ok", "true", "--task-submission-ok", "true", "--routing-verified", "true"],
        ["--maintenance-state", "normal", "--external-health-ok", "false", "--task-submission-ok", "true", "--routing-verified", "true"],
        ["--maintenance-state", "normal", "--external-health-ok", "true", "--task-submission-ok", "false", "--routing-verified", "true"],
        ["--maintenance-state", "normal", "--external-health-ok", "true", "--task-submission-ok", "true", "--routing-verified", "false"],
    ):
        assert (
            cli.main(
                [
                    "record-external-restoration",
                    "--authority-dir",
                    str(m2c_harness.path),
                    "--migration-id",
                    MIGRATION_ID,
                    "--observed-at",
                    m2c_harness.stamp(),
                    *bad_flags,
                ],
                clock=m2c_harness.clock,
            )
            == 1
        )
        assert "error" in capsys.readouterr().err

    # 2. Stale / predating evidence refuses without consuming INGRESS_RESTORATION authorization.
    lock_updated = guards._time(m2c_harness.on_disk()["updated_at"], "lock updated_at")
    predating_ev = cli.record_external_restoration_evidence(
        m2c_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=auth.format_timestamp(lock_updated - timedelta(seconds=5)),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=m2c_harness.clock,
    )
    valid_auth = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-valid",
        policy=policy,
        lock_revision=rev,
    )
    with pytest.raises(guards.MigrationGuardError, match="predates"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=valid_auth, external_restoration=predating_ev
        )
    assert m2c_harness.on_disk()["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    assert m2c_harness.on_disk()["revision"] == rev
    assert (m2c_harness.path / "authorizations" / "auth-ingress-valid.json").exists()
    assert not (m2c_harness.path / "consumed" / "auth-ingress-valid.json").exists()

    # 3. Wrong lock_revision or wrong action refuses without advancing lock.
    m2c_harness.now += timedelta(seconds=2)
    fresh_ev = cli.record_external_restoration_evidence(
        m2c_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=m2c_harness.stamp(),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=m2c_harness.clock,
    )
    stale_auth = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-stale-rev",
        policy=policy,
        lock_revision=rev - 1,
    )
    with pytest.raises(guards.MigrationGuardError, match="another lock revision"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=stale_auth, external_restoration=fresh_ev
        )
    wrong_action = m2c_harness.grant(
        auth.MutationAction.ROLLBACK,
        ident="auth-wrong-action",
        policy=policy,
        lock_revision=rev,
    )
    with pytest.raises(guards.MigrationGuardError, match="does not cover ingress-restoration"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=wrong_action, external_restoration=fresh_ev
        )
    assert m2c_harness.on_disk()["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    assert m2c_harness.on_disk()["revision"] == rev
    assert not (m2c_harness.path / "consumed" / "auth-ingress-stale-rev.json").exists()
    assert not (m2c_harness.path / "consumed" / "auth-wrong-action.json").exists()


def test_m2c_unbound_collector_and_wrong_state_refuse(
    m2c_harness: Harness,
) -> None:
    # 1. Policy without external-restoration collector cannot advance M2C.
    unbound_policy = _m2c_policy(include_ingress=False)
    _reach_target_apps(m2c_harness, include_ingress=False)
    rev = m2c_harness.on_disk()["revision"]
    m2c_harness.now += timedelta(seconds=2)
    ev = cli.record_external_restoration_evidence(
        m2c_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=m2c_harness.stamp(),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=m2c_harness.clock,
    )
    auth_ref = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-unbound",
        policy=unbound_policy,
        lock_revision=rev,
    )
    with pytest.raises(guards.MigrationGuardError, match="policy does not bind external restoration collector"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=auth_ref, external_restoration=ev
        )
    assert not (m2c_harness.path / "consumed" / "auth-ingress-unbound.json").exists()

    # 2. Interrupted lock refuses M2C.
    auth.recover_after_interruption(m2c_harness.store, clock=m2c_harness.clock)
    with pytest.raises(guards.MigrationGuardError, match="TARGET_APPLICATION_WRITE_ASSUMED"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=auth_ref, external_restoration=ev
        )


def test_m2c_consumed_evidence_cannot_authorize_another_transition(m2c_harness: Harness) -> None:
    policy = _reach_target_apps(m2c_harness)
    lock_before = m2c_harness.on_disk()

    m2c_harness.now += timedelta(seconds=2)
    ev = cli.record_external_restoration_evidence(
        m2c_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=m2c_harness.stamp(),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=m2c_harness.clock,
    )
    first = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-first",
        policy=policy,
        lock_revision=lock_before["revision"],
    )
    auth.verify_external_restoration(
        m2c_harness.store, clock=m2c_harness.clock, authorization=first, external_restoration=ev
    )
    lock_after = m2c_harness.on_disk()
    assert lock_after["state"] == "EXTERNAL_RESTORATION_VERIFIED"
    assert (m2c_harness.path / "consumed" / "auth-ingress-first.json").exists()

    # The consumed evidence cannot authorize another transition. The state
    # gate refuses first, with the recorded digest check as the second
    # single-use layer; the fresh authorization stays unconsumed.
    second = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-second",
        policy=policy,
        lock_revision=lock_after["revision"],
    )
    with pytest.raises(guards.MigrationGuardError, match="TARGET_APPLICATION_WRITE_ASSUMED"):
        auth.verify_external_restoration(
            m2c_harness.store, clock=m2c_harness.clock, authorization=second, external_restoration=ev
        )
    assert m2c_harness.on_disk() == lock_after
    assert not (m2c_harness.path / "consumed" / "auth-ingress-second.json").exists()


def test_m2c_rejects_reused_external_restoration_digest_in_target_apps_state(
    tmp_path: Path, root: Path, monkeypatch: pytest.MonkeyPatch  # noqa: F811
) -> None:
    del tmp_path
    harness = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", harness.store.accepted_ancestor_uids)
    policy = _reach_target_apps(harness)
    rev = harness.on_disk()["revision"]
    harness.now += timedelta(seconds=2)
    ev = cli.record_external_restoration_evidence(
        harness.store,
        migration_id=MIGRATION_ID,
        observed_at=harness.stamp(),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=harness.clock,
    )
    _, ev_digest = harness.store.read("evidence", f"{ev}.json", max_bytes=auth.MAX_EVIDENCE_BYTES)
    lock = harness.on_disk()
    harness.store._replace_lock({**lock, "evidence_digests": [*lock["evidence_digests"], ev_digest]})
    auth_ref = harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-digest-reuse",
        policy=policy,
        lock_revision=rev,
    )
    with pytest.raises(guards.MigrationGuardError, match="already used"):
        auth.verify_external_restoration(
            harness.store, clock=harness.clock, authorization=auth_ref, external_restoration=ev
        )
    assert harness.on_disk()["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    assert not (harness.path / "consumed" / "auth-ingress-digest-reuse.json").exists()


def test_m2c_bind_collector_amends_lock_preserves_m2b_evidence_and_enables_restore_ingress(
    m2c_harness: Harness,
) -> None:
    orig_policy = _reach_target_apps(m2c_harness, include_ingress=False)
    lock_before = m2c_harness.on_disk()
    orig_evidence_digests = list(lock_before["evidence_digests"])
    orig_auth_ids = list(lock_before["authorization_ids"])
    expected_sha = cli.external_restoration_collector_sha256()

    bind_ref = m2c_harness.grant(
        auth.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR,
        ident="auth-bind-collector-001",
        policy=orig_policy,
        lock_revision=lock_before["revision"],
        collector_sha256=expected_sha,
    )
    updated = auth.bind_external_restoration_collector(
        m2c_harness.store,
        clock=m2c_harness.clock,
        authorization=bind_ref,
        collector_sha256=expected_sha,
    )
    assert updated["revision"] == lock_before["revision"] + 1
    assert updated["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    assert updated["evidence_digests"] == orig_evidence_digests
    assert updated["authorization_ids"] == [*orig_auth_ids, "auth-bind-collector-001"]
    assert updated["policy"]["evidence"]["collectors"]["external-restoration"] == expected_sha
    assert updated["policy_sha256"] != lock_before["policy_sha256"]
    assert (m2c_harness.path / "consumed" / "auth-bind-collector-001.json").exists()

    # read_migration_lock validates the linked audit record.
    reloaded = auth.read_migration_lock(m2c_harness.store)
    assert reloaded is not None and reloaded["policy_amendment"]["collector_sha256"] == expected_sha
    audit_doc = json.loads((m2c_harness.path / updated["policy_amendment"]["audit_file"]).read_text())
    assert audit_doc["previous_policy_sha256"] == lock_before["policy_sha256"]
    assert audit_doc["new_policy_sha256"] == updated["policy_sha256"]
    assert audit_doc["collector_kind"] == "external-restoration"
    assert audit_doc["collector_sha256"] == expected_sha

    # Downstream restore-ingress now succeeds with an authorization bound to the amended policy and new revision.
    m2c_harness.now += timedelta(seconds=2)
    ev = cli.record_external_restoration_evidence(
        m2c_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=m2c_harness.stamp(),
        maintenance_state="normal",
        external_health_ok=True,
        task_submission_ok=True,
        routing_verified=True,
        clock=m2c_harness.clock,
    )
    ingress_ref = m2c_harness.grant(
        auth.MutationAction.INGRESS_RESTORATION,
        ident="auth-ingress-after-bind",
        policy=updated["policy"],
        lock_revision=updated["revision"],
    )
    final_lock = auth.verify_external_restoration(
        m2c_harness.store, clock=m2c_harness.clock, authorization=ingress_ref, external_restoration=ev
    )
    assert final_lock["state"] == "EXTERNAL_RESTORATION_VERIFIED"
    assert final_lock["revision"] == updated["revision"] + 1
    assert auth.read_migration_lock(m2c_harness.store) == final_lock


def test_m2c_bind_collector_rejects_collector_sha256_on_other_actions(m2c_harness: Harness) -> None:
    with pytest.raises(guards.MigrationGuardError, match="authorization record must contain exactly"):
        m2c_harness.grant(
            auth.MutationAction.INGRESS_RESTORATION,
            ident="auth-bad-field",
            policy=_m2c_policy(),
            lock_revision=1,
            collector_sha256=cli.external_restoration_collector_sha256(),
        )


@pytest.mark.parametrize(
    ("bad_case", "match"),
    [
        ("wrong_collector", "does not match"),
        ("wrong_migration", "different migration_id"),
        ("wrong_policy", "different policy"),
        ("wrong_revision", "another lock revision"),
        ("wrong_nonce", "nonce does not match"),
        ("expired", "expired"),
    ],
)
def test_m2c_bind_collector_refuses_invalid_authorization(
    m2c_harness: Harness, bad_case: str, match: str
) -> None:
    orig_policy = _reach_target_apps(m2c_harness, include_ingress=False)
    lock_before = m2c_harness.on_disk()
    expected_sha = cli.external_restoration_collector_sha256()

    kwargs: dict[str, Any] = {
        "ident": f"auth-bad-{bad_case}",
        "policy": orig_policy,
        "lock_revision": lock_before["revision"],
        "collector_sha256": expected_sha,
    }
    if bad_case == "wrong_collector":
        kwargs["collector_sha256"] = "00" * 32
    elif bad_case == "wrong_migration":
        kwargs["migration_id"] = "mig-other"
    elif bad_case == "wrong_policy":
        altered = json.loads(json.dumps(orig_policy))
        altered["capacity"]["spare_inodes"] += 1
        kwargs["policy"] = altered
    elif bad_case == "wrong_revision":
        kwargs["lock_revision"] = lock_before["revision"] - 1
    elif bad_case == "expired":
        kwargs["expires_at"] = m2c_harness.stamp(1)

    ref = m2c_harness.grant(auth.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR, **kwargs)
    if bad_case == "wrong_nonce":
        ref = auth.AuthorizationReference(ref.authorization_id, "wrong-nonce")
    elif bad_case == "expired":
        m2c_harness.now += timedelta(seconds=5)

    with pytest.raises(guards.MigrationGuardError, match=match):
        auth.bind_external_restoration_collector(
            m2c_harness.store, clock=m2c_harness.clock, authorization=ref, collector_sha256=expected_sha
        )
    assert m2c_harness.on_disk() == lock_before
    assert not (m2c_harness.path / "consumed" / f"auth-bad-{bad_case}.json").exists()


def test_m2c_bind_collector_refuses_reuse_already_bound_wrong_state_and_interrupted(
    m2c_harness: Harness,
) -> None:
    orig_policy = _reach_target_apps(m2c_harness, include_ingress=False)
    lock_before = m2c_harness.on_disk()
    expected_sha = cli.external_restoration_collector_sha256()

    ref = m2c_harness.grant(
        auth.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR,
        ident="auth-bind-once",
        policy=orig_policy,
        lock_revision=lock_before["revision"],
        collector_sha256=expected_sha,
    )
    updated = auth.bind_external_restoration_collector(
        m2c_harness.store, clock=m2c_harness.clock, authorization=ref, collector_sha256=expected_sha
    )
    # Already bound refuses even with a fresh auth.
    fresh = m2c_harness.grant(
        auth.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR,
        ident="auth-bind-twice",
        policy=updated["policy"],
        lock_revision=updated["revision"],
        collector_sha256=expected_sha,
    )
    with pytest.raises(guards.MigrationGuardError, match="already amended"):
        auth.bind_external_restoration_collector(
            m2c_harness.store, clock=m2c_harness.clock, authorization=fresh, collector_sha256=expected_sha
        )
    # Interrupted lock refuses.
    m2c_harness.store._replace_lock(
        {
            **lock_before,
            "state": "INTERRUPTED_HUMAN_REVIEW_REQUIRED",
            "interrupted_from": "TARGET_APPLICATION_WRITE_ASSUMED",
        }
    )
    with pytest.raises(guards.MigrationGuardError, match="TARGET_APPLICATION_WRITE_ASSUMED"):
        auth.bind_external_restoration_collector(
            m2c_harness.store, clock=m2c_harness.clock, authorization=ref, collector_sha256=expected_sha
        )


def test_m2c_bind_collector_crash_after_consume_and_tampered_audit(
    m2c_harness: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    orig_policy = _reach_target_apps(m2c_harness, include_ingress=False)
    lock_before = m2c_harness.on_disk()
    expected_sha = cli.external_restoration_collector_sha256()

    ref = m2c_harness.grant(
        auth.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR,
        ident="auth-bind-crash",
        policy=orig_policy,
        lock_revision=lock_before["revision"],
        collector_sha256=expected_sha,
    )
    def _boom(_self: auth.MigrationStore, _doc: dict[str, Any]) -> None:
        raise OSError("simulated crash before lock commit")

    monkeypatch.setattr(auth.MigrationStore, "_replace_lock", _boom)
    with pytest.raises(OSError, match="simulated crash"):
        auth.bind_external_restoration_collector(
            m2c_harness.store, clock=m2c_harness.clock, authorization=ref, collector_sha256=expected_sha
        )
    monkeypatch.undo()

    # Lock remained at old revision, authorization is burned, orphan audit preserved.
    assert m2c_harness.on_disk() == lock_before
    assert (m2c_harness.path / "consumed" / "auth-bind-crash.json").exists()
    _, first_auth_digest = m2c_harness.store.read(
        "authorizations", "auth-bind-crash.json", max_bytes=auth.MAX_RECORD_BYTES
    )
    orphan_audit = m2c_harness.path / f"policy-amendment-rev{lock_before['revision'] + 1}-{first_auth_digest[:16]}.json"
    assert orphan_audit.exists()
    with pytest.raises(guards.MigrationGuardError, match="already used"):
        auth.bind_external_restoration_collector(
            m2c_harness.store, clock=m2c_harness.clock, authorization=ref, collector_sha256=expected_sha
        )

    # Without deleting the orphan audit, a fresh authorization creates its own audit and commits.
    fresh = m2c_harness.grant(
        auth.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR,
        ident="auth-bind-after-crash",
        policy=orig_policy,
        lock_revision=lock_before["revision"],
        collector_sha256=expected_sha,
    )
    committed = auth.bind_external_restoration_collector(
        m2c_harness.store, clock=m2c_harness.clock, authorization=fresh, collector_sha256=expected_sha
    )
    _, second_auth_digest = m2c_harness.store.read(
        "authorizations", "auth-bind-after-crash.json", max_bytes=auth.MAX_RECORD_BYTES
    )
    audit_file = m2c_harness.path / committed["policy_amendment"]["audit_file"]
    assert audit_file.name == f"policy-amendment-rev{committed['revision']}-{second_auth_digest[:16]}.json"
    assert audit_file.name != orphan_audit.name
    assert orphan_audit.exists() and audit_file.exists()

    # Tampered or missing committed audit fails read_migration_lock closed.
    bad_audit = json.loads(audit_file.read_text())
    bad_audit["collector_sha256"] = "ff" * 32
    audit_file.chmod(0o600)
    audit_file.write_text(json.dumps(bad_audit))
    with pytest.raises(guards.MigrationGuardError, match="audit digest mismatch"):
        auth.read_migration_lock(m2c_harness.store)
    audit_file.unlink()
    with pytest.raises(guards.MigrationGuardError, match="missing, untrusted, or malformed"):
        auth.read_migration_lock(m2c_harness.store)


def test_m2c_cli_issue_auth_and_bind_ingress_collector_roundtrip(
    m2c_harness: Harness,
) -> None:
    orig_policy = _reach_target_apps(m2c_harness, include_ingress=False)
    lock_before = m2c_harness.on_disk()
    expected_sha = cli.external_restoration_collector_sha256()

    trusted_dir = m2c_harness.path.parent
    req_file = trusted_dir / "bind-req.json"
    req_file.write_text(
        json.dumps(
            {
                "authorization_id": "auth-cli-bind-001",
                "action": "bind-external-restoration-collector",
                "migration_id": MIGRATION_ID,
                "candidate_id": lock_before["candidate_id"],
                "manifest_sha256": lock_before["manifest_sha256"],
                "holder": lock_before["holder"],
                "issued_at": m2c_harness.stamp(),
                "expires_at": m2c_harness.stamp(600),
                "source": lock_before["source"],
                "policy": orig_policy,
                "lock_revision": lock_before["revision"],
                "collector_sha256": expected_sha,
            }
        )
    )
    req_file.chmod(0o600)
    ingress_req_file = trusted_dir / "ingress-req.json"
    ingress_req_file.write_text(
        json.dumps(
            {
                "authorization_id": "auth-cli-bad-collector",
                "action": "ingress-restoration",
                "migration_id": MIGRATION_ID,
                "candidate_id": lock_before["candidate_id"],
                "manifest_sha256": lock_before["manifest_sha256"],
                "holder": lock_before["holder"],
                "issued_at": m2c_harness.stamp(),
                "expires_at": m2c_harness.stamp(600),
                "source": lock_before["source"],
                "policy": orig_policy,
                "lock_revision": lock_before["revision"],
            }
        )
    )
    ingress_req_file.chmod(0o600)
    ref_file = trusted_dir / "bind-ref.json"

    # Non-bind action rejects --collector-sha256; bind action requires it.
    assert (
        cli.main(
            [
                "issue-auth",
                "--authority-dir",
                str(m2c_harness.path),
                "--action",
                "ingress-restoration",
                "--request-file",
                str(ingress_req_file),
                "--reference-out",
                str(ref_file),
                "--collector-sha256",
                expected_sha,
            ],
            clock=m2c_harness.clock,
        )
        == 1
    )
    assert (
        cli.main(
            [
                "issue-auth",
                "--authority-dir",
                str(m2c_harness.path),
                "--action",
                "bind-external-restoration-collector",
                "--request-file",
                str(req_file),
                "--reference-out",
                str(ref_file),
                "--collector-sha256",
                expected_sha,
            ],
            clock=m2c_harness.clock,
        )
        == 0
    )
    assert (
        cli.main(
            [
                "bind-ingress-collector",
                "--authority-dir",
                str(m2c_harness.path),
                "--auth-file",
                str(ref_file),
            ],
            clock=m2c_harness.clock,
        )
        == 0
    )
    assert m2c_harness.on_disk()["revision"] == lock_before["revision"] + 1
