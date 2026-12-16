"""ADR-0016 Increment 5 M2B-P1: mover/verifier binding & maintenance intake/revalidation."""

from __future__ import annotations

import hashlib
import os
import stat
from datetime import timedelta
from pathlib import Path

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_maintenance as maintenance
from scripts import candidate_preprod_migration_mover as mover
from tests.test_issue_adr0016_increment5_migration_authority import (
    BUNDLE,
    MAINTENANCE,
    MIGRATION_ID,
    POLICY,
    TARGET_ABSENT,
    Harness,
    root,  # noqa: F401 - pytest fixture
)
from tests.test_issue_adr0016_increment5_migration_controller import Fakes

OTHER_PINNED = "docker.io/library/python@sha256:" + "99" * 32


@pytest.fixture
def m2b_harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", built.store.accepted_ancestor_uids)
    return built


def test_target_policy_requires_paired_pinned_mover_and_verifier_images() -> None:
    with pytest.raises(guards.MigrationGuardError, match="incomplete"):
        guards.TargetPolicy(
            redis_image=POLICY["target"]["redis_image"],
            compose_sha256=POLICY["target"]["compose_sha256"],
            mover_image=mover.MOVER_IMAGE,
        )
    with pytest.raises(guards.MigrationGuardError, match="pinned"):
        guards.TargetPolicy(
            redis_image=POLICY["target"]["redis_image"],
            compose_sha256=POLICY["target"]["compose_sha256"],
            mover_image="debian:bookworm",
            verifier_image=OTHER_PINNED,
        )


def test_begin_refuses_authorization_without_mover_and_verifier_images(m2b_harness: Harness) -> None:
    legacy_target = {
        "redis_image": POLICY["target"]["redis_image"],
        "compose_sha256": POLICY["target"]["compose_sha256"],
        "env_sha256": POLICY["target"]["env_sha256"],
        "accepted_defaults": [],
    }
    legacy_policy = {**POLICY, "target": legacy_target}
    ref = m2b_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=legacy_policy)
    with pytest.raises(guards.MigrationGuardError, match="mover and verifier"):
        auth.DurableMigrationSession.begin(
            m2b_harness.store,
            clock=m2b_harness.clock,
            authorization=ref,
            candidate_bundle=m2b_harness.evidence("candidate-bundle", BUNDLE),
            maintenance=m2b_harness.evidence("maintenance", MAINTENANCE),
            target_absence=m2b_harness.evidence("target-absence", TARGET_ABSENT),
            capacity=m2b_harness.capacity(),
            verify_environment=lambda _target: None,
        )
    assert auth.read_migration_lock(m2b_harness.store) is None


def test_mover_refuses_mismatched_policy_image() -> None:
    scope = collectors.MigrationScope(
        MIGRATION_ID, "old-proj", "old-net", "old-proj_redis_data", "dump.rdb", OTHER_PINNED
    )
    runner = mover.StrategyAMover(docker=None, scope=scope)  # type: ignore[arg-type]
    bad = controller.CopyRequest(
        MIGRATION_ID,
        "old-proj_redis_data",
        scope.target_volume,
        "2030-01-01T00:00:00Z",
        mover_image="docker.io/library/debian@sha256:" + "00" * 32,
    )
    with pytest.raises(TypeError):
        controller.CopyRequest(  # type: ignore[call-arg]
            MIGRATION_ID,
            "old-proj_redis_data",
            scope.target_volume,
            "2030-01-01T00:00:00Z",
        )
    with pytest.raises(guards.MigrationGuardError, match="mover image"):
        runner.run(bad)


def test_controller_refuses_missing_verifier_image(m2b_harness: Harness) -> None:
    fakes = Fakes(m2b_harness)

    class MissingVerifier:
        def verdict(self) -> str:
            return fakes.verdict()

    providers = controller.EvidenceProviders(
        fakes, fakes, fakes, fakes, MissingVerifier(), fakes, fakes, fakes  # type: ignore[arg-type]
    )
    run = controller.MigrationController(
        authority_dir=str(m2b_harness.path),
        clock=m2b_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    mig_auth = m2b_harness.grant(auth.MutationAction.M2B_MIGRATION)
    rst_auth = m2b_harness.grant(auth.MutationAction.RESTART_SUPPRESSION)
    with pytest.raises(guards.MigrationGuardError, match="verifier image is missing"):
        run.run_copy(migration_authorization=mig_auth, restart_authorization=rst_auth)
    assert "stop_orchestrator" not in fakes.calls
    assert m2b_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


def test_controller_refuses_mismatched_verifier_image(m2b_harness: Harness) -> None:
    fakes = Fakes(m2b_harness)

    class BadVerifier:
        verifier_image = OTHER_PINNED

        def verdict(self) -> str:
            return fakes.verdict()

    providers = controller.EvidenceProviders(
        fakes, fakes, fakes, fakes, BadVerifier(), fakes, fakes, fakes
    )
    run = controller.MigrationController(
        authority_dir=str(m2b_harness.path),
        clock=m2b_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    mig_auth = m2b_harness.grant(auth.MutationAction.M2B_MIGRATION)
    rst_auth = m2b_harness.grant(auth.MutationAction.RESTART_SUPPRESSION)
    with pytest.raises(guards.MigrationGuardError, match="verifier image"):
        run.run_copy(migration_authorization=mig_auth, restart_authorization=rst_auth)
    assert "stop_orchestrator" not in fakes.calls
    assert m2b_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


def test_maintenance_intake_writes_digest_bound_envelope_and_enforces_five_minutes(
    m2b_harness: Harness,
) -> None:
    expected = hashlib.sha256(Path(maintenance.__file__).read_bytes()).hexdigest()
    assert maintenance.maintenance_collector_sha256() == expected

    # Future, stale (>300 s), invalid max_age, and unverified observations fail closed without writing.
    with pytest.raises(guards.MigrationGuardError, match="future"):
        maintenance.record_maintenance_evidence(
            m2b_harness.store,
            migration_id=MIGRATION_ID,
            observed_at=m2b_harness.stamp(10),
            maintenance_state=guards.MAINTENANCE_VERIFIED,
            external_denial_verified=True,
            clock=m2b_harness.clock,
        )
    with pytest.raises(guards.MigrationGuardError, match="stale"):
        maintenance.record_maintenance_evidence(
            m2b_harness.store,
            migration_id=MIGRATION_ID,
            observed_at=m2b_harness.stamp(-301),
            maintenance_state=guards.MAINTENANCE_VERIFIED,
            external_denial_verified=True,
            clock=m2b_harness.clock,
        )
    with pytest.raises(guards.MigrationGuardError, match="1..300"):
        maintenance.record_maintenance_evidence(
            m2b_harness.store,
            migration_id=MIGRATION_ID,
            observed_at=m2b_harness.stamp(0),
            maintenance_state=guards.MAINTENANCE_VERIFIED,
            external_denial_verified=True,
            clock=m2b_harness.clock,
            max_age_seconds=301,
        )
    with pytest.raises(guards.MigrationGuardError, match="external denial"):
        maintenance.record_maintenance_evidence(
            m2b_harness.store,
            migration_id=MIGRATION_ID,
            observed_at=m2b_harness.stamp(0),
            maintenance_state=guards.MAINTENANCE_VERIFIED,
            external_denial_verified=False,
            clock=m2b_harness.clock,
        )
    assert list((m2b_harness.path / "evidence").iterdir()) == []

    # Valid intake within 300s is accepted by DurableMigrationSession.begin when policy pins its digest.
    collectors_map = {**POLICY["evidence"]["collectors"], "maintenance": expected}
    policy = {**POLICY, "evidence": {"max_age_seconds": 600, "collectors": collectors_map}}
    ref = m2b_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy)
    name = maintenance.record_maintenance_evidence(
        m2b_harness.store,
        migration_id=MIGRATION_ID,
        observed_at=m2b_harness.stamp(0),
        maintenance_state=guards.MAINTENANCE_VERIFIED,
        external_denial_verified=True,
        clock=m2b_harness.clock,
    )
    assert stat.S_IMODE((m2b_harness.path / "evidence" / f"{name}.json").stat().st_mode) == 0o600
    session = auth.DurableMigrationSession.begin(
        m2b_harness.store,
        clock=m2b_harness.clock,
        authorization=ref,
        candidate_bundle=m2b_harness.evidence("candidate-bundle", BUNDLE),
        maintenance=name,
        target_absence=m2b_harness.evidence("target-absence", TARGET_ABSENT),
        capacity=m2b_harness.capacity(),
        verify_environment=lambda _target: None,
    )
    session.close()


def test_authority_enforces_five_minute_cap_even_if_policy_max_age_is_larger(m2b_harness: Harness) -> None:
    policy = {**POLICY, "evidence": {**POLICY["evidence"], "max_age_seconds": 600}}
    ref = m2b_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=policy)
    m2b_harness.now += timedelta(seconds=301)
    stale_maint = m2b_harness.evidence(
        "maintenance",
        {"maintenance_state": guards.MAINTENANCE_VERIFIED, "external_denial_verified": True},
        observed_at=m2b_harness.stamp(-301),
    )
    with pytest.raises(guards.MigrationGuardError, match="stale"):
        auth.DurableMigrationSession.begin(
            m2b_harness.store,
            clock=m2b_harness.clock,
            authorization=ref,
            candidate_bundle=m2b_harness.evidence("candidate-bundle", BUNDLE),
            maintenance=stale_maint,
            target_absence=m2b_harness.evidence("target-absence", TARGET_ABSENT),
            capacity=m2b_harness.capacity(),
            verify_environment=lambda _target: None,
        )


def test_controller_revalidates_maintenance_before_writer_stop_and_target_start(m2b_harness: Harness) -> None:
    fakes = Fakes(m2b_harness)
    providers = controller.EvidenceProviders(fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes)
    calls = 0

    def fail_on_second() -> str:
        nonlocal calls
        calls += 1
        if calls == 2:
            return m2b_harness.evidence("maintenance", {"maintenance_state": "normal", "external_denial_verified": False})
        return fakes._observe("maintenance", "maintenance", MAINTENANCE)

    fakes.maintenance = fail_on_second  # type: ignore[method-assign]
    run = controller.MigrationController(
        authority_dir=str(m2b_harness.path),
        clock=m2b_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    with pytest.raises(guards.MigrationGuardError, match="maintenance"):
        run.run_copy(
            migration_authorization=m2b_harness.grant(auth.MutationAction.M2B_MIGRATION),
            restart_authorization=m2b_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
        )
    assert "suppress_restarts" in fakes.calls
    assert "stop_orchestrator" not in fakes.calls
    assert m2b_harness.on_disk()["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"


def test_controller_revalidates_maintenance_before_target_start(m2b_harness: Harness) -> None:
    fakes = Fakes(m2b_harness)
    providers = controller.EvidenceProviders(fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes)
    calls = 0

    def fail_on_third() -> str:
        nonlocal calls
        calls += 1
        if calls == 3:
            return m2b_harness.evidence(
                "maintenance", {"maintenance_state": guards.MAINTENANCE_VERIFIED, "external_denial_verified": False}
            )
        return fakes._observe("maintenance", "maintenance", MAINTENANCE)

    fakes.maintenance = fail_on_third  # type: ignore[method-assign]
    run = controller.MigrationController(
        authority_dir=str(m2b_harness.path),
        clock=m2b_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    run.run_copy(
        migration_authorization=m2b_harness.grant(auth.MutationAction.M2B_MIGRATION),
        restart_authorization=m2b_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
    )
    with pytest.raises(guards.MigrationGuardError, match="external denial"):
        run.start_target()
    assert "start_target_redis" not in fakes.calls
    assert m2b_harness.on_disk()["interrupted_from"] == "REDIS_COPY_COMPLETE"
