"""ADR-0016 Increment 5 M2B-P2ab: target application startup & local validation."""

from __future__ import annotations

import hashlib
import itertools
import json
import os
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_target as target
from scripts.candidate_manifest import (
    RELEASE_COMPOSE_FILE_NAME,
    RUNTIME_SUPPORT_FILES,
    compute_manifest_sha256,
)
from tests.test_candidate_bundle_contracts import make_manifest
from tests.test_issue_adr0016_increment5_migration_authority import (
    BUNDLE,
    CONTAINER_ID,
    MAINTENANCE,
    POLICY,
    REDIS_IMAGE,
    REDIS_PROCESS,
    STOPPED,
    TARGET_ABSENT,
    Harness,
    _inventory,
    _target_volume,
    _verdict,
    root,  # noqa: F401 - pytest fixture
)
from tests.test_issue_adr0016_increment5_migration_controller import Fakes

SECRET_ROOT = "/synthetic/secrets"
ARM64_DIGEST = "sha256:" + "ab" * 32
ARM64_MANIFEST = {"digest": ARM64_DIGEST, "os": "linux", "architecture": "arm64"}
APP_IMAGES = {
    service: (
        f"ghcr.io/tiny-robot-lab/tiny-agent-lab-{service}@sha256:{'cd' * 32}",
        ARM64_DIGEST,
    )
    for service in guards.WRITER_SERVICES
}


@pytest.fixture
def p2_harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", built.store.accepted_ancestor_uids)
    return built


def _redis_health(**over: Any) -> dict[str, Any]:
    return {
        "container_id": CONTAINER_ID,
        "running": True,
        "restarting": False,
        "paused": False,
        "health_status": "healthy",
        "restart_count": 0,
        "aof_enabled": True,
        **over,
    }


def _orch_ready(**over: Any) -> dict[str, Any]:
    return {
        "container_id": hashlib.sha256(b"target-orchestrator").hexdigest(),
        "running": True,
        "restarting": False,
        "paused": False,
        "health_status": "healthy",
        "restart_count": 0,
        "http_status": 200,
        "health_payload_status": "ok",
        **over,
    }


def _app_container(service: str, *, status: str = "running", running: bool = True, **over: Any) -> dict[str, Any]:
    cid = hashlib.sha256(f"target-{service}".encode()).hexdigest()
    return {
        "id": cid,
        "project": "autonomous-agent-lab",
        "service": service,
        "status": status,
        "image": APP_IMAGES[service][0],
        "image_manifest": dict(ARM64_MANIFEST),
        "networks": [guards.TARGET_NETWORK],
        "mounts": [
            {
                "type": "bind",
                "name": None,
                "source": f"{SECRET_ROOT}/current/generation.json",
                "destination": "/run/secrets/redis_generation",
                "read_write": False,
            }
        ],
        "restart_policy": "unless-stopped",
        "running": running,
        "restarting": False,
        "paused": False,
        **over,
    }


def _app_validation(**over: Any) -> dict[str, Any]:
    return {
        "redis_container_id": CONTAINER_ID,
        "containers": [_app_container(s) for s in guards.WRITER_SERVICES],
        "old_writers": dict.fromkeys(guards.WRITER_SERVICES, STOPPED),
        **over,
    }


class FakeAppCollector:
    def __init__(
        self,
        fakes: Fakes,
        harness: Harness,
        *,
        secret_root: str = SECRET_ROOT,
        http_status: int = 200,
    ) -> None:
        self.fakes = fakes
        self.h = harness
        self.secret_root = secret_root
        self.http_status = http_status

    def target_redis_health(self, container_id: str) -> str:
        self.fakes.calls.append("target_redis_health")
        return self.h.evidence("target-redis-health", _redis_health(container_id=container_id))

    def orchestrator_ready(self) -> str:
        self.fakes.calls.append("orchestrator_ready")
        return self.h.evidence("target-orchestrator-ready", _orch_ready(http_status=self.http_status))

    def target_application_validation(self, redis_container_id: str) -> str:
        self.fakes.calls.append("target_application_validation")
        return self.h.evidence(
            "target-application-validation",
            _app_validation(redis_container_id=redis_container_id),
        )


def _advance_to_target_redis(harness: Harness) -> auth.DurableMigrationSession:
    session, created = harness.copy_started()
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
    session.record_target_process(redis_process=harness.evidence("redis-process", REDIS_PROCESS))
    return session


def test_assume_application_write_requires_independent_target_inventory_continuity(
    p2_harness: Harness,
) -> None:
    session = _advance_to_target_redis(p2_harness)
    changed = _inventory()
    changed["nodes"][0]["size"] += 1

    with pytest.raises(guards.MigrationGuardError, match="persistence does not match"):
        session.assume_application_write(
            maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
            writers_stopped=p2_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
            redis_health=p2_harness.evidence("target-redis-health", _redis_health()),
            target_inventory=p2_harness.evidence("target-inventory", changed),
        )
    lock = p2_harness.on_disk()
    assert lock["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert lock["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"


def test_assume_application_write_accepts_post_start_rdb_rewrite_with_unchanged_aof(
    p2_harness: Harness,
) -> None:
    session = _advance_to_target_redis(p2_harness)
    rewritten = _inventory()
    for node in rewritten["nodes"]:
        if node["path"] == "dump.rdb":
            node["sha256"] = hashlib.sha256(b"rewritten-rdb").hexdigest()
            node["size"] = len(b"rewritten-rdb")
            node["mtime_ns"] = 2
        elif node["path"] == ".":
            node["mtime_ns"] = 2

    session.assume_application_write(
        maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
        writers_stopped=p2_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
        redis_health=p2_harness.evidence("target-redis-health", _redis_health()),
        target_inventory=p2_harness.evidence("target-inventory", rewritten),
    )
    assert session.state == auth.MigrationState.TARGET_APPLICATION_WRITE_ASSUMED


@pytest.mark.parametrize(
    "mutator",
    [
        "aof_modified",
        "unexplained_root_mtime",
        "rdb_backward_mtime",
    ],
)
def test_assume_application_write_refuses_unexpected_persistence_changes(
    p2_harness: Harness, mutator: str
) -> None:
    session = _advance_to_target_redis(p2_harness)
    bad = _inventory()
    for node in bad["nodes"]:
        if mutator == "aof_modified" and node["path"] == "appendonlydir/a.1.base.rdb":
            node["sha256"] = hashlib.sha256(b"tampered").hexdigest()
            node["size"] = len(b"tampered")
        elif mutator == "unexplained_root_mtime" and node["path"] == ".":
            node["mtime_ns"] = 99
        elif mutator == "rdb_backward_mtime" and node["path"] == "dump.rdb":
            node["sha256"] = hashlib.sha256(b"rewritten-rdb").hexdigest()
            node["mtime_ns"] = 0

    with pytest.raises(guards.MigrationGuardError, match="persistence does not match"):
        session.assume_application_write(
            maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
            writers_stopped=p2_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
            redis_health=p2_harness.evidence("target-redis-health", _redis_health()),
            target_inventory=p2_harness.evidence("target-inventory", bad),
        )
    lock = p2_harness.on_disk()
    assert lock["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert lock["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"


def test_assume_application_write_refuses_missing_source_baseline_evidence(
    p2_harness: Harness,
) -> None:
    session = _advance_to_target_redis(p2_harness)
    for p in (p2_harness.path / "evidence").glob("*.json"):
        if json.loads(p.read_text()).get("kind") == "source-inventory":
            p.unlink()

    with pytest.raises(guards.MigrationGuardError, match="source persistence baseline evidence is missing"):
        session.assume_application_write(
            maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
            writers_stopped=p2_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
            redis_health=p2_harness.evidence("target-redis-health", _redis_health()),
            target_inventory=p2_harness.evidence("target-inventory", _inventory()),
        )
    assert p2_harness.on_disk()["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"


def test_pre_start_assume_target_write_still_rejects_rdb_rewrite(p2_harness: Harness) -> None:
    session, created = p2_harness.copy_started()
    session.record_copy_verified(
        verdict=p2_harness.evidence("verifier-verdict", _verdict(created)),
        source_inventory=p2_harness.evidence("source-inventory", _inventory()),
        detached=p2_harness.detached(),
    )
    rewritten = _inventory()
    for node in rewritten["nodes"]:
        if node["path"] == "dump.rdb":
            node["sha256"] = hashlib.sha256(b"rewritten-rdb").hexdigest()
            node["size"] = len(b"rewritten-rdb")
            node["mtime_ns"] = 2

    with pytest.raises(guards.MigrationGuardError, match="target changed after verification"):
        session.assume_target_write(
            maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
            writers_stopped=p2_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
            detached=p2_harness.detached(),
            target_volume=p2_harness.evidence("target-volume", _target_volume(created)),
            target_inventory=p2_harness.evidence("target-inventory", rewritten),
            capacity=p2_harness.capacity(),
        )
    assert p2_harness.on_disk()["interrupted_from"] == "REDIS_COPY_COMPLETE"


def test_validate_post_start_persistence_rejects_incr_aof_modification() -> None:
    manifest_text = (
        "file appendonly.aof.1.base.rdb seq 1 type b\n"
        "file appendonly.aof.1.incr.aof seq 1 type i\n"
    )

    def _named_inventory() -> dict[str, Any]:
        inv = _inventory()
        renames = {
            "appendonlydir/a.1.base.rdb": "appendonlydir/appendonly.aof.1.base.rdb",
            "appendonlydir/a.1.incr.aof": "appendonlydir/appendonly.aof.1.incr.aof",
            "appendonlydir/a.manifest": "appendonlydir/appendonly.aof.manifest",
        }
        for node in inv["nodes"]:
            node["path"] = renames.get(node["path"], node["path"])
            if node["path"] == "appendonlydir/appendonly.aof.manifest":
                node["size"] = len(manifest_text)
                node["sha256"] = hashlib.sha256(manifest_text.encode()).hexdigest()
        inv["manifest_name"] = "appendonly.aof.manifest"
        inv["manifest_text"] = manifest_text
        return inv

    source = _named_inventory()
    target = _named_inventory()
    for node in target["nodes"]:
        if node["path"] == "appendonlydir/appendonly.aof.1.incr.aof":
            node["sha256"] = hashlib.sha256(b"incr-modified").hexdigest()
            node["size"] = len(b"incr-modified")

    with pytest.raises(guards.MigrationGuardError, match="persistence does not match"):
        guards.validate_post_start_persistence(source, target, guards.TopologyPolicy("dump.rdb", 6))


def test_target_application_write_assumed_maps_to_recovery_class_f(p2_harness: Harness) -> None:
    session = _advance_to_target_redis(p2_harness)
    session.assume_application_write(
        maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
        writers_stopped=p2_harness.evidence("writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED)),
        redis_health=p2_harness.evidence("target-redis-health", _redis_health()),
        target_inventory=p2_harness.evidence("target-inventory", _inventory()),
    )
    assert session.state == auth.MigrationState.TARGET_APPLICATION_WRITE_ASSUMED
    session.close()
    auth.recover_after_interruption(p2_harness.store, clock=p2_harness.clock)

    lock = p2_harness.on_disk()
    assert lock["interrupted_from"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    obs = {
        "host_booted_at": "2020-01-01T00:00:00Z",
        "old_services": {
            n: {"container_id": f"old-{n}-id", "restart_policy": "no", **STOPPED} for n in guards.OLD_SERVICES
        },
        "source_volume": {
            "name": "old-synthetic_redis_data",
            "driver": "local",
            "scope": "local",
            "options": {},
            "compose_project": "old-synthetic",
            "compose_volume": "redis_data",
            "created_at": "2030-01-01T00:00:00Z",
        },
        "source_attachers": [],
        "target_volume": None,
        "target_containers": [],
        "target_attachers": [],
    }
    finding = guards.judge_recovery(lock, obs, lock["source_digest"])
    assert finding.rollback_class == "F"
    assert finding.eligible_for_review is False
    assert any("class F" in r for r in finding.refusals)


def test_validate_target_applications_refuses_wrong_arm64_digest_and_secret_or_dual_writer() -> None:
    wrong_arm64 = _app_container(
        "worker",
        image_manifest={"digest": "sha256:" + "ff" * 32, "os": "linux", "architecture": "arm64"},
    )
    bad = _app_validation(containers=[_app_container(s) for s in guards.WRITER_SERVICES if s != "worker"] + [wrong_arm64])
    with pytest.raises(guards.MigrationGuardError, match="arm64 digest"):
        guards.validate_target_applications(
            bad, redis_container_id=CONTAINER_ID, secret_root=SECRET_ROOT, expected_images=APP_IMAGES
        )

    dual = _app_validation(
        old_writers={**dict.fromkeys(guards.WRITER_SERVICES, STOPPED), "worker": {**STOPPED, "running": True}}
    )
    with pytest.raises(guards.MigrationGuardError, match="writer worker"):
        guards.validate_target_applications(
            dual, redis_container_id=CONTAINER_ID, secret_root=SECRET_ROOT, expected_images=APP_IMAGES
        )


def test_recovery_accepts_core_evidence_policy_while_begin_requires_application_collectors(
    p2_harness: Harness,
) -> None:
    core_only = {k: v for k, v in POLICY["evidence"]["collectors"].items() if k in auth.CORE_EVIDENCE_KINDS}
    legacy_policy = {**POLICY, "evidence": {"max_age_seconds": 120, "collectors": core_only}}
    assert auth.parse_policy(legacy_policy).collectors.keys() == auth.CORE_EVIDENCE_KINDS

    ref = p2_harness.grant(auth.MutationAction.M2B_MIGRATION, policy=legacy_policy)
    with pytest.raises(guards.MigrationGuardError, match="target application collectors"):
        auth.DurableMigrationSession.begin(
            p2_harness.store,
            clock=p2_harness.clock,
            authorization=ref,
            candidate_bundle=p2_harness.evidence("candidate-bundle", BUNDLE),
            maintenance=p2_harness.evidence("maintenance", MAINTENANCE),
            target_absence=p2_harness.evidence("target-absence", TARGET_ABSENT),
            capacity=p2_harness.capacity(),
            verify_environment=lambda _target: None,
        )


def test_controller_ordered_startup_and_local_validation_workflow(p2_harness: Harness) -> None:
    fakes = Fakes(p2_harness)
    apps = FakeAppCollector(fakes, p2_harness)
    providers = controller.EvidenceProviders(fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps)
    run = controller.MigrationController(
        authority_dir=str(p2_harness.path),
        clock=p2_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    run.run_copy(
        migration_authorization=p2_harness.grant(auth.MutationAction.M2B_MIGRATION),
        restart_authorization=p2_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
    )
    run.start_target()
    run.start_applications()

    assert p2_harness.on_disk()["state"] == "TARGET_APPLICATION_WRITE_ASSUMED"
    order = fakes.calls.index
    assert order("start_target_redis") < order("target_redis_health")
    assert order("target_redis_health") < order("create_target_applications")
    assert order("create_target_applications") < order("start_target_orchestrator")
    assert order("start_target_orchestrator") < order("orchestrator_ready")
    assert order("orchestrator_ready") < order("start_target_applications")
    assert order("start_target_applications") < order("target_application_validation")


def test_controller_orchestrator_readiness_failure_and_secret_root_mismatch(p2_harness: Harness) -> None:
    fakes = Fakes(p2_harness)
    apps = FakeAppCollector(fakes, p2_harness, http_status=503)
    providers = controller.EvidenceProviders(fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps)
    run = controller.MigrationController(
        authority_dir=str(p2_harness.path),
        clock=p2_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    run.run_copy(
        migration_authorization=p2_harness.grant(auth.MutationAction.M2B_MIGRATION),
        restart_authorization=p2_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
    )
    run.start_target()
    # Secret root mismatch fails closed before any application write is assumed.
    run._evidence = controller.EvidenceProviders(
        fakes,
        fakes,
        fakes,
        fakes,
        fakes,
        fakes,
        fakes,
        fakes,
        applications=FakeAppCollector(fakes, p2_harness, secret_root="/other/secrets"),
    )
    with pytest.raises(guards.MigrationGuardError, match="secret roots differ"):
        run.start_applications()
    assert p2_harness.on_disk()["interrupted_from"] == "TARGET_REDIS_WRITE_ASSUMED"


def test_controller_orchestrator_readiness_failure_stops_before_agents(p2_harness: Harness) -> None:
    fakes = Fakes(p2_harness)
    apps = FakeAppCollector(fakes, p2_harness, http_status=503)
    providers = controller.EvidenceProviders(fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps)
    run = controller.MigrationController(
        authority_dir=str(p2_harness.path),
        clock=p2_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    run.run_copy(
        migration_authorization=p2_harness.grant(auth.MutationAction.M2B_MIGRATION),
        restart_authorization=p2_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
    )
    run.start_target()
    with pytest.raises(guards.MigrationGuardError, match="200"):
        run.start_applications()

    assert "start_target_orchestrator" in fakes.calls
    assert "start_target_applications" not in fakes.calls
    assert p2_harness.on_disk()["interrupted_from"] == "TARGET_APPLICATION_WRITE_ASSUMED"


def test_collector_refuses_paused_redis_and_malformed_restart_count(p2_harness: Harness) -> None:
    scope = collectors.MigrationScope("mig-1", "old-p", "old-n", "old-p_redis_data", "dump.rdb", Fakes.verifier_image)
    sink = collectors.EvidenceSink(p2_harness.store, "mig-1", p2_harness.clock)

    class PausedDocker:
        def containers(self, flt: str) -> list[dict[str, Any]]:
            return [{"id": CONTAINER_ID, "running": True, "restarting": False, "paused": True, "labels": {}}]

        def text(self, *args: str, timeout: int = 30) -> str:
            if "RestartCount" in args[-2]:
                return f"{CONTAINER_ID}|10|true|2030|0"
            return "starting"

    collector = collectors.TargetApplicationCollector(
        PausedDocker(),  # type: ignore[arg-type]
        scope,
        sink,
        secret_root=str(p2_harness.path.parent),
        check_orchestrator_health=lambda: (200, "ok"),
    )
    with pytest.raises(guards.MigrationGuardError, match="paused"):
        collector.target_redis_health(CONTAINER_ID)

    class BadRestartDocker(PausedDocker):
        def text(self, *args: str, timeout: int = 30) -> str:
            if "RestartCount" in args[-2]:
                return f"{CONTAINER_ID}|10|true|2030|not-an-int"
            return "healthy"

    bad_collector = collectors.TargetApplicationCollector(
        BadRestartDocker(),  # type: ignore[arg-type]
        scope,
        sink,
        secret_root=str(p2_harness.path.parent),
        check_orchestrator_health=lambda: (200, "ok"),
    )
    with pytest.raises(guards.MigrationGuardError, match="restart count is malformed"):
        bad_collector.target_redis_health(CONTAINER_ID)


def test_compose_target_runtime_ordered_app_create_and_start(p2_harness: Harness) -> None:
    base = p2_harness.path.parent
    bundle = base / "bundle"
    bundle.mkdir()
    secret_root = base / "secrets"
    secret_root.mkdir()
    compose_bytes = b"services:\n  redis: {}\n"
    support_bytes = b"support\n"
    (bundle / RELEASE_COMPOSE_FILE_NAME).write_bytes(compose_bytes)
    support_digests: dict[str, str] = {}
    for rel in RUNTIME_SUPPORT_FILES:
        p = bundle / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(support_bytes)
        support_digests[rel] = hashlib.sha256(support_bytes).hexdigest()
    manifest = make_manifest(
        release_compose_sha256=hashlib.sha256(compose_bytes).hexdigest(),
        files=support_digests,
    )
    repository, _, index = REDIS_IMAGE.partition("@")
    manifest["redis"].update(repository=repository, index_digest=index)
    manifest["rollback"].update(
        redis_index_digest=index,
        redis_acl_template_sha256=hashlib.sha256(support_bytes).hexdigest(),
    )
    (bundle / "candidate-manifest.json").write_text(json.dumps(manifest))
    env_file = base / "protected.env"
    env_file.write_text(f"TINY_AGENT_LAB_REDIS_SECRET_ROOT={secret_root}\n")
    env_file.chmod(0o600)
    env_sha = hashlib.sha256(env_file.read_bytes()).hexdigest()
    expected_from_manifest = collectors.bundle_app_images(manifest)

    class StubDocker:
        def __init__(self, *, with_redis: bool = True, redis_id: str = CONTAINER_ID) -> None:
            self.cmds: list[tuple[str, ...]] = []
            self.containers_state: dict[str, dict[str, Any]] = {}
            if with_redis:
                self.containers_state[redis_id] = {
                    "id": redis_id,
                    "name": "/autonomous-agent-lab-redis-1",
                    "image": REDIS_IMAGE,
                    "labels": {
                        "com.docker.compose.project": "autonomous-agent-lab",
                        "com.docker.compose.service": "redis",
                    },
                    "status": "running",
                    "network_mode": guards.TARGET_NETWORK,
                    "networks": {guards.TARGET_NETWORK: {}},
                    "mounts": [],
                    "restart_policy": "unless-stopped",
                    "running": True,
                    "restarting": False,
                    "paused": False,
                }

        def containers(self, flt: str) -> list[dict[str, Any]]:
            if flt == f"label=com.docker.compose.project={target.EXPECTED_COMPOSE_PROJECT}":
                return list(self.containers_state.values())
            return []

        def image_manifest(self, ident: str) -> dict[str, Any]:
            svc = next(c["labels"]["com.docker.compose.service"] for c in self.containers_state.values() if c["id"] == ident)
            return {
                "digest": expected_from_manifest[svc][1],
                "platform": {"os": "linux", "architecture": "arm64"},
            }

        def text(self, *args: str, timeout: int = 30) -> str:
            self.cmds.append(args)
            if args[0] == "compose" and "create" in args:
                for svc in guards.WRITER_SERVICES:
                    cid = hashlib.sha256(f"target-{svc}".encode()).hexdigest()
                    self.containers_state[cid] = {
                        "id": cid,
                        "name": f"/autonomous-agent-lab-{svc}-1",
                        "image": expected_from_manifest[svc][0],
                        "labels": {"com.docker.compose.project": "autonomous-agent-lab", "com.docker.compose.service": svc},
                        "status": "created",
                        "network_mode": guards.TARGET_NETWORK,
                        "networks": {guards.TARGET_NETWORK: {}},
                        "mounts": [
                            {
                                "Type": "bind",
                                "Name": None,
                                "Source": f"{secret_root}/current/generation.json",
                                "Destination": "/run/secrets/redis_generation",
                                "RW": False,
                            }
                        ],
                        "restart_policy": "unless-stopped",
                        "running": False,
                        "restarting": False,
                        "paused": False,
                    }
            elif args[0] == "start":
                cid = args[1]
                self.containers_state[cid]["status"] = "running"
                self.containers_state[cid]["running"] = True
            return ""

    def _runtime(stub: StubDocker) -> target.ComposeTargetRuntime:
        return target.ComposeTargetRuntime(
            stub,  # type: ignore[arg-type]
            bundle_dir=str(bundle),
            env_file=str(env_file),
            env_uid=os.getuid(),
            env_gid=os.getgid(),
            secret_root=str(secret_root),
        )

    # 1. Redis-present success: --no-deps omitted, --no-recreate present, Redis preserved.
    docker = StubDocker()
    runtime = _runtime(docker)
    req = controller.TargetApplicationStartRequest(
        candidate_id=manifest["candidate_id"],
        manifest_sha256=compute_manifest_sha256(manifest),
        compose_sha256=hashlib.sha256((bundle / RELEASE_COMPOSE_FILE_NAME).read_bytes()).hexdigest(),
        redis_image=REDIS_IMAGE,
        env_sha256=env_sha,
        accepted_defaults=(),
        redis_container_id=CONTAINER_ID,
    )
    runtime.create_target_applications(req)
    runtime.start_target_orchestrator(req)
    runtime.start_target_applications(req)

    starts = [cmd[1] for cmd in docker.cmds if cmd[0] == "start"]
    expected_ids = [hashlib.sha256(f"target-{s}".encode()).hexdigest() for s in guards.WRITER_SERVICES]
    assert starts == expected_ids

    create_cmds = [cmd for cmd in docker.cmds if cmd[0] == "compose" and "create" in cmd]
    assert len(create_cmds) == 1
    assert "--no-deps" not in create_cmds[0]
    assert "--no-recreate" in create_cmds[0]
    assert create_cmds[0][-len(guards.WRITER_SERVICES) :] == guards.WRITER_SERVICES

    # 2. Redis absent before compose create -> fails closed.
    with pytest.raises(guards.MigrationGuardError, match="target redis container identity does not match"):
        _runtime(StubDocker(with_redis=False)).create_target_applications(req)

    # 3. Redis identity mismatch before compose create -> fails closed.
    with pytest.raises(guards.MigrationGuardError, match="target redis container identity does not match"):
        _runtime(StubDocker(redis_id="f" * 64)).create_target_applications(req)

    # 4. Unexpected dependency/non-writer container created by compose create -> fails closed.
    docker_extra = StubDocker()
    orig_extra_text = docker_extra.text

    def add_extra_container(*args: str, timeout: int = 30) -> str:
        res = orig_extra_text(*args, timeout=timeout)
        docker_extra.containers_state["extra-sidecar"] = {
            "id": "e" * 64,
            "name": "/autonomous-agent-lab-sidecar-1",
            "image": REDIS_IMAGE,
            "labels": {
                "com.docker.compose.project": "autonomous-agent-lab",
                "com.docker.compose.service": "sidecar",
            },
            "status": "created",
            "network_mode": guards.TARGET_NETWORK,
            "networks": {guards.TARGET_NETWORK: {}},
            "mounts": [],
            "restart_policy": "unless-stopped",
            "running": False,
            "restarting": False,
            "paused": False,
        }
        return res

    docker_extra.text = add_extra_container  # type: ignore[method-assign]
    with pytest.raises(guards.MigrationGuardError, match="unexpected non-writer container"):
        _runtime(docker_extra).create_target_applications(req)

    # 5. Redis ID mutated during compose create -> fails closed.
    docker_mut = StubDocker()
    orig_mut_text = docker_mut.text

    def mutate_redis(*args: str, timeout: int = 30) -> str:
        res = orig_mut_text(*args, timeout=timeout)
        docker_mut.containers_state[CONTAINER_ID]["id"] = "0" * 64
        return res

    docker_mut.text = mutate_redis  # type: ignore[method-assign]
    with pytest.raises(guards.MigrationGuardError, match="target redis container changed"):
        _runtime(docker_mut).create_target_applications(req)


def test_target_application_collector_orchestrator_ready_and_timeout(p2_harness: Harness) -> None:
    orch_id = hashlib.sha256(b"target-orchestrator").hexdigest()
    scope = collectors.MigrationScope(
        "mig-synthetic-1", "old-p", "old-n", "old-p_redis_data", "dump.rdb", Fakes.verifier_image
    )
    sink = collectors.EvidenceSink(p2_harness.store, "mig-synthetic-1", p2_harness.clock)

    class OrchDocker:
        def containers(self, flt: str) -> list[dict[str, Any]]:
            if flt in (
                f"label=com.docker.compose.project={target.EXPECTED_COMPOSE_PROJECT}",
                f"id={orch_id}",
            ):
                return [
                    {
                        "id": orch_id,
                        "name": "/autonomous-agent-lab-orchestrator-1",
                        "image": APP_IMAGES["orchestrator"][0],
                        "labels": {
                            "com.docker.compose.project": "autonomous-agent-lab",
                            "com.docker.compose.service": "orchestrator",
                        },
                        "status": "running",
                        "network_mode": guards.TARGET_NETWORK,
                        "networks": {guards.TARGET_NETWORK: {}},
                        "mounts": [],
                        "restart_policy": "unless-stopped",
                        "running": True,
                        "restarting": False,
                        "paused": False,
                    }
                ]
            return []

        def image_manifest(self, ident: str) -> dict[str, Any]:
            return dict(ARM64_MANIFEST)

        def text(self, *args: str, timeout: int = 30) -> str:
            if "RestartCount" in args[-2]:
                return f"{orch_id}|10|true|2030|0"
            return "healthy"

    # 1. Successful readiness emits collector-bound evidence with zero restarts and HTTP 200 {"status": "ok"}.
    collector = collectors.TargetApplicationCollector(
        OrchDocker(),  # type: ignore[arg-type]
        scope,
        sink,
        secret_root=str(p2_harness.path.parent),
        check_orchestrator_health=lambda: (200, "ok"),
        monotonic=itertools.count(step=5).__next__,
        sleep=lambda _: None,
    )
    name = collector.orchestrator_ready()
    envelope, _ = p2_harness.store.read("evidence", f"{name}.json", max_bytes=auth.MAX_EVIDENCE_BYTES)
    assert envelope["kind"] == "target-orchestrator-ready"
    assert envelope["collector_sha256"] == collectors.tool_sha256()
    assert envelope["payload"]["container_id"] == orch_id
    assert envelope["payload"]["restart_count"] == 0
    assert envelope["payload"]["http_status"] == 200
    assert envelope["payload"]["health_payload_status"] == "ok"
    guards.validate_orchestrator_ready(envelope["payload"])

    # 2. Readiness timeout fails closed inside MigrationController before starting remaining agents.
    failing_collector = collectors.TargetApplicationCollector(
        OrchDocker(),  # type: ignore[arg-type]
        scope,
        sink,
        secret_root=str(p2_harness.path.parent),
        check_orchestrator_health=lambda: (503, "unavailable"),
        monotonic=itertools.count(step=20).__next__,
        sleep=lambda _: None,
    )
    fakes = Fakes(p2_harness)
    fakes.secret_root = str(p2_harness.path.parent)

    class ControllerApps(FakeAppCollector):
        def orchestrator_ready(self) -> str:
            return failing_collector.orchestrator_ready()

    apps = ControllerApps(fakes, p2_harness, secret_root=str(p2_harness.path.parent))
    providers = controller.EvidenceProviders(fakes, fakes, fakes, fakes, fakes, fakes, fakes, fakes, applications=apps)
    run = controller.MigrationController(
        authority_dir=str(p2_harness.path),
        clock=p2_harness.clock,
        evidence=providers,
        actions=fakes,
        mover=fakes,
    )
    run.run_copy(
        migration_authorization=p2_harness.grant(auth.MutationAction.M2B_MIGRATION),
        restart_authorization=p2_harness.grant(auth.MutationAction.RESTART_SUPPRESSION),
    )
    run.start_target()
    with pytest.raises(guards.MigrationGuardError, match="did not become ready within timeout"):
        run.start_applications()

    assert "start_target_orchestrator" in fakes.calls
    assert "start_target_applications" not in fakes.calls
    assert p2_harness.on_disk()["interrupted_from"] == "TARGET_APPLICATION_WRITE_ASSUMED"
