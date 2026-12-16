"""ADR-0016 Increment 5 M1 Increment 3: controller integration.

Collectors, actions, and the mover are fakes writing synthetic evidence into a
real on-disk authority directory. These tests show ordering and what becomes
durable; they prove nothing about Docker, Redis, or a host. The pinned uid-0
trust root is replaced with the test user except where refusal is the subject.
"""

from __future__ import annotations

import ast
import os
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_migration_authority as auth
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_mover as mover
from tests.test_issue_adr0016_increment5_migration_authority import (
    BUNDLE,
    CONTAINER_ID,
    CREATED,
    MAINTENANCE,
    READY,
    REDIS_PROCESS,
    SOURCE,
    STOPPED,
    TARGET_ABSENT,
    WRITERS_STOPPED,
    Harness,
    _inventory,
    _quiescence,
    _target_volume,
    _verdict,
    _volume,
    originals,
    root,  # noqa: F401 - pytest fixture
)

Action = auth.MutationAction


class Fakes:
    """One object standing in for every injected interface, with an ordered call log."""

    verifier_image = "docker.io/library/python@sha256:" + "ef" * 32
    secret_root = "/synthetic/secrets"

    def __init__(self, harness: Harness) -> None:
        self.expected_app_images = {
            service: (
                f"ghcr.io/tiny-robot-lab/tiny-agent-lab-{service}@sha256:{'cd' * 32}",
                "sha256:" + "ab" * 32,
            )
            for service in guards.WRITER_SERVICES
        }
        self.h = harness
        self.calls: list[str] = []
        self.seen: dict[str, tuple[str, bool]] = {}
        self.payloads: dict[str, Any] = {}
        self.exit_code: Any = 0
        self.mover_error: BaseException | None = None
        self.requests: list[controller.CopyRequest] = []
        self.starts: list[controller.TargetStartRequest] = []
        self.suppressions: list[controller.SuppressionRequest] = []
        self.created = ""

    def _observe(self, call: str, kind: str, payload: Any) -> str:
        self.calls.append(call)
        return self.h.evidence(kind, self.payloads.get(call, payload))

    def _act(self, call: str) -> None:
        self.calls.append(call)
        record = self.h.on_disk()
        self.seen[call] = (record["state"], record["writers_verified_at"] is not None)

    # deployment observer
    def maintenance(self) -> str:
        return self._observe("maintenance", "maintenance", MAINTENANCE)

    def target_absence(self) -> str:
        return self._observe("target_absence", "target-absence", TARGET_ABSENT)

    def original_restart_policies(self) -> str:
        return self._observe("original_restart_policies", "original-restart-policies", originals())

    def observed_restart_policies(self) -> str:
        payload = dict.fromkeys(guards.OLD_SERVICES, "no")
        return self._observe("observed_restart_policies", "observed-restart-policies", payload)

    def writers(self) -> str:
        return self._observe("writers", "writers", WRITERS_STOPPED)

    def quiescence(self, redis_image: str) -> str:
        return self._observe("quiescence", "quiescence", _quiescence(self.h.stamp))

    def preserve_refusal(self, observation: str, reason: str, interruption: Any) -> None:
        self.calls.append("preserve_refusal")

    def detached(self) -> str:
        return self._observe("detached", "detached", {"redis": STOPPED, "active_attachers": []})

    def writers_stopped(self) -> str:
        return self._observe("writers_stopped", "writers-stopped", dict.fromkeys(guards.WRITER_SERVICES, STOPPED))

    # clean stop, volumes, topology and capacity, verifier
    def clean_stop(self) -> str:
        payload = {
            "stop_timeout_seconds": 60,
            "log_capture_attached_at": self.h.stamp(),
            "stop_requested_at": self.h.stamp(),
            "finished_at": self.h.stamp(),
            "exit_code": 0,
            "oom_killed": False,
            "capture_end_reason": "container_exited",
            "captured_log": f"{READY}\n",
        }
        return self._observe("clean_stop", "clean-stop", payload)

    def source_volume(self) -> str:
        payload = _volume(SOURCE["volume_name"], SOURCE["project"], CREATED)
        return self._observe("source_volume", "source-volume", payload)

    def empty_target(self) -> str:
        payload = {**_target_volume(self.created), "inspection_complete": True, "entries": []}
        return self._observe("empty_target", "empty-target", payload)

    def target_volume(self) -> str:
        return self._observe("target_volume", "target-volume", _target_volume(self.created))

    def source_inventory(self) -> str:
        return self._observe("source_inventory", "source-inventory", _inventory())

    def target_inventory(self) -> str:
        return self._observe("target_inventory", "target-inventory", _inventory())

    def capacity(self) -> str:
        self.calls.append("capacity")
        return self.h.capacity()

    def redis_process(self, container_id: str) -> str:
        return self._observe("redis_process", "redis-process", {**REDIS_PROCESS, "container_id": container_id})

    def candidate_bundle(self) -> str:
        return self._observe("candidate_bundle", "candidate-bundle", BUNDLE)

    def verdict(self) -> str:
        return self._observe("verdict", "verifier-verdict", _verdict(self.created))

    # actions and mover
    def suppress_restarts(self, request: controller.SuppressionRequest) -> None:
        self._act("suppress_restarts")
        self.suppressions.append(request)

    def stop_orchestrator(self) -> None:
        self._act("stop_orchestrator")

    def stop_agents(self) -> None:
        self._act("stop_agents")

    def stop_redis(self) -> None:
        self._act("stop_redis")

    def verify_environment(self, target: guards.TargetPolicy) -> None:
        pass  # the env file checks have their own tests

    def create_target_volume(self, request: controller.TargetCreateRequest) -> None:
        self._act("create_target_volume")
        self.created = self.h.stamp()

    def start_target_redis(self, request: controller.TargetStartRequest) -> None:
        self._act("start_target_redis")
        self.starts.append(request)

    def create_target_applications(self, request: controller.TargetApplicationStartRequest) -> None:
        self._act("create_target_applications")

    def start_target_orchestrator(self, request: controller.TargetApplicationStartRequest) -> None:
        self._act("start_target_orchestrator")

    def start_target_applications(self, request: controller.TargetApplicationStartRequest) -> None:
        self._act("start_target_applications")

    def run(self, request: controller.CopyRequest) -> int:
        self._act("mover")
        self.requests.append(request)
        if self.mover_error is not None:
            raise self.mover_error
        return self.exit_code


@pytest.fixture
def harness(root: Path, monkeypatch: pytest.MonkeyPatch) -> Harness:  # noqa: F811
    built = Harness(root)
    monkeypatch.setattr(controller, "TRUSTED_UID", os.getuid())
    monkeypatch.setattr(controller, "TRUSTED_GID", os.getgid())
    monkeypatch.setattr(controller, "ACCEPTED_ANCESTOR_UIDS", frozenset({0, os.getuid()}))
    return built


def _controller(harness: Harness, fakes: Fakes) -> controller.MigrationController:
    providers = controller.EvidenceProviders(*[fakes] * 8)
    return controller.MigrationController(
        authority_dir=str(harness.path), clock=harness.clock, evidence=providers, actions=fakes, mover=fakes
    )


def _grants(harness: Harness) -> dict[str, auth.AuthorizationReference]:
    return {
        "migration_authorization": harness.grant(Action.M2B_MIGRATION),
        "restart_authorization": harness.grant(Action.RESTART_SUPPRESSION),
    }


def _consumed(harness: Harness) -> list[str]:
    return sorted(path.stem for path in (harness.path / "consumed").iterdir())


def test_representative_workflow_orders_every_durable_boundary(harness: Harness) -> None:
    fakes = Fakes(harness)
    with _controller(harness, fakes) as run:
        run.run_copy(**_grants(harness))
        assert harness.on_disk()["state"] == "REDIS_COPY_COMPLETE"
        run.start_target()

    assert harness.on_disk()["state"] == "TARGET_REDIS_WRITE_ASSUMED"
    assert fakes.seen == {
        "suppress_restarts": ("MUTATION_STARTED", False),
        "stop_orchestrator": ("MUTATION_STARTED", False),
        "stop_agents": ("MUTATION_STARTED", False),
        "stop_redis": ("MUTATION_STARTED", True),
        "create_target_volume": ("MUTATION_STARTED", True),
        "mover": ("REDIS_COPY_STARTED", True),
        "start_target_redis": ("TARGET_REDIS_WRITE_ASSUMED", True),
    }
    order = fakes.calls.index
    assert order("stop_orchestrator") < order("quiescence") < order("stop_agents") < order("writers")
    assert order("writers") < order("stop_redis") < order("clean_stop")
    assert order("mover") < order("verdict")
    assert fakes.requests == [
        controller.CopyRequest(
            "mig-synthetic-1",
            SOURCE["volume_name"],
            "autonomous-agent-lab_redis_data",
            fakes.created,
            mover_image=mover.MOVER_IMAGE,
        )
    ]
    assert [start.container_id for start in fakes.starts] == [CONTAINER_ID]
    assert fakes.suppressions == [
        controller.SuppressionRequest(
            "mig-synthetic-1",
            harness.on_disk()["original_restart_policies"],
            harness.on_disk()["original_container_ids"],
        )
    ]
    assert _consumed(harness) == ["auth-m2b-migration", "auth-restart-suppression"]


@pytest.mark.parametrize(
    ("exit_code", "error"),
    [(1, None), (137, None), (None, None), (False, None), (0, KeyboardInterrupt()), (0, OSError("synthetic"))],
)
def test_a_failed_or_interrupted_copy_is_preserved_and_never_retried(
    harness: Harness, exit_code: Any, error: BaseException | None
) -> None:
    fakes = Fakes(harness)
    fakes.exit_code, fakes.mover_error = exit_code, error
    grants = _grants(harness)
    run = _controller(harness, fakes)

    with pytest.raises(type(error) if error else guards.MigrationGuardError):
        run.run_copy(**grants)

    record = harness.on_disk()
    assert record["state"] == "INTERRUPTED_HUMAN_REVIEW_REQUIRED"
    assert record["interrupted_from"] == "REDIS_COPY_STARTED"
    assert fakes.calls[-1] == "mover"

    for attempt in (run, _controller(harness, fakes)):
        with pytest.raises(guards.MigrationGuardError):
            attempt.run_copy(**grants)
        with pytest.raises(guards.MigrationGuardError, match="no live migration session"):
            attempt.start_target()
    assert harness.on_disk() == record
    assert fakes.calls.count("mover") == 1


def test_running_writers_stop_the_run_before_redis_is_touched(harness: Harness) -> None:
    fakes = Fakes(harness)
    fakes.payloads["writers"] = {**WRITERS_STOPPED, "old_network_running_services": ["redis", "worker"]}
    with pytest.raises(guards.MigrationGuardError, match="old network"):
        _controller(harness, fakes).run_copy(**_grants(harness))
    assert "stop_redis" not in fakes.calls
    assert harness.on_disk()["interrupted_from"] == "MUTATION_STARTED"


def test_an_executing_task_leaves_the_agents_running(harness: Harness) -> None:
    fakes = Fakes(harness)
    busy = {"working": {"t1": True}, "status_counts": {"working": 1}}
    fakes.quiescence = lambda _image: fakes._observe("quiescence", "quiescence", _quiescence(harness.stamp, **busy))
    with pytest.raises(guards.MigrationGuardError, match="still executing"):
        _controller(harness, fakes).run_copy(**_grants(harness))
    assert "stop_agents" not in fakes.calls and "stop_redis" not in fakes.calls
    record = harness.on_disk()
    assert (record["state"], record["interrupted_from"]) == ("INTERRUPTED_HUMAN_REVIEW_REQUIRED", "MUTATION_STARTED")
    assert record["quiescence_verified_at"] is None


def test_a_failure_between_authority_steps_is_recorded(harness: Harness) -> None:
    fakes = Fakes(harness)

    def refuse() -> None:
        raise OSError("synthetic stop failure")

    fakes.stop_redis = refuse
    with pytest.raises(OSError, match="synthetic"):
        _controller(harness, fakes).run_copy(**_grants(harness))
    assert harness.on_disk()["interrupted_from"] == "MUTATION_STARTED"


@pytest.mark.parametrize("action", [Action.M2B_MIGRATION, Action.RESTART_RESTORATION, Action.ROLLBACK])
def test_restart_suppression_needs_its_own_authorization(harness: Harness, action: auth.MutationAction) -> None:
    fakes = Fakes(harness)
    with pytest.raises(guards.MigrationGuardError, match="does not cover"):
        _controller(harness, fakes).run_copy(
            migration_authorization=harness.grant(Action.M2B_MIGRATION),
            restart_authorization=harness.grant(action, "other-action"),
        )
    assert not fakes.seen  # no runtime action was requested
    assert _consumed(harness) == ["auth-m2b-migration"]


def test_migration_authorization_is_single_use_and_refusal_touches_nothing(harness: Harness) -> None:
    fakes = Fakes(harness)
    grants = _grants(harness)
    with _controller(harness, fakes) as run:
        run.run_copy(**grants)
    completed = harness.on_disk()

    again = Fakes(harness)
    with pytest.raises(guards.MigrationGuardError, match="already exists"):
        _controller(harness, again).run_copy(**grants)
    assert harness.on_disk() == completed

    (harness.path / auth.LOCK_NAME).unlink()  # a human archiving the lock
    with pytest.raises(guards.MigrationGuardError, match="already used"):
        _controller(harness, again).run_copy(**grants)
    assert auth.read_migration_lock(harness.store) is None
    assert not again.seen


@pytest.mark.parametrize("supplied", [MAINTENANCE, "never-collected"])
def test_a_provider_cannot_hand_the_controller_an_observation(harness: Harness, supplied: Any) -> None:
    fakes = Fakes(harness)
    fakes.maintenance = lambda: supplied
    with pytest.raises(guards.MigrationGuardError):
        _controller(harness, fakes).run_copy(**_grants(harness))
    assert auth.read_migration_lock(harness.store) is None
    assert not fakes.seen


@pytest.mark.parametrize(("key", "value"), [("free_inodes", 0), ("same_filesystem", None)])
def test_unproven_capacity_refuses_before_any_old_stack_change(harness: Harness, key: str, value: object) -> None:
    fakes = Fakes(harness)
    measured = {"available_bytes": 200 * 1024**3, "free_inodes": 1_000_000, "same_filesystem": True, key: value}
    fakes.capacity = lambda: harness.evidence("capacity", measured)
    with pytest.raises(guards.MigrationGuardError):
        _controller(harness, fakes).run_copy(**_grants(harness))
    assert auth.read_migration_lock(harness.store) is None
    assert not fakes.seen and not _consumed(harness)


def test_the_controller_never_authors_state_or_evidence() -> None:
    tree = ast.parse(Path(controller.__file__).read_text())
    attributes = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
    assert not attributes & {"write", "_write", "_replace_lock", "_advance"}
    names = {alias.name for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) for alias in node.names}
    assert "candidate_preprod_migration_admin" not in names


def test_the_trust_root_is_pinned_to_uid_zero() -> None:
    assert (controller.TRUSTED_UID, controller.TRUSTED_GID) == (0, 0)
    assert controller.ACCEPTED_ANCESTOR_UIDS == frozenset({0})


@pytest.mark.skipif(os.geteuid() == 0, reason="needs a directory not owned by uid 0")
def test_an_authority_directory_not_owned_by_root_is_refused(root: Path) -> None:  # noqa: F811
    built = Harness(root)
    with pytest.raises(guards.MigrationGuardError, match="not trusted"):
        controller.controller_store(str(built.path))


def test_unisolated_or_redirected_authority_directories_are_refused(harness: Harness) -> None:
    link = harness.path.parent / "link"
    link.symlink_to(harness.path)
    for path in (
        "/",
        "/opt",
        "/var/lib",
        "/opt/tiny-agent-lab/operations",
        "/var/lib/tiny-agent-lab-preprod-recovery",
        "relative/state",
        f"{harness.path}/../state",
        str(link),
        str(harness.path / "missing"),
    ):
        with pytest.raises(guards.MigrationGuardError):
            controller.controller_store(path)
    assert controller.controller_store(str(harness.path)).trusted_uid == os.getuid()
