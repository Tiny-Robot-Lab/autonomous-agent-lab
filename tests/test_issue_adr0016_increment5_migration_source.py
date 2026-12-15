"""ADR-0016 Increment 5 M1 WP2: restart suppression and writer stop.

No Docker runs: the adapter talks to ``SimulatedDocker``. These tests show what
the adapter asks for and when it refuses. They prove nothing about Docker.
"""

from __future__ import annotations

import json

import pytest

from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_source as source
from tests.test_issue_adr0016_increment5_migration_authority import MIGRATION_ID, Harness, root  # noqa: F401
from tests.test_issue_adr0016_increment5_migration_integration import (
    SimulatedDocker,
    _id,
    _migrate,
    _scope,
    harness,  # noqa: F401
    world,  # noqa: F401
)

RECORDED = dict.fromkeys(guards.OLD_SERVICES, "unless-stopped")


def _request(migration_id: str = MIGRATION_ID) -> controller.SuppressionRequest:
    return controller.SuppressionRequest(migration_id, RECORDED, {name: _id(name) for name in RECORDED})


def _runtime(world: SimulatedDocker) -> source.OldStackRuntime:  # noqa: F811
    sink = collectors.EvidenceSink(world.h.store, MIGRATION_ID, world.h.clock)
    return source.OldStackRuntime(world.docker(), _scope(), sink)


def _mutations(world: SimulatedDocker) -> list[list[str]]:  # noqa: F811
    return [c for c in world.commands if c[0] in {"update", "stop", "start", "compose", "create", "rm"}]


def _update(service: str) -> list[str]:
    return ["update", "--restart", "no", _id(service)]


def _stop(service: str) -> list[str]:
    sent = "SIGTERM" if service == "orchestrator" else "SIGINT"
    return ["stop", "--signal", sent, "-t", "30", _id(service)]


def _stop_all(runtime: source.OldStackRuntime) -> None:
    runtime.stop_orchestrator()
    runtime.stop_agents()


def test_suppression_covers_all_six_before_the_five_writers_stop(world: SimulatedDocker) -> None:  # noqa: F811
    runtime = _runtime(world)
    runtime.suppress_restarts(_request())
    assert _mutations(world) == [_update(name) for name in guards.OLD_SERVICES]

    runtime.stop_orchestrator()
    assert _mutations(world)[6:] == [_stop("orchestrator")]
    assert world.containers["old-worker"]["running"] is True
    runtime.stop_agents()

    assert _mutations(world)[6:] == [_stop(name) for name in guards.WRITER_SERVICES]
    assert all(c["restart_policy"] == "no" for c in world.containers.values())
    assert [name for name, c in world.containers.items() if c["running"]] == ["old-redis"]


@pytest.mark.parametrize("fault", ["failing", "ineffective"])
def test_partial_suppression_refuses_the_writer_stop_and_is_not_retried(
    world: SimulatedDocker, fault: str  # noqa: F811
) -> None:
    getattr(world, fault).add(("update", _id("research-agent")))
    runtime = _runtime(world)

    with pytest.raises(guards.MigrationGuardError, match="update failed|not verified"):
        runtime.suppress_restarts(_request())
    attempted = _mutations(world)
    with pytest.raises(guards.MigrationGuardError, match="already attempted"):
        runtime.suppress_restarts(_request())
    with pytest.raises(guards.MigrationGuardError, match="not completed"):
        runtime.stop_orchestrator()

    assert _mutations(world) == attempted
    assert all(command[0] == "update" for command in attempted)
    assert world.containers["old-research-agent"]["restart_policy"] == "unless-stopped"  # nothing is restored


@pytest.mark.parametrize(
    "change, message",
    [
        (lambda w: w.containers["old-worker"].update(restart_policy="always"), "differs from the recorded"),
        (lambda w: w.containers["old-worker"].update(running=False), "must be running"),
        (lambda w: w.containers["old-worker"]["labels"].update({"com.docker.compose.service": "x"}), "exactly one"),
        (lambda w: w.containers["old-redis"]["mounts"].clear(), "source volume"),
        (lambda w: w.containers["old-worker"]["mounts"].append(dict(w.containers["old-redis"]["mounts"][0])), "may"),
    ],
    ids=["policy", "stopped", "topology", "redis-volume", "second-attacher"],
)
def test_an_unexpected_old_stack_changes_nothing(
    world: SimulatedDocker, change, message: str  # noqa: F811
) -> None:
    change(world)
    with pytest.raises(guards.MigrationGuardError, match=message):
        _runtime(world).suppress_restarts(_request())
    assert _mutations(world) == []


def test_another_migrations_request_changes_nothing(world: SimulatedDocker) -> None:  # noqa: F811
    with pytest.raises(guards.MigrationGuardError, match="another migration"):
        _runtime(world).suppress_restarts(_request("mig-other"))
    assert _mutations(world) == []


def test_a_replaced_container_is_never_stopped(world: SimulatedDocker) -> None:  # noqa: F811
    runtime = _runtime(world)
    runtime.suppress_restarts(_request())
    world.containers["old-worker"]["id"] = _id("impostor")

    with pytest.raises(guards.MigrationGuardError, match="replaced"):
        runtime.stop_orchestrator()
    assert not [c for c in world.commands if c[0] == "stop"]


@pytest.mark.parametrize("fault", ["failing", "ineffective"])
def test_a_writer_that_does_not_stop_halts_the_sequence(world: SimulatedDocker, fault: str) -> None:  # noqa: F811
    runtime = _runtime(world)
    runtime.suppress_restarts(_request())
    getattr(world, fault).add(("stop", _id("worker")))

    with pytest.raises(guards.MigrationGuardError, match="stop failed|not proven stopped"):
        _stop_all(runtime)
    with pytest.raises(guards.MigrationGuardError, match="already attempted"):
        runtime.stop_agents()

    assert [c for c in world.commands if c[0] == "stop"] == [_stop("orchestrator"), _stop("worker")]
    assert world.containers["old-redis"]["running"] is True


def test_redis_going_down_during_the_writer_stop_is_refused(world: SimulatedDocker) -> None:  # noqa: F811
    runtime = _runtime(world)
    runtime.suppress_restarts(_request())
    world.containers["old-redis"]["running"] = False

    with pytest.raises(guards.MigrationGuardError, match="redis is not running"):
        runtime.stop_orchestrator()
    assert not [c for c in world.commands if c[0] == "stop"]


def test_the_agents_are_never_stopped_before_the_orchestrator(world: SimulatedDocker) -> None:  # noqa: F811
    runtime = _runtime(world)
    runtime.suppress_restarts(_request())
    with pytest.raises(guards.MigrationGuardError, match="not stopped first"):
        runtime.stop_agents()
    assert not [c for c in world.commands if c[0] == "stop"]


def test_redis_keeps_running_until_the_writer_evidence_is_accepted(
    harness: Harness, world: SimulatedDocker  # noqa: F811
) -> None:
    """Every writer stops, but a foreign container on the old network refuses the evidence."""
    world.containers["stray"] = world._container("stray", running=True)

    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError, match="old network"):
        run.run_copy(**run.grants)

    assert [c for c in world.commands if c[0] == "stop"] == [_stop(name) for name in guards.WRITER_SERVICES]
    assert world.containers["old-redis"]["running"] is True
    record = harness.on_disk()
    assert (record["state"], record["interrupted_from"]) == ("INTERRUPTED_HUMAN_REVIEW_REQUIRED", "MUTATION_STARTED")
    assert record["writers_verified_at"] is None


def _terminations(built: Harness) -> dict[str, dict]:
    found = (built.path / "evidence").glob("writer-termination-*")
    return {p["service"]: p for p in (json.loads(path.read_text())["payload"] for path in found)}


@pytest.mark.parametrize("signals_readable", [True, False], ids=["signals", "signals-unreadable"])
def test_a_force_killed_writer_halts_the_migration_and_is_recorded(
    harness: Harness, world: SimulatedDocker, signals_readable: bool  # noqa: F811
) -> None:
    """Regression for TOM-ADR0016-I5-M1-ISO-WP2-ACT-001: exit 137 was accepted as stopped."""
    world.stubborn.add(_id("worker"))
    if not signals_readable:
        world.failing.add(("events", "{{json .}}"))

    with _migrate(harness, world) as run, pytest.raises(guards.MigrationGuardError, match="worker did not stop"):
        run.run_copy(**run.grants)

    assert [c for c in world.commands if c[0] == "stop"] == [_stop("orchestrator"), _stop("worker")]
    assert world.containers["old-redis"]["running"] is True
    record = harness.on_disk()
    assert (record["state"], record["interrupted_from"]) == ("INTERRUPTED_HUMAN_REVIEW_REQUIRED", "MUTATION_STARTED")
    assert record["writers_verified_at"] is None
    saved = _terminations(harness)
    assert sorted(saved) == ["orchestrator", "worker"]
    assert (saved["orchestrator"]["signal"], saved["orchestrator"]["clean"]) == ("SIGTERM", True)
    payload = saved["worker"]
    assert (payload["signal"], payload["container_id"], payload["clean"]) == ("SIGINT", _id("worker"), False)
    assert (payload["exit_code"], payload["kill_signals"]) == (137, ["15", "9"] if signals_readable else None)


@pytest.mark.parametrize("state", [{"exit_code": 1}, {"oom_killed": True}], ids=["exit-1", "oom"])
def test_any_other_unclean_orchestrator_exit_is_refused(
    world: SimulatedDocker, state: dict  # noqa: F811
) -> None:
    runtime = _runtime(world)
    runtime.suppress_restarts(_request())
    world.containers["old-orchestrator"].update(state)

    with pytest.raises(guards.MigrationGuardError, match="orchestrator did not stop cleanly"):
        runtime.stop_orchestrator()
    with pytest.raises(guards.MigrationGuardError, match="not stopped first"):
        runtime.stop_agents()
