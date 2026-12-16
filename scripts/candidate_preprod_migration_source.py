"""ADR-0016 Increment 5 M1 WP2: the old-stack runtime actions.

``docker update --restart`` and ``docker stop`` by full container id are the
only mutations. Nothing is started, removed, or retried, and Redis is never
stopped here. Restart policies are restored only from a plan that the authority
issued against its own authorization. This module observes to refuse; the
authority alone records state.

The orchestrator is stopped first, on its own, so that quiescence can be judged
while the agents still run. A writer that does not exit with code 0, without
being OOM-killed, did not shut down cleanly: the stop is refused. Every
termination is preserved as a diagnostic record.

One instance serves one migration attempt. It pins the six container ids when
suppression begins and refuses if any of them is replaced afterwards.
"""

from __future__ import annotations

import json
from typing import Any

from scripts import candidate_preprod_migration_guards as guards
from scripts.candidate_preprod_migration_authority import OldStackRestartPlan, RestorationPlan
from scripts.candidate_preprod_migration_collectors import (
    EvidenceSink,
    MigrationScope,
    active_attachers,
    old_services,
    target_containers_active,
)
from scripts.candidate_preprod_migration_controller import SuppressionRequest
from scripts.candidate_preprod_migration_docker import IsolatedDocker
from scripts.candidate_preprod_migration_guards import MigrationGuardError

# Grace period before Docker kills a writer. Neither the design nor the old
# Compose file sets one; Docker's default is 10 seconds.
WRITER_STOP_TIMEOUT_SECONDS = 30
# The agents ignore SIGTERM as process 1 and exit cleanly on SIGINT
# (TOM-ADR0016-I5-M1-ISO-WP2-SHUT-002).
STOP_SIGNALS = {name: "SIGTERM" if name == "orchestrator" else "SIGINT" for name in guards.WRITER_SERVICES}


def _up(container: dict[str, Any]) -> bool:
    return (container["running"], container["restarting"], container["paused"]) == (True, False, False)


def _down(container: dict[str, Any]) -> bool:
    return (container["running"], container["restarting"], container["paused"]) == (False, False, False)


def _policies(services: dict[str, dict[str, Any]]) -> dict[str, str]:
    return {name: c["restart_policy"] for name, c in services.items()}


class OldStackRuntime:
    """One restart suppression and one writer stop."""

    def __init__(self, docker: IsolatedDocker, scope: MigrationScope, sink: EvidenceSink) -> None:
        self._docker = docker
        self._scope = scope
        self._sink = sink
        self._ids: dict[str, str] | None = None
        self._suppression_attempted = False
        self._suppressed = False
        self._orchestrator_attempted = False
        self._orchestrator_stopped = False
        self._agents_attempted = False
        self._restoration_attempted = False
        self._old_start_attempted = False

    def _observe(self) -> dict[str, dict[str, Any]]:
        services = old_services(self._docker, self._scope)
        if self._ids is not None and {name: c["id"] for name, c in services.items()} != self._ids:
            raise MigrationGuardError("an old container was replaced; human review is required")
        return services

    def _require_suppressed(self, services: dict[str, dict[str, Any]]) -> None:
        guards.validate_restart_suppressed(_policies(services))
        if not _up(services["redis"]):
            raise MigrationGuardError("old redis is not running")

    def _kill_signals(self, ident: str, since: float) -> list[str] | None:
        """Signals Docker reports for one stop. ``None`` means they could not be read."""
        try:
            out = self._docker.text(
                "events", "--since", f"{since:.6f}", "--until", f"{self._sink.clock().timestamp():.6f}",
                "--filter", f"container={ident}", "--filter", "event=kill", "--format", "{{json .}}",
            )  # fmt: skip
            return [json.loads(line)["Actor"]["Attributes"]["signal"] for line in out.splitlines() if line.strip()]
        except (MigrationGuardError, ValueError, KeyError, TypeError):
            return None

    def suppress_restarts(self, request: SuppressionRequest) -> None:
        """Set all six old containers to ``restart=no`` and read every policy back."""
        if self._suppression_attempted:
            raise MigrationGuardError("restart suppression was already attempted")
        self._suppression_attempted = True
        if request.migration_id != self._scope.migration_id:
            raise MigrationGuardError("restart suppression belongs to another migration")
        recorded = guards.validate_original_restart_policies(dict(request.original_restart_policies))

        services = self._observe()
        if {name: c["id"] for name, c in services.items()} != dict(request.container_ids):
            raise MigrationGuardError("an old container is not the one that was authorized")
        if not all(_up(c) for c in services.values()):
            raise MigrationGuardError("every old service must be running before suppression")
        data = [m.get("Name") for m in services["redis"]["mounts"] if m.get("Destination") == "/data"]
        if data != [self._scope.source_volume]:
            raise MigrationGuardError("old redis is not running on the source volume")
        if active_attachers(self._docker, self._scope.source_volume) != ["redis"]:
            raise MigrationGuardError("only old redis may attach the source volume")
        if _policies(services) != recorded:
            raise MigrationGuardError("a restart policy differs from the recorded one")
        self._ids = {name: c["id"] for name, c in services.items()}

        for name in guards.OLD_SERVICES:
            self._docker.text("update", "--restart", "no", self._ids[name])
        self._require_suppressed(self._observe())
        self._suppressed = True

    def stop_orchestrator(self) -> None:
        """Stop the only writer of task claims, leaving the agents and Redis running."""
        if self._orchestrator_attempted:
            raise MigrationGuardError("orchestrator stop was already attempted")
        self._orchestrator_attempted = True
        if not self._suppressed:
            raise MigrationGuardError("restart suppression was not completed")
        services = self._observe()
        self._require_suppressed(services)
        if not all(_up(services[name]) for name in guards.WRITER_SERVICES):
            raise MigrationGuardError("a writer is not running before its stop")
        self._stop("orchestrator")
        self._orchestrator_stopped = True

    def stop_agents(self) -> None:
        """Stop the four agents one at a time. The caller must have accepted quiescence."""
        if self._agents_attempted:
            raise MigrationGuardError("agent stop was already attempted")
        self._agents_attempted = True
        if not self._orchestrator_stopped:
            raise MigrationGuardError("the orchestrator was not stopped first")
        agents = [name for name in guards.WRITER_SERVICES if name != "orchestrator"]
        services = self._observe()
        self._require_suppressed(services)
        if not (_down(services["orchestrator"]) and all(_up(services[name]) for name in agents)):
            raise MigrationGuardError("writers changed after the orchestrator stop")
        for name in agents:
            self._stop(name)

        # An earlier writer must not have come back while later ones were stopped.
        services = self._observe()
        self._require_suppressed(services)
        if not all(_down(services[name]) for name in guards.WRITER_SERVICES):
            raise MigrationGuardError("a writer is not proven stopped")

    def restore_restart_policies(self, plan: RestorationPlan) -> None:
        """Reapply the six recorded policies once each. Starts and stops nothing."""
        if self._restoration_attempted:
            raise MigrationGuardError("restart-policy restoration was already attempted")
        self._restoration_attempted = True
        if plan.migration_id != self._scope.migration_id:
            raise MigrationGuardError("restart-policy restoration belongs to another migration")
        recorded = guards.validate_original_restart_policies(dict(plan.original_restart_policies))
        if set(plan.container_ids) != set(guards.OLD_SERVICES):
            raise MigrationGuardError("the restoration plan does not name the six old containers")
        self._ids = dict(plan.container_ids)
        before = {name: c["running"] for name, c in self._observe().items()}
        for name in guards.OLD_SERVICES:
            self._restore(name, recorded[name], before[name])

    def _restore(self, name: str, policy: str, was_running: bool) -> None:
        """One update, verified by readback, with a durable record of its outcome."""
        self._observe()  # no replaced container may be changed
        if target_containers_active(self._docker, self._scope.target_volume):
            raise MigrationGuardError("the replacement target is running; nothing more is restored")
        record = {"service": name, "container_id": self._ids[name], "policy": policy}
        try:
            self._docker.text("update", "--restart", policy, self._ids[name])
            container = self._observe()[name]
            record.update(observed_policy=container["restart_policy"], running=container["running"])
            if container["restart_policy"] != policy or (container["running"] and not was_running):
                raise MigrationGuardError(f"restoration of {name} is not proven; human review is required")
        except MigrationGuardError as failure:
            try:
                self._sink.preserve("restart-restoration", {**record, "outcome": "failed", "reason": str(failure)})
            except MigrationGuardError:
                failure.add_note("the restoration record could not be written")
            raise
        self._sink.preserve("restart-restoration", {**record, "outcome": "restored"})

    def start_old_stack(self, plan: OldStackRestartPlan) -> None:
        """Start only the 6 pinned old containers (redis first), under strict mutual exclusion."""
        if self._old_start_attempted:
            raise MigrationGuardError("old-stack restart was already attempted")
        self._old_start_attempted = True
        if plan.migration_id != self._scope.migration_id:
            raise MigrationGuardError("old-stack restart belongs to another migration")
        if set(plan.container_ids) != set(guards.OLD_SERVICES):
            raise MigrationGuardError("the restart plan does not name the six old containers")
        services = self._observe()
        if {name: c["id"] for name, c in services.items()} != dict(plan.container_ids):
            raise MigrationGuardError("an old container is not the one that was authorized")
        self._ids = dict(plan.container_ids)
        for name in guards.OLD_SERVICES:
            if target_containers_active(self._docker, self._scope.target_volume):
                raise MigrationGuardError("target containers are active; refusing old-stack start")
            cid = self._ids[name]
            if not _up(services[name]):
                self._docker.text("start", cid)
                services = self._observe()
                if not _up(services[name]):
                    self._sink.preserve(
                        "old-stack-restart",
                        {"service": name, "container_id": cid, "outcome": "failed"},
                    )
                    raise MigrationGuardError(f"old {name} did not start cleanly")
            self._sink.preserve(
                "old-stack-restart",
                {"service": name, "container_id": cid, "outcome": "started"},
            )

    def _stop(self, name: str) -> None:
        """One signal, one bounded stop, and a durable record of how it ended."""
        sent, timeout = STOP_SIGNALS[name], WRITER_STOP_TIMEOUT_SECONDS
        since = self._sink.clock().timestamp()
        self._docker.text("stop", "--signal", sent, "-t", str(timeout), self._ids[name], timeout=timeout + 30)
        services = self._observe()
        self._require_suppressed(services)
        container = services[name]
        if not _down(container):
            raise MigrationGuardError(f"writer {name} is not proven stopped")
        clean = type(container["exit_code"]) is int and container["exit_code"] == 0 and container["oom_killed"] is False
        refusal = MigrationGuardError(f"writer {name} did not stop cleanly; human review is required")
        try:
            self._sink.preserve(
                "writer-termination",
                {
                    "service": name,
                    "container_id": container["id"],
                    "signal": sent,
                    "exit_code": container["exit_code"],
                    "oom_killed": container["oom_killed"],
                    "finished_at": container["finished_at"],
                    "stop_timeout_seconds": timeout,
                    "kill_signals": self._kill_signals(container["id"], since),
                    "clean": clean,
                },
            )
        except MigrationGuardError:
            if clean:
                raise
            refusal.add_note("the termination record could not be written")
        if not clean:
            raise refusal
