"""ADR-0016 Increment 5 M1 Increment 4: Strategy A mover (WP0 R1 section E).

One copy attempt from the source volume root to the target volume root, in the
digest-pinned copy image. It copies only: it writes no evidence, judges
nothing, and does not record state. The controller records
``REDIS_COPY_STARTED`` before calling :meth:`StrategyAMover.run` and treats any
result other than exit code 0 as an interruption.
"""

from __future__ import annotations

from scripts.candidate_preprod_migration_collectors import (
    MigrationScope,
    active_attachers,
    volume_identity,
)
from scripts.candidate_preprod_migration_controller import CopyRequest
from scripts.candidate_preprod_migration_docker import IsolatedDocker, VolumeMount
from scripts.candidate_preprod_migration_guards import (
    MigrationGuardError,
    TargetIdentity,
    validate_same_target,
)

MOVER_IMAGE = "docker.io/library/debian@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0"
COPY_FLAGS = (
    "-R",
    "--preserve=mode,ownership,timestamps,links,xattr",
    "--no-dereference",
    "--one-file-system",
    "--sparse=never",
)
COPY_CAPABILITIES = ("CHOWN", "DAC_OVERRIDE", "FOWNER", "FSETID")
COPY_TIMEOUT_SECONDS = 120


class StrategyAMover:
    def __init__(self, docker: IsolatedDocker, scope: MigrationScope) -> None:
        self._docker = docker
        self._scope = scope
        self._attempted = False

    def run(self, request: CopyRequest) -> int:
        scope = self._scope
        if self._attempted:
            raise MigrationGuardError("the mover already made its one attempt")
        self._attempted = True
        if (request.migration_id, request.source_volume, request.target_volume) != (
            scope.migration_id,
            scope.source_volume,
            scope.target_volume,
        ):
            raise MigrationGuardError("copy request is outside the configured migration scope")
        if request.mover_image != MOVER_IMAGE:
            raise MigrationGuardError("mover image does not match the approved policy")
        identity = TargetIdentity(request.target_volume, request.target_volume_created_at)
        self._require_target(identity)
        volume_identity(self._docker, scope.source_volume)
        if active_attachers(self._docker, scope.source_volume):
            raise MigrationGuardError("source volume has active attachers")

        code, _ = self._docker.run_once(
            migration_id=scope.migration_id,
            role="mover",
            image=MOVER_IMAGE,
            entrypoint="cp",
            args=[*COPY_FLAGS, "/src/.", "/dst/"],
            mounts=[VolumeMount(scope.source_volume, "/src", True), VolumeMount(scope.target_volume, "/dst", False)],
            capabilities=COPY_CAPABILITIES,
            timeout=COPY_TIMEOUT_SECONDS,
        )
        self._require_target(identity)
        return code

    def _require_target(self, identity: TargetIdentity) -> None:
        observed = volume_identity(self._docker, identity.volume_name)
        attached = active_attachers(self._docker, identity.volume_name)
        validate_same_target({**observed, "active_attachers": attached}, identity)
