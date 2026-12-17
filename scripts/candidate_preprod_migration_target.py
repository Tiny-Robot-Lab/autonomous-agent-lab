"""ADR-0016 Increment 5 M1 WP1: the target-side runtime actions.

``compose create`` is the only Compose call, and it is refused if any target
volume or project container already exists, because Compose silently adopts or
creates volumes. The start is ``docker start`` of one full container id, which
pulls, creates, and recreates nothing. This module observes to refuse; the
authority alone records state.

Before create and again before start, the bundle directory must still be the
candidate the lock names: manifest digest, Compose file, and runtime-support
files. Bind sources are compared with that directory and the operator's secret
root. No secret file is opened. The env file is checked by
:mod:`~scripts.candidate_preprod_migration_env` against the digest and accepted
defaults the approved policy names: before the lock is created, and again around
every use. No value leaves that check.

The selected platform manifest must be the manifest's arm64 digest. What the
started container actually runs is observed and recorded afterwards, by
:class:`~scripts.candidate_preprod_migration_collectors.TargetProcessCollector`.
"""

from __future__ import annotations

import hashlib
from pathlib import Path, PurePosixPath

from scripts import candidate_preprod_migration_env as env
from scripts import candidate_preprod_migration_guards as guards
from scripts.candidate_manifest import RELEASE_COMPOSE_FILE_NAME
from scripts.candidate_preprod_migration_authority import TargetRemovalPlan, TargetShutdownPlan
from scripts.candidate_preprod_migration_collectors import (
    active_attachers,
    bundle_app_images,
    bundle_identities,
    canonical_directory,
    require_process_access,
    target_containers,
    target_containers_active,
    target_observation,
    target_project_containers,
    verified_manifest,
)
from scripts.candidate_preprod_migration_controller import (
    TargetApplicationStartRequest,
    TargetCreateRequest,
    TargetStartRequest,
)
from scripts.candidate_preprod_migration_docker import IsolatedDocker
from scripts.candidate_preprod_migration_guards import MigrationGuardError
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_REDIS_VOLUME,
)

_COMPOSE_TIMEOUT = 120


class ComposeTargetRuntime:
    """One create and one start. No path has a default.

    ``secret_root`` is operator configuration, not approval: it only states
    where the approved ``${TINY_AGENT_LAB_REDIS_SECRET_ROOT}`` resolves.
    ``env_file``, ``env_uid`` and ``env_gid`` say where the file is and whose it
    must be; what it may contain is approval, and arrives with each call.
    """

    def __init__(
        self,
        docker: IsolatedDocker,
        *,
        bundle_dir: str,
        env_file: str,
        env_uid: int,
        env_gid: int,
        secret_root: str,
    ) -> None:
        if not PurePosixPath(env_file).is_absolute():
            raise MigrationGuardError("env file must be an absolute path")
        self._env_uid, self._env_gid = env_uid, env_gid
        self._docker = docker
        self._bundle_dir = canonical_directory(bundle_dir, "bundle directory")
        self._secret_root = canonical_directory(secret_root, "secret root")
        self._env_file = env_file
        self._created = False
        self._started = False
        self._apps_created = False
        self._orchestrator_started = False
        self._apps_started = False
        self._app_ids: dict[str, str] | None = None

    @property
    def secret_root(self) -> str:
        return self._secret_root

    @property
    def expected_app_images(self) -> dict[str, tuple[str, str]]:
        return bundle_app_images(verified_manifest(self._bundle_dir))

    def verify_environment(self, target: guards.TargetPolicy) -> None:
        """Refuse unless the env file is the one the approved policy names."""
        self._verify_env(target.compose_sha256, target.env_sha256, target.accepted_defaults)

    def _verify_env(self, compose_sha256: str, env_sha256: str, accepted_defaults: tuple[str, ...]) -> None:
        try:
            compose = Path(self._bundle_dir, RELEASE_COMPOSE_FILE_NAME).read_bytes()
        except OSError as exc:
            raise MigrationGuardError("a candidate bundle file cannot be read") from exc
        if hashlib.sha256(compose).hexdigest() != compose_sha256:
            raise MigrationGuardError("the Compose file is not the approved one")
        env.verify_env_file(
            self._env_file,
            uid=self._env_uid,
            gid=self._env_gid,
            approved_sha256=env_sha256,
            compose=compose,
            secret_root=self._secret_root,
            accepted_defaults=frozenset(accepted_defaults),
        )

    def _verify_bundle(self, request: TargetCreateRequest) -> str:
        """Return the accepted arm64 manifest digest of the approved candidate."""
        canonical_directory(self._secret_root, "secret root")
        manifest = verified_manifest(self._bundle_dir)
        guards.validate_candidate_bundle(
            bundle_identities(manifest),
            candidate_id=request.candidate_id,
            manifest_sha256=request.manifest_sha256,
            compose_sha256=request.compose_sha256,
            redis_image=request.redis_image,
        )
        self._verify_env(request.compose_sha256, request.env_sha256, request.accepted_defaults)
        return manifest["redis"]["linux_arm64_digest"]

    def _require_sources(self, containers: list) -> None:
        guards.validate_target_sources(containers, bundle_dir=self._bundle_dir, secret_root=self._secret_root)

    def create_target_volume(self, request: TargetCreateRequest) -> None:
        if self._created:
            raise MigrationGuardError("target creation was already attempted")
        self._created = True
        arm64 = self._verify_bundle(request)
        # Revalidated immediately before Compose.
        if EXPECTED_RESOLVED_REDIS_VOLUME in self._docker.volume_names():
            raise MigrationGuardError("target volume already exists")
        if target_containers(self._docker, EXPECTED_RESOLVED_REDIS_VOLUME):
            raise MigrationGuardError("target containers already exist")
        self._docker.text(
            "compose", "--project-name", EXPECTED_COMPOSE_PROJECT,
            "--project-directory", self._bundle_dir,
            "--file", f"{self._bundle_dir}/{RELEASE_COMPOSE_FILE_NAME}",
            "--env-file", self._env_file,
            "create", "--pull", "never", "--no-build", "--no-recreate", "redis",
            timeout=_COMPOSE_TIMEOUT,
        )  # fmt: skip
        # Refused if the file changed while Compose was using it.
        self._verify_env(request.compose_sha256, request.env_sha256, request.accepted_defaults)
        # A wrong secret root or platform is found here, before anything is copied.
        created = target_containers(self._docker, EXPECTED_RESOLVED_REDIS_VOLUME)
        self._require_sources(created)
        guards.validate_target_platform(created, manifest_digest=arm64)

    def start_target_redis(self, request: TargetStartRequest) -> None:
        if self._started:
            raise MigrationGuardError("target start was already attempted")
        self._started = True
        require_process_access()  # refuse now if the start could not be verified afterwards
        # A missing volume fails here, before anything that could create it.
        observed = target_observation(self._docker, request.volume_name)
        volume, _ = guards.validate_target_container(
            observed, image=request.redis_image, expected_id=request.container_id
        )
        self._require_sources(observed["containers"])
        guards.validate_same_target(
            volume, guards.TargetIdentity(request.volume_name, request.volume_created_at)
        )
        arm64 = self._verify_bundle(request)  # support scripts are read when the container starts
        guards.validate_target_platform(observed["containers"], manifest_digest=arm64)
        self._docker.text("start", request.container_id)

    def create_target_applications(self, request: TargetApplicationStartRequest) -> None:
        if self._apps_created:
            raise MigrationGuardError("target application creation was already attempted")
        self._apps_created = True
        self._verify_bundle(request)
        project_filter = f"label=com.docker.compose.project={EXPECTED_COMPOSE_PROJECT}"
        existing = self._docker.containers(project_filter)
        unexpected = [
            c for c in existing if (c["labels"] or {}).get("com.docker.compose.service") != "redis"
        ]
        if unexpected:
            raise MigrationGuardError("target application containers already exist")
        redis_before = [
            c for c in existing if (c["labels"] or {}).get("com.docker.compose.service") == "redis"
        ]
        if len(redis_before) != 1 or redis_before[0]["id"] != request.redis_container_id:
            raise MigrationGuardError("target redis container identity does not match")
        self._docker.text(
            "compose", "--project-name", EXPECTED_COMPOSE_PROJECT,
            "--project-directory", self._bundle_dir,
            "--file", f"{self._bundle_dir}/{RELEASE_COMPOSE_FILE_NAME}",
            "--env-file", self._env_file,
            "create", "--pull", "never", "--no-build", "--no-recreate",
            *guards.WRITER_SERVICES,
            timeout=_COMPOSE_TIMEOUT,
        )  # fmt: skip
        self._verify_env(request.compose_sha256, request.env_sha256, request.accepted_defaults)
        after = self._docker.containers(project_filter)
        redis_after = [
            c for c in after if (c["labels"] or {}).get("com.docker.compose.service") == "redis"
        ]
        if len(redis_after) != 1 or redis_after[0]["id"] != request.redis_container_id:
            raise MigrationGuardError("target redis container changed during application creation")
        allowed_services = {"redis", *guards.WRITER_SERVICES}
        extra = [
            c for c in after if (c["labels"] or {}).get("com.docker.compose.service") not in allowed_services
        ]
        if extra:
            raise MigrationGuardError("unexpected non-writer container created in target project")
        services = guards.validate_target_app_containers(
            target_project_containers(self._docker),
            secret_root=self._secret_root,
            expected_images=self.expected_app_images,
            expected_status="created",
        )
        self._app_ids = {service: doc["id"] for service, doc in services.items()}

    def start_target_orchestrator(self, request: TargetApplicationStartRequest) -> None:
        if not self._apps_created or self._orchestrator_started or self._app_ids is None:
            raise MigrationGuardError("target orchestrator cannot be started in this state")
        self._orchestrator_started = True
        self._verify_bundle(request)
        services = guards.validate_target_app_containers(
            target_project_containers(self._docker),
            secret_root=self._secret_root,
            expected_images=self.expected_app_images,
            expected_status="created",
        )
        if {s: d["id"] for s, d in services.items()} != self._app_ids:
            raise MigrationGuardError("target application container identities changed")
        self._docker.text("start", self._app_ids["orchestrator"])

    def start_target_applications(self, request: TargetApplicationStartRequest) -> None:
        if not self._orchestrator_started or self._apps_started or self._app_ids is None:
            raise MigrationGuardError("target applications cannot be started before orchestrator")
        self._apps_started = True
        self._verify_bundle(request)
        services = guards.validate_target_app_containers(
            target_project_containers(self._docker),
            secret_root=self._secret_root,
            expected_images=self.expected_app_images,
            expected_status=None,
        )
        if {s: d["id"] for s, d in services.items()} != self._app_ids:
            raise MigrationGuardError("target application container identities changed")
        orch = services["orchestrator"]
        if not (orch["running"] is True and orch["restarting"] is False and orch["paused"] is False):
            raise MigrationGuardError("target orchestrator is not running")
        for service in guards.WRITER_SERVICES:
            if service == "orchestrator":
                continue
            if services[service]["status"] != "created":
                raise MigrationGuardError(f"target {service} was already started")
            self._docker.text("start", self._app_ids[service])

    def stop_target_containers(self, plan: TargetShutdownPlan) -> None:
        """Stop only the planned target containers in order; never touches old stack."""
        known = {
            c["id"]: c
            for c in self._docker.containers(f"label=com.docker.compose.project={EXPECTED_COMPOSE_PROJECT}")
        }
        for cid in plan.container_ids:
            container = known.get(cid)
            if container is None:
                raise MigrationGuardError("planned target container is missing")
            if container["running"] or container["restarting"] or container["paused"]:
                self._docker.text("stop", "-t", "30", cid, timeout=60)
        if target_containers_active(self._docker, EXPECTED_RESOLVED_REDIS_VOLUME):
            raise MigrationGuardError("target containers remain active after shutdown")

    def remove_target_resources(self, plan: TargetRemovalPlan) -> None:
        """Remove only stopped target containers and the target Redis volume."""
        if plan.volume_name != EXPECTED_RESOLVED_REDIS_VOLUME:
            raise MigrationGuardError("refusing to remove non-target volume")
        if target_containers_active(self._docker, plan.volume_name) or active_attachers(
            self._docker, plan.volume_name
        ):
            raise MigrationGuardError("target containers or attachers are still active")
        known = {
            c["id"]
            for c in self._docker.containers(f"label=com.docker.compose.project={EXPECTED_COMPOSE_PROJECT}")
        }
        for cid in plan.container_ids:
            if cid not in known:
                raise MigrationGuardError("planned target container is missing")
            self._docker.text("rm", cid)
        if plan.volume_name in self._docker.volume_names():
            self._docker.text("volume", "rm", plan.volume_name)
