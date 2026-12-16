"""ADR-0016 Increment 5 M1 Increment 3: deterministic migration controller.

Orders the steps of WP0 R1 section E and connects them to
:class:`~scripts.candidate_preprod_migration_authority.DurableMigrationSession`,
which alone judges evidence and writes the lock. This module performs no
Docker, Redis, SSH, or host command: every runtime action, collector, and the
mover is injected.

The controller handles evidence *names* only. It never authors, reads, or
forwards an evidence payload, so its caller cannot supply an observation
through it: each collector writes its own envelope into the authority
directory, and the authority checks kind, migration, approved collector
digest, freshness, and single use. That digest is still a claim by whoever
wrote the file (nothing is signed); independence rests on who can write as the
trusted uid.

One attempt only. Any failure or interruption after the lock exists records
``INTERRUPTED_HUMAN_REVIEW_REQUIRED`` and re-raises. There is no retry, resume,
restoration, or rollback here.

:class:`RecoveryController` is separate. Each of its steps needs a human to
call it, and it can reopen, reconcile, and restore restart policies only.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any, Protocol, Self

from scripts import candidate_preprod_migration_authority as authority
from scripts import candidate_preprod_migration_guards as guards
from scripts.candidate_preprod_migration_guards import MigrationGuardError

# The controller trust root. Pinned here and never taken from a caller.
TRUSTED_UID = 0
TRUSTED_GID = 0
ACCEPTED_ANCESTOR_UIDS = frozenset({0})


def controller_store(authority_dir: str) -> authority.MigrationStore:
    """Open the explicitly configured authority directory under the pinned trust root.

    There is no default: the final lock path is not yet ratified (U8). The
    directory and its layout must already exist.
    """
    store = authority.MigrationStore(authority_dir, TRUSTED_UID, TRUSTED_GID, ACCEPTED_ANCESTOR_UIDS)
    root = PurePosixPath(authority_dir)
    if any(PurePosixPath(other).is_relative_to(root) for other in authority.FORBIDDEN_STATE_ROOTS):
        raise MigrationGuardError("state root contains the production or recovery state")
    for subdirectory in (None, *authority.SUBDIRECTORIES):
        with store.directory(subdirectory):
            pass
    return store


# --- Injected interfaces -----------------------------------------------------
#
# Every collector method observes now, writes one envelope of the named kind
# into the authority evidence directory, and returns that file's name.


class DeploymentObserver(Protocol):
    """Maintenance state and Docker/container observations."""

    def maintenance(self) -> str: ...
    def target_absence(self) -> str: ...
    def original_restart_policies(self) -> str: ...
    def observed_restart_policies(self) -> str: ...
    def writers(self) -> str:
        """Writers, old network, and source attachers while Redis still runs."""
        ...

    def detached(self) -> str: ...
    def writers_stopped(self) -> str: ...


class CleanStopCollector(Protocol):
    def clean_stop(self) -> str: ...


class VolumeIdentityCollector(Protocol):
    @property
    def verifier_image(self) -> str: ...
    def source_volume(self) -> str: ...
    def empty_target(self) -> str: ...
    def target_volume(self) -> str: ...


class TopologyCapacityCollector(Protocol):
    @property
    def verifier_image(self) -> str: ...
    def source_inventory(self) -> str: ...
    def target_inventory(self) -> str: ...
    def capacity(self) -> str: ...


class QuiescenceObserver(Protocol):
    def quiescence(self, redis_image: str) -> str:
        """With the orchestrator stopped, report a snapshot taken since and what it holds."""
        ...

    def preserve_refusal(self, observation: str, reason: str, interruption: Mapping[str, Any]) -> None:
        """Keep why the authority refused that observation. No step accepts the record."""
        ...


class BundleCollector(Protocol):
    def candidate_bundle(self) -> str: ...


class TargetProcessCollector(Protocol):
    def redis_process(self, container_id: str) -> str: ...


class TargetApplicationCollector(Protocol):
    @property
    def secret_root(self) -> str: ...
    def target_redis_health(self, container_id: str) -> str: ...
    def orchestrator_ready(self) -> str: ...
    def target_application_validation(self, redis_container_id: str) -> str: ...


class IndependentVerifier(Protocol):
    """Read-only judge, separate from the mover. No success flag is shared."""

    @property
    def verifier_image(self) -> str: ...
    def verdict(self) -> str: ...


@dataclass(frozen=True)
class EvidenceProviders:
    deployment: DeploymentObserver
    clean_stop: CleanStopCollector
    volumes: VolumeIdentityCollector
    inventory: TopologyCapacityCollector
    verifier: IndependentVerifier
    bundle: BundleCollector
    process: TargetProcessCollector
    quiescence: QuiescenceObserver
    applications: TargetApplicationCollector | None = None


class MigrationActions(Protocol):
    """Runtime changes. Returning proves nothing; collectors must observe the effect."""

    def verify_environment(self, target: guards.TargetPolicy) -> None:
        """Refuse unless the env file is the approved one. Changes nothing."""
        ...

    def suppress_restarts(self, request: SuppressionRequest) -> None: ...
    def stop_orchestrator(self) -> None: ...
    def stop_agents(self) -> None: ...
    def stop_redis(self) -> None: ...
    def create_target_volume(self, request: TargetCreateRequest) -> None:
        """Create the target through candidate Compose without starting anything."""
        ...

    def start_target_redis(self, request: TargetStartRequest) -> None:
        """Revalidate, then start exactly the named container. Never creates anything."""
        ...

    def create_target_applications(self, request: TargetApplicationStartRequest) -> None: ...
    def start_target_orchestrator(self, request: TargetApplicationStartRequest) -> None: ...
    def start_target_applications(self, request: TargetApplicationStartRequest) -> None: ...

    @property
    def secret_root(self) -> str: ...

    @property
    def expected_app_images(self) -> Mapping[str, tuple[str, str]]: ...


@dataclass(frozen=True)
class SuppressionRequest:
    """What was authorized to be suppressed, taken from the durable lock."""

    migration_id: str
    original_restart_policies: Mapping[str, str]
    container_ids: Mapping[str, str]


@dataclass(frozen=True)
class TargetCreateRequest:
    """The approved candidate identities, taken from the durable lock."""

    candidate_id: str
    manifest_sha256: str
    compose_sha256: str
    redis_image: str
    env_sha256: str
    accepted_defaults: tuple[str, ...]


@dataclass(frozen=True)
class TargetStartRequest(TargetCreateRequest):
    """Those identities and the only container that may be started."""

    container_id: str
    volume_name: str
    volume_created_at: str


@dataclass(frozen=True)
class TargetApplicationStartRequest(TargetCreateRequest):
    """Approved candidate identities plus the running target Redis container."""

    redis_container_id: str


@dataclass(frozen=True)
class CopyRequest:
    """What the mover may copy, taken from the durable lock."""

    migration_id: str
    source_volume: str
    target_volume: str
    target_volume_created_at: str
    mover_image: str


class MoverRunner(Protocol):
    def run(self, request: CopyRequest) -> int:
        """Make one copy attempt and return the observed mover exit code."""
        ...


def _candidate(record: dict) -> dict[str, Any]:
    target = record["policy"]["target"]
    return {
        "env_sha256": target["env_sha256"],
        "accepted_defaults": tuple(target["accepted_defaults"]),
        "candidate_id": record["candidate_id"],
        "manifest_sha256": record["manifest_sha256"],
        "compose_sha256": target["compose_sha256"],
        "redis_image": target["redis_image"],
    }


# --- Controller --------------------------------------------------------------


class MigrationController:
    """One migration attempt in one process.

    :meth:`run_copy` ends at ``REDIS_COPY_COMPLETE`` with the session still
    held, because a closed session can never be reopened.
    """

    def __init__(
        self,
        *,
        authority_dir: str,
        clock: Callable[[], datetime],
        evidence: EvidenceProviders,
        actions: MigrationActions,
        mover: MoverRunner,
    ) -> None:
        self._store = controller_store(authority_dir)
        self._clock = clock
        self._evidence = evidence
        self._actions = actions
        self._mover = mover
        self._session: authority.DurableMigrationSession | None = None
        self._attempted = False

    def close(self) -> None:
        if self._session is not None:
            self._session.close()
            self._session = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @contextmanager
    def _interrupt_on_failure(self) -> Iterator[None]:
        """For failures after this process created the lock, including between steps."""
        try:
            yield
        except BaseException as failure:
            self.close()
            try:
                authority.recover_after_interruption(self._store, clock=self._clock)
            except Exception:  # noqa: BLE001 - must not mask the original failure
                failure.add_note("the interruption could not be recorded; human review is required")
            raise

    def run_copy(
        self,
        *,
        migration_authorization: authority.AuthorizationReference,
        restart_authorization: authority.AuthorizationReference,
    ) -> None:
        """Quiesce the source, copy once, and record the independently verified result."""
        if self._attempted:
            raise MigrationGuardError("this controller already made its one attempt")
        self._attempted = True
        observe = self._evidence.deployment
        volumes = self._evidence.volumes
        inventory = self._evidence.inventory

        # Outside the handler: a refusal here must not touch a lock that another run owns.
        session = authority.DurableMigrationSession.begin(
            self._store,
            clock=self._clock,
            authorization=migration_authorization,
            candidate_bundle=self._evidence.bundle.candidate_bundle(),
            maintenance=observe.maintenance(),
            target_absence=observe.target_absence(),
            capacity=inventory.capacity(),
            verify_environment=self._actions.verify_environment,
        )
        self._session = session

        with self._interrupt_on_failure():
            session.authorize_restart_suppression(
                authorization=restart_authorization,
                original_restart_policies=observe.original_restart_policies(),
            )
            record = self._lock()
            self._verify_verifier_images(record["policy"]["target"]["verifier_image"])
            self._actions.suppress_restarts(
                SuppressionRequest(
                    record["migration_id"], record["original_restart_policies"], record["original_container_ids"]
                )
            )
            session.revalidate_maintenance(maintenance=observe.maintenance())
            self._actions.stop_orchestrator()
            # Refuses, leaving the agents running, unless no task is executing.
            self._require_quiescence(session, record["policy"]["target"]["redis_image"])
            self._actions.stop_agents()
            session.accept_stopped_writers(
                restart_policies=observe.observed_restart_policies(),
                writers=observe.writers(),
            )
            self._actions.stop_redis()
            session.accept_quiesced_source(
                clean_stop=self._evidence.clean_stop.clean_stop(),
                detached=observe.detached(),
                source_volume=volumes.source_volume(),
                inventory=inventory.source_inventory(),
                capacity=inventory.capacity(),
            )
            self._actions.create_target_volume(TargetCreateRequest(**_candidate(self._lock())))
            session.record_target_created(empty_target=volumes.empty_target())

            request = self._copy_request()
            session.record_copy_started()  # durable before the mover can write anything
            exit_code = self._mover.run(request)
            if type(exit_code) is not int or exit_code != 0:
                raise MigrationGuardError("mover did not report exit code 0; human review is required")

            session.record_copy_verified(
                verdict=self._evidence.verifier.verdict(),
                source_inventory=inventory.source_inventory(),
                detached=observe.detached(),
            )

    def _require_quiescence(self, session: authority.DurableMigrationSession, redis_image: str) -> None:
        observation = self._evidence.quiescence.quiescence(redis_image)
        try:
            session.accept_quiescence(quiescence=observation)
        except MigrationGuardError as refusal:
            # The authority has already recorded the interruption; keep the reason with it.
            try:
                lock = self._lock()
                interruption = {key: lock[key] for key in ("state", "interrupted_from", "revision", "updated_at")}
                self._evidence.quiescence.preserve_refusal(observation, str(refusal), interruption)
            except Exception:  # noqa: BLE001 - must not mask the refusal
                refusal.add_note("the refusal reason could not be recorded; human review is required")
            raise

    def start_target(self) -> None:
        """Run the empty-volume guard, record the write assumption, then start Redis.

        Single use: it requires ``REDIS_COPY_COMPLETE``, so a second call on the
        live session fails and records ``INTERRUPTED_HUMAN_REVIEW_REQUIRED``.
        ``TARGET_REDIS_WRITE_ASSUMED`` is durable before the start is requested,
        so a failed start still leaves lossless rollback unpresumed. A return
        means the running redis-server was durably recorded under the redis
        account; it makes no claim about Redis health. A failure after the start
        leaves Redis running for human review.
        """
        session = self._session
        if session is None:
            raise MigrationGuardError("no live migration session; human review is required")
        with self._interrupt_on_failure():
            session.assume_target_write(
                maintenance=self._evidence.deployment.maintenance(),
                writers_stopped=self._evidence.deployment.writers_stopped(),
                detached=self._evidence.deployment.detached(),
                capacity=self._evidence.inventory.capacity(),
                # Collected last, so that they are the newest observations at the start.
                target_inventory=self._evidence.inventory.target_inventory(),
                target_volume=self._evidence.volumes.target_volume(),
            )
            record = self._lock()
            target = record["target"]
            self._actions.start_target_redis(
                TargetStartRequest(
                    **_candidate(record),
                    container_id=target["container_id"],
                    volume_name=target["volume_name"],
                    volume_created_at=target["volume_created_at"],
                )
            )
            session.record_target_process(redis_process=self._evidence.process.redis_process(target["container_id"]))

    def start_applications(self) -> None:
        """Assume target app write, start orchestrator then agents, and validate locally."""
        session = self._session
        applications = self._evidence.applications
        if session is None:
            raise MigrationGuardError("no live migration session; human review is required")
        if applications is None:
            raise MigrationGuardError("no target application collector configured")
        with self._interrupt_on_failure():
            if self._actions.secret_root != applications.secret_root:
                raise MigrationGuardError("collector and runtime secret roots differ")
            expected_images = self._actions.expected_app_images
            record = self._lock()
            target = record["target"]
            session.assume_application_write(
                maintenance=self._evidence.deployment.maintenance(),
                writers_stopped=self._evidence.deployment.writers_stopped(),
                redis_health=applications.target_redis_health(target["container_id"]),
                target_inventory=self._evidence.inventory.target_inventory(),
            )
            app_request = TargetApplicationStartRequest(**_candidate(record), redis_container_id=target["container_id"])
            self._actions.create_target_applications(app_request)
            self._actions.start_target_orchestrator(app_request)
            session.record_orchestrator_ready(readiness=applications.orchestrator_ready())
            self._actions.start_target_applications(app_request)
            session.record_target_applications(
                validation=applications.target_application_validation(target["container_id"]),
                redis_health=applications.target_redis_health(target["container_id"]),
                target_inventory=self._evidence.inventory.target_inventory(),
                secret_root=applications.secret_root,
                expected_images=expected_images,
            )

    def _lock(self) -> dict:
        record = authority.read_migration_lock(self._store)
        if record is None:
            raise MigrationGuardError("migration lock disappeared")
        return record

    def _verify_verifier_images(self, approved_verifier_image: str) -> None:
        for provider in (self._evidence.verifier, self._evidence.inventory, self._evidence.volumes):
            try:
                image = provider.verifier_image
            except AttributeError as exc:
                raise MigrationGuardError("verifier image is missing") from exc
            if image != approved_verifier_image:
                raise MigrationGuardError("verifier image does not match the approved policy")

    def _copy_request(self) -> CopyRequest:
        record = self._lock()
        if record["target"] is None:
            raise MigrationGuardError("migration lock has no recorded target")
        return CopyRequest(
            migration_id=record["migration_id"],
            source_volume=record["source"]["volume_name"],
            target_volume=record["target"]["volume_name"],
            target_volume_created_at=record["target"]["volume_created_at"],
            mover_image=record["policy"]["target"]["mover_image"],
        )


# --- Human-governed recovery -------------------------------------------------


class RecoveryObserver(Protocol):
    def recovery_state(self) -> str: ...


class SourceInventoryCollector(Protocol):
    def source_inventory(self) -> str: ...


class RestorationActions(Protocol):
    def restore_restart_policies(self, plan: authority.RestorationPlan) -> None: ...


class RollbackActions(Protocol):
    def stop_target_containers(self, plan: authority.TargetShutdownPlan) -> None: ...
    def remove_target_resources(self, plan: authority.TargetRemovalPlan) -> None: ...
    def start_old_stack(self, plan: authority.OldStackRestartPlan) -> None: ...


class RecoveryController:
    """One recovery session: reopen, reconcile, and human-authorized recovery actions."""

    def __init__(
        self,
        *,
        authority_dir: str,
        clock: Callable[[], datetime],
        observer: RecoveryObserver,
        inventory: SourceInventoryCollector,
        actions: RestorationActions,
        rollback_actions: RollbackActions | None = None,
    ) -> None:
        self._store = controller_store(authority_dir)
        self._clock = clock
        self._observer = observer
        self._inventory = inventory
        self._actions = actions
        self._rollback_actions = rollback_actions
        self._session: authority.RecoverySession | None = None
        self._attempted = False

    def close(self) -> None:
        if self._session is not None:
            self._session.close()
            self._session = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @contextmanager
    def _recorded(self, stage: str) -> Iterator[authority.RecoverySession]:
        """Collection and runtime failures are recorded, and end the session."""
        session = self._session
        if session is None:
            raise MigrationGuardError("no live recovery session; human review is required")
        try:
            yield session
        except BaseException as failure:
            if self._session is not None:
                session.refuse(stage, failure)  # does nothing if the authority already ended it
                self._session = None
            raise

    def reopen(self, authorization: authority.AuthorizationReference) -> None:
        if self._attempted:
            raise MigrationGuardError("this controller already made its one attempt")
        self._attempted = True
        self._session = authority.RecoverySession.reopen(
            self._store, clock=self._clock, authorization=authorization
        )

    def reconcile(self) -> guards.RecoveryFinding:
        with self._recorded("reconcile") as session:
            record = authority.read_migration_lock(self._store)
            observation = self._observer.recovery_state()
            # Without a recorded baseline there is nothing to compare a fresh inventory with.
            baseline = record is not None and record["source_digest"] is not None
            inventory = self._inventory.source_inventory() if baseline else None
            return session.reconcile(observation=observation, source_inventory=inventory)

    def restore_restart_policies(self, authorization: authority.AuthorizationReference) -> None:
        with self._recorded("restore") as session:
            plan = session.authorize_restart_restoration(
                authorization=authorization, observation=self._observer.recovery_state()
            )
            self._actions.restore_restart_policies(plan)
            session.record_restoration(observation=self._observer.recovery_state())

    def _require_rollback_actions(self) -> RollbackActions:
        if self._rollback_actions is None:
            raise MigrationGuardError("no rollback actions configured")
        return self._rollback_actions

    def stop_target(self, authorization: authority.AuthorizationReference) -> None:
        with self._recorded("target-shutdown") as session:
            actions = self._require_rollback_actions()
            plan = session.authorize_target_shutdown(
                authorization=authorization, observation=self._observer.recovery_state()
            )
            actions.stop_target_containers(plan)
            session.record_target_shutdown(observation=self._observer.recovery_state())

    def remove_target(self, authorization: authority.AuthorizationReference) -> None:
        with self._recorded("target-removal") as session:
            actions = self._require_rollback_actions()
            plan = session.authorize_target_removal(
                authorization=authorization,
                observation=self._observer.recovery_state(),
                source_inventory=self._inventory.source_inventory(),
            )
            actions.remove_target_resources(plan)
            session.record_target_removal(observation=self._observer.recovery_state())

    def restart_old_stack(self, authorization: authority.AuthorizationReference) -> None:
        with self._recorded("old-stack-restart") as session:
            actions = self._require_rollback_actions()
            record = authority.read_migration_lock(self._store)
            baseline = record is not None and record["source_digest"] is not None
            inventory = self._inventory.source_inventory() if baseline else None
            plan = session.authorize_old_stack_restart(
                authorization=authorization,
                observation=self._observer.recovery_state(),
                source_inventory=inventory,
            )
            actions.start_old_stack(plan)
            session.record_old_stack_restart(observation=self._observer.recovery_state())
