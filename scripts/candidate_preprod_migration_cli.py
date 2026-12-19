"""ADR-0016 Increment 5 M2B-P2d: minimal human-governed operator CLI.

Thin, closed-command wrapper over existing accepted migration and recovery
tooling. No arbitrary Docker or shell passthrough, no defaults for paths or
identities, no secrets or nonces in argv/logs/output, no automatic multi-stage
migration, and no automatic recovery chaining.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from typing import Any

from scripts import candidate_preprod_migration_admin as admin
from scripts import candidate_preprod_migration_authority as authority
from scripts import candidate_preprod_migration_collectors as collectors
from scripts import candidate_preprod_migration_controller as controller
from scripts import candidate_preprod_migration_docker as docker_boundary
from scripts import candidate_preprod_migration_guards as guards
from scripts import candidate_preprod_migration_maintenance as maintenance
from scripts import candidate_preprod_migration_mover as mover
from scripts import candidate_preprod_migration_source as source
from scripts import candidate_preprod_migration_target as target
from scripts import tiny_agent_lab_preprod_recovery_helper as helper
from scripts.candidate_preprod_migration_guards import MigrationGuardError

_CONFIG_KEYS = frozenset(
    {
        "docker_binary",
        "docker_config_dir",
        "docker_context",
        "migration_id",
        "old_project",
        "old_network",
        "source_volume",
        "snapshot_name",
        "verifier_image",
        "bundle_dir",
        "env_file",
        "env_uid",
        "env_gid",
        "secret_root",
    }
)
_AUTH_REF_KEYS = frozenset({"authorization_id", "nonce"})
_STOP_AFTER_CHOICES = ("copy", "target-redis", "target-apps")
_RECOVERY_ACTION_CHOICES = ("stop-target", "remove-target", "restore-restarts", "restart-old-stack")


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _read_trusted_json(path: str, *, what: str) -> dict[str, Any]:
    try:
        _, parts = helper._lexical_abs_parts(path, what)
        parent = "/" + "/".join(parts[:-1])
        dir_fd = helper._open_trusted_dir_fd(
            parent,
            what=f"{what} directory",
            trusted_uid=controller.TRUSTED_UID,
            trusted_gid=controller.TRUSTED_GID,
            accepted_ancestor_uids=controller.ACCEPTED_ANCESTOR_UIDS,
            exact_mode=None,
        )
        try:
            raw = helper._read_trusted_file_fd(
                dir_fd,
                parts[-1],
                what=what,
                trusted_uid=controller.TRUSTED_UID,
                trusted_gid=controller.TRUSTED_GID,
                exact_mode=0o600,
                max_bytes=authority.MAX_RECORD_BYTES,
            )
        finally:
            os.close(dir_fd)
        loaded = helper._json_loads_strict(raw.decode("utf-8"), what)
    except (helper.HelperError, OSError, ValueError, IndexError) as exc:
        raise MigrationGuardError(f"{what} is missing, untrusted, or malformed") from exc
    if not isinstance(loaded, dict):
        raise MigrationGuardError(f"{what} must be a JSON object")
    return loaded


def _write_trusted_json(path: str, document: dict[str, Any], *, what: str) -> None:
    try:
        _, parts = helper._lexical_abs_parts(path, what)
        parent = "/" + "/".join(parts[:-1])
        dir_fd = helper._open_trusted_dir_fd(
            parent,
            what=f"{what} directory",
            trusted_uid=controller.TRUSTED_UID,
            trusted_gid=controller.TRUSTED_GID,
            accepted_ancestor_uids=controller.ACCEPTED_ANCESTOR_UIDS,
            exact_mode=None,
        )
        try:
            helper._atomic_write_trusted_json(
                dir_fd,
                parts[-1],
                document,
                what=what,
                trusted_uid=controller.TRUSTED_UID,
                trusted_gid=controller.TRUSTED_GID,
                allow_replace=False,
            )
        finally:
            os.close(dir_fd)
    except (helper.HelperError, OSError, ValueError, IndexError) as exc:
        raise MigrationGuardError(f"{what} could not be written durably") from exc


def _load_auth_ref(path: str, *, what: str) -> authority.AuthorizationReference:
    doc = guards._closed(_read_trusted_json(path, what=what), _AUTH_REF_KEYS, what)
    ident, nonce = doc["authorization_id"], doc["nonce"]
    if not (isinstance(ident, str) and ident and isinstance(nonce, str) and nonce):
        raise MigrationGuardError(f"{what} is missing authorization_id or nonce")
    return authority.AuthorizationReference(authorization_id=ident, nonce=nonce)


def _load_config(path: str) -> dict[str, Any]:
    doc = dict(guards._closed(_read_trusted_json(path, what="migration config"), _CONFIG_KEYS, "migration config"))
    for key in _CONFIG_KEYS - {"env_uid", "env_gid"}:
        if not isinstance(doc[key], str) or not doc[key]:
            raise MigrationGuardError(f"migration config {key} must be a non-empty string")
    for key in ("docker_binary", "docker_config_dir", "bundle_dir", "env_file", "secret_root"):
        p = PurePosixPath(doc[key])
        if not p.is_absolute() or str(p) != doc[key]:
            raise MigrationGuardError(f"migration config {key} must be a normalized absolute path")
    for key in ("env_uid", "env_gid"):
        if type(doc[key]) is not int or doc[key] < 0:
            raise MigrationGuardError(f"migration config {key} must be a non-negative integer")
    collectors.MigrationScope(
        migration_id=doc["migration_id"],
        old_project=doc["old_project"],
        old_network=doc["old_network"],
        source_volume=doc["source_volume"],
        snapshot_name=doc["snapshot_name"],
        verifier_image=doc["verifier_image"],
    )
    return doc


def _sanitized_lock_status(record: Mapping[str, Any] | None) -> dict[str, Any]:
    if record is None:
        return {"present": False}
    return {
        "present": True,
        "migration_id": record["migration_id"],
        "candidate_id": record["candidate_id"],
        "state": record["state"],
        "revision": record["revision"],
        "interrupted_from": record["interrupted_from"],
        "updated_at": record["updated_at"],
    }


def _build_docker_and_scope(cfg: Mapping[str, Any]) -> tuple[docker_boundary.IsolatedDocker, collectors.MigrationScope]:
    docker = docker_boundary.IsolatedDocker(
        binary=cfg["docker_binary"],
        config_dir=cfg["docker_config_dir"],
        context=cfg["docker_context"],
    )
    scope = collectors.MigrationScope(
        migration_id=cfg["migration_id"],
        old_project=cfg["old_project"],
        old_network=cfg["old_network"],
        source_volume=cfg["source_volume"],
        snapshot_name=cfg["snapshot_name"],
        verifier_image=cfg["verifier_image"],
    )
    return docker, scope


class _CompositeMigrationActions:
    """Composes accepted OldStackRuntime, CleanStopCapture, and ComposeTargetRuntime."""

    def __init__(
        self,
        old: source.OldStackRuntime,
        capture: collectors.CleanStopCapture,
        runtime: target.ComposeTargetRuntime,
    ) -> None:
        self.suppress_restarts = old.suppress_restarts
        self.stop_orchestrator = old.stop_orchestrator
        self.stop_agents = old.stop_agents
        self.stop_redis = capture.stop_redis
        self.verify_environment = runtime.verify_environment
        self.create_target_volume = runtime.create_target_volume
        self.start_target_redis = runtime.start_target_redis
        self.create_target_applications = runtime.create_target_applications
        self.start_target_orchestrator = runtime.start_target_orchestrator
        self.start_target_applications = runtime.start_target_applications
        self._runtime = runtime

    @property
    def secret_root(self) -> str:
        return self._runtime.secret_root

    @property
    def expected_app_images(self) -> dict[str, tuple[str, str]]:
        return self._runtime.expected_app_images


class _CompositeRollbackActions:
    def __init__(self, old: source.OldStackRuntime, runtime: target.ComposeTargetRuntime) -> None:
        self.restore_restart_policies = old.restore_restart_policies
        self.stop_target_containers = runtime.stop_target_containers
        self.remove_target_resources = runtime.remove_target_resources
        self.start_old_stack = old.start_old_stack


def _maintenance_reader(
    store: authority.MigrationStore,
    migration_id: str,
    initial_names: Sequence[str],
) -> Callable[[], str]:
    pending = list(initial_names)

    def next_maintenance() -> str:
        if pending:
            return authority._name(pending.pop(0), "maintenance evidence name")
        lock = authority.read_migration_lock(store)
        prompt: dict[str, Any] = {
            "awaiting": "maintenance",
            "migration_id": migration_id,
        }
        if lock is not None:
            prompt["not_before"] = lock["updated_at"]
        print(json.dumps(prompt, sort_keys=True), file=sys.stderr, flush=True)
        name = sys.stdin.readline().strip()
        if not name:
            raise MigrationGuardError("no maintenance evidence provided for this step")
        return authority._name(name, "maintenance evidence name")

    return next_maintenance


def _build_migration_controller(
    authority_dir: str,
    cfg: Mapping[str, Any],
    maintenance_names: Sequence[str],
    clock: Callable[[], datetime],
) -> controller.MigrationController:
    store = controller.controller_store(authority_dir)
    docker, scope = _build_docker_and_scope(cfg)
    sink = collectors.EvidenceSink(store, scope.migration_id, clock)
    next_maintenance = _maintenance_reader(store, scope.migration_id, maintenance_names)

    capture = collectors.CleanStopCapture(docker, scope, sink)
    runtime = target.ComposeTargetRuntime(
        docker,
        bundle_dir=cfg["bundle_dir"],
        env_file=cfg["env_file"],
        env_uid=cfg["env_uid"],
        env_gid=cfg["env_gid"],
        secret_root=cfg["secret_root"],
    )
    providers = controller.EvidenceProviders(
        deployment=collectors.DockerDeploymentObserver(docker, scope, sink, next_maintenance),
        clean_stop=capture,
        volumes=collectors.DockerVolumeCollector(docker, scope, sink),
        inventory=collectors.DockerInventoryCollector(docker, scope, sink),
        verifier=collectors.VolumeVerifier(
            docker,
            scope,
            sink,
            guards.TopologyPolicy(snapshot_name=scope.snapshot_name, expected_node_count=6),
        ),
        bundle=collectors.BundleCollector(docker, scope, sink, cfg["bundle_dir"]),
        process=collectors.TargetProcessCollector(docker, scope, sink),
        quiescence=collectors.QuiescenceCollector(docker, scope, sink),
        applications=collectors.TargetApplicationCollector(
            docker, scope, sink, secret_root=cfg["secret_root"]
        ),
    )
    actions = _CompositeMigrationActions(source.OldStackRuntime(docker, scope, sink), capture, runtime)
    return controller.MigrationController(
        authority_dir=authority_dir,
        clock=clock,
        evidence=providers,
        actions=actions,
        mover=mover.StrategyAMover(docker, scope),
    )


def _build_recovery_controller(
    authority_dir: str,
    cfg: Mapping[str, Any],
    clock: Callable[[], datetime],
) -> controller.RecoveryController:
    store = controller.controller_store(authority_dir)
    docker, scope = _build_docker_and_scope(cfg)
    sink = collectors.EvidenceSink(store, scope.migration_id, clock)
    runtime = target.ComposeTargetRuntime(
        docker,
        bundle_dir=cfg["bundle_dir"],
        env_file=cfg["env_file"],
        env_uid=cfg["env_uid"],
        env_gid=cfg["env_gid"],
        secret_root=cfg["secret_root"],
    )
    composite = _CompositeRollbackActions(source.OldStackRuntime(docker, scope, sink), runtime)
    return controller.RecoveryController(
        authority_dir=authority_dir,
        clock=clock,
        observer=collectors.RecoveryCollector(docker, scope, sink),
        inventory=collectors.DockerInventoryCollector(docker, scope, sink),
        actions=composite,
        rollback_actions=composite,
    )


def _cmd_init_state_root(args: argparse.Namespace, _clock: Callable[[], datetime]) -> dict[str, Any]:
    store = authority.MigrationStore(
        args.authority_dir,
        controller.TRUSTED_UID,
        controller.TRUSTED_GID,
        controller.ACCEPTED_ANCESTOR_UIDS,
    )
    admin.initialize_state_root(store)
    return {"initialized": True, "authority_dir": args.authority_dir}


def _cmd_issue_auth(args: argparse.Namespace, _clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    req = _read_trusted_json(args.request_file, what="authorization request")
    action = authority.MutationAction(args.action)
    if req.get("action") != action.value:
        raise MigrationGuardError("authorization request action does not match --action")
    required = {
        "authorization_id",
        "action",
        "migration_id",
        "candidate_id",
        "manifest_sha256",
        "holder",
        "issued_at",
        "expires_at",
        "source",
        "policy",
    }
    if action.value in authority.REVISION_BOUND_ACTIONS:
        required.add("lock_revision")
    is_bind = action == authority.MutationAction.BIND_EXTERNAL_RESTORATION_COLLECTOR
    if is_bind and not args.collector_sha256:
        raise MigrationGuardError("--collector-sha256 is required for bind-external-restoration-collector")
    if not is_bind and args.collector_sha256 is not None:
        raise MigrationGuardError("--collector-sha256 is only allowed for bind-external-restoration-collector")
    if is_bind and "collector_sha256" in req:
        required.add("collector_sha256")
    doc = guards._closed(req, required, "authorization request")
    if doc["action"] != action.value:
        raise MigrationGuardError("authorization request action does not match --action")
    if is_bind and "collector_sha256" in doc and doc["collector_sha256"] != args.collector_sha256:
        raise MigrationGuardError("authorization request collector_sha256 does not match --collector-sha256")
    ref = admin.issue_authorization(
        store,
        authorization_id=doc["authorization_id"],
        action=action,
        migration_id=doc["migration_id"],
        candidate_id=doc["candidate_id"],
        manifest_sha256=doc["manifest_sha256"],
        holder=doc["holder"],
        issued_at=doc["issued_at"],
        expires_at=doc["expires_at"],
        source=doc["source"],
        policy=doc["policy"],
        lock_revision=doc.get("lock_revision"),
        collector_sha256=args.collector_sha256 if is_bind else None,
    )
    _write_trusted_json(
        args.reference_out,
        {"authorization_id": ref.authorization_id, "nonce": ref.nonce},
        what="authorization reference output",
    )
    return {
        "issued": True,
        "authorization_id": ref.authorization_id,
        "action": action.value,
        "reference_out": args.reference_out,
    }


def _cmd_record_maintenance(args: argparse.Namespace, clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    name = maintenance.record_maintenance_evidence(
        store,
        migration_id=args.migration_id,
        observed_at=args.observed_at,
        maintenance_state=args.state,
        external_denial_verified=args.external_denial_verified == "true",
        clock=clock,
        max_age_seconds=args.max_age_seconds,
    )
    return {"evidence_name": name, "kind": "maintenance"}


def external_restoration_collector_sha256() -> str:
    """Approved implementation digest for ``evidence.collectors.external-restoration``."""
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def record_external_restoration_evidence(
    store: authority.MigrationStore,
    *,
    migration_id: str,
    observed_at: str,
    maintenance_state: str,
    external_health_ok: bool,
    task_submission_ok: bool,
    routing_verified: bool,
    clock: Callable[[], datetime],
    max_age_seconds: int = maintenance.MAX_MAINTENANCE_AGE_SECONDS,
) -> str:
    """Validate and write one ``external-restoration`` envelope via ``store``."""
    authority._name(migration_id, "migration id")
    if type(max_age_seconds) is not int or not (1 <= max_age_seconds <= maintenance.MAX_MAINTENANCE_AGE_SECONDS):
        raise MigrationGuardError("external restoration max age must be 1..300 seconds")
    observed = guards._time(observed_at, "external-restoration observed_at")
    now = authority._read_clock(clock)
    if observed > now:
        raise MigrationGuardError("external restoration evidence is from the future")
    if now - observed > timedelta(seconds=max_age_seconds):
        raise MigrationGuardError("external restoration evidence is stale")
    payload = {
        "maintenance_state": maintenance_state,
        "external_health_ok": external_health_ok,
        "task_submission_ok": task_submission_ok,
        "routing_verified": routing_verified,
    }
    guards.validate_external_restoration(payload)
    name = f"external-restoration-{secrets.token_hex(8)}"
    store.write(
        "evidence",
        f"{name}.json",
        {
            "schema_version": authority.SCHEMA_VERSION,
            "kind": "external-restoration",
            "migration_id": migration_id,
            "collector_sha256": external_restoration_collector_sha256(),
            "observed_at": observed_at,
            "payload": payload,
        },
    )
    return name


def _cmd_record_external_restoration(args: argparse.Namespace, clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    name = record_external_restoration_evidence(
        store,
        migration_id=args.migration_id,
        observed_at=args.observed_at,
        maintenance_state=args.maintenance_state,
        external_health_ok=args.external_health_ok == "true",
        task_submission_ok=args.task_submission_ok == "true",
        routing_verified=args.routing_verified == "true",
        clock=clock,
        max_age_seconds=args.max_age_seconds,
    )
    return {"evidence_name": name, "kind": "external-restoration"}


def _cmd_restore_ingress(args: argparse.Namespace, clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    auth_ref = _load_auth_ref(args.ingress_auth_file, what="ingress restoration authorization")
    record = authority.verify_external_restoration(
        store,
        clock=clock,
        authorization=auth_ref,
        external_restoration=args.external_restoration_name,
    )
    return _sanitized_lock_status(record)


def _cmd_bind_ingress_collector(args: argparse.Namespace, clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    auth_ref = _load_auth_ref(args.auth_file, what="collector binding authorization")
    record = authority.bind_external_restoration_collector(
        store,
        clock=clock,
        authorization=auth_ref,
        collector_sha256=external_restoration_collector_sha256(),
    )
    return _sanitized_lock_status(record)


def _cmd_status(args: argparse.Namespace, _clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    return _sanitized_lock_status(authority.read_migration_lock(store))


def _cmd_record_interruption(args: argparse.Namespace, clock: Callable[[], datetime]) -> dict[str, Any]:
    store = controller.controller_store(args.authority_dir)
    record = authority.recover_after_interruption(store, clock=clock)
    return _sanitized_lock_status(record)


def _cmd_migrate(
    args: argparse.Namespace,
    clock: Callable[[], datetime],
    *,
    build_controller: Callable[
        [str, Mapping[str, Any], Sequence[str], Callable[[], datetime]], controller.MigrationController
    ] = _build_migration_controller,
) -> dict[str, Any]:
    cfg = _load_config(args.config_file)
    mig_auth = _load_auth_ref(args.migration_auth_file, what="migration authorization")
    rst_auth = _load_auth_ref(args.restart_auth_file, what="restart authorization")
    with build_controller(args.authority_dir, cfg, args.maintenance_names, clock) as run:
        run.run_copy(migration_authorization=mig_auth, restart_authorization=rst_auth)
        if args.stop_after in ("target-redis", "target-apps"):
            run.start_target()
        if args.stop_after == "target-apps":
            run.start_applications()
    store = controller.controller_store(args.authority_dir)
    return {
        "stopped_after": args.stop_after,
        **_sanitized_lock_status(authority.read_migration_lock(store)),
    }


def _cmd_recover_reconcile(
    args: argparse.Namespace,
    clock: Callable[[], datetime],
    *,
    build_recovery: Callable[
        [str, Mapping[str, Any], Callable[[], datetime]], controller.RecoveryController
    ] = _build_recovery_controller,
) -> dict[str, Any]:
    cfg = _load_config(args.config_file)
    reopen_auth = _load_auth_ref(args.reopen_auth_file, what="recovery session authorization")
    with build_recovery(args.authority_dir, cfg, clock) as rec:
        rec.reopen(reopen_auth)
        finding = rec.reconcile()
    return {
        "rollback_class": finding.rollback_class,
        "eligible_for_review": finding.eligible_for_review,
        "refusals": list(finding.refusals),
    }


def _cmd_recover_action(
    args: argparse.Namespace,
    clock: Callable[[], datetime],
    *,
    build_recovery: Callable[
        [str, Mapping[str, Any], Callable[[], datetime]], controller.RecoveryController
    ] = _build_recovery_controller,
) -> dict[str, Any]:
    cfg = _load_config(args.config_file)
    reopen_auth = _load_auth_ref(args.reopen_auth_file, what="recovery session authorization")
    action_auth = _load_auth_ref(args.action_auth_file, what="recovery action authorization")
    store = controller.controller_store(args.authority_dir)
    initial = authority.read_migration_lock(store)
    # Pre-reopen operator confirmation only; authoritative lock-revision binding
    # is enforced inside RecoverySession.
    if initial is None or initial["revision"] != args.expected_revision:
        raise MigrationGuardError("migration lock revision does not match --expected-revision")

    with build_recovery(args.authority_dir, cfg, clock) as rec:
        rec.reopen(reopen_auth)
        finding = rec.reconcile()
        allowed = ("C", "D") if args.action == "remove-target" else ("B", "C", "D")
        if not finding.eligible_for_review or finding.rollback_class not in allowed or finding.refusals:
            raise MigrationGuardError(f"{args.action} is not eligible for rollback class {finding.rollback_class}")
        if args.action == "stop-target":
            rec.stop_target(action_auth)
        elif args.action == "remove-target":
            rec.remove_target(action_auth)
        elif args.action == "restore-restarts":
            rec.restore_restart_policies(action_auth)
        elif args.action == "restart-old-stack":
            rec.restart_old_stack(action_auth)
    return {
        "action": args.action,
        "rollback_class": finding.rollback_class,
        **_sanitized_lock_status(authority.read_migration_lock(store)),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="candidate_preprod_migration_cli")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init-state-root")
    p_init.add_argument("--authority-dir", required=True)

    p_issue = sub.add_parser("issue-auth")
    p_issue.add_argument("--authority-dir", required=True)
    p_issue.add_argument("--action", required=True, choices=[a.value for a in authority.MutationAction])
    p_issue.add_argument("--request-file", required=True)
    p_issue.add_argument("--reference-out", required=True)
    p_issue.add_argument("--collector-sha256", default=None)

    p_maint = sub.add_parser("record-maintenance")
    p_maint.add_argument("--authority-dir", required=True)
    p_maint.add_argument("--migration-id", required=True)
    p_maint.add_argument("--observed-at", required=True)
    p_maint.add_argument("--state", required=True)
    p_maint.add_argument("--external-denial-verified", required=True, choices=("true", "false"))
    p_maint.add_argument("--max-age-seconds", type=int, default=maintenance.MAX_MAINTENANCE_AGE_SECONDS)

    p_status = sub.add_parser("status")
    p_status.add_argument("--authority-dir", required=True)

    p_interrupt = sub.add_parser("record-interruption")
    p_interrupt.add_argument("--authority-dir", required=True)

    p_migrate = sub.add_parser("migrate")
    p_migrate.add_argument("--authority-dir", required=True)
    p_migrate.add_argument("--config-file", required=True)
    p_migrate.add_argument("--migration-auth-file", required=True)
    p_migrate.add_argument("--restart-auth-file", required=True)
    p_migrate.add_argument("--maintenance-names", nargs="*", default=())
    p_migrate.add_argument("--stop-after", required=True, choices=_STOP_AFTER_CHOICES)

    p_reconcile = sub.add_parser("recover-reconcile")
    p_reconcile.add_argument("--authority-dir", required=True)
    p_reconcile.add_argument("--config-file", required=True)
    p_reconcile.add_argument("--reopen-auth-file", required=True)

    p_recover = sub.add_parser("recover-action")
    p_recover.add_argument("--authority-dir", required=True)
    p_recover.add_argument("--config-file", required=True)
    p_recover.add_argument("--reopen-auth-file", required=True)
    p_recover.add_argument("--action", required=True, choices=_RECOVERY_ACTION_CHOICES)
    p_recover.add_argument("--action-auth-file", required=True)
    p_recover.add_argument("--expected-revision", type=int, required=True)

    p_ext = sub.add_parser("record-external-restoration")
    p_ext.add_argument("--authority-dir", required=True)
    p_ext.add_argument("--migration-id", required=True)
    p_ext.add_argument("--observed-at", required=True)
    p_ext.add_argument("--maintenance-state", required=True)
    p_ext.add_argument("--external-health-ok", required=True, choices=("true", "false"))
    p_ext.add_argument("--task-submission-ok", required=True, choices=("true", "false"))
    p_ext.add_argument("--routing-verified", required=True, choices=("true", "false"))
    p_ext.add_argument("--max-age-seconds", type=int, default=maintenance.MAX_MAINTENANCE_AGE_SECONDS)

    p_ingress = sub.add_parser("restore-ingress")
    p_ingress.add_argument("--authority-dir", required=True)
    p_ingress.add_argument("--ingress-auth-file", required=True)
    p_ingress.add_argument("--external-restoration-name", required=True)

    p_bind = sub.add_parser("bind-ingress-collector")
    p_bind.add_argument("--authority-dir", required=True)
    p_bind.add_argument("--auth-file", required=True)

    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    clock: Callable[[], datetime] = _utc_now,
    build_migration: Callable[
        [str, Mapping[str, Any], Sequence[str], Callable[[], datetime]], controller.MigrationController
    ] = _build_migration_controller,
    build_recovery: Callable[
        [str, Mapping[str, Any], Callable[[], datetime]], controller.RecoveryController
    ] = _build_recovery_controller,
) -> int:
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        if args.command == "init-state-root":
            result = _cmd_init_state_root(args, clock)
        elif args.command == "issue-auth":
            result = _cmd_issue_auth(args, clock)
        elif args.command == "record-maintenance":
            result = _cmd_record_maintenance(args, clock)
        elif args.command == "status":
            result = _cmd_status(args, clock)
        elif args.command == "record-interruption":
            result = _cmd_record_interruption(args, clock)
        elif args.command == "migrate":
            result = _cmd_migrate(args, clock, build_controller=build_migration)
        elif args.command == "recover-reconcile":
            result = _cmd_recover_reconcile(args, clock, build_recovery=build_recovery)
        elif args.command == "recover-action":
            result = _cmd_recover_action(args, clock, build_recovery=build_recovery)
        elif args.command == "record-external-restoration":
            result = _cmd_record_external_restoration(args, clock)
        elif args.command == "restore-ingress":
            result = _cmd_restore_ingress(args, clock)
        elif args.command == "bind-ingress-collector":
            result = _cmd_bind_ingress_collector(args, clock)
        else:
            raise MigrationGuardError("unknown command")
    except MigrationGuardError as exc:
        print(json.dumps({"error": str(exc)}, sort_keys=True), file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - fail closed without leaking internals
        print(json.dumps({"error": f"unexpected CLI failure ({type(exc).__name__})"}, sort_keys=True), file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
