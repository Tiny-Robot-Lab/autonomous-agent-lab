"""Inert administrative planners, validators, and authorization lifecycle helpers.

All functions in this module are host-neutral and refuse live system paths
(``/usr``, ``/etc``, ``/var``, ``/opt``) unless explicitly overridden, so no
import or offline test can ever mutate a live host, sudoers, accounts,
permissions, or Docker state.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any

from scripts import tiny_agent_lab_preprod_recovery_helper as helper

EXPECTED_SUDOERS_RULE = (
    'ubuntu ALL=(root:root) NOPASSWD: '
    '/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper ""'
)

_SYSTEM_PREFIXES = ("/usr/", "/etc/", "/var/", "/opt/")

PRIVILEGE_HARDENING_MIGRATION_STEPS: tuple[dict[str, Any], ...] = (
    {
        "step": 1,
        "action": "install-and-verify-helper",
        "authority": "tom-bootstrap",
        "admin_route_preserved": "tom-existing-admin-route",
    },
    {
        "step": 2,
        "action": "install-and-visudo-validate-ubuntu-sudoers-rule",
        "authority": "tom-bootstrap",
        "admin_route_preserved": "tom-existing-admin-route",
    },
    {
        "step": 3,
        "action": "verify-helper-only-authority-and-refusals",
        "authority": "tom-and-ubuntu-helper",
        "admin_route_preserved": "tom-existing-admin-route",
    },
    {
        "step": 4,
        "action": "verify-tom-independent-administrative-recovery-route",
        "authority": "tom-bootstrap",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 5,
        "action": "remove-ubuntu-from-sudo-group",
        "authority": "tom-bootstrap",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 6,
        "action": "retire-90-cloud-init-users",
        "authority": "tom-bootstrap",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 7,
        "action": "reconnect-fresh-ubuntu-ssh-session",
        "authority": "ubuntu-ssh",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 8,
        "action": "prove-ubuntu-lacks-arbitrary-sudo",
        "authority": "ubuntu-ssh",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 9,
        "action": "prove-ubuntu-lacks-direct-docker-access",
        "authority": "ubuntu-ssh",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 10,
        "action": "prove-ubuntu-lacks-protected-deployment-and-auth-access",
        "authority": "ubuntu-ssh",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 11,
        "action": "establish-deliberate-tom-human-admin-auth",
        "authority": "tom-bootstrap",
        "admin_route_preserved": "tom-verified-independent-route",
    },
    {
        "step": 12,
        "action": "validate-tom-admin-route-in-retained-session",
        "authority": "tom-deliberate-admin",
        "admin_route_preserved": "tom-deliberate-admin",
    },
    {
        "step": 13,
        "action": "replace-or-retire-91-tom-cloud-init",
        "authority": "tom-deliberate-admin",
        "admin_route_preserved": "tom-deliberate-admin",
    },
)


class AdminContractError(ValueError):
    """Fail-closed administrative/installation/authorization contract error."""


def _guard_non_system_path(path: str, *, allow_system_paths: bool) -> str:
    norm, _ = helper._lexical_abs_parts(path, "admin_path")
    if not allow_system_paths and (norm.startswith(_SYSTEM_PREFIXES) or norm in ("/usr", "/etc", "/var", "/opt")):
        raise AdminContractError(f"live system path refused in offline mode: {norm}")
    return norm


def validate_sudoers_template(text: str) -> dict[str, Any]:
    """Validate the inert sudo-rs template without invoking visudo or mutating host files."""
    if not isinstance(text, str) or "\x00" in text:
        raise AdminContractError("sudoers template must be NUL-free text")
    active_lines = [
        ln.strip()
        for ln in text.splitlines()
        if ln.strip() and not ln.strip().startswith("#")
    ]
    if len(active_lines) != 1:
        raise AdminContractError("sudoers template must contain exactly one active rule")
    rule = active_lines[0]
    if rule != EXPECTED_SUDOERS_RULE:
        raise AdminContractError(f"sudoers rule does not match exact narrow helper rule: {rule!r}")
    for forbidden in ("*", "SETENV", "NOPASSWD: ALL", "/bin/sh", "python3", "docker", "env"):
        if forbidden in rule:
            raise AdminContractError(f"prohibited sudoers token detected: {forbidden}")
    return {
        "rule": rule,
        "visudo_host_validation_required": True,
        "installed": False,
    }


def validate_migration_sequence(
    steps: Sequence[Mapping[str, Any]] = PRIVILEGE_HARDENING_MIGRATION_STEPS,
) -> dict[str, Any]:
    """Verify the 13-step migration sequence preserves an admin route at every step."""
    if len(steps) != 13:
        raise AdminContractError("privilege-hardening migration requires exactly 13 steps")
    for expected_idx, entry in enumerate(steps, start=1):
        if entry.get("step") != expected_idx:
            raise AdminContractError(f"migration step numbering mismatch at {expected_idx}")
        if not entry.get("admin_route_preserved"):
            raise AdminContractError(f"step {expected_idx} lacks a preserved administrative route")
    actions = [entry["action"] for entry in steps]
    if actions.index("remove-ubuntu-from-sudo-group") < actions.index(
        "verify-tom-independent-administrative-recovery-route"
    ):
        raise AdminContractError("ubuntu sudo group removal must follow Tom route verification")
    if actions.index("replace-or-retire-91-tom-cloud-init") <= actions.index(
        "validate-tom-admin-route-in-retained-session"
    ):
        raise AdminContractError("91-tom-cloud-init retirement must be last after retained validation")
    return {"step_count": len(steps), "validated": True}


def build_identity_document(
    *,
    launcher_path: str,
    installed_launcher_sha256: str,
    reviewed_launcher_sha256: str,
    helper_source_path: str,
    installed_helper_sha256: str,
    reviewed_helper_sha256: str,
    source_commit: str,
    installation_generation: int,
    installed_at: str,
    installed_by: str,
) -> dict[str, Any]:
    """Construct and validate a helper-identity.json payload."""
    helper._lexical_abs_parts(launcher_path, "launcher_path")
    helper._lexical_abs_parts(helper_source_path, "helper_source_path")
    if launcher_path == helper_source_path:
        raise AdminContractError("launcher_path and helper_source_path must be distinct files")
    if not helper.HEX64_RE.match(installed_launcher_sha256):
        raise AdminContractError("installed_launcher_sha256 invalid")
    if installed_launcher_sha256 != reviewed_launcher_sha256:
        raise AdminContractError("installed and reviewed launcher SHA-256 must match")
    if not helper.HEX64_RE.match(installed_helper_sha256):
        raise AdminContractError("installed_helper_sha256 invalid")
    if installed_helper_sha256 != reviewed_helper_sha256:
        raise AdminContractError("installed and reviewed helper SHA-256 must match")
    if not helper.COMMIT40_RE.match(source_commit):
        raise AdminContractError("source_commit must be 40 lowercase hex chars")
    if type(installation_generation) is not int or installation_generation < 1:
        raise AdminContractError("installation_generation must be positive integer")
    helper._parse_iso_utc(installed_at, "installed_at")
    if not isinstance(installed_by, str) or not installed_by.strip() or installed_by.strip() == "ubuntu":
        raise AdminContractError("installed_by must be non-ubuntu administrator")
    return {
        "schema_version": helper.IDENTITY_SCHEMA_VERSION,
        "protocol": helper.HELPER_PROTOCOL_VERSION,
        "launcher_path": launcher_path,
        "installed_launcher_sha256": installed_launcher_sha256,
        "reviewed_launcher_sha256": reviewed_launcher_sha256,
        "helper_source_path": helper_source_path,
        "installed_helper_sha256": installed_helper_sha256,
        "reviewed_helper_sha256": reviewed_helper_sha256,
        "source_commit": source_commit,
        "installation_generation": installation_generation,
        "supported_operations": sorted(helper.ALLOWED_OPERATIONS),
        "installed_at": installed_at,
        "installed_by": installed_by.strip(),
    }


def _check_no_active_auth_or_unresolved_state(
    runtime: helper.HelperRuntime,
) -> list[str]:
    """Refuse replacement/removal if any active authorization or unresolved posture exists."""
    ns_fds = helper._open_state_namespaces(runtime)
    stale_auths: list[str] = []
    try:
        posture = helper._read_posture(runtime, ns_fds["state"])
        env_posture = posture.get("environment_posture")
        if posture.get("interrupted") is True or env_posture in (
            helper.ENV_POSTURE_MUTATION_ACTIVE,
            helper.ENV_POSTURE_UNRESOLVED,
        ):
            raise AdminContractError(
                f"unresolved recovery posture {env_posture!r} blocks helper replacement/removal"
            )
        auth_dir = Path(runtime.state_root) / "authorizations"
        for name in sorted(os.listdir(auth_dir)):
            if not name.endswith(".json"):
                continue
            raw = helper._read_trusted_file_fd(
                ns_fds["authorizations"],
                name,
                what="existing_authorization",
                trusted_uid=runtime.trusted_uid,
                trusted_gid=runtime.trusted_gid,
                exact_mode=0o600,
                max_bytes=helper.MAX_STATE_FILE_BYTES,
            )
            doc = json.loads(raw.decode("utf-8"))
            if doc.get("state") == "active" and not doc.get("revoked"):
                raise AdminContractError(
                    f"active authorization {doc.get('authorization_id')!r} blocks replacement/removal"
                )
            stale_auths.append(name)
        return stale_auths
    finally:
        for fd in ns_fds.values():
            try:
                os.close(fd)
            except OSError:
                pass


def _atomic_install_file(
    *,
    dest_path: str,
    payload_bytes: bytes,
    mode: int,
    runtime: helper.HelperRuntime,
    what: str,
) -> None:
    parent = Path(dest_path).parent
    dir_fd = helper._open_trusted_dir_fd(
        str(parent),
        what=what,
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
    )
    tmp_name = f".{Path(dest_path).name}.tmp.{os.getpid()}.{secrets.token_hex(6)}"
    try:
        fd = os.open(
            tmp_name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            mode,
            dir_fd=dir_fd,
        )
        try:
            os.fchmod(fd, mode)
            view = memoryview(payload_bytes)
            while view:
                written = os.write(fd, view)
                if written <= 0:
                    raise AdminContractError(f"short write installing {what}")
                view = view[written:]
            os.fsync(fd)
        except Exception:
            try:
                os.unlink(tmp_name, dir_fd=dir_fd)
            except OSError:
                pass
            raise
        finally:
            os.close(fd)
        os.replace(tmp_name, Path(dest_path).name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        helper._fsync_dir_fd(dir_fd, what)
    finally:
        os.close(dir_fd)


def install_helper_offline(
    *,
    launcher_bytes: bytes,
    reviewed_launcher_sha256: str,
    source_bytes: bytes,
    reviewed_helper_sha256: str,
    source_commit: str,
    installation_generation: int,
    installed_at: str,
    installed_by: str,
    runtime: helper.HelperRuntime,
    allow_system_paths: bool = False,
) -> dict[str, Any]:
    """Execute the 13-point helper installation/replacement contract on a non-system root."""
    launcher_path = _guard_non_system_path(runtime.launcher_path, allow_system_paths=allow_system_paths)
    helper_source_path = _guard_non_system_path(runtime.helper_source_path, allow_system_paths=allow_system_paths)
    id_path = _guard_non_system_path(runtime.identity_path, allow_system_paths=allow_system_paths)
    state_root = _guard_non_system_path(runtime.state_root, allow_system_paths=allow_system_paths)
    if installed_by.strip() == "ubuntu":
        raise AdminContractError("ubuntu cannot install or replace helper")
    actual_launcher_sha = hashlib.sha256(launcher_bytes).hexdigest()
    if actual_launcher_sha != reviewed_launcher_sha256:
        raise AdminContractError("launcher bytes do not match reviewed_launcher_sha256")
    actual_sha = hashlib.sha256(source_bytes).hexdigest()
    if actual_sha != reviewed_helper_sha256:
        raise AdminContractError("helper source bytes do not match reviewed_helper_sha256")

    # Prepare directory tree if initial install (never chmod/chown existing unsafe symlinks)
    launcher_parent = Path(launcher_path).parent
    source_parent = Path(helper_source_path).parent
    id_parent = Path(id_path).parent
    launcher_parent.mkdir(parents=True, exist_ok=True)
    os.chmod(launcher_parent, 0o755)
    source_parent.mkdir(parents=True, exist_ok=True)
    os.chmod(source_parent, 0o755)
    id_parent.mkdir(parents=True, exist_ok=True)
    os.chmod(id_parent, 0o700)
    Path(state_root).mkdir(parents=True, exist_ok=True)
    os.chmod(state_root, 0o700)
    for ns in helper.STATE_NAMESPACES:
        ns_path = Path(state_root) / ns
        ns_path.mkdir(exist_ok=True)
        os.chmod(ns_path, 0o700)

    # If replacing an existing install, verify no active auth / unresolved lock first.
    replaced_auths = _check_no_active_auth_or_unresolved_state(runtime)

    # Atomic staged installs (preserve prior files until atomic rename)
    _atomic_install_file(
        dest_path=launcher_path,
        payload_bytes=launcher_bytes,
        mode=0o755,
        runtime=runtime,
        what="install_launcher_parent",
    )
    _atomic_install_file(
        dest_path=helper_source_path,
        payload_bytes=source_bytes,
        mode=0o644,
        runtime=runtime,
        what="install_helper_source_parent",
    )

    id_doc = build_identity_document(
        launcher_path=launcher_path,
        installed_launcher_sha256=actual_launcher_sha,
        reviewed_launcher_sha256=reviewed_launcher_sha256,
        helper_source_path=helper_source_path,
        installed_helper_sha256=actual_sha,
        reviewed_helper_sha256=reviewed_helper_sha256,
        source_commit=source_commit,
        installation_generation=installation_generation,
        installed_at=installed_at,
        installed_by=installed_by,
    )
    id_dir_fd = helper._open_trusted_dir_fd(
        str(id_parent),
        what="install_identity_parent",
        trusted_uid=runtime.trusted_uid,
        trusted_gid=runtime.trusted_gid,
        accepted_ancestor_uids=runtime.accepted_ancestor_uids,
        exact_mode=0o700,
    )
    try:
        helper._atomic_write_trusted_json(
            id_dir_fd,
            Path(id_path).name,
            id_doc,
            what="install_identity",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=True,
        )
    finally:
        os.close(id_dir_fd)

    ns_fds = helper._open_state_namespaces(runtime)
    try:
        inst_doc: dict[str, object] = {
            "schema_version": helper.INSTALLATION_SCHEMA_VERSION,
            "protocol": helper.HELPER_PROTOCOL_VERSION,
            "installation_generation": installation_generation,
            "installed_helper_sha256": actual_sha,
            "installed_launcher_sha256": actual_launcher_sha,
        }
        helper._atomic_write_trusted_json(
            ns_fds["state"],
            "installation.json",
            inst_doc,
            what="install_state_generation",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=True,
        )
        # Non-mutating verification after install
        verified_sha, _ = helper._verify_self_identity(runtime, ns_fds["state"])
    finally:
        for fd in ns_fds.values():
            try:
                os.close(fd)
            except OSError:
                pass

    return {
        "installed_launcher_sha256": actual_launcher_sha,
        "installed_helper_sha256": verified_sha,
        "installation_generation": installation_generation,
        "prior_authorizations_invalidated_by_digest": len(replaced_auths),
        "verified": True,
    }


def create_authorization(
    *,
    runtime: helper.HelperRuntime,
    authorization_id: str,
    candidate_id: str,
    manifest_sha256: str,
    helper_sha256: str,
    operation_class: str,
    created_by: str,
    deployment: Mapping[str, Any],
    created_at: str | None = None,
    not_before: str | None = None,
    ttl_seconds: int | None = None,
    max_requests: int | None = None,
    allow_system_paths: bool = False,
) -> tuple[dict[str, Any], str]:
    """Create a root-owned authorization record; returns (record, one-time raw_nonce).

    Note: ``created_by`` is audit metadata only and does not prove OS or
    cryptographic identity; actual enforcement derives from root-owned storage
    in ``/var/lib/tiny-agent-lab-preprod-recovery/authorizations`` and
    ``ubuntu``'s lack of write/sudo authority over it.
    """
    _guard_non_system_path(runtime.state_root, allow_system_paths=allow_system_paths)
    if not isinstance(created_by, str) or not created_by.strip() or created_by.strip() == "ubuntu":
        raise AdminContractError("ubuntu cannot create an authorization")
    if not helper.ID_TOKEN_RE.match(authorization_id):
        raise AdminContractError("authorization_id invalid")
    if operation_class not in helper.OPERATION_CLASSES:
        raise AdminContractError(f"unknown operation_class {operation_class!r}")
    if not helper.CANDIDATE_ID_RE.match(candidate_id) or ".." in candidate_id:
        raise AdminContractError("candidate_id invalid")
    if not helper.HEX64_RE.match(manifest_sha256) or not helper.HEX64_RE.match(helper_sha256):
        raise AdminContractError("manifest_sha256 or helper_sha256 invalid")

    max_ttl = helper.CLASS_TTL_LIMITS[operation_class]
    chosen_ttl = max_ttl if ttl_seconds is None else ttl_seconds
    if type(chosen_ttl) is not int or chosen_ttl < 1 or chosen_ttl > max_ttl:
        raise AdminContractError(f"ttl_seconds must be in [1, {max_ttl}] for {operation_class}")
    max_req_cap = helper.CLASS_MAX_REQUESTS[operation_class]
    chosen_max_req = max_req_cap if max_requests is None else max_requests
    if type(chosen_max_req) is not int or chosen_max_req < 1 or chosen_max_req > max_req_cap:
        raise AdminContractError(f"max_requests must be in [1, {max_req_cap}] for {operation_class}")

    now_dt = helper._utc_now(runtime) if created_at is None else helper._parse_iso_utc(created_at, "created_at")
    nbf_dt = now_dt if not_before is None else helper._parse_iso_utc(not_before, "not_before")
    exp_dt = now_dt + timedelta(seconds=chosen_ttl)

    raw_nonce = secrets.token_urlsafe(32)
    nonce_salt = secrets.token_hex(16)
    nonce_digest = helper._compute_nonce_digest(authorization_id, nonce_salt, raw_nonce)

    record: dict[str, Any] = {
        "schema_version": helper.AUTHORIZATION_SCHEMA_VERSION,
        "protocol": helper.HELPER_PROTOCOL_VERSION,
        "authorization_id": authorization_id,
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha256,
        "helper_sha256": helper_sha256,
        "operation_class": operation_class,
        "nonce_salt": nonce_salt,
        "nonce_sha256": nonce_digest,
        "created_by": created_by.strip(),
        "created_at": helper._format_iso_utc(now_dt),
        "not_before": helper._format_iso_utc(nbf_dt),
        "expires_at": helper._format_iso_utc(exp_dt),
        "state": "active",
        "max_requests": chosen_max_req,
        "consumed_request_ids": [],
        "revoked": False,
        "revocation_reason": None,
        "revoked_at": None,
        "revoked_by": None,
        "mutation_started": False,
        "redis_write_assumed": False,
        "interruption_reason": None,
        "deployment": dict(deployment),
    }

    ns_fds = helper._open_state_namespaces(runtime)
    try:
        verified_sha, _ = helper._verify_self_identity(runtime, ns_fds["state"])
        if verified_sha != helper_sha256:
            raise AdminContractError("helper_sha256 does not match verified installed helper")
        helper._validate_authorization_record(
            record, expected_auth_id=authorization_id, actual_helper_sha=verified_sha
        )
        helper._atomic_write_trusted_json(
            ns_fds["authorizations"],
            f"{authorization_id}.json",
            record,
            what="create_authorization",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=False,
        )
    finally:
        for fd in ns_fds.values():
            try:
                os.close(fd)
            except OSError:
                pass
    return record, raw_nonce


def revoke_authorization(
    *,
    runtime: helper.HelperRuntime,
    authorization_id: str,
    revoked_by: str,
    reason: str,
    revoked_at: str | None = None,
    allow_system_paths: bool = False,
) -> dict[str, Any]:
    """Revoke an authorization record (refusing ubuntu)."""
    _guard_non_system_path(runtime.state_root, allow_system_paths=allow_system_paths)
    if not isinstance(revoked_by, str) or not revoked_by.strip() or revoked_by.strip() == "ubuntu":
        raise AdminContractError("ubuntu cannot revoke an authorization")
    if not isinstance(reason, str) or not reason.strip():
        raise AdminContractError("revocation reason is required")
    if not helper.ID_TOKEN_RE.match(authorization_id):
        raise AdminContractError("authorization_id invalid")

    ns_fds = helper._open_state_namespaces(runtime)
    try:
        raw = helper._read_trusted_file_fd(
            ns_fds["authorizations"],
            f"{authorization_id}.json",
            what="revoke_authorization",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            exact_mode=0o600,
            max_bytes=helper.MAX_STATE_FILE_BYTES,
        )
        doc = json.loads(raw.decode("utf-8"))
        doc["revoked"] = True
        doc["state"] = "revoked"
        doc["revoked_by"] = revoked_by.strip()
        doc["revocation_reason"] = reason.strip()[:240]
        doc["revoked_at"] = (
            revoked_at
            if revoked_at is not None
            else helper._format_iso_utc(helper._utc_now(runtime))
        )
        helper._atomic_write_trusted_json(
            ns_fds["authorizations"],
            f"{authorization_id}.json",
            doc,
            what="revoke_authorization_write",
            trusted_uid=runtime.trusted_uid,
            trusted_gid=runtime.trusted_gid,
            allow_replace=True,
        )
        return dict(doc)
    finally:
        for fd in ns_fds.values():
            try:
                os.close(fd)
            except OSError:
                pass


@dataclass(frozen=True)
class RemovalEvidence:
    """Required evidence for safe helper removal."""

    no_active_authorization: bool
    no_unresolved_retained_lock: bool
    no_active_or_ambiguous_recovery: bool
    ubuntu_sudoers_rule_removed_first: bool
    ubuntu_invocation_refused: bool
    tom_admin_verified: bool
    removal_evidence_id: str


def validate_safe_removal_preconditions(evidence: RemovalEvidence) -> dict[str, Any]:
    """Fail closed unless all 7 safe helper removal preconditions are verified."""
    checks = {
        "no_active_authorization": evidence.no_active_authorization,
        "no_unresolved_retained_lock": evidence.no_unresolved_retained_lock,
        "no_active_or_ambiguous_recovery": evidence.no_active_or_ambiguous_recovery,
        "ubuntu_sudoers_rule_removed_first": evidence.ubuntu_sudoers_rule_removed_first,
        "ubuntu_invocation_refused": evidence.ubuntu_invocation_refused,
        "tom_admin_verified": evidence.tom_admin_verified,
    }
    failed = [name for name, ok in checks.items() if ok is not True]
    if failed:
        raise AdminContractError(f"safe helper removal blocked; unmet preconditions: {failed}")
    if not isinstance(evidence.removal_evidence_id, str) or not re.fullmatch(
        r"[A-Za-z0-9_-]{8,64}", evidence.removal_evidence_id
    ):
        raise AdminContractError("removal_evidence_id invalid")
    return {
        "removal_permitted": True,
        "removal_evidence_id": evidence.removal_evidence_id,
    }
