"""Human-operator issuing side of the migration authority (ADR-0016 Increment 5 M1).

Kept apart from the controller-facing module, which never imports this one.
The separation that matters is ownership: only the trusted uid can write the
state root. ``holder`` is audit metadata and does not prove identity.

No command-line entry point is provided; running this against a real host
needs its own authorization.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Mapping
from typing import Any

from scripts import candidate_preprod_migration_authority as authority
from scripts import tiny_agent_lab_preprod_recovery_helper as helper
from scripts.candidate_preprod_migration_guards import MigrationGuardError


def initialize_state_root(store: authority.MigrationStore) -> None:
    """Create the state layout under an existing parent. Refuses an existing root."""
    _require_trusted_caller(store)
    try:
        for path in (store.state_root, *(f"{store.state_root}/{name}" for name in authority.SUBDIRECTORIES)):
            os.mkdir(path, 0o700)
            os.chmod(path, 0o700)
            os.chown(path, -1, store.trusted_gid)
    except OSError as exc:
        raise MigrationGuardError("migration state root could not be created") from exc


def issue_authorization(
    store: authority.MigrationStore,
    *,
    authorization_id: str,
    action: authority.MutationAction,
    migration_id: str,
    candidate_id: str,
    manifest_sha256: str,
    holder: str,
    issued_at: str,
    expires_at: str,
    source: Mapping[str, Any],
    policy: Mapping[str, Any],
    lock_revision: int | None = None,
    collector_sha256: str | None = None,
) -> authority.AuthorizationReference:
    """Write one authorization record and return its reference with the one-time nonce."""
    _require_trusted_caller(store)
    nonce = secrets.token_urlsafe(32)
    salt = secrets.token_hex(16)
    record = {
        "schema_version": authority.SCHEMA_VERSION,
        "authorization_id": authorization_id,
        "action": action.value,
        "migration_id": migration_id,
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha256,
        "holder": holder,
        "issued_at": issued_at,
        "expires_at": expires_at,
        "nonce_salt": salt,
        "nonce_sha256": helper._compute_nonce_digest(authorization_id, salt, nonce),
        "source": dict(source),
        "policy": dict(policy),
    }
    if lock_revision is not None:
        record["lock_revision"] = lock_revision  # required by, and only by, revision-bound actions
    if collector_sha256 is not None:
        record["collector_sha256"] = collector_sha256  # required by, and only by, collector binding
    authority.validate_authorization_record(record)
    store.write("authorizations", f"{authorization_id}.json", record)
    return authority.AuthorizationReference(authorization_id, nonce)


def _require_trusted_caller(store: authority.MigrationStore) -> None:
    if os.geteuid() != store.trusted_uid:
        raise MigrationGuardError("only the trusted uid may issue migration state")
