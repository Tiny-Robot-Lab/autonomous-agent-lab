"""ADR-0016 Increment 5 M2B-P1: minimal maintenance evidence intake (WP2-4 §14.3).

Records one human-accepted external maintenance observation into the trusted
authority ``evidence`` directory with this module's implementation digest as
``collector_sha256``. Performs no Cloudflare, network, or lock mutation.
"""

from __future__ import annotations

import hashlib
import secrets
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path

from scripts import candidate_preprod_migration_authority as authority
from scripts import candidate_preprod_migration_guards as guards
from scripts.candidate_preprod_migration_guards import MigrationGuardError

# D12: external maintenance-denial observations are at most five minutes old.
MAX_MAINTENANCE_AGE_SECONDS = 300


def maintenance_collector_sha256() -> str:
    """Approved implementation digest for ``evidence.collectors.maintenance``."""
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def record_maintenance_evidence(
    store: authority.MigrationStore,
    *,
    migration_id: str,
    observed_at: str,
    maintenance_state: str,
    external_denial_verified: bool,
    clock: Callable[[], datetime],
    max_age_seconds: int = MAX_MAINTENANCE_AGE_SECONDS,
) -> str:
    """Validate and write one ``maintenance`` envelope (uid/gid/0600 via ``store``).

    ``observed_at`` must be the external probe timestamp, not transcription time.
    Refuses future, stale (>300 s), or unverified observations before writing.
    """
    authority._name(migration_id, "migration id")
    if type(max_age_seconds) is not int or not (1 <= max_age_seconds <= MAX_MAINTENANCE_AGE_SECONDS):
        raise MigrationGuardError("maintenance max age must be 1..300 seconds")
    observed = guards._time(observed_at, "maintenance observed_at")
    now = authority._read_clock(clock)
    if observed > now:
        raise MigrationGuardError("maintenance evidence is from the future")
    if now - observed > timedelta(seconds=max_age_seconds):
        raise MigrationGuardError("maintenance evidence is stale")
    payload = {
        "maintenance_state": maintenance_state,
        "external_denial_verified": external_denial_verified,
    }
    guards.validate_maintenance(payload)

    name = f"maintenance-{secrets.token_hex(8)}"
    store.write(
        "evidence",
        f"{name}.json",
        {
            "schema_version": authority.SCHEMA_VERSION,
            "kind": "maintenance",
            "migration_id": migration_id,
            "collector_sha256": maintenance_collector_sha256(),
            "observed_at": observed_at,
            "payload": payload,
        },
    )
    return name
