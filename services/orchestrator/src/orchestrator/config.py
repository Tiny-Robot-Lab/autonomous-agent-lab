import json
import logging
import os
import re
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from agent_contracts import (
    RedisConnectionConfig,
    resolve_redis_connection_from_env,
    validate_redis_url,
)

from .domain.principal import parse_master_secret, validate_principal_config_registry

logger = logging.getLogger(__name__)

ALLOWED_DELIVERY_MODES = frozenset({"legacy_push", "authenticated_claim"})

TRACE_READER_CAPABILITY = "trace_reader"


def merge_trace_reader_principal(
    principals: dict[str, dict[str, Any]], raw: str
) -> dict[str, dict[str, Any]]:
    """Merge the optional single ``trace_reader`` principal into the registry.

    ADR-0017 addendum D3 (Option Y). The entry lives in its own optional
    setting, outside ``RUNTIME_PRINCIPALS_JSON``, so the four-principal
    default and the ADR-0016 validators that pin it are untouched. It must be
    one registry-shaped object that authorizes exactly ``trace_reader``.
    The merged registry is then validated by the same
    ``validate_principal_config_registry`` as every other principal, which
    rejects unexpected fields, a malformed or duplicate digest, a duplicate
    active ``bound_agent_id`` and an invalid ``active`` value.

    Fails closed with fixed messages that never echo the value. A trace
    principal without the base registry is refused, so this setting can never
    create lifecycle configuration by itself.
    """
    if not raw.strip():
        raise ValueError(
            "Invalid TRACE_READER_PRINCIPAL_JSON configuration: value cannot be empty or whitespace-only"
        )
    if not principals:
        raise ValueError(
            "Invalid TRACE_READER_PRINCIPAL_JSON configuration: requires RUNTIME_PRINCIPALS_JSON"
        )
    try:
        entry = json.loads(raw.strip())
    except (json.JSONDecodeError, TypeError, ValueError):
        raise ValueError("Invalid TRACE_READER_PRINCIPAL_JSON configuration") from None
    if not isinstance(entry, dict) or not entry:
        raise ValueError(
            "Invalid TRACE_READER_PRINCIPAL_JSON configuration: expected one principal object"
        )
    principal_id = entry.get("principal_id")
    if not isinstance(principal_id, str) or not principal_id.strip():
        raise ValueError(
            "Invalid TRACE_READER_PRINCIPAL_JSON configuration: principal_id must be a non-empty string"
        )
    capabilities = entry.get("authorized_capabilities")
    if (
        not isinstance(capabilities, list)
        or len(capabilities) != 1
        or not isinstance(capabilities[0], str)
        or capabilities[0].strip() != TRACE_READER_CAPABILITY
    ):
        raise ValueError(
            "Invalid TRACE_READER_PRINCIPAL_JSON configuration: "
            f"authorized_capabilities must be exactly ['{TRACE_READER_CAPABILITY}']"
        )
    clean_id = principal_id.strip()
    if any(
        isinstance(key, str) and key.strip() == clean_id for key in principals
    ):
        raise ValueError(
            "Invalid TRACE_READER_PRINCIPAL_JSON configuration: principal_id duplicates a configured principal"
        )
    merged = dict(principals)
    merged[clean_id] = entry
    return merged


def _positive_whole_number(name: str) -> int:
    """Read a required setting with no default and no normalization."""
    raw = os.getenv(name, "")
    if not re.fullmatch(r"[1-9][0-9]{0,8}", raw):
        raise ValueError(f"Invalid {name} configuration")
    return int(raw)


@dataclass(frozen=True)
class Settings:
    redis_url: str = "redis://localhost:6379/0"
    app_env: str = "development"
    task_delivery_mode: str = "legacy_push"
    claim_delivery_lease_seconds: float = 30.0
    child_claim_deadline_seconds: float = 120.0
    execution_claim_timeout_seconds: float = 900.0
    runtime_credential_pepper: str = ""
    assignment_proof_pepper: str = ""
    runtime_principals: dict[str, dict[str, Any]] = field(default_factory=dict)
    redis_connection: RedisConnectionConfig | None = None
    public_demo_mode: bool = False
    public_demo_grant_lifetime_seconds: int | None = None
    public_demo_refill_seconds: int | None = None
    public_demo_burst: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.public_demo_mode, bool):
            raise TypeError("public_demo_mode must be a bool")
        if self.public_demo_mode:
            for name in (
                "public_demo_grant_lifetime_seconds",
                "public_demo_refill_seconds",
                "public_demo_burst",
            ):
                value = getattr(self, name)
                if type(value) is not int or value <= 0:
                    raise ValueError(
                        f"{name} must be a positive integer when public_demo_mode is on"
                    )
        if self.redis_connection is not None:
            if not isinstance(self.redis_connection, RedisConnectionConfig):
                raise TypeError("redis_connection must be a RedisConnectionConfig instance")
            if self.redis_url != self.redis_connection.url:
                raise ValueError("redis_url must match redis_connection.url")
        else:
            validate_redis_url(self.redis_url, allow_nonzero_db=True)
        if self.task_delivery_mode not in ALLOWED_DELIVERY_MODES:
            raise ValueError(
                f"Invalid task_delivery_mode: '{self.task_delivery_mode}'. Allowed: {sorted(ALLOWED_DELIVERY_MODES)}"
            )

        if type(self.claim_delivery_lease_seconds) not in (int, float) or self.claim_delivery_lease_seconds <= 0:
            raise ValueError(
                f"claim_delivery_lease_seconds must be a positive number, got {self.claim_delivery_lease_seconds}"
            )

        if type(self.child_claim_deadline_seconds) not in (int, float) or not (
            10.0 <= float(self.child_claim_deadline_seconds) <= 3600.0
        ):
            raise ValueError(
                f"child_claim_deadline_seconds must be a number between 10.0 and 3600.0, got {self.child_claim_deadline_seconds}"
            )

        if type(self.execution_claim_timeout_seconds) not in (int, float) or not (
            60.0 <= float(self.execution_claim_timeout_seconds) <= 7200.0
        ):
            raise ValueError(
                f"execution_claim_timeout_seconds must be a number between 60.0 and 7200.0, got {self.execution_claim_timeout_seconds}"
            )

        if not isinstance(self.runtime_credential_pepper, str):
            raise TypeError("runtime_credential_pepper must be a string")
        if not isinstance(self.assignment_proof_pepper, str):
            raise TypeError("assignment_proof_pepper must be a string")
        if not isinstance(self.runtime_principals, (dict, MappingProxyType)):
            raise TypeError("runtime_principals must be a dictionary of principal configurations")

        if self.runtime_credential_pepper != self.runtime_credential_pepper.strip():
            raise ValueError(
                "Invalid runtime_credential_pepper configuration: value cannot contain leading or trailing whitespace"
            )
        if self.assignment_proof_pepper != self.assignment_proof_pepper.strip():
            raise ValueError(
                "Invalid assignment_proof_pepper configuration: value cannot contain leading or trailing whitespace"
            )

        has_runtime_pepper = bool(self.runtime_credential_pepper)
        has_proof_pepper = bool(self.assignment_proof_pepper)
        has_principals = bool(self.runtime_principals)

        lifecycle_fields_absent = (
            not has_runtime_pepper
            and not has_proof_pepper
            and not has_principals
        )
        lifecycle_fields_complete = (
            has_runtime_pepper
            and has_proof_pepper
            and has_principals
        )

        if not lifecycle_fields_absent and not lifecycle_fields_complete:
            # Partial lifecycle configuration in either mode fails closed
            if not has_runtime_pepper:
                raise ValueError(
                    "runtime_credential_pepper must be configured when lifecycle configuration is present"
                )
            if not has_proof_pepper:
                raise ValueError(
                    "assignment_proof_pepper must be configured when lifecycle configuration is present"
                )
            if not has_principals:
                raise ValueError(
                    "runtime_principals must contain at least one principal when lifecycle configuration is present"
                )

        if self.task_delivery_mode == "authenticated_claim" and lifecycle_fields_absent:
            # authenticated_claim requires full lifecycle configuration
            if not has_runtime_pepper:
                raise ValueError(
                    "runtime_credential_pepper must be configured when task_delivery_mode is 'authenticated_claim'"
                )
            if not has_proof_pepper:
                raise ValueError(
                    "assignment_proof_pepper must be configured when task_delivery_mode is 'authenticated_claim'"
                )
            if not has_principals:
                raise ValueError(
                    "runtime_principals must contain at least one principal when task_delivery_mode is 'authenticated_claim'"
                )

        if lifecycle_fields_complete:
            parse_master_secret(self.runtime_credential_pepper)
            parse_master_secret(self.assignment_proof_pepper)
            validated = validate_principal_config_registry(self.runtime_principals)
            object.__setattr__(
                self,
                "runtime_principals",
                MappingProxyType(validated),
            )
        else:
            object.__setattr__(
                self,
                "runtime_principals",
                MappingProxyType({}),
            )

    @property
    def assignment_lifecycle_configured(self) -> bool:
        return bool(
            self.runtime_credential_pepper
            and self.assignment_proof_pepper
            and self.runtime_principals
        )

    @property
    def executable_delegation_enabled(self) -> bool:
        return (
            self.task_delivery_mode == "authenticated_claim"
            and self.assignment_lifecycle_configured
        )

    @classmethod
    def from_env(cls) -> "Settings":
        # Exact values only: a typo must stop startup, never silently leave the
        # public demonstration off.
        raw_demo = os.getenv("PUBLIC_DEMO_MODE", "")
        if raw_demo not in ("", "false", "true"):
            raise ValueError("Invalid PUBLIC_DEMO_MODE configuration")
        demo_mode = raw_demo == "true"
        demo_lifetime = demo_refill = demo_burst = None
        if demo_mode:
            demo_lifetime = _positive_whole_number("PUBLIC_DEMO_GRANT_LIFETIME_SECONDS")
            demo_refill = _positive_whole_number("PUBLIC_DEMO_REFILL_SECONDS")
            demo_burst = _positive_whole_number("PUBLIC_DEMO_BURST")

        raw_mode = os.getenv("TASK_DELIVERY_MODE", "legacy_push").strip()

        raw_lease = os.getenv("CLAIM_DELIVERY_LEASE_SECONDS")
        if raw_lease is not None:
            clean_lease = raw_lease.strip()
            try:
                lease_seconds = float(clean_lease)
            except (ValueError, TypeError):
                raise ValueError("Invalid CLAIM_DELIVERY_LEASE_SECONDS configuration") from None
            if lease_seconds <= 0:
                raise ValueError("Invalid CLAIM_DELIVERY_LEASE_SECONDS configuration")
        else:
            lease_seconds = 30.0

        raw_deadline = os.getenv("CHILD_CLAIM_DEADLINE_SECONDS")
        if raw_deadline is not None:
            clean_deadline = raw_deadline.strip()
            try:
                deadline_seconds = float(clean_deadline)
            except (ValueError, TypeError):
                raise ValueError("Invalid CHILD_CLAIM_DEADLINE_SECONDS configuration") from None
            if not (10.0 <= deadline_seconds <= 3600.0):
                raise ValueError("Invalid CHILD_CLAIM_DEADLINE_SECONDS configuration")
        else:
            deadline_seconds = 120.0

        raw_timeout = os.getenv("EXECUTION_CLAIM_TIMEOUT_SECONDS")
        if raw_timeout is not None:
            clean_timeout = raw_timeout.strip()
            try:
                timeout_seconds = float(clean_timeout)
            except (ValueError, TypeError):
                raise ValueError("Invalid EXECUTION_CLAIM_TIMEOUT_SECONDS configuration") from None
            if not (60.0 <= timeout_seconds <= 7200.0):
                raise ValueError("Invalid EXECUTION_CLAIM_TIMEOUT_SECONDS configuration")
        else:
            timeout_seconds = 900.0

        raw_runtime_pepper = os.getenv("RUNTIME_CREDENTIAL_PEPPER")
        if raw_runtime_pepper is not None:
            if not raw_runtime_pepper:
                raise ValueError(
                    "Invalid RUNTIME_CREDENTIAL_PEPPER configuration: value cannot be empty"
                )
            if raw_runtime_pepper != raw_runtime_pepper.strip():
                raise ValueError(
                    "Invalid RUNTIME_CREDENTIAL_PEPPER configuration: value cannot contain leading or trailing whitespace"
                )

        raw_proof_pepper = os.getenv("ASSIGNMENT_PROOF_PEPPER")
        if raw_proof_pepper is not None:
            if not raw_proof_pepper:
                raise ValueError(
                    "Invalid ASSIGNMENT_PROOF_PEPPER configuration: value cannot be empty"
                )
            if raw_proof_pepper != raw_proof_pepper.strip():
                raise ValueError(
                    "Invalid ASSIGNMENT_PROOF_PEPPER configuration: value cannot contain leading or trailing whitespace"
                )

        raw_principals = os.getenv("RUNTIME_PRINCIPALS_JSON")
        if raw_principals is not None and not raw_principals.strip():
            raise ValueError(
                "Invalid RUNTIME_PRINCIPALS_JSON configuration: value cannot be empty or whitespace-only"
            )

        principals: dict[str, dict[str, Any]] = {}
        if raw_principals is not None:
            clean_principals = raw_principals.strip()
            try:
                parsed = json.loads(clean_principals)
            except (json.JSONDecodeError, TypeError, ValueError):
                raise ValueError("Invalid RUNTIME_PRINCIPALS_JSON configuration") from None

            if isinstance(parsed, dict):
                if not parsed:
                    raise ValueError("Invalid RUNTIME_PRINCIPALS_JSON configuration: empty registry")
                for k, v in parsed.items():
                    if not isinstance(k, str) or not k.strip() or not isinstance(v, dict):
                        raise ValueError("Unsupported RUNTIME_PRINCIPALS_JSON structure")
                principals = parsed
            elif isinstance(parsed, list):
                if not parsed:
                    raise ValueError("Invalid RUNTIME_PRINCIPALS_JSON configuration: empty registry")
                for item in parsed:
                    if (
                        not isinstance(item, dict)
                        or "principal_id" not in item
                        or not isinstance(item["principal_id"], str)
                        or not item["principal_id"].strip()
                    ):
                        raise ValueError("Unsupported RUNTIME_PRINCIPALS_JSON structure")
                    principals[item["principal_id"]] = item
            else:
                raise ValueError("Unsupported RUNTIME_PRINCIPALS_JSON structure")

        raw_trace_reader = os.getenv("TRACE_READER_PRINCIPAL_JSON")
        if raw_trace_reader is not None:
            principals = merge_trace_reader_principal(principals, raw_trace_reader)

        redis_connection = resolve_redis_connection_from_env()

        return cls(
            redis_url=redis_connection.url,
            redis_connection=redis_connection,
            app_env=os.getenv("APP_ENV", "development"),
            task_delivery_mode=raw_mode,
            claim_delivery_lease_seconds=lease_seconds,
            child_claim_deadline_seconds=deadline_seconds,
            execution_claim_timeout_seconds=timeout_seconds,
            runtime_credential_pepper=raw_runtime_pepper if raw_runtime_pepper is not None else "",
            assignment_proof_pepper=raw_proof_pepper if raw_proof_pepper is not None else "",
            runtime_principals=principals,
            public_demo_mode=demo_mode,
            public_demo_grant_lifetime_seconds=demo_lifetime,
            public_demo_refill_seconds=demo_refill,
            public_demo_burst=demo_burst,
        )
