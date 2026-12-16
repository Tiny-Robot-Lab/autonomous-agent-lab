"""ADR-0016 Increment 5 M1 WP2-4: the protected env file, checked before Compose uses it.

The file must be a single-link regular file, mode 0600, owned by the stated
user, under directories nobody else can write. Its bytes must hash to the
approved digest, parse strictly, and set every variable the release Compose
file would otherwise fill in, except those the operator accepts by name.

The values are secrets. None is returned, logged, recorded, or put in an error:
messages name only variables. The digest is compared in memory; nothing here
binds it to the durable lock.

Compose opens the path again itself. A file changed and changed back between
these checks and that read is not detected.
"""

from __future__ import annotations

import hashlib
import hmac
import os
import re
from collections.abc import Iterator
from dataclasses import dataclass

from scripts import tiny_agent_lab_preprod_recovery_helper as helper
from scripts.candidate_preprod_env_allowlist import (
    _ENV_ALLOWLIST_DEFAULTS,
    _ENV_ALLOWLIST_INHERITED,
)
from scripts.candidate_preprod_migration_guards import MigrationGuardError

SECRET_ROOT_KEY = "TINY_AGENT_LAB_REDIS_SECRET_ROOT"

# These would steer the Docker or Compose CLI rather than the application.
_RESERVED_PREFIXES = ("COMPOSE_", "DOCKER_")
_HEAD_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(:-|:\?|-|\?|(?=\}))")
_UNSUPPORTED = "Compose file has an unsupported substitution"


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise MigrationGuardError(message)


def _read(path: str, *, uid: int, gid: int) -> bytes:
    try:
        _, parts = helper._lexical_abs_parts(path, "env file")
        owners = frozenset({0, uid})
        directory, _ = helper._open_deployment_dir_fd(
            "/" + "/".join(parts[:-1]), what="env file directory",
            accepted_ancestor_uids=owners, accepted_leaf_uids=owners,
        )  # fmt: skip
        try:
            return helper._read_trusted_file_fd(
                directory, parts[-1], what="env file", trusted_uid=uid, trusted_gid=gid,
                exact_mode=0o600, max_bytes=helper.MAX_ENV_BYTES,
            )  # fmt: skip
        finally:
            os.close(directory)
    except (helper.HelperError, OSError, IndexError) as exc:
        raise MigrationGuardError("env file is missing or not trusted (type, links, owner, mode, or path)") from exc


def _literal(name: str, value: str) -> str:
    """The value Compose will use, refusing any form it would rewrite."""
    _require(value == value.strip(), f"env value of {name} has surrounding whitespace")
    if value.startswith("'"):
        _require(len(value) >= 2 and value.endswith("'") and "'" not in value[1:-1], f"env value of {name} is misquoted")
        return value[1:-1]
    _require(not value.startswith('"'), f"env value of {name} is double-quoted")
    _require("$" not in value, f"env value of {name} would be interpolated")
    _require(not re.search(r"\s#", value), f"env value of {name} would be cut at a comment")
    return value


def _parse(raw: bytes) -> dict[str, str]:
    try:
        parsed = helper._parse_dotenv_bytes(raw)
        helper._validate_atomic_runtime(parsed)
    except helper.HelperError:
        # Not chained: a parser error can carry the text it failed on.
        raise MigrationGuardError("env file failed strict parsing") from None
    for name in parsed:
        _require(not name.startswith(_RESERVED_PREFIXES), f"env file must not set {name}")
    return {name: _literal(name, value) for name, value in parsed.items()}


def _references(text: str, position: int = 0, nested: bool = False) -> tuple[list[tuple[str, str, list]], int]:
    """``(name, operator, references inside its default)`` for each substitution."""
    found = []
    while position < len(text):
        if text[position] == "$":
            head = _HEAD_RE.match(text, position)
            _require(head is not None, _UNSUPPORTED)
            inner, position = _references(text, head.end(), nested=True)
            found.append((head[1], head[2], inner))
        elif nested and text[position] == "}":
            return found, position + 1
        else:
            position += 1
    _require(not nested, _UNSUPPORTED)
    return found, position


def _names(references: list) -> Iterator[tuple[str, str]]:
    for name, operator, inner in references:
        yield name, operator
        yield from _names(inner)


def _require_values(references: list, values: dict[str, str], accepted_defaults: frozenset[str]) -> None:
    for name, operator, inner in references:
        if operator in (":?", "?"):
            _require(name in values and (operator == "?" or bool(values[name])), f"env file must set {name}")
            continue
        # ':-' also replaces an empty value; '-' and a bare reference only an unset one.
        if values.get(name) if operator == ":-" else name in values:
            continue
        _require(name in accepted_defaults, f"Compose would silently default {name}")
        _require_values(inner, values, accepted_defaults)


def _parse_compose_references(compose: bytes) -> list[tuple[str, str, list]]:
    try:
        text = compose.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise MigrationGuardError("Compose file is not UTF-8") from exc
    references, _ = _references(text.replace("$$", ""))
    process_names = {*_ENV_ALLOWLIST_DEFAULTS, *_ENV_ALLOWLIST_INHERITED}
    for name, _operator in _names(references):
        _require(name not in process_names, f"Compose would take {name} from the process environment")
    return references


def _require_explicit(references: list, values: dict[str, str], accepted_defaults: frozenset[str]) -> None:
    """Every Compose substitution comes from the file or from an accepted default.

    A nested default is looked at only when the variable around it is unset.
    """
    defaultable = {name for name, operator in _names(references) if operator not in (":?", "?")}
    _require(accepted_defaults <= defaultable, "an accepted default is not one the Compose file has")
    _require_values(references, values, accepted_defaults)


def _collect_defaulted(references: list, values: dict[str, str], found: set[str]) -> None:
    for name, operator, inner in references:
        if operator in (":?", "?"):
            _require(name in values and (operator == "?" or bool(values[name])), f"env file must set {name}")
            continue
        if values.get(name) if operator == ":-" else name in values:
            continue
        found.add(name)
        _collect_defaulted(inner, values, found)


@dataclass(frozen=True)
class EnvPreflightResult:
    """Read-only M2A preflight result for an operator env file.

    ``env_sha256`` is computed from a secret-bearing file; keep it out of
    public outputs. ``defaulted_variables`` lists variable names only.
    """

    env_sha256: str
    defaulted_variables: tuple[str, ...]


def preflight_env_file(
    path: str,
    *,
    uid: int,
    gid: int,
    compose: bytes,
    secret_root: str,
) -> EnvPreflightResult:
    """Validate an env file read-only for M2A preflight without approving defaults."""
    raw = _read(path, uid=uid, gid=gid)
    values = _parse(raw)
    _require(values.get(SECRET_ROOT_KEY) == secret_root, "env file does not name the approved secret root")
    references = _parse_compose_references(compose)
    defaulted: set[str] = set()
    _collect_defaulted(references, values, defaulted)
    return EnvPreflightResult(
        env_sha256=hashlib.sha256(raw).hexdigest(),
        defaulted_variables=tuple(sorted(defaulted)),
    )


def verify_env_file(
    path: str,
    *,
    uid: int,
    gid: int,
    approved_sha256: str,
    compose: bytes,
    secret_root: str,
    accepted_defaults: frozenset[str],
) -> None:
    """Refuse unless ``path`` is the approved env file and leaves nothing implicit."""
    raw = _read(path, uid=uid, gid=gid)
    _require(
        isinstance(approved_sha256, str) and hmac.compare_digest(hashlib.sha256(raw).hexdigest(), approved_sha256),
        "env file is not the approved file",
    )
    values = _parse(raw)
    _require(values.get(SECRET_ROOT_KEY) == secret_root, "env file does not name the approved secret root")
    _require_explicit(_parse_compose_references(compose), values, accepted_defaults)
