"""Authoritative subprocess environment allowlist constants (ADR-0016 Increment 5)."""

from __future__ import annotations

_ENV_ALLOWLIST_DEFAULTS = {
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    "TZ": "UTC0",
}
_ENV_ALLOWLIST_INHERITED = ("PATH", "HOME")
_ENV_ALLOWLIST_KEYS = frozenset([*_ENV_ALLOWLIST_DEFAULTS, *_ENV_ALLOWLIST_INHERITED])
