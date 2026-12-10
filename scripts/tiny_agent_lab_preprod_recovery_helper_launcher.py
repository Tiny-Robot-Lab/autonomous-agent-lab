#!/usr/bin/python3 -IEs
"""Minimal root-owned launcher for the ADR-0016 Increment 5 recovery helper.

Installed at:
    /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper

Invoked solely as:
    sudo -n -- /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper

Executes ``/usr/bin/python3 -I -E -s /usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py``
with a completely fixed minimal environment, zero CLI arguments, and zero
inherited environment or PATH resolution.
"""

from __future__ import annotations

import json
import os
import stat
import sys
from collections.abc import Callable

DEFAULT_PYTHON_BIN = "/usr/bin/python3"
DEFAULT_HELPER_SOURCE_PATH = "/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py"
HELPER_PROTOCOL_VERSION = "adr0016-inc5-helper-v2"
RESPONSE_SCHEMA_VERSION = "adr0016.increment5.helper.response.v2"
FIXED_LAUNCHER_ENV: dict[str, str] = {
    "PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
    "LANG": "C.UTF-8",
    "LC_ALL": "C.UTF-8",
    "TZ": "UTC0",
}


class LauncherError(RuntimeError):
    """Fail-closed launcher boundary error."""


def _validate_source_file(
    source_path: str,
    *,
    trusted_uid: int,
    trusted_gid: int,
    accepted_ancestor_uids: frozenset[int],
) -> None:
    if not isinstance(source_path, str) or not source_path.startswith("/") or "\x00" in source_path:
        raise LauncherError("invalid helper source path")
    parts = [p for p in source_path.split("/") if p]
    if not parts or "." in parts or ".." in parts or "//" in source_path:
        raise LauncherError("helper source path dot/empty segments refused")
    trav_base = getattr(os, "O_SEARCH", os.O_RDONLY)
    dir_bit = getattr(os, "O_DIRECTORY", 0)
    nofollow_bit = getattr(os, "O_NOFOLLOW", 0)
    dir_flags = trav_base | dir_bit | nofollow_bit
    cur_fd = os.open("/", trav_base | dir_bit)
    try:
        root_st = os.fstat(cur_fd)
        if not stat.S_ISDIR(root_st.st_mode) or (root_st.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
            raise LauncherError("root directory permissions unsafe")
        for part in parts[:-1]:
            next_fd = os.open(part, dir_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = next_fd
            st = os.fstat(cur_fd)
            if not stat.S_ISDIR(st.st_mode):
                raise LauncherError("non-directory ancestor refused")
            if st.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
                raise LauncherError("writable ancestor refused")
            if st.st_uid not in accepted_ancestor_uids:
                raise LauncherError("untrusted ancestor owner refused")
        file_fd = os.open(parts[-1], os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0), dir_fd=cur_fd)
        try:
            fst = os.fstat(file_fd)
            if not stat.S_ISREG(fst.st_mode):
                raise LauncherError("helper source must be regular file")
            if fst.st_nlink != 1:
                raise LauncherError("hard-linked helper source refused")
            if fst.st_uid != trusted_uid or fst.st_gid != trusted_gid:
                raise LauncherError("helper source owner mismatch")
            if stat.S_IMODE(fst.st_mode) != 0o644:
                raise LauncherError("helper source mode must be 0644")
        finally:
            os.close(file_fd)
    except OSError as exc:
        raise LauncherError(f"helper source validation failed ({exc.__class__.__name__})") from exc
    finally:
        try:
            os.close(cur_fd)
        except OSError:
            pass


def launch(
    *,
    python_bin: str = DEFAULT_PYTHON_BIN,
    helper_source_path: str = DEFAULT_HELPER_SOURCE_PATH,
    trusted_uid: int = 0,
    trusted_gid: int = 0,
    accepted_ancestor_uids: frozenset[int] = frozenset({0}),
    require_root_euid: bool = True,
    execve_fn: Callable[[str, list[str], dict[str, str]], None] = os.execve,
) -> None:
    """Validate fixed interpreter and helper source, then execve with fixed env."""
    if require_root_euid and os.geteuid() != 0:
        raise LauncherError("launcher must execute with euid=0")
    if python_bin != DEFAULT_PYTHON_BIN and trusted_uid == 0:
        raise LauncherError("unexpected python interpreter path")
    try:
        py_st = os.stat(python_bin)
    except OSError as exc:
        raise LauncherError("python interpreter missing") from exc
    if not stat.S_ISREG(py_st.st_mode) or (py_st.st_mode & (stat.S_IWGRP | stat.S_IWOTH)):
        raise LauncherError("python interpreter permissions unsafe")
    if require_root_euid and py_st.st_uid != 0:
        raise LauncherError("python interpreter must be root-owned")
    _validate_source_file(
        helper_source_path,
        trusted_uid=trusted_uid,
        trusted_gid=trusted_gid,
        accepted_ancestor_uids=accepted_ancestor_uids,
    )
    argv = [python_bin, "-I", "-E", "-s", helper_source_path]
    execve_fn(python_bin, argv, dict(FIXED_LAUNCHER_ENV))


def _emit_error(message: str) -> int:
    frame = {
        "schema_version": RESPONSE_SCHEMA_VERSION,
        "protocol": HELPER_PROTOCOL_VERSION,
        "request_id": "",
        "authorization_id": "",
        "helper_sha256": "",
        "operation": "",
        "status": "authorization_refusal",
        "authorization_state": "unknown",
        "attempt_posture": "READ_ONLY_THIS_ATTEMPT",
        "environment_posture": "UNKNOWN_HUMAN_REVIEW_REQUIRED",
        "audit_id": "",
        "result": None,
        "error": message[:240],
    }
    sys.stdout.write(json.dumps(frame, sort_keys=True, separators=(",", ":")) + "\n")
    sys.stdout.flush()
    return 1


def main() -> int:
    if len(sys.argv) != 1:
        return _emit_error("launcher accepts no command-line arguments")
    try:
        launch()
    except LauncherError as exc:
        return _emit_error(str(exc))
    except OSError as exc:
        return _emit_error(f"launcher exec failed ({exc.__class__.__name__})")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
