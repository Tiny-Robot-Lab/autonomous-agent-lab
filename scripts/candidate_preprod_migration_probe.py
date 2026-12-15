"""ADR-0016 Increment 5 M1 Increment 4: read-only volume probe (WP0 R1 section C).

Standard library only: the host sends this file's bytes on stdin to
``python3 -I -B -`` inside a verifier container whose volumes are mounted
read-only. It reports metadata and hashes, never file content (other than the
AOF manifest), and judges nothing. Anything it cannot prove is reported as
unknown so that the guards refuse it.

Usage::

    inventory <snapshot_name> <root>...
    entries <root>
    capacity <root> <docker_root_witness>
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
import sys

MAX_NODES = 65  # one past the guard's limit, so an overflow is visible
MAX_DEPTH = 3
MAX_TOTAL_BYTES = 64 * 1024**2
MAX_MANIFEST_BYTES = 4096
_EXPECTED_NAME = re.compile(r"[A-Za-z0-9_.\-]{1,100}(\.manifest|\.base\.rdb|\.base\.aof|\.incr\.aof)\Z")
_OPEN = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def _safe_name(name: str, snapshot: str) -> str:
    """Unexpected names are reported only as a hash (WP0 R1 section C)."""
    if name in (snapshot, "appendonlydir") or _EXPECTED_NAME.fullmatch(name):
        return name
    return "unexpected-" + hashlib.sha256(os.fsencode(name)).hexdigest()[:16]


def _xattrs(fd: int) -> dict[str, str] | None:
    """``{name: SHA-256 of the value}`` in name order; values are never reported.

    ``{}`` means proven empty. ``None`` means unknown (listing or any read
    failed), which is never the same as absent.
    """
    try:
        return {name: hashlib.sha256(os.getxattr(fd, name)).hexdigest() for name in sorted(os.listxattr(fd))}
    except (AttributeError, OSError):
        return None


def _kind(mode: int) -> str:
    for check, name in (
        (stat.S_ISDIR, "dir"),
        (stat.S_ISREG, "file"),
        (stat.S_ISLNK, "symlink"),
        (stat.S_ISFIFO, "fifo"),
        (stat.S_ISSOCK, "socket"),
    ):
        if check(mode):
            return name
    return "device"


def inventory(root: str, snapshot: str) -> dict:
    nodes: list[dict] = []
    manifests: list[tuple[str, str]] = []
    state = {"complete": True, "bytes": 0}

    def node(path: str, info: os.stat_result, xattrs: dict[str, str] | None, digest: str | None) -> None:
        nodes.append(
            {
                "path": path,
                "type": _kind(info.st_mode),
                "uid": info.st_uid,
                "gid": info.st_gid,
                "mode": stat.S_IMODE(info.st_mode),
                "nlink": info.st_nlink,
                "device": info.st_dev,
                "size": info.st_size,
                "allocated": info.st_blocks * 512,
                "mtime_ns": info.st_mtime_ns,
                "sha256": digest,
                "acl_present": None if xattrs is None else any(n.startswith("system.posix_acl") for n in xattrs),
                "xattr_names": None if xattrs is None else list(xattrs),
                "xattr_sha256": xattrs,
            }
        )

    def read_file(fd: int, path: str) -> None:
        before = os.fstat(fd)
        digest = hashlib.sha256()
        content = b""
        while chunk := os.read(fd, 1024 * 1024):
            state["bytes"] += len(chunk)
            if state["bytes"] > MAX_TOTAL_BYTES:
                state["complete"] = False
                return
            digest.update(chunk)
            if path.endswith(".manifest") and len(content) <= MAX_MANIFEST_BYTES:
                content += chunk
        after = os.fstat(fd)
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            state["complete"] = False
        node(path, after, _xattrs(fd), digest.hexdigest())
        if path.startswith("appendonlydir/") and path.endswith(".manifest"):
            text = content.decode("ascii", "replace") if len(content) <= MAX_MANIFEST_BYTES else ""
            manifests.append((path.rpartition("/")[2], text))

    def walk(fd: int, path: str, depth: int) -> None:
        node(path, os.fstat(fd), _xattrs(fd), None)
        with os.scandir(fd) as listing:
            names = sorted(entry.name for entry in listing)
        for name in names:
            if len(nodes) >= MAX_NODES:
                state["complete"] = False
                return
            safe = _safe_name(name, snapshot)
            child = safe if path == "." else f"{path}/{safe}"
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)):
                node(child, info, None, None)  # classified from lstat; never opened
                continue
            opened = os.open(name, _OPEN, dir_fd=fd)
            try:
                if stat.S_ISREG(info.st_mode):
                    read_file(opened, child)
                elif depth < MAX_DEPTH:
                    walk(opened, child, depth + 1)
                else:
                    state["complete"] = False
            finally:
                os.close(opened)

    try:
        top = os.open(root, _OPEN | os.O_DIRECTORY)
        try:
            walk(top, ".", 0)
        finally:
            os.close(top)
    except OSError:
        state["complete"] = False
    name, text = manifests[0] if len(manifests) == 1 else ("", "")
    return {"inspection_complete": state["complete"], "nodes": nodes, "manifest_name": name, "manifest_text": text}


def entries(root: str) -> dict:
    with os.scandir(root) as listing:
        names = sorted(_safe_name(entry.name, "") for entry in listing)
    return {"inspection_complete": True, "entries": names}


def capacity(root: str, witness: str) -> dict:
    """``witness`` is a file Docker bind-mounts from its own root directory."""
    usage = os.statvfs(root)
    return {
        "available_bytes": usage.f_bavail * usage.f_frsize,
        "free_inodes": usage.f_favail,
        "same_filesystem": os.stat(root).st_dev == os.stat(witness).st_dev,
    }


def main(argv: list[str]) -> None:
    mode, args = argv[0], argv[1:]
    if mode == "inventory":
        result: object = [inventory(root, args[0]) for root in args[1:]]
    elif mode == "entries":
        result = entries(*args)
    elif mode == "capacity":
        result = capacity(*args)
    else:
        raise SystemExit(2)
    json.dump(result, sys.stdout)


if __name__ == "__main__":
    main(sys.argv[1:])
