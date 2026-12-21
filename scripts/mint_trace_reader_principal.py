#!/usr/bin/env python3
"""Mint one ``trace_reader`` principal entry for TRACE_READER_PRINCIPAL_JSON.

ADR-0017 addendum D3 (Option Y). This utility is independent of the ADR-0016
credential generator, recovery controller and privileged helper, and it never
touches ``.env`` or ``RUNTIME_PRINCIPALS_JSON``. The maintainer runs it
deliberately, on the host that holds the credential pepper. Nothing in the
repository, CI or tests runs it against real credentials.

Inputs and outputs, chosen so that no secret is ever printed or passed in
argv:

- ``--pepper-file``: a regular, non-symlink file readable only by its owner
  (mode 0600 or 0400) that contains exactly the runtime credential pepper,
  with no surrounding whitespace or newline. The pepper is never stripped or
  otherwise normalized (create the file with ``printf '%s' "$PEPPER" > file``).
- ``--token-out``: a path that must not exist. The new bearer token is written
  to it, with mode 0600, and nowhere else. It is never printed or logged.
- stdout: one line, the registry-shaped JSON entry (a keyed digest, not the
  token) to set as TRACE_READER_PRINCIPAL_JSON.

Rotating the pepper with ``generate_runtime_credentials.py --rotate``
invalidates the digest, so the trace reader fails closed (401) until a new
entry is minted.
"""

from __future__ import annotations

import argparse
import errno
import json
import os
import secrets
import stat
import sys
from collections.abc import Sequence
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
for _src in (
    REPO_ROOT / "packages" / "contracts" / "src",
    REPO_ROOT / "services" / "orchestrator" / "src",
):
    if str(_src) not in sys.path:
        sys.path.insert(0, str(_src))

from orchestrator.domain.principal import (
    compute_token_digest,
    parse_master_secret,
    validate_principal_config_registry,
    verify_token,
)

DEFAULT_PRINCIPAL_ID = "principal-trace-reader-1"
DEFAULT_BOUND_AGENT_ID = "operator-trace-reader-1"
TRACE_READER_CAPABILITY = "trace_reader"
MAX_PEPPER_FILE_BYTES = 4096


class MintError(RuntimeError):
    """Fixed-message failure. Never carries a secret or a path's contents."""


def read_pepper(path: Path) -> str:
    """Read the pepper exactly, refusing unsafe files and any normalization."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        raise MintError("pepper file cannot be opened") from None
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise MintError("pepper file must be a regular file")
        if stat.S_IMODE(info.st_mode) & 0o177:
            raise MintError("pepper file must be readable only by its owner")
        raw = os.read(fd, MAX_PEPPER_FILE_BYTES + 1)
    finally:
        os.close(fd)
    if len(raw) > MAX_PEPPER_FILE_BYTES:
        raise MintError("pepper file is too large")
    try:
        pepper = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise MintError("pepper file is not UTF-8") from None
    try:
        parse_master_secret(pepper)
    except (ValueError, TypeError):
        raise MintError(
            "pepper file must contain exactly the pepper (at least 32 bytes, "
            "no surrounding whitespace or newline)"
        ) from None
    return pepper


def build_entry(
    token: str, pepper: str, *, principal_id: str, bound_agent_id: str
) -> dict[str, object]:
    """Build and validate one trace_reader-only registry entry."""
    entry: dict[str, object] = {
        "principal_id": principal_id,
        "bound_agent_id": bound_agent_id,
        "token_digest": compute_token_digest(token, pepper),
        "authorized_capabilities": [TRACE_READER_CAPABILITY],
        "active": True,
    }
    try:
        validate_principal_config_registry({principal_id: entry})
    except (ValueError, TypeError):
        raise MintError("principal id or bound agent id is not valid") from None
    if not verify_token(token, pepper, str(entry["token_digest"])):
        raise MintError("digest verification failed")
    return entry


def _errno_name(exc: OSError) -> str:
    """Name an OSError by errno only. The message text is never used."""
    return errno.errorcode.get(exc.errno, "unknown") if exc.errno is not None else "unknown"


def write_token_file(path: Path, token: str) -> None:
    """Create the token file exclusively with mode 0600 and write the token.

    On a write failure the partial file is removed. If that removal fails too,
    the original write failure is still reported, together with the cleanup
    failure and the path to remove by hand, because a partial token may remain
    on disk. Reports carry errno names and the operator-supplied path only:
    never the token, an exception message or a traceback.
    """
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, flags, 0o600)
    except FileExistsError:
        raise MintError("token output path already exists") from None
    except OSError:
        raise MintError("token output file cannot be created") from None
    failure: OSError | None = None
    try:
        stream = os.fdopen(fd, "w", encoding="utf-8", newline="")
    except OSError as exc:
        failure = exc
        try:
            os.close(fd)
        except OSError:
            pass
    else:
        try:
            with stream:
                stream.write(token)
                stream.flush()
                os.fsync(stream.fileno())
        except OSError as exc:
            failure = exc
    if failure is None:
        return
    try:
        path.unlink(missing_ok=True)
    except OSError as cleanup_failure:
        raise MintError(
            f"token output file cannot be written ({_errno_name(failure)}) and the "
            f"partial file could not be removed ({_errno_name(cleanup_failure)}); "
            f"remove it manually: {path}"
        ) from None
    raise MintError(
        f"token output file cannot be written ({_errno_name(failure)})"
    ) from None


def mint(
    pepper_file: Path,
    token_out: Path,
    *,
    principal_id: str = DEFAULT_PRINCIPAL_ID,
    bound_agent_id: str = DEFAULT_BOUND_AGENT_ID,
) -> dict[str, object]:
    """Mint one entry: token to ``token_out``, returned entry has the digest only."""
    pepper = read_pepper(pepper_file)
    token = secrets.token_urlsafe(32)
    entry = build_entry(
        token, pepper, principal_id=principal_id, bound_agent_id=bound_agent_id
    )
    write_token_file(token_out, token)
    return entry


def main(argv: Sequence[str] | None = None) -> int:
    # allow_abbrev=False: a secret mistakenly typed as "--pepper VALUE" or
    # "--token VALUE" must be refused, not silently read as a prefix of
    # "--pepper-file" or "--token-out" (which would leave it in argv).
    parser = argparse.ArgumentParser(
        description="Mint one trace_reader principal entry (no secret is printed).",
        allow_abbrev=False,
    )
    parser.add_argument("--pepper-file", required=True, type=Path)
    parser.add_argument("--token-out", required=True, type=Path)
    parser.add_argument("--principal-id", default=DEFAULT_PRINCIPAL_ID)
    parser.add_argument("--bound-agent-id", default=DEFAULT_BOUND_AGENT_ID)
    args = parser.parse_args(argv)
    try:
        entry = mint(
            args.pepper_file,
            args.token_out,
            principal_id=args.principal_id,
            bound_agent_id=args.bound_agent_id,
        )
    except MintError as exc:
        print(f"mint_trace_reader_principal: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(entry, separators=(",", ":")))
    print(
        f"mint_trace_reader_principal: token written to {args.token_out}",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
