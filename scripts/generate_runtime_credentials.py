#!/usr/bin/env python3
"""Generate and manage local authenticated-claim runtime credentials in .env.

The repository root `.env` is the supported default target. The `--env-file` option
is provided for isolated test suites and advanced local workflows. Callers should
never point `--env-file` at unrelated files as the target may be created or
replaced atomically with mode 0600.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import secrets
import stat
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
_CONTRACTS_DIR = REPO_ROOT / "packages" / "contracts" / "src"
_ORCHESTRATOR_DIR = REPO_ROOT / "services" / "orchestrator" / "src"

if str(_CONTRACTS_DIR) not in sys.path:
    sys.path.insert(0, str(_CONTRACTS_DIR))
if str(_ORCHESTRATOR_DIR) not in sys.path:
    sys.path.insert(0, str(_ORCHESTRATOR_DIR))

try:
    from orchestrator.domain.principal import (
        compute_token_digest,
        parse_master_secret,
        validate_principal_config_registry,
        verify_token,
    )
except ImportError as exc:
    raise RuntimeError(f"Failed to import required orchestrator domain security helpers: {exc}") from exc

SENTINEL_BEGIN = "# BEGIN TINY AGENT LAB MANAGED RUNTIME CREDENTIALS (do not edit)"
SENTINEL_END = "# END TINY AGENT LAB MANAGED RUNTIME CREDENTIALS"

MANAGED_KEYS = (
    "TASK_DELIVERY_MODE",
    "RUNTIME_CREDENTIAL_PEPPER",
    "ASSIGNMENT_PROOF_PEPPER",
    "RUNTIME_PRINCIPALS_JSON",
    "RUNTIME_TOKEN_RESEARCH_1",
    "RUNTIME_TOKEN_RESEARCH_2",
    "RUNTIME_TOKEN_ANALYSIS_1",
    "RUNTIME_TOKEN_WORKER",
)

PRINCIPAL_SPECS = (
    {
        "principal_id": "principal-worker-1",
        "bound_agent_id": "worker-1",
        "authorized_capabilities": ["general"],
        "token_key": "RUNTIME_TOKEN_WORKER",
    },
    {
        "principal_id": "principal-research-1",
        "bound_agent_id": "research-agent-1",
        "authorized_capabilities": ["research"],
        "token_key": "RUNTIME_TOKEN_RESEARCH_1",
    },
    {
        "principal_id": "principal-research-2",
        "bound_agent_id": "research-agent-2",
        "authorized_capabilities": ["research"],
        "token_key": "RUNTIME_TOKEN_RESEARCH_2",
    },
    {
        "principal_id": "principal-analysis-1",
        "bound_agent_id": "analysis-agent-1",
        "authorized_capabilities": ["analysis"],
        "token_key": "RUNTIME_TOKEN_ANALYSIS_1",
    },
)

# Detects assignments even with unusual whitespace or colon assignment operators (e.g. `VAR : = val`)
_VARIABLE_DEF_PATTERN = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?::\s*=|=|:=|\+=)")
_DISALLOWED_SECRET_CHARS_PATTERN = re.compile(r"[\s\"'\\$\n\r]")


class CredentialBootstrapError(RuntimeError):
    """Base error for runtime credential bootstrap failures."""


def check_supported_file_target(path: Path) -> None:
    """Ensure the target path is a regular file or can be created as one, refusing symlinks/specials."""
    if path.is_symlink():
        raise CredentialBootstrapError(f"Refusing to operate on symbolic link: {path.name}")

    if path.exists():
        if path.is_dir():
            raise CredentialBootstrapError(f"Target path is a directory, not a regular file: {path.name}")
        st = path.stat()
        if not stat.S_ISREG(st.st_mode):
            raise CredentialBootstrapError(f"Target path is an unsupported special file: {path.name}")
    else:
        parent = path.parent
        if not parent.exists():
            raise CredentialBootstrapError(f"Parent directory does not exist: {parent.name or '.'}")
        if not parent.is_dir():
            raise CredentialBootstrapError(f"Parent path is not a directory: {parent.name}")


def read_env_file_safe(path: Path) -> str:
    """Read target environment file safely, validating encoding and file type."""
    check_supported_file_target(path)
    try:
        raw_bytes = path.read_bytes()
    except OSError as exc:
        raise CredentialBootstrapError(f"Cannot read target file '{path.name}': {exc.strerror or exc}") from exc

    try:
        return raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise CredentialBootstrapError(f"Target file '{path.name}' contains non-UTF-8 undecodable content") from exc


def generate_credential_data() -> dict[str, str]:
    """Generate fresh, cryptographically secure runtime credentials adhering to contracts."""
    cred_pepper_bytes = secrets.token_bytes(32)
    proof_pepper_bytes = secrets.token_bytes(32)

    cred_pepper = base64.b64encode(cred_pepper_bytes).decode("ascii")
    proof_pepper = base64.b64encode(proof_pepper_bytes).decode("ascii")

    token_worker = secrets.token_urlsafe(32)
    token_res1 = secrets.token_urlsafe(32)
    token_res2 = secrets.token_urlsafe(32)
    token_ana1 = secrets.token_urlsafe(32)

    tokens = [token_worker, token_res1, token_res2, token_ana1]
    if len(set(tokens)) != 4:
        raise CredentialBootstrapError("Entropy generation collision: duplicate tokens generated")

    for val in (cred_pepper, proof_pepper, *tokens):
        if _DISALLOWED_SECRET_CHARS_PATTERN.search(val):
            raise CredentialBootstrapError("Generated secret contains disallowed character")

    principals_registry: dict[str, dict[str, Any]] = {}
    token_map = {
        "RUNTIME_TOKEN_WORKER": token_worker,
        "RUNTIME_TOKEN_RESEARCH_1": token_res1,
        "RUNTIME_TOKEN_RESEARCH_2": token_res2,
        "RUNTIME_TOKEN_ANALYSIS_1": token_ana1,
    }

    for spec in PRINCIPAL_SPECS:
        p_id = spec["principal_id"]
        t_key = spec["token_key"]
        token_val = token_map[t_key]
        digest = compute_token_digest(token_val, cred_pepper)
        principals_registry[p_id] = {
            "principal_id": p_id,
            "bound_agent_id": spec["bound_agent_id"],
            "authorized_capabilities": list(spec["authorized_capabilities"]),
            "token_digest": digest,
            "active": True,
        }

    principals_json = json.dumps(principals_registry, separators=(",", ":"))

    return {
        "TASK_DELIVERY_MODE": "authenticated_claim",
        "RUNTIME_CREDENTIAL_PEPPER": cred_pepper,
        "ASSIGNMENT_PROOF_PEPPER": proof_pepper,
        "RUNTIME_PRINCIPALS_JSON": principals_json,
        "RUNTIME_TOKEN_RESEARCH_1": token_res1,
        "RUNTIME_TOKEN_RESEARCH_2": token_res2,
        "RUNTIME_TOKEN_ANALYSIS_1": token_ana1,
        "RUNTIME_TOKEN_WORKER": token_worker,
    }


def format_managed_block(data: dict[str, str]) -> str:
    """Format the managed variables into a delimited block string with LF line endings."""
    lines = [
        SENTINEL_BEGIN,
        f"TASK_DELIVERY_MODE={data['TASK_DELIVERY_MODE']}",
        f"RUNTIME_CREDENTIAL_PEPPER={data['RUNTIME_CREDENTIAL_PEPPER']}",
        f"ASSIGNMENT_PROOF_PEPPER={data['ASSIGNMENT_PROOF_PEPPER']}",
        f"RUNTIME_PRINCIPALS_JSON={data['RUNTIME_PRINCIPALS_JSON']}",
        f"RUNTIME_TOKEN_RESEARCH_1={data['RUNTIME_TOKEN_RESEARCH_1']}",
        f"RUNTIME_TOKEN_RESEARCH_2={data['RUNTIME_TOKEN_RESEARCH_2']}",
        f"RUNTIME_TOKEN_ANALYSIS_1={data['RUNTIME_TOKEN_ANALYSIS_1']}",
        f"RUNTIME_TOKEN_WORKER={data['RUNTIME_TOKEN_WORKER']}",
        SENTINEL_END,
    ]
    return "\n".join(lines)


def locate_managed_block(lines: list[str]) -> tuple[int, int] | None:
    """Locate unique managed block delimiters, or raise if ambiguous/malformed."""
    begin_indices: list[int] = []
    end_indices: list[int] = []

    for idx, line in enumerate(lines):
        clean = line.rstrip("\r\n")
        if clean == SENTINEL_BEGIN:
            begin_indices.append(idx)
        elif clean == SENTINEL_END:
            end_indices.append(idx)

    if not begin_indices and not end_indices:
        return None

    if len(begin_indices) > 1:
        raise CredentialBootstrapError("Ambiguous managed block structure: duplicate BEGIN marker detected")
    if len(end_indices) > 1:
        raise CredentialBootstrapError("Ambiguous managed block structure: duplicate END marker detected")
    if len(begin_indices) != 1 or len(end_indices) != 1:
        raise CredentialBootstrapError("Ambiguous managed block structure: incomplete or unpaired marker detected")

    b_idx = begin_indices[0]
    e_idx = end_indices[0]

    if b_idx >= e_idx:
        raise CredentialBootstrapError("Ambiguous managed block structure: reversed or empty marker sequence")

    return b_idx, e_idx


def scan_outside_conflicts(lines: list[str], block_range: tuple[int, int] | None) -> list[str]:
    """Scan un-commented lines outside the managed block for conflicting managed variable definitions."""
    conflicts: list[str] = []
    for idx, line in enumerate(lines):
        if block_range is not None and block_range[0] <= idx <= block_range[1]:
            continue
        clean = line.strip()
        if not clean or clean.startswith("#"):
            continue
        match = _VARIABLE_DEF_PATTERN.match(line)
        if match:
            var_name = match.group(1)
            if var_name in MANAGED_KEYS and var_name not in conflicts:
                conflicts.append(var_name)
    return conflicts


def validate_managed_block_data(block_lines: list[str]) -> tuple[bool, dict[str, str], str | None]:
    """Validate completeness, schema, and cryptographic integrity of a managed block."""
    parsed: dict[str, str] = {}
    seen_keys: set[str] = set()

    for line in block_lines:
        clean = line.strip()
        if not clean or clean.startswith("#"):
            continue
        if "=" not in clean:
            return False, {}, "Malformed non-assignment line inside managed block"
        key, _, val = clean.partition("=")
        key = key.strip()
        val = val.strip()

        if key.startswith("export "):
            return False, {}, f"Export prefix is not allowed inside managed block: {key}"
        if key not in MANAGED_KEYS:
            return False, {}, f"Unexpected key inside managed block: {key}"
        if key in seen_keys:
            return False, {}, f"Duplicate key inside managed block: {key}"
        seen_keys.add(key)
        parsed[key] = val

    missing = set(MANAGED_KEYS) - seen_keys
    if missing:
        return False, {}, f"Missing required managed key(s): {', '.join(sorted(missing))}"

    if parsed["TASK_DELIVERY_MODE"] != "authenticated_claim":
        return False, {}, f"Invalid TASK_DELIVERY_MODE: expected 'authenticated_claim', got '{parsed['TASK_DELIVERY_MODE']}'"

    cred_pepper = parsed["RUNTIME_CREDENTIAL_PEPPER"]
    proof_pepper = parsed["ASSIGNMENT_PROOF_PEPPER"]

    if not cred_pepper or _DISALLOWED_SECRET_CHARS_PATTERN.search(cred_pepper):
        return False, {}, "RUNTIME_CREDENTIAL_PEPPER contains disallowed characters or whitespace"
    if not proof_pepper or _DISALLOWED_SECRET_CHARS_PATTERN.search(proof_pepper):
        return False, {}, "ASSIGNMENT_PROOF_PEPPER contains disallowed characters or whitespace"

    try:
        parse_master_secret(cred_pepper)
    except Exception as exc:  # noqa: BLE001
        return False, {}, f"Invalid RUNTIME_CREDENTIAL_PEPPER: {exc}"

    try:
        parse_master_secret(proof_pepper)
    except Exception as exc:  # noqa: BLE001
        return False, {}, f"Invalid ASSIGNMENT_PROOF_PEPPER: {exc}"

    try:
        raw_principals = json.loads(parsed["RUNTIME_PRINCIPALS_JSON"])
    except Exception:  # noqa: BLE001
        return False, {}, "RUNTIME_PRINCIPALS_JSON is not valid JSON"

    try:
        validated_registry = validate_principal_config_registry(raw_principals)
    except Exception as exc:  # noqa: BLE001
        return False, {}, f"RUNTIME_PRINCIPALS_JSON failed registry validation: {exc}"

    expected_p_ids = {spec["principal_id"] for spec in PRINCIPAL_SPECS}
    if set(validated_registry.keys()) != expected_p_ids:
        return False, {}, "RUNTIME_PRINCIPALS_JSON principal IDs do not match approved specification"

    for spec in PRINCIPAL_SPECS:
        p_id = spec["principal_id"]
        cfg = validated_registry[p_id]
        if cfg["bound_agent_id"] != spec["bound_agent_id"]:
            return False, {}, f"bound_agent_id mismatch for principal {p_id}"
        if list(cfg["authorized_capabilities"]) != spec["authorized_capabilities"]:
            return False, {}, f"authorized_capabilities mismatch for principal {p_id}"
        if not cfg["active"]:
            return False, {}, f"Principal {p_id} is not active"

    tokens = [
        parsed["RUNTIME_TOKEN_WORKER"],
        parsed["RUNTIME_TOKEN_RESEARCH_1"],
        parsed["RUNTIME_TOKEN_RESEARCH_2"],
        parsed["RUNTIME_TOKEN_ANALYSIS_1"],
    ]
    if len(set(tokens)) != 4:
        return False, {}, "Duplicate or empty runtime token values detected"

    for tok in tokens:
        if not tok or _DISALLOWED_SECRET_CHARS_PATTERN.search(tok):
            return False, {}, "Runtime token contains disallowed characters or whitespace"

    token_by_principal = {
        "principal-worker-1": parsed["RUNTIME_TOKEN_WORKER"],
        "principal-research-1": parsed["RUNTIME_TOKEN_RESEARCH_1"],
        "principal-research-2": parsed["RUNTIME_TOKEN_RESEARCH_2"],
        "principal-analysis-1": parsed["RUNTIME_TOKEN_ANALYSIS_1"],
    }

    for p_id, tok in token_by_principal.items():
        expected_digest = validated_registry[p_id]["token_digest"]
        recomputed = compute_token_digest(tok, cred_pepper)
        if recomputed != expected_digest:
            return False, {}, f"Token digest verification mismatch for {p_id}"
        if not verify_token(tok, cred_pepper, expected_digest):
            return False, {}, f"verify_token failed for {p_id}"

    return True, parsed, None


def atomic_write_env(target_path: Path, content: str) -> None:
    """Atomically write content to target_path with mode 0600, handling filesystem errors cleanly."""
    check_supported_file_target(target_path)
    directory = target_path.parent
    try:
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    except OSError as exc:
        raise CredentialBootstrapError(f"Cannot create or access directory '{directory.name}': {exc.strerror or exc}") from exc

    try:
        descriptor, temp_name = tempfile.mkstemp(prefix=f".{target_path.name}.", dir=directory)
    except OSError as exc:
        raise CredentialBootstrapError(f"Cannot create temporary file in '{directory.name}': {exc.strerror or exc}") from exc

    temp_path = Path(temp_name)
    opened = False
    try:
        os.fchmod(descriptor, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            opened = True
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp_path, target_path)
        os.chmod(target_path, 0o600)
    except OSError as exc:
        raise CredentialBootstrapError(f"Failed to atomically write target file '{target_path.name}': {exc.strerror or exc}") from exc
    finally:
        if not opened:
            try:
                os.close(descriptor)
            except OSError:
                pass
        temp_path.unlink(missing_ok=True)


def check_file_mode_0600(path: Path) -> bool:
    """Check if file permissions are exactly 0600."""
    if not path.exists():
        return False
    mode = stat.S_IMODE(path.stat().st_mode)
    return mode == 0o600


def run_status(env_path: Path) -> int:
    """Print non-secret status summary without leaking secret values or digests."""
    check_supported_file_target(env_path)

    if not env_path.exists():
        print("Runtime credentials status: absent (.env file does not exist)")
        return 0

    mode_0600 = check_file_mode_0600(env_path)
    content = read_env_file_safe(env_path)
    lines = content.splitlines(keepends=True)

    try:
        block_range = locate_managed_block(lines)
    except CredentialBootstrapError as exc:
        print(f"Runtime credentials status: invalid ({exc})")
        print(f"File permissions 0600: {'yes' if mode_0600 else 'no'}")
        return 1

    if block_range is None:
        print("Runtime credentials status: absent (no managed block in .env)")
        print(f"File permissions 0600: {'yes' if mode_0600 else 'no'}")
        return 0

    conflicts = scan_outside_conflicts(lines, block_range)
    if conflicts:
        print(f"Runtime credentials status: invalid (conflicting variables outside block: {', '.join(conflicts)})")
        print(f"File permissions 0600: {'yes' if mode_0600 else 'no'}")
        return 1

    block_lines = [lines[i] for i in range(block_range[0] + 1, block_range[1])]
    is_valid, parsed, err_msg = validate_managed_block_data(block_lines)

    if not is_valid:
        print(f"Runtime credentials status: invalid ({err_msg})")
        print(f"File permissions 0600: {'yes' if mode_0600 else 'no'}")
        return 1

    print("Runtime credentials status: valid")
    print(f"File permissions 0600: {'yes' if mode_0600 else 'no'}")
    print(f"TASK_DELIVERY_MODE: {parsed['TASK_DELIVERY_MODE']}")
    print("Principals:")
    for spec in PRINCIPAL_SPECS:
        p_id = spec["principal_id"]
        b_agent = spec["bound_agent_id"]
        caps = spec["authorized_capabilities"]
        print(f"  - {p_id}: bound_agent_id={b_agent}, capabilities={caps}, active=True")

    return 0


def run_bootstrap(env_path: Path, *, rotate: bool = False, remove: bool = False) -> int:
    """Execute default generation, --rotate, or --remove with strict fail-closed validation."""
    check_supported_file_target(env_path)

    if remove:
        if not env_path.exists():
            raise CredentialBootstrapError("Cannot remove runtime credentials: .env file does not exist")
        content = read_env_file_safe(env_path)
        lines = content.splitlines(keepends=True)
        block_range = locate_managed_block(lines)
        if block_range is None:
            raise CredentialBootstrapError("Cannot remove runtime credentials: no managed block found")
        conflicts = scan_outside_conflicts(lines, block_range)
        if conflicts:
            raise CredentialBootstrapError(
                f"Conflicting managed variable(s) found outside managed block: {', '.join(conflicts)}"
            )

        b_idx, e_idx = block_range
        new_lines = lines[:b_idx] + lines[e_idx + 1 :]
        new_content = "".join(new_lines)
        if new_content and not new_content.endswith("\n"):
            new_content += "\n"
        atomic_write_env(env_path, new_content)
        print("Removed Tiny Agent Lab managed runtime credentials block from .env")
        return 0

    if not env_path.exists():
        if rotate:
            raise CredentialBootstrapError("Cannot rotate: no existing managed credentials found. Run without --rotate first.")
        cred_data = generate_credential_data()
        block_str = format_managed_block(cred_data) + "\n"
        atomic_write_env(env_path, block_str)
        print("Created .env with Tiny Agent Lab managed runtime credentials")
        return 0

    content = read_env_file_safe(env_path)
    lines = content.splitlines(keepends=True)
    block_range = locate_managed_block(lines)
    conflicts = scan_outside_conflicts(lines, block_range)
    if conflicts:
        raise CredentialBootstrapError(
            f"Conflicting managed variable(s) found outside managed block: {', '.join(conflicts)}"
        )

    if block_range is None:
        if rotate:
            raise CredentialBootstrapError("Cannot rotate: no existing managed credentials found. Run without --rotate first.")
        cred_data = generate_credential_data()
        block_str = format_managed_block(cred_data)

        if content and not content.endswith("\n"):
            new_content = content + "\n\n" + block_str + "\n"
        elif content and content.endswith("\n"):
            new_content = content + "\n" + block_str + "\n"
        else:
            new_content = block_str + "\n"

        atomic_write_env(env_path, new_content)
        print("Appended Tiny Agent Lab managed runtime credentials to .env")
        return 0

    b_idx, e_idx = block_range
    block_lines = [lines[i] for i in range(b_idx + 1, e_idx)]

    if rotate:
        cred_data = generate_credential_data()
        new_block = format_managed_block(cred_data).splitlines(keepends=True)
        new_block_with_newline = [line if line.endswith("\n") else line + "\n" for line in new_block]
        new_lines = lines[:b_idx] + new_block_with_newline + lines[e_idx + 1 :]
        new_content = "".join(new_lines)
        if not new_content.endswith("\n"):
            new_content += "\n"
        atomic_write_env(env_path, new_content)
        print("Rotated Tiny Agent Lab managed runtime credentials in .env")
        return 0

    is_valid, _, err_msg = validate_managed_block_data(block_lines)
    if not is_valid:
        raise CredentialBootstrapError(
            f"Existing managed credentials block is invalid ({err_msg}). Run with --rotate to regenerate."
        )

    print("Existing Tiny Agent Lab managed runtime credentials valid (use --rotate to regenerate)")
    return 0


def main(argv: Sequence[str] | None = None, env_path: Path | None = None) -> int:
    """CLI entrypoint."""
    parser = argparse.ArgumentParser(
        description="Bootstrap and manage local authenticated-claim runtime credentials in .env."
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--status",
        action="store_true",
        help="Report status of managed runtime credentials without printing secret values",
    )
    group.add_argument(
        "--rotate",
        action="store_true",
        help="Rotate managed runtime credentials with freshly generated keys",
    )
    group.add_argument(
        "--remove",
        action="store_true",
        help="Remove managed runtime credentials block from .env",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help=(
            "Target environment file path. Defaults to repository .env. "
            "--env-file is intended for isolated tests and advanced local use. "
            "The specified target may be created or replaced; callers should not "
            "point it at unrelated files."
        ),
    )

    args = parser.parse_args(argv)
    target_env = env_path or args.env_file or (REPO_ROOT / ".env")

    try:
        if args.status:
            return run_status(target_env)
        return run_bootstrap(target_env, rotate=args.rotate, remove=args.remove)
    except CredentialBootstrapError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
