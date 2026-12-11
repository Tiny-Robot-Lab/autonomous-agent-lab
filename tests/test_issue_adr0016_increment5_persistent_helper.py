"""Offline tests for the ADR-0016 Increment 5 persistent root-owned helper amendment.

Covers filesystem trust, self-identity, request channel framing, authorization
lifecycle, replay/crash-consistency ordering, audit non-secrecy, inert admin
planners/templates, and negative authority checks. No test touches a live host,
SSH, sudoers, Docker daemon, or production path.
"""

from __future__ import annotations

import hashlib
import io
import json
import multiprocessing
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import urllib.error
from pathlib import Path
from typing import Any

import pytest

from scripts import candidate_preprod_recovery as rec
from scripts import generate_redis_secrets as gen_secrets
from scripts import recovery_helper_admin as admin
from scripts import tiny_agent_lab_preprod_recovery_helper as helper_mod
from scripts import tiny_agent_lab_preprod_recovery_helper_launcher as launcher_mod
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_NETWORK,
    EXPECTED_RESOLVED_REDIS_VOLUME,
    GuardError,
    assess_host_secret_root,
)

CANDIDATE_ID = "20261209-3e916a199306-r48243252383"
MANIFEST_SHA = "6d0ae1be6166f8f690390b7b9ae4df712aa7cb774d456bda57530caf277ee66b"
SOURCE_COMMIT = "73a3510018503a3ceb5aa9bd77ebc00e21ff65b6"


def _has_safe_ancestors(path: Path) -> bool:
    real = Path(os.path.realpath(path))
    cur = Path("/")
    for part in ("", *real.parts[1:]):
        cur = cur / part if part else cur
        st = os.stat(cur)
        if st.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
            return False
    return True


@pytest.fixture
def safe_tmp_path(tmp_path: Path) -> Any:
    """Return a temp directory whose ancestor chain has no group/world-write bits."""
    if _has_safe_ancestors(tmp_path):
        yield tmp_path
        return
    for cand in (
        os.environ.get("RUNNER_TEMP"),
        os.environ.get("XDG_RUNTIME_DIR"),
        str(Path.home()),
    ):
        if not cand:
            continue
        cand_p = Path(os.path.realpath(cand))
        if (
            cand_p.is_dir()
            and os.access(cand_p, os.W_OK | os.X_OK)
            and _has_safe_ancestors(cand_p)
        ):
            created = Path(tempfile.mkdtemp(prefix="tal-pytest-", dir=str(cand_p)))
            os.chmod(created, 0o700)
            try:
                yield created
            finally:
                shutil.rmtree(created, ignore_errors=True)
            return
    pytest.fail(
        f"No temporary directory without group/world-writable ancestors (tmp_path={tmp_path})"
    )


def _make_runtime(
    tmp_path: Path,
    *,
    now_iso: str = "2026-12-09T20:05:00Z",
    cmd_runner: Any = None,
    http_caller: Any = None,
    pre_exec_hook: Any = None,
    io_fault_hook: Any = None,
    docker_bin: str = helper_mod.DEFAULT_DOCKER_BIN,
    trusted_uid: int | None = None,
    trusted_gid: int | None = None,
    accepted_ancestor_uids: frozenset[int] | None = None,
    accepted_deployment_uids: frozenset[int] | None = None,
    require_root_euid: bool = False,
) -> tuple[helper_mod.HelperRuntime, Path, dict[str, Any]]:
    root = Path(os.path.realpath(tmp_path)) / "sim-host"
    bundle_dir = root / "opt" / "deployments" / CANDIDATE_ID
    bundle_dir.mkdir(parents=True)
    compose_path = bundle_dir / "compose.release.yaml"
    compose_path.write_text("services: {}\n")
    env_path = bundle_dir / ".env"
    env_path.write_text("APP_ENV=preprod\n")
    os.chmod(env_path, 0o600)

    secret_root = root / "opt" / "secrets" / "redis"
    gen_id = "a" * 32
    gen_dir = secret_root / "generations" / gen_id
    gen_dir.mkdir(parents=True)
    os.chmod(secret_root / "generations", 0o700)
    os.chmod(gen_dir, 0o700)
    meta = {
        "generation_id": gen_id,
        "identity_generations": {k: gen_id for k in helper_mod.REDIS_IDENTITIES},
    }
    meta_path = gen_dir / "generation.json"
    meta_path.write_text(json.dumps(meta))
    os.chmod(meta_path, 0o600)
    for ident in helper_mod.REDIS_IDENTITIES:
        leaf = gen_dir / ident
        leaf.write_text("R" * 40)
        os.chmod(leaf, 0o600)
    os.symlink(f"generations/{gen_id}", secret_root / "current")

    uid = os.getuid() if trusted_uid is None else trusted_uid
    gid = os.getgid() if trusted_gid is None else trusted_gid
    ancestors = frozenset({0, uid}) if accepted_ancestor_uids is None else accepted_ancestor_uids
    dep_uids = frozenset({0, uid}) if accepted_deployment_uids is None else accepted_deployment_uids
    rt = helper_mod.HelperRuntime(
        launcher_path=str(root / "usr" / "local" / "libexec" / "recovery-helper"),
        helper_source_path=str(root / "usr" / "local" / "libexec" / "recovery-helper.py"),
        identity_path=str(root / "etc" / "recovery" / "helper-identity.json"),
        state_root=str(root / "var" / "lib" / "recovery"),
        docker_bin=docker_bin,
        trusted_uid=uid,
        trusted_gid=gid,
        accepted_ancestor_uids=ancestors,
        accepted_deployment_uids=dep_uids,
        require_root_euid=require_root_euid,
        now_fn=lambda: now_iso,
        cmd_runner=cmd_runner,
        http_caller=http_caller,
        pre_exec_hook=pre_exec_hook,
        io_fault_hook=io_fault_hook,
    )
    deployment = {
        "compose_project": EXPECTED_COMPOSE_PROJECT,
        "redis_volume": EXPECTED_RESOLVED_REDIS_VOLUME,
        "redis_container": f"{EXPECTED_COMPOSE_PROJECT}-redis-1",
        "network": EXPECTED_RESOLVED_NETWORK,
        "bundle_root": str(bundle_dir),
        "compose_file": str(compose_path),
        "deployment_root": str(root / "opt"),
        "secret_root": str(secret_root),
        "target_env_file": str(env_path),
        "expected_uid": uid,
        "expected_gid": gid,
        "allow_env_0640": False,
    }
    return rt, root, deployment


def _install_and_authorize(
    tmp_path: Path,
    *,
    op_class: str = "same_candidate_recovery",
    now_iso: str = "2026-12-09T20:05:00Z",
    created_at: str = "2026-12-09T20:00:00Z",
    not_before: str | None = None,
    ttl_seconds: int | None = None,
    max_requests: int | None = None,
    cmd_runner: Any = None,
    http_caller: Any = None,
    io_fault_hook: Any = None,
) -> tuple[helper_mod.HelperRuntime, Path, dict[str, Any], dict[str, Any], str]:
    rt, root, deployment = _make_runtime(
        tmp_path,
        now_iso=now_iso,
        cmd_runner=cmd_runner,
        http_caller=http_caller,
        io_fault_hook=io_fault_hook,
    )
    admin.install_helper_offline(
        launcher_bytes=rec.HELPER_LAUNCHER_BYTES,
        reviewed_launcher_sha256=rec.HELPER_LAUNCHER_SHA256,
        source_bytes=rec.HELPER_SOURCE_BYTES,
        reviewed_helper_sha256=rec.HELPER_SOURCE_SHA256,
        source_commit=SOURCE_COMMIT,
        installation_generation=1,
        installed_at=created_at,
        installed_by="tom",
        runtime=rt,
    )
    auth, nonce = admin.create_authorization(
        runtime=rt,
        authorization_id="auth-session-0001",
        candidate_id=CANDIDATE_ID,
        manifest_sha256=MANIFEST_SHA,
        helper_sha256=rec.HELPER_SOURCE_SHA256,
        operation_class=op_class,
        created_by="tom",
        deployment=deployment,
        created_at=created_at,
        not_before=not_before,
        ttl_seconds=ttl_seconds,
        max_requests=max_requests,
    )
    return rt, root, deployment, auth, nonce


def _req_payload(
    *,
    auth_id: str = "auth-session-0001",
    nonce: str,
    request_id: str = "req-item-0001",
    operation: str = "compose-config",
    candidate_id: str = CANDIDATE_ID,
    manifest_sha256: str = MANIFEST_SHA,
    helper_sha256: str = rec.HELPER_SOURCE_SHA256,
    operands: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "schema_version": rec.HELPER_REQUEST_SCHEMA_VERSION,
        "protocol": rec.HELPER_PROTOCOL_VERSION,
        "authorization_id": auth_id,
        "authorization_nonce": nonce,
        "request_id": request_id,
        "operation": operation,
        "candidate_id": candidate_id,
        "manifest_sha256": manifest_sha256,
        "helper_sha256": helper_sha256,
        "inner_timeout": 20,
        "operands": operands if operands is not None else {"project": EXPECTED_COMPOSE_PROJECT},
    }


def _ok_cmd_runner(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
    assert argv[0] == helper_mod.DEFAULT_DOCKER_BIN
    if argv[1:3] == ["version", "--format"] or argv[:2] == ["/usr/bin/docker", "version"]:
        return 0, json.dumps({"Server": {"Os": "linux", "Arch": "arm64"}}), ""
    if argv[:3] == ["/usr/bin/docker", "compose", "version"]:
        return 0, "2.29.0\n", ""
    if "config" in argv:
        return 0, json.dumps({"name": EXPECTED_COMPOSE_PROJECT, "services": {}}), ""
    return 0, "{}", ""


def _ok_http_caller(
    method: str, path: str, *, timeout_seconds: int, body_bytes: bytes | None = None
) -> tuple[int, object]:
    return 200, {"status": "ok"}


def _run_frame(rt: helper_mod.HelperRuntime, payload: dict[str, Any]) -> tuple[int, dict[str, Any]]:
    frame = rec.encode_request_frame(payload)
    code, out = helper_mod.handle_stdin_bytes(frame, runtime=rt)
    return code, json.loads(out.decode("utf-8"))


# --- 1. Fixed sudo / CLI argument / shell / path / env refusals ----------------

def test_negative_arbitrary_sudo_and_helper_cli_arguments(tmp_path: Path) -> None:
    # Arbitrary sudo / interpreter / alternate path / argument forms refused.
    for bad_remote in (
        ["sudo", "sh"],
        ["sudo", "python3", "-I", "-"],
        ["sudo", "docker", "ps"],
        ["sudo", "env", "FOO=bar", rec.HELPER_INSTALLED_PATH],
        ["sudo", "-n", "--", "/tmp/evil-helper"],
        ["sudo", "-n", "--", rec.HELPER_INSTALLED_PATH, "--extra-arg"],
        ["python3", "-I", "/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper"],
        ["env", "FOO=bar", rec.HELPER_INSTALLED_PATH],
    ):
        with pytest.raises(rec.RecoveryError):
            rec.validate_remote_argv(bad_remote)

    ssh_chk = rec.SystemSSHRunner(ssh_target="ubuntu@home-core-dev.example")
    with pytest.raises(rec.RecoveryError):
        ssh_chk.run("ubuntu@home-core-dev.example", ["/bin/sh", "-c", "id"], timeout_seconds=30)

    # Real helper subprocess refuses any CLI argument before touching host state.
    proc = subprocess.run(
        [sys.executable, "-I", str(rec.HELPER_SOURCE_PATH), "--unexpected-arg"],
        input=b"{}\n",
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert proc.returncode == 1
    resp = json.loads(proc.stdout.decode("utf-8"))
    assert resp["status"] == "authorization_refusal"
    assert "no command-line arguments" in resp["error"]

    # SystemSSHRunner.run refuses all arbitrary remote commands.
    ssh = rec.SystemSSHRunner(ssh_target="ubuntu@home-core-dev.example")
    with pytest.raises(rec.RecoveryError):
        ssh.run("ubuntu@home-core-dev.example", ["sudo", "docker", "ps"], timeout_seconds=30)


def test_negative_request_channel_forbidden_fields_and_framing(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    rt, _, _, _, nonce = _install_and_authorize(tmp_path, cmd_runner=_ok_cmd_runner)
    base = _req_payload(nonce=nonce)

    # Forbidden top-level keys (executable, shell, python, docker/compose argv, path, env, cwd).
    for bad_key in (
        "executable",
        "shell",
        "python",
        "docker_argv",
        "compose_argv",
        "path",
        "env",
        "environment",
        "working_dir",
        "cwd",
        "read_file",
        "write_file",
        "unknown_field",
    ):
        with pytest.raises(rec.RecoveryError):
            rec.encode_request_frame(dict(base, **{bad_key: "x"}))

    # Forbidden path / env / arbitrary selection inside operands.
    for bad_op in (
        {"bundle_root": "/tmp/evil"},
        {"compose_file": "/tmp/evil/compose.yaml"},
        {"deployment_root": "/tmp/evil"},
        {"secret_root": "/tmp/evil"},
        {"target_env_file": "/etc/shadow"},
        {"path": "../escape"},
        {"env": {"LD_PRELOAD": "/tmp/evil.so"}},
        {"working_directory": "/tmp"},
        {"docker_argv": ["ps"]},
        {"inspect_kind": "container", "inspect_target": "/etc/passwd"},
        {"inspect_kind": "volume", "inspect_target": "../secret"},
    ):
        bad_payload = dict(base, operation="inspect" if "inspect_kind" in bad_op else "compose-config")
        bad_payload["operands"] = bad_op
        with pytest.raises(rec.RecoveryError):
            rec.encode_request_frame(bad_payload)

    # Raw stdin frame attacks directly against the helper:
    valid_bytes = rec.encode_request_frame(base)
    # 1. Duplicate JSON key
    dup_bytes = valid_bytes[:-2] + b',"operation":"service-stop"}\n'
    code, resp = helper_mod.handle_stdin_bytes(dup_bytes, runtime=rt)
    assert code == 1 and json.loads(resp)["status"] == "authorization_refusal"
    # 2. Multiple request frames / trailing bytes
    for bad_frame in (
        valid_bytes + valid_bytes,
        valid_bytes + b"trailing",
        valid_bytes.rstrip(b"\n"),
        b"X" * (helper_mod.MAX_REQUEST_BYTES + 10) + b"\n",
        valid_bytes.replace(b"compose-config", b"compose\x00config"),
    ):
        c2, r2 = helper_mod.handle_stdin_bytes(bad_frame, runtime=rt)
        assert c2 == 1 and json.loads(r2)["status"] == "authorization_refusal"

    # 3. Unknown / generic operations refused
    for bad_op_name in (
        "run",
        "exec",
        "shell",
        "python",
        "docker",
        "compose",
        "read-file",
        "write-file",
    ):
        raw_bad = (
            json.dumps(dict(base, operation=bad_op_name), sort_keys=True, separators=(",", ":"))
            + "\n"
        ).encode("utf-8")
        c3, r3 = helper_mod.handle_stdin_bytes(raw_bad, runtime=rt)
        assert c3 == 1 and json.loads(r3)["status"] == "authorization_refusal"

    # 4. Secret-bearing field inside operands refused
    secret_req = dict(base, operands={"project": EXPECTED_COMPOSE_PROJECT, "task_id": "RUNTIME_TOKEN_WORKER"})
    with pytest.raises(rec.RecoveryError):
        rec.encode_request_frame(secret_req)
    raw_secret = (
        json.dumps(secret_req, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    c4, r4 = helper_mod.handle_stdin_bytes(raw_secret, runtime=rt)
    assert c4 == 1 and json.loads(r4)["status"] == "authorization_refusal"


# --- 2. Filesystem trust & helper self-identity failures -----------------------

def test_negative_production_runtime_rejects_non_root_paths(tmp_path: Path) -> None:
    prod_rt = helper_mod.HelperRuntime.production()
    assert prod_rt.trusted_uid == 0 and prod_rt.trusted_gid == 0
    assert prod_rt.launcher_path == "/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper"
    assert prod_rt.helper_source_path == "/usr/local/libexec/tiny-agent-lab-preprod-recovery-helper.py"
    assert prod_rt.identity_path == "/etc/tiny-agent-lab-preprod-recovery/helper-identity.json"
    assert prod_rt.state_root == "/var/lib/tiny-agent-lab-preprod-recovery"
    assert prod_rt.docker_bin == "/usr/bin/docker"
    # On macOS/unprivileged dev host, production runtime fails closed (never trusts non-root).
    code, out = helper_mod.handle_stdin_bytes(b"{}\n", runtime=prod_rt)
    assert code == 1
    assert json.loads(out)["status"] != "success"


def test_negative_filesystem_trust_symlinks_hardlinks_modes_and_ancestors(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    rt, _, _, _, nonce = _install_and_authorize(tmp_path, cmd_runner=_ok_cmd_runner)
    payload = _req_payload(nonce=nonce, request_id="req-fs-0001")

    # 1. Symlink at helper launcher and helper source refused
    exec_p = Path(rt.launcher_path)
    exec_real = exec_p.with_name("helper.real")
    exec_p.rename(exec_real)
    os.symlink(exec_real, exec_p)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "symlink" in r["error"]
    exec_p.unlink()
    exec_real.rename(exec_p)

    src_p = Path(rt.helper_source_path)
    src_real = src_p.with_name("helper.py.real")
    src_p.rename(src_real)
    os.symlink(src_real, src_p)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "symlink" in r["error"]
    src_p.unlink()
    src_real.rename(src_p)

    # 2. Hard-linked launcher and helper source (nlink == 2) refused
    hard_exec = exec_p.with_name("helper.hard")
    os.link(exec_p, hard_exec)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "hard-linked" in r["error"]
    hard_exec.unlink()

    hard_src = src_p.with_name("helper.py.hard")
    os.link(src_p, hard_src)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "hard-linked" in r["error"]
    hard_src.unlink()

    # 3. Symlink at identity file refused
    id_p = Path(rt.identity_path)
    id_real = id_p.with_name("id.real")
    id_p.rename(id_real)
    os.symlink(id_real, id_p)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "symlink" in r["error"]
    id_p.unlink()
    id_real.rename(id_p)

    # 4. Hard-linked identity file refused
    hard_id = id_p.with_name("id.hard")
    os.link(id_p, hard_id)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "hard-linked" in r["error"]
    hard_id.unlink()

    # 5. Symlink at authorization record refused
    auth_p = Path(rt.state_root) / "authorizations" / "auth-session-0001.json"
    auth_real = auth_p.with_name("auth.real")
    auth_p.rename(auth_real)
    os.symlink(auth_real, auth_p)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "symlink" in r["error"]
    auth_p.unlink()
    auth_real.rename(auth_p)

    # 6. Hard-linked authorization record refused
    hard_auth = auth_p.with_name("auth.hard")
    os.link(auth_p, hard_auth)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "hard-linked" in r["error"]
    hard_auth.unlink()

    # 7. Group/world-writable ancestor refused
    exec_parent = exec_p.parent
    orig_mode = stat.S_IMODE(os.stat(exec_parent).st_mode)
    os.chmod(exec_parent, 0o775)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "writable" in r["error"]
    os.chmod(exec_parent, orig_mode)

    # 8. Untrusted ancestor owner refused
    rt_strict = helper_mod.HelperRuntime(
        launcher_path=rt.launcher_path,
        helper_source_path=rt.helper_source_path,
        identity_path=rt.identity_path,
        state_root=rt.state_root,
        docker_bin=rt.docker_bin,
        trusted_uid=rt.trusted_uid,
        trusted_gid=rt.trusted_gid,
        accepted_ancestor_uids=frozenset({0}),
        accepted_deployment_uids=frozenset({0}),
        require_root_euid=False,
        now_fn=rt.now_fn,
        cmd_runner=_ok_cmd_runner,
    )
    c, r = _run_frame(rt_strict, payload)
    assert c == 1 and "untrusted ancestor" in r["error"]


def test_negative_identity_digest_missing_malformed_and_generation_drift(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    rt, _, _, _, nonce = _install_and_authorize(tmp_path, cmd_runner=_ok_cmd_runner)
    payload = _req_payload(nonce=nonce, request_id="req-id-0001")

    # 1. Helper launcher OR helper source bytes modified -> digest mismatch
    exec_p = Path(rt.launcher_path)
    orig_launcher_bytes = exec_p.read_bytes()
    exec_p.write_bytes(orig_launcher_bytes + b"# tampered\n")
    os.chmod(exec_p, 0o755)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "digest mismatch" in r["error"]
    exec_p.write_bytes(orig_launcher_bytes)
    os.chmod(exec_p, 0o755)

    src_p = Path(rt.helper_source_path)
    orig_src_bytes = src_p.read_bytes()
    src_p.write_bytes(orig_src_bytes + b"# tampered\n")
    os.chmod(src_p, 0o644)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "digest mismatch" in r["error"]
    src_p.write_bytes(orig_src_bytes)
    os.chmod(src_p, 0o644)

    # 2. Malformed helper-identity.json
    id_p = Path(rt.identity_path)
    orig_id = id_p.read_text()
    id_p.write_text("{broken json")
    os.chmod(id_p, 0o600)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "malformed JSON" in r["error"]

    # 3. Missing helper-identity.json
    id_p.unlink()
    c, r = _run_frame(rt, payload)
    assert c == 1 and "helper_identity" in r["error"]
    id_p.write_text(orig_id)
    os.chmod(id_p, 0o600)

    # 4. Inconsistent installation_generation in state/installation.json
    inst_p = Path(rt.state_root) / "state" / "installation.json"
    inst_doc = json.loads(inst_p.read_text())
    inst_doc["installation_generation"] = 99
    inst_p.write_text(json.dumps(inst_doc))
    os.chmod(inst_p, 0o600)
    c, r = _run_frame(rt, payload)
    assert c == 1 and "inconsistent" in r["error"]


# --- 3. Authorization, replay, expiry, revocation, helper replacement --------

def test_negative_authorization_bindings_expiry_revocation_exhaustion_replay(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    # Read-only authorization refuses mutation & local-http-post
    rt_ro, _, _, _, nonce_ro = _install_and_authorize(
        tmp_path / "ro",
        op_class="read_only_inspection",
        cmd_runner=_ok_cmd_runner,
        http_caller=_ok_http_caller,
    )
    for forbidden_op, ops in (
        ("service-stop", {"project": EXPECTED_COMPOSE_PROJECT, "service": "worker"}),
        ("local-http-post", {"project": EXPECTED_COMPOSE_PROJECT, "local_endpoint": "tasks-create"}),
    ):
        c, r = _run_frame(
            rt_ro,
            _req_payload(
                nonce=nonce_ro,
                request_id=f"req-ro-{forbidden_op}",
                operation=forbidden_op,
                operands=ops,
            ),
        )
        assert c == 1 and r["status"] == "authorization_refusal"

    # Verify raw nonce is NOT stored in authorization file
    auth_file = Path(rt_ro.state_root) / "authorizations" / "auth-session-0001.json"
    assert nonce_ro not in auth_file.read_text()

    # Candidate, manifest, helper digest, nonce mismatches
    rt, _, dep, _, nonce = _install_and_authorize(
        tmp_path / "rec",
        op_class="same_candidate_recovery",
        now_iso="2026-12-09T20:05:00Z",
        created_at="2026-12-09T20:00:00Z",
        not_before="2026-12-09T20:01:00Z",
        max_requests=2,
        cmd_runner=_ok_cmd_runner,
    )
    for idx, mut in enumerate(
        (
            {"candidate_id": "other-candidate"},
            {"manifest_sha256": "0" * 64},
            {"helper_sha256": "0" * 64},
            {"authorization_nonce": "Z" * 44},
        ),
        start=1,
    ):
        bad = _req_payload(nonce=nonce, request_id=f"req-mismatch-{idx}")
        bad.update(mut)
        c, r = _run_frame(rt, bad)
        assert c == 1 and r["status"] == "authorization_refusal"

    # Not-yet-valid authorization
    rt_early = helper_mod.HelperRuntime(
        launcher_path=rt.launcher_path,
        helper_source_path=rt.helper_source_path,
        identity_path=rt.identity_path,
        state_root=rt.state_root,
        docker_bin=rt.docker_bin,
        trusted_uid=rt.trusted_uid,
        trusted_gid=rt.trusted_gid,
        accepted_ancestor_uids=rt.accepted_ancestor_uids,
        accepted_deployment_uids=rt.accepted_deployment_uids,
        require_root_euid=False,
        now_fn=lambda: "2026-12-09T20:00:30Z",
        cmd_runner=_ok_cmd_runner,
    )
    c, r = _run_frame(rt_early, _req_payload(nonce=nonce, request_id="req-early-0001"))
    assert c == 1 and "not yet valid" in r["error"]

    # Expired authorization
    rt_late = helper_mod.HelperRuntime(
        launcher_path=rt.launcher_path,
        helper_source_path=rt.helper_source_path,
        identity_path=rt.identity_path,
        state_root=rt.state_root,
        docker_bin=rt.docker_bin,
        trusted_uid=rt.trusted_uid,
        trusted_gid=rt.trusted_gid,
        accepted_ancestor_uids=rt.accepted_ancestor_uids,
        accepted_deployment_uids=rt.accepted_deployment_uids,
        require_root_euid=False,
        now_fn=lambda: "2026-12-09T21:00:01Z",
        cmd_runner=_ok_cmd_runner,
    )
    c, r = _run_frame(rt_late, _req_payload(nonce=nonce, request_id="req-late-0001"))
    assert c == 1 and "expired" in r["error"]

    # First valid request succeeds; replay of same request_id fails
    c, r = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-valid-0001"))
    assert c == 0 and r["status"] == "success"
    c_rep, r_rep = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-valid-0001"))
    assert c_rep == 1 and "replayed" in r_rep["error"]

    # Second valid request consumes budget (max_requests=2) -> third request fails exhausted
    c2, r2 = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-valid-0002"))
    assert c2 == 0 and r2["authorization_state"] == "exhausted"
    c3, r3 = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-valid-0003"))
    assert c3 == 1 and r3["status"] == "authorization_refusal"

    # Revoked authorization fails; ubuntu cannot create or revoke
    _, nonce_rev = admin.create_authorization(
        runtime=rt,
        authorization_id="auth-revoke-0001",
        candidate_id=CANDIDATE_ID,
        manifest_sha256=MANIFEST_SHA,
        helper_sha256=rec.HELPER_SOURCE_SHA256,
        operation_class="read_only_inspection",
        created_by="tom",
        deployment=dep,
    )
    with pytest.raises(admin.AdminContractError):
        admin.create_authorization(
            runtime=rt,
            authorization_id="auth-ubuntu-0001",
            candidate_id=CANDIDATE_ID,
            manifest_sha256=MANIFEST_SHA,
            helper_sha256=rec.HELPER_SOURCE_SHA256,
            operation_class="read_only_inspection",
            created_by="ubuntu",
            deployment=dep,
        )
    with pytest.raises(admin.AdminContractError):
        admin.revoke_authorization(
            runtime=rt,
            authorization_id="auth-revoke-0001",
            revoked_by="ubuntu",
            reason="unauthorized",
        )
    admin.revoke_authorization(
        runtime=rt,
        authorization_id="auth-revoke-0001",
        revoked_by="tom",
        reason="human revocation",
    )
    c_rev, r_rev = _run_frame(
        rt, _req_payload(auth_id="auth-revoke-0001", nonce=nonce_rev, request_id="req-rev-0001")
    )
    assert c_rev == 1 and "revoked" in r_rev["error"]


def test_helper_replacement_invalidates_old_authorizations(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    rt, _, _, _, nonce = _install_and_authorize(
        tmp_path, op_class="read_only_inspection", cmd_runner=_ok_cmd_runner
    )
    # Seal the existing active authorization before replacement (required by install gate)
    c_seal, _ = _run_frame(
        rt, _req_payload(nonce=nonce, request_id="req-seal-0001", operation="seal-authorization", operands={})
    )
    assert c_seal == 0

    # Create a second (revoked or completed) auth bound to old digest; also create an inactive auth
    # then replace helper binary with new reviewed bytes -> old auth digest is rejected.
    new_bytes = rec.HELPER_SOURCE_BYTES + b"\n# generation-2\n"
    new_sha = hashlib.sha256(new_bytes).hexdigest()
    admin.install_helper_offline(
        launcher_bytes=rec.HELPER_LAUNCHER_BYTES,
        reviewed_launcher_sha256=rec.HELPER_LAUNCHER_SHA256,
        source_bytes=new_bytes,
        reviewed_helper_sha256=new_sha,
        source_commit=SOURCE_COMMIT,
        installation_generation=2,
        installed_at="2026-12-09T20:10:00Z",
        installed_by="tom",
        runtime=rt,
    )
    c_old, r_old = _run_frame(
        rt,
        _req_payload(
            nonce=nonce,
            request_id="req-after-replace",
            helper_sha256=new_sha,
        ),
    )
    assert c_old == 1 and "replaced/different helper digest" in r_old["error"]


# --- 4. Crash-consistency ordering, ambiguous outcomes, and audit non-secrecy ---

def test_crash_consistency_and_ambiguous_mutation_interrupts_state(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    def _failing_mut_cmd(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
        raise helper_mod.HelperError("child timed out", status="unknown_or_ambiguous_outcome")

    rt, _, dep, _, nonce = _install_and_authorize(
        tmp_path, op_class="same_candidate_recovery", cmd_runner=_failing_mut_cmd
    )
    c, r = _run_frame(
        rt,
        _req_payload(
            nonce=nonce,
            request_id="req-mut-timeout",
            operation="service-stop",
            operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
        ),
    )
    assert c == 1
    assert r["status"] == "unknown_or_ambiguous_outcome"
    assert r["authorization_state"] == "interrupted"
    assert r["attempt_posture"] == rec.ATTEMPT_MUTATION_STARTED
    assert r["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR

    # Durable request consumption recorded before launch prevents replay even on failure.
    c_rep, r_rep = _run_frame(
        rt,
        _req_payload(
            nonce=nonce,
            request_id="req-mut-timeout",
            operation="service-stop",
            operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
        ),
    )
    assert c_rep == 1 and r_rep["status"] == "authorization_refusal"

    # Even a fresh authorization refuses new mutations while host posture is unresolved!
    _, nonce2 = admin.create_authorization(
        runtime=rt,
        authorization_id="auth-fresh-0002",
        candidate_id=CANDIDATE_ID,
        manifest_sha256=MANIFEST_SHA,
        helper_sha256=rec.HELPER_SOURCE_SHA256,
        operation_class="same_candidate_recovery",
        created_by="tom",
        deployment=dep,
    )
    c_blocked, r_blocked = _run_frame(
        rt,
        _req_payload(
            auth_id="auth-fresh-0002",
            nonce=nonce2,
            request_id="req-blocked-by-posture",
            operation="service-stop",
            operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "worker"},
        ),
    )
    assert c_blocked == 1 and r_blocked["status"] == "prerequisite_block"

    # Pre-existing requests/<req_id>.json (simulating crash before auth update) also blocks replay.
    crash_req = Path(rt.state_root) / "requests" / "req-crash-window.json"
    crash_req.write_text('{"status":"accepted_dispatched"}\n')
    os.chmod(crash_req, 0o600)
    c_crash, r_crash = _run_frame(
        rt,
        _req_payload(
            auth_id="auth-fresh-0002",
            nonce=nonce2,
            request_id="req-crash-window",
            operation="compose-config",
        ),
    )
    assert c_crash == 1 and r_crash["status"] == "authorization_refusal"


def test_audit_records_bound_for_accepted_and_refused_with_no_secrets(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    rt, _, _, _, nonce = _install_and_authorize(
        tmp_path, op_class="read_only_inspection", cmd_runner=_ok_cmd_runner
    )
    # 1. Accepted request
    c1, r1 = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-aud-ok"))
    assert c1 == 0
    # 2. Refused request (wrong nonce)
    c2, r2 = _run_frame(
        rt, _req_payload(nonce="B" * 44, request_id="req-aud-bad")
    )
    assert c2 == 1

    audit_dir = Path(rt.state_root) / "audit"
    audit_files = sorted(audit_dir.glob("aud-*.json"))
    assert len(audit_files) == 2
    for af in audit_files:
        assert stat.S_IMODE(os.stat(af).st_mode) == 0o600
        text = af.read_text()
        assert nonce not in text
        assert ("B" * 44) not in text
        doc = json.loads(text)
        for key in (
            "audit_id",
            "authorization_id",
            "request_id",
            "candidate_id",
            "manifest_sha256",
            "helper_sha256",
            "operation",
            "authorization_decision",
            "invoking_uid",
            "effective_uid",
            "started_at",
            "finished_at",
            "result_classification",
            "mutation_posture_before",
            "mutation_posture_after",
            "retained_lock_state",
            "canonical_response_digest",
            "error_classification",
        ):
            assert key in doc
    assert r1["audit_id"] in [p.stem for p in audit_files]
    assert r2["audit_id"] in [p.stem for p in audit_files]


# --- 5. Inert sudoers, migration, removal, and install safety gates -----------

def test_admin_templates_migration_removal_and_system_path_guards(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    sudoers_path = (
        Path(__file__).resolve().parents[1]
        / "infrastructure"
        / "recovery"
        / "sudoers-tiny-agent-lab-preprod-recovery.template"
    )
    parsed = admin.validate_sudoers_template(sudoers_path.read_text())
    assert parsed["visudo_host_validation_required"] is True
    assert parsed["installed"] is False
    with pytest.raises(admin.AdminContractError):
        admin.validate_sudoers_template("ubuntu ALL=(ALL) NOPASSWD: ALL")

    mig = admin.validate_migration_sequence()
    assert mig["step_count"] == 13 and mig["validated"] is True

    with pytest.raises(admin.AdminContractError):
        admin.validate_safe_removal_preconditions(
            admin.RemovalEvidence(
                no_active_authorization=True,
                no_unresolved_retained_lock=True,
                no_active_or_ambiguous_recovery=True,
                ubuntu_sudoers_rule_removed_first=False,
                ubuntu_invocation_refused=True,
                tom_admin_verified=True,
                removal_evidence_id="rem-0001",
            )
        )
    ok_rem = admin.validate_safe_removal_preconditions(
        admin.RemovalEvidence(
            no_active_authorization=True,
            no_unresolved_retained_lock=True,
            no_active_or_ambiguous_recovery=True,
            ubuntu_sudoers_rule_removed_first=True,
            ubuntu_invocation_refused=True,
            tom_admin_verified=True,
            removal_evidence_id="rem-0001",
        )
    )
    assert ok_rem["removal_permitted"] is True

    # Offline safety: live system paths are refused when allow_system_paths=False
    with pytest.raises(admin.AdminContractError):
        admin.install_helper_offline(
            launcher_bytes=rec.HELPER_LAUNCHER_BYTES,
            reviewed_launcher_sha256=rec.HELPER_LAUNCHER_SHA256,
            source_bytes=rec.HELPER_SOURCE_BYTES,
            reviewed_helper_sha256=rec.HELPER_SOURCE_SHA256,
            source_commit=SOURCE_COMMIT,
            installation_generation=1,
            installed_at="2026-12-09T20:00:00Z",
            installed_by="tom",
            runtime=helper_mod.HelperRuntime.production(),
        )

    # Active authorization blocks helper replacement
    rt, _, _, _, _ = _install_and_authorize(tmp_path, cmd_runner=_ok_cmd_runner)
    with pytest.raises(admin.AdminContractError):
        admin.install_helper_offline(
            launcher_bytes=rec.HELPER_LAUNCHER_BYTES,
            reviewed_launcher_sha256=rec.HELPER_LAUNCHER_SHA256,
            source_bytes=rec.HELPER_SOURCE_BYTES,
            reviewed_helper_sha256=rec.HELPER_SOURCE_SHA256,
            source_commit=SOURCE_COMMIT,
            installation_generation=2,
            installed_at="2026-12-09T20:10:00Z",
            installed_by="tom",
            runtime=rt,
        )

    # Template helper-identity.template.json matches compiled allowlist and protocol
    id_tpl = json.loads(
        (
            Path(__file__).resolve().parents[1]
            / "infrastructure"
            / "recovery"
            / "helper-identity.template.json"
        ).read_text()
    )
    assert id_tpl["protocol"] == rec.HELPER_PROTOCOL_VERSION
    assert id_tpl["supported_operations"] == sorted(helper_mod.ALLOWED_OPERATIONS)
    assert set(helper_mod.ALLOWED_OPERATIONS) == set(rec.HELPER_OPERATIONS)


def test_post_recovery_verification_class_and_nonce_redaction_in_errors(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    rt, _, _, _, nonce = _install_and_authorize(
        tmp_path,
        op_class="post_recovery_verification",
        cmd_runner=_ok_cmd_runner,
        http_caller=_ok_http_caller,
    )
    c_get, r_get = _run_frame(
        rt,
        _req_payload(
            nonce=nonce,
            request_id="req-ver-get",
            operation="local-http-get",
            operands={"project": EXPECTED_COMPOSE_PROJECT, "local_endpoint": "health"},
        ),
    )
    assert c_get == 0 and r_get["result"]["body"] == {"status": "ok"}
    for disallowed_op, ops in (
        ("service-create", {"project": EXPECTED_COMPOSE_PROJECT, "service": "redis"}),
        ("local-http-post", {"project": EXPECTED_COMPOSE_PROJECT, "local_endpoint": "tasks-create"}),
    ):
        c_bad, r_bad = _run_frame(
            rt,
            _req_payload(
                nonce=nonce,
                request_id=f"req-ver-{disallowed_op}",
                operation=disallowed_op,
                operands=ops,
            ),
        )
        assert c_bad == 1 and r_bad["status"] == "authorization_refusal"
        assert nonce not in json.dumps(r_bad)


def _mp_helper_worker(
    launcher_path: str,
    helper_source_path: str,
    identity_path: str,
    state_root: str,
    docker_bin: str,
    uid: int,
    gid: int,
    frame_bytes: bytes,
    out_q: Any,
) -> None:
    def _mp_cmd(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
        return 0, json.dumps({"name": EXPECTED_COMPOSE_PROJECT, "services": {}}), ""

    rt = helper_mod.HelperRuntime(
        launcher_path=launcher_path,
        helper_source_path=helper_source_path,
        identity_path=identity_path,
        state_root=state_root,
        docker_bin=docker_bin,
        trusted_uid=uid,
        trusted_gid=gid,
        accepted_ancestor_uids=frozenset({0, uid}),
        accepted_deployment_uids=frozenset({0, uid}),
        require_root_euid=False,
        now_fn=lambda: "2026-12-09T20:05:00Z",
        cmd_runner=_mp_cmd,
    )
    code, out = helper_mod.handle_stdin_bytes(frame_bytes, runtime=rt)
    out_q.put((code, json.loads(out.decode("utf-8"))))


def _cli_args_with_nonce_file(tmp_path: Path, nonce_file: Path) -> list[str]:
    repo_root = tmp_path / "repo"
    repo_root.mkdir(exist_ok=True)
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir(exist_ok=True)
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir(exist_ok=True)
    secret_dir = tmp_path / "secrets"
    secret_dir.mkdir(exist_ok=True)
    compose = bundle_dir / "compose.release.yaml"
    compose.write_text("services: {}\n")
    return [
        "inspect",
        "--repository-root", str(repo_root),
        "--expected-source-commit", SOURCE_COMMIT,
        "--ssh-target", "ubuntu@home-core-dev.example",
        "--candidate-id", CANDIDATE_ID,
        "--manifest-sha256", MANIFEST_SHA,
        "--bundle-root", str(bundle_dir),
        "--deployment-root", str(deploy_dir),
        "--stable-redis-secret-root", str(secret_dir),
        "--compose-file", str(compose),
        "--compose-project", EXPECTED_COMPOSE_PROJECT,
        "--redis-volume", EXPECTED_RESOLVED_REDIS_VOLUME,
        "--network", EXPECTED_RESOLVED_NETWORK,
        "--expected-arch", "linux/arm64",
        "--expected-image", f"orchestrator=ghcr.io/tiny/orch@sha256:{'1' * 64}",
        "--expected-image", f"redis=redis@sha256:{'2' * 64}",
        "--expected-image", f"worker=ghcr.io/tiny/work@sha256:{'3' * 64}",
        "--expected-image", f"research-agent=ghcr.io/tiny/res1@sha256:{'4' * 64}",
        "--expected-image", f"research-agent-2=ghcr.io/tiny/res2@sha256:{'5' * 64}",
        "--expected-image", f"analysis-agent=ghcr.io/tiny/ana@sha256:{'6' * 64}",
        "--known-general-task-id", "task-gen-0001",
        "--known-collaboration-id", "task-collab-0001",
        "--known-child-id", "task-child-0001",
        "--cloudflared-expected-absent",
        "--public-base-url", "https://agents.example.invalid",
        "--inspect-artifact", str(tmp_path / "inspect.json"),
        "--authorization-id", "auth-cli-b01",
        "--authorization-nonce-file", str(nonce_file),
    ]


# --- 6. Correction B-01: Remove inline nonce; harden --authorization-nonce-file ---

def test_b01_inline_nonce_rejected_and_nonce_file_hardened(tmp_path: Path) -> None:
    parser = rec.build_parser()
    valid_nonce = "N" * 44
    nonce_file = tmp_path / "valid.nonce"
    nonce_file.write_text(valid_nonce + "\n")
    os.chmod(nonce_file, 0o600)

    # Parser rejects removed --authorization-nonce flag.
    cli = _cli_args_with_nonce_file(tmp_path, nonce_file)
    with pytest.raises(SystemExit) as exc_info:
        parser.parse_args([*cli, "--authorization-nonce", valid_nonce])
    assert exc_info.value.code == 2

    # build_spec_from_args validates nonce file path without copying inline nonce into spec.
    args = parser.parse_args(cli)
    spec = rec.build_spec_from_args(args)
    assert "authorization_nonce" not in spec
    assert spec["authorization_nonce_file"] == str(nonce_file)

    # Production runner construction reads valid 0600 and 0400 nonce files cleanly.
    bundle = rec.build_runner_bundle(spec)
    assert isinstance(bundle["docker"], rec.ProductionDockerRunner)
    assert isinstance(bundle["http"], rec.TargetHelperHTTPRunner)
    os.chmod(nonce_file, 0o400)
    assert rec.build_runner_bundle(spec)["docker"]._authorization_nonce == valid_nonce
    os.chmod(nonce_file, 0o600)

    # Inline authorization_nonce in spec mapping is refused everywhere.
    inline_spec = dict(spec)
    inline_spec["authorization_nonce"] = valid_nonce
    with pytest.raises(rec.RecoveryError, match="inline authorization_nonce is prohibited"):
        rec.validate_required_identities(inline_spec, for_recover=False)
    with pytest.raises(rec.RecoveryError, match="inline authorization_nonce is prohibited"):
        rec.build_runner_bundle(inline_spec)

    # Production runner construction requires authorization_nonce_file.
    missing_path_spec = dict(spec)
    missing_path_spec.pop("authorization_nonce_file", None)
    with pytest.raises(rec.RecoveryError):
        rec.build_runner_bundle(missing_path_spec)

    # Symlink nonce file refused.
    sym_nonce = tmp_path / "sym.nonce"
    os.symlink(nonce_file, sym_nonce)
    with pytest.raises(rec.RecoveryError):
        rec.build_runner_bundle(dict(spec, authorization_nonce_file=str(sym_nonce)))

    # Hard-linked nonce file refused.
    hard_nonce = tmp_path / "hard.nonce"
    os.link(nonce_file, hard_nonce)
    with pytest.raises(rec.RecoveryError, match="hard-linked"):
        rec.build_runner_bundle(dict(spec, authorization_nonce_file=str(hard_nonce)))
    hard_nonce.unlink()

    # Unsafe modes (0644, 0640, 0700) refused.
    for bad_mode in (0o644, 0o640, 0o700):
        os.chmod(nonce_file, bad_mode)
        with pytest.raises(rec.RecoveryError, match="private permissions"):
            rec.build_runner_bundle(spec)
    os.chmod(nonce_file, 0o600)

    # Missing file refused.
    with pytest.raises(rec.RecoveryError):
        rec.build_runner_bundle(dict(spec, authorization_nonce_file=str(tmp_path / "missing.nonce")))

    # Oversized, invalid UTF-8, NUL, malformed, and trailing-content nonce files refused cleanly without leaking nonce.
    secret_sentinel = "SECRETNONCEVALUE_1234567890_ABCDEFGHIJKLMN"
    bad_contents: list[bytes] = [
        b"A" * 600,
        b"\xff\xfe" + secret_sentinel.encode("ascii"),
        (secret_sentinel + "\x00").encode("utf-8"),
        b"too-short\n",
        (secret_sentinel + "\n\n").encode("utf-8"),
        (secret_sentinel + "\nextra\n").encode("utf-8"),
        (secret_sentinel + " extra\n").encode("utf-8"),
    ]
    for bad_bytes in bad_contents:
        bad_f = tmp_path / "bad.nonce"
        bad_f.write_bytes(bad_bytes)
        os.chmod(bad_f, 0o600)
        with pytest.raises(rec.RecoveryError) as err:
            rec.build_runner_bundle(dict(spec, authorization_nonce_file=str(bad_f)))
        assert secret_sentinel not in str(err.value)


# --- 7. Correction M-01: Launcher isolation, /usr/bin/docker, hostile env ---

def test_m01_launcher_isolation_absolute_docker_and_hostile_env(
    safe_tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tmp_path = safe_tmp_path
    root = Path(os.path.realpath(tmp_path)) / "launch-sim"
    usr_bin = root / "usr" / "bin"
    libexec = root / "usr" / "local" / "libexec"
    usr_bin.mkdir(parents=True)
    libexec.mkdir(parents=True)
    fake_py = usr_bin / "python3"
    fake_py.write_text("#!/bin/sh\n")
    os.chmod(fake_py, 0o755)
    helper_py = libexec / "helper.py"
    helper_py.write_bytes(rec.HELPER_SOURCE_BYTES)
    os.chmod(helper_py, 0o644)

    # Hostile environment variables must NEVER enter launcher execve child env.
    for k, v in (
        ("PATH", "/tmp/evil:/usr/local/evil"),
        ("PYTHONPATH", "/tmp/evil-py"),
        ("PYTHONHOME", "/tmp/evil-home"),
        ("HOME", "/tmp/evil-user-home"),
        ("DOCKER_HOST", "tcp://127.0.0.1:2375"),
        ("DOCKER_CONTEXT", "evil-ctx"),
        ("DOCKER_CONFIG", "/tmp/evil-docker"),
        ("HTTP_PROXY", "http://127.0.0.1:9999"),
        ("HTTPS_PROXY", "http://127.0.0.1:9999"),
        ("ALL_PROXY", "socks5://127.0.0.1:9999"),
        ("VIRTUAL_ENV", "/tmp/evil-venv"),
    ):
        monkeypatch.setenv(k, v)

    called_exec: list[tuple[str, list[str], dict[str, str]]] = []
    uid = os.getuid()
    launcher_mod.launch(
        python_bin=str(fake_py),
        helper_source_path=str(helper_py),
        trusted_uid=uid,
        trusted_gid=os.getgid(),
        accepted_ancestor_uids=frozenset({0, uid}),
        require_root_euid=False,
        execve_fn=lambda exe, argv, env: called_exec.append((exe, argv, env)),
    )
    assert len(called_exec) == 1
    exe, launch_argv, launch_env = called_exec[0]
    assert exe == str(fake_py)
    assert launch_argv == [str(fake_py), "-I", "-E", "-s", str(helper_py)]
    assert launch_env == dict(launcher_mod.FIXED_LAUNCHER_ENV)
    assert "DOCKER_HOST" not in launch_env and "PYTHONPATH" not in launch_env

    # Launcher rejects CLI arguments cleanly without executing python.
    launcher_proc = subprocess.run(
        [sys.executable, "-I", str(rec.HELPER_LAUNCHER_PATH), "--bad-arg"],
        input=b"",
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert launcher_proc.returncode == 1
    assert json.loads(launcher_proc.stdout.decode("utf-8"))["status"] == "authorization_refusal"

    # Helper executes child Docker/Compose strictly via /usr/bin/docker and minimal fixed env.
    seen_calls: list[tuple[list[str], dict[str, str]]] = []

    def _recording_runner(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
        seen_calls.append((list(argv), dict(env)))
        return _ok_cmd_runner(argv, env=env, timeout_seconds=timeout_seconds)

    rt, _, dep, _, nonce = _install_and_authorize(
        tmp_path, op_class="same_candidate_recovery", cmd_runner=_recording_runner
    )
    env_file = Path(str(dep["target_env_file"]))
    from tests.test_issue_adr0016_increment5_recovery import _valid_env_bytes

    env_file.write_bytes(_valid_env_bytes())
    os.chmod(env_file, 0o600)

    c_pr, r_pr = _run_frame(
        rt,
        _req_payload(
            nonce=nonce,
            request_id="req-m01-probe",
            operation="probe-prerequisites",
            operands={"project": EXPECTED_COMPOSE_PROJECT},
        ),
    )
    assert c_pr == 0, r_pr
    assert len(seen_calls) >= 2
    for argv, env in seen_calls:
        assert argv[0] == "/usr/bin/docker"
        assert env == dict(helper_mod.FIXED_BASE_ENV)

    # Helper .env cannot override reserved keys like PATH or DOCKER_HOST.
    env_file.write_bytes(_valid_env_bytes() + b"\nDOCKER_HOST=tcp://evil:2375\n")
    os.chmod(env_file, 0o600)
    c_up, r_up = _run_frame(
        rt,
        _req_payload(
            nonce=nonce,
            request_id="req-m01-env-override",
            operation="service-up",
            operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
        ),
    )
    assert c_up == 1 and "reserved key" in r_up["error"]


# --- 8. Correction M-02: Deployment-path trust, O_NOFOLLOW, and drift ---

def test_m02_deployment_path_trust_and_drift_refusal(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    launched: list[list[str]] = []

    def _track_cmd(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
        launched.append(list(argv))
        return _ok_cmd_runner(argv, env=env, timeout_seconds=timeout_seconds)

    rt, _root, dep, _, nonce = _install_and_authorize(
        tmp_path / "drift", op_class="read_only_inspection", cmd_runner=_track_cmd
    )

    # 1. Parent rename / replacement / changed inode between check and launch via pre_exec_hook
    compose_p = Path(str(dep["compose_file"]))
    swapped = {"done": False}

    def _swap_inode(op: str, argv: list[str], snap: dict[str, Any]) -> None:
        if not swapped["done"]:
            swapped["done"] = True
            new_compose = compose_p.with_name("compose.release.new")
            new_compose.write_text("services: {}\n")
            new_compose.replace(compose_p)

    rt_hook = helper_mod.HelperRuntime(
        launcher_path=rt.launcher_path,
        helper_source_path=rt.helper_source_path,
        identity_path=rt.identity_path,
        state_root=rt.state_root,
        docker_bin=rt.docker_bin,
        trusted_uid=rt.trusted_uid,
        trusted_gid=rt.trusted_gid,
        accepted_ancestor_uids=rt.accepted_ancestor_uids,
        accepted_deployment_uids=rt.accepted_deployment_uids,
        require_root_euid=False,
        now_fn=rt.now_fn,
        cmd_runner=_track_cmd,
        pre_exec_hook=_swap_inode,
    )
    c_swap, r_swap = _run_frame(
        rt_hook, _req_payload(nonce=nonce, request_id="req-m02-inode-swap")
    )
    assert c_swap == 1
    assert "trust drift detected before subprocess launch" in r_swap["error"]
    assert launched == []

    # 2. Group/world-writable ancestor on bundle_root refused without launching Docker
    bundle_parent = Path(str(dep["bundle_root"])).parent
    orig_mode = stat.S_IMODE(os.stat(bundle_parent).st_mode)
    os.chmod(bundle_parent, 0o775)
    c_wr, r_wr = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-m02-writable"))
    assert c_wr == 1 and "writable" in r_wr["error"]
    assert launched == []
    os.chmod(bundle_parent, orig_mode)

    # 3. Symlink swap at compose_file refused without launching Docker
    real_compose = compose_p.with_name("compose.real.yaml")
    compose_p.rename(real_compose)
    os.symlink(real_compose, compose_p)
    c_sym, _r_sym = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-m02-symlink"))
    assert c_sym == 1 and launched == []
    compose_p.unlink()
    real_compose.rename(compose_p)

    # 4. Unprivileged (ubuntu-owned/writable) path refused when runtime only accepts root deployment paths
    sim_only = helper_mod.HelperRuntime(
        launcher_path=rt.launcher_path,
        helper_source_path=rt.helper_source_path,
        identity_path=rt.identity_path,
        state_root=rt.state_root,
        docker_bin=rt.docker_bin,
        trusted_uid=rt.trusted_uid,
        trusted_gid=rt.trusted_gid,
        accepted_ancestor_uids=frozenset({0}),
        accepted_deployment_uids=frozenset({0}),
        require_root_euid=False,
        now_fn=rt.now_fn,
        cmd_runner=_track_cmd,
    )
    # _open_deployment_dir_fd itself rejects user-owned ancestors when runtime restricts to uid=0.
    with pytest.raises(helper_mod.HelperError, match="untrusted owner"):
        helper_mod._validate_deployment_tree(
            json.loads((Path(rt.state_root) / "authorizations" / "auth-session-0001.json").read_text()),
            sim_only,
        )
    assert launched == []


# --- 9. Correction M-03: Exact single-project, volume, container, network binding ---

def test_m03_single_project_topology_exact_binding(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    launched: list[list[str]] = []

    def _track_cmd(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
        launched.append(list(argv))
        if "config" in argv:
            # Simulate compose config output with a conflicting volume name to verify fail-closed guard.
            return 0, json.dumps({
                "name": EXPECTED_COMPOSE_PROJECT,
                "services": {},
                "volumes": {"redis_data": {"name": "wrong-project_redis_data"}},
                "networks": {"agent_net": {"name": EXPECTED_RESOLVED_NETWORK}},
            }), ""
        return 0, "{}", ""

    assert helper_mod.ALLOWED_COMPOSE_PROJECTS == frozenset({EXPECTED_COMPOSE_PROJECT})
    assert "tiny-agent-lab-preprod" not in helper_mod.ALLOWED_COMPOSE_PROJECTS

    rt, _, dep, _, nonce = _install_and_authorize(
        tmp_path, op_class="same_candidate_recovery", cmd_runner=_track_cmd
    )

    # Authorization creation rejects dual/wrong project, volume, container, or network.
    for field, bad_val in (
        ("compose_project", "tiny-agent-lab-preprod"),
        ("redis_volume", "tiny-agent-lab-preprod_redis_data"),
        ("redis_container", "wrong-redis-1"),
        ("network", "wrong_agent_net"),
    ):
        bad_dep = dict(dep, **{field: bad_val})
        with pytest.raises((admin.AdminContractError, helper_mod.HelperError)):
            admin.create_authorization(
                runtime=rt,
                authorization_id=f"auth-bad-{field[:6]}",
                candidate_id=CANDIDATE_ID,
                manifest_sha256=MANIFEST_SHA,
                helper_sha256=rec.HELPER_SOURCE_SHA256,
                operation_class="read_only_inspection",
                created_by="tom",
                deployment=bad_dep,
            )

    # Helper request operand mismatches fail BEFORE cmd_runner launch and keep posture clean.
    for req_id, op, ops in (
        ("req-m03-proj", "compose-ps", {"project": "tiny-agent-lab-preprod"}),
        ("req-m03-vol", "inspect", {"project": EXPECTED_COMPOSE_PROJECT, "inspect_kind": "volume", "inspect_target": "other_redis_data"}),
        ("req-m03-ctr", "container-rm", {"project": EXPECTED_COMPOSE_PROJECT, "container": f"{EXPECTED_COMPOSE_PROJECT}-worker-1"}),
        ("req-m03-hc", "redis-healthcheck", {"project": EXPECTED_COMPOSE_PROJECT, "container": "tiny-agent-lab-preprod-redis-1"}),
    ):
        frame_obj = _req_payload(nonce=nonce, request_id=req_id, operation=op, operands=ops)
        c, r = helper_mod.handle_stdin_bytes(
            (json.dumps(frame_obj, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8"),
            runtime=rt,
        )
        assert c == 1 and json.loads(r)["status"] == "authorization_refusal"
    assert launched == []

    # compose-config rejects resolved config when volume name conflicts with authorization.
    c_cfg, r_cfg = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-m03-cfg-vol"))
    assert c_cfg == 1 and "redis_volume" in r_cfg["error"]
    assert len(launched) == 1

    # compose-config rejects resolved config when network name conflicts with authorization.
    def _bad_net_cmd(argv: list[str], *, env: dict[str, str], timeout_seconds: int) -> tuple[int, str, str]:
        return 0, json.dumps({
            "name": EXPECTED_COMPOSE_PROJECT,
            "services": {},
            "volumes": {"redis_data": {"name": EXPECTED_RESOLVED_REDIS_VOLUME}},
            "networks": {"agent_net": {"name": "wrong_net"}},
        }), ""

    rt_net = helper_mod.HelperRuntime(
        launcher_path=rt.launcher_path,
        helper_source_path=rt.helper_source_path,
        identity_path=rt.identity_path,
        state_root=rt.state_root,
        docker_bin=rt.docker_bin,
        trusted_uid=rt.trusted_uid,
        trusted_gid=rt.trusted_gid,
        accepted_ancestor_uids=rt.accepted_ancestor_uids,
        accepted_deployment_uids=rt.accepted_deployment_uids,
        require_root_euid=False,
        now_fn=rt.now_fn,
        cmd_runner=_bad_net_cmd,
    )
    c_net, r_net = _run_frame(rt_net, _req_payload(nonce=nonce, request_id="req-m03-cfg-net"))
    assert c_net == 1 and "network name mismatch" in r_net["error"]


# --- 10. Correction M-04: local-http-post ambiguity & mutation posture ---

def test_m04_local_http_post_mutation_and_ambiguity(
    safe_tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    tmp_path = safe_tmp_path
    # 1. Successful local-http-post sets MUTATION_STARTED without REDIS_WRITE_ASSUMED.
    rt_ok, _, _, _, nonce_ok = _install_and_authorize(
        tmp_path / "ok",
        op_class="same_candidate_recovery",
        cmd_runner=_ok_cmd_runner,
        http_caller=lambda m, p, **kw: (201, {"task_id": "task-smoke-1"}),
    )
    c_ok, r_ok = _run_frame(
        rt_ok,
        _req_payload(
            nonce=nonce_ok,
            request_id="req-m04-ok",
            operation="local-http-post",
            operands={"project": EXPECTED_COMPOSE_PROJECT, "local_endpoint": "tasks-create"},
        ),
    )
    assert c_ok == 0
    assert r_ok["attempt_posture"] == rec.ATTEMPT_MUTATION_STARTED
    assert r_ok["environment_posture"] == helper_mod.ENV_POSTURE_MUTATION_ACTIVE

    # 2. Ambiguous failures via real _local_http_call (timeout, URLError, truncated, malformed UTF-8, oversize, HTTP 500).
    class _FakeResp:
        def __init__(self, status: int, body: bytes) -> None:
            self.status = status
            self._body = body

        def read(self, n: int = -1) -> bytes:
            return self._body[:n] if n >= 0 else self._body

        def __enter__(self) -> Any:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    scenarios: list[tuple[str, Any]] = [
        ("timeout", lambda req, timeout=15: (_ for _ in ()).throw(TimeoutError("timed out"))),
        ("connloss", lambda req, timeout=15: (_ for _ in ()).throw(urllib.error.URLError("connection reset"))),
        ("truncated", lambda req, timeout=15: _FakeResp(201, b'{"task_id":')),
        ("malformed", lambda req, timeout=15: _FakeResp(201, b"\xff\xfe{bad}")),
        ("oversized", lambda req, timeout=15: _FakeResp(201, b'{"task_id":"' + b"x" * (helper_mod.MAX_HTTP_BYTES + 8))),
        ("http500", lambda req, timeout=15: (_ for _ in ()).throw(urllib.error.HTTPError("http://127.0.0.1:8080/api/tasks", 500, "err", {}, None))),
        ("missing_id", lambda req, timeout=15: _FakeResp(200, b'{"status":"queued"}')),
    ]
    for label, open_fn in scenarios:
        dispatch_count = 0

        class _Opener:
            def open(self, req: Any, timeout: int = 15, _fn: Any = open_fn) -> Any:
                nonlocal dispatch_count
                dispatch_count += 1
                assert req.get_method() == "POST"
                assert req.full_url == "http://127.0.0.1:8080/api/tasks"
                return _fn(req, timeout=timeout)

        monkeypatch.setattr(
            helper_mod.urllib.request, "build_opener", lambda *a, _cls=_Opener, **kw: _cls()
        )
        rt, _, _, _, nonce = _install_and_authorize(
            tmp_path / f"sc-{label}",
            op_class="same_candidate_recovery",
            cmd_runner=_ok_cmd_runner,
        )
        c_fail, r_fail = _run_frame(
            rt,
            _req_payload(
                nonce=nonce,
                request_id=f"req-m04-{label}",
                operation="local-http-post",
                operands={"project": EXPECTED_COMPOSE_PROJECT, "local_endpoint": "tasks-create"},
            ),
        )
        assert dispatch_count == 1  # No automatic duplicate POST retry
        assert c_fail == 1
        assert r_fail["status"] == "unknown_or_ambiguous_outcome"
        assert r_fail["authorization_state"] == "interrupted"
        assert r_fail["attempt_posture"] == rec.ATTEMPT_MUTATION_STARTED
        assert r_fail["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR

        # Subsequent request refused (auth interrupted & host posture unresolved).
        c_next, r_next = _run_frame(
            rt,
            _req_payload(
                nonce=nonce,
                request_id=f"req-m04-next-{label}",
                operation="local-http-post",
                operands={"project": EXPECTED_COMPOSE_PROJECT, "local_endpoint": "tasks-create"},
            ),
        )
        assert c_next == 1 and r_next["status"] == "authorization_refusal"
        assert dispatch_count == 1

    # 3. Controller TargetHelperHTTPRunner treats helper stdout loss / exit after POST as RunnerUnknownOutcomeError.
    assert "local-http-post" in rec.HELPER_MUTATION_OPERATIONS

    class _TruncatedPostProc:
        def __init__(self, argv: Any, **kwargs: Any) -> None:
            self.stdin = io.BytesIO()
            self.stdout = io.BytesIO(b'{"schema_version":')
            self.stderr = io.BytesIO(b"")

        def poll(self) -> int:
            return 1

        def terminate(self) -> None:
            return None

        def kill(self) -> None:
            return None

        def wait(self, timeout: float | None = None) -> int:
            return 1

    ssh = rec.SystemSSHRunner(
        ssh_target="ubuntu@home-core-dev.example",
        connect_timeout=10,
        process_factory=_TruncatedPostProc,
    )
    http_r = rec.TargetHelperHTTPRunner(
        ssh=ssh,
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        bundle_root="/srv/tiny",
        deployment_root="/srv/deploy",
        secret_root="/srv/secrets",
        candidate_id=CANDIDATE_ID,
        manifest_sha256=MANIFEST_SHA,
        authorization_id="auth-m04-ctrl",
        authorization_nonce="N" * 44,
    )
    with pytest.raises(rec.RunnerUnknownOutcomeError):
        http_r.post(rec.TARGET_TASKS_URL, {"prompt": "recovery smoke probe", "capability": "general"}, timeout_seconds=30)


# --- 11. Correction M-05: Concurrency and durability failure windows ---

def test_m05_concurrency_and_durability_failures(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    # 1. Cross-process concurrency: same authorization, same request_id AND different request_ids.
    rt, _, _, _, nonce = _install_and_authorize(
        tmp_path / "mp", op_class="same_candidate_recovery", max_requests=2, cmd_runner=_ok_cmd_runner
    )
    ctx = multiprocessing.get_context("spawn")

    # 1a. Two processes race with the SAME request_id -> exactly 1 succeeds, 1 refuses.
    f_dup = rec.encode_request_frame(_req_payload(nonce=nonce, request_id="req-mp-same"))
    q1: Any = ctx.Queue()
    p1 = ctx.Process(
        target=_mp_helper_worker,
        args=(rt.launcher_path, rt.helper_source_path, rt.identity_path, rt.state_root, rt.docker_bin, rt.trusted_uid, rt.trusted_gid, f_dup, q1),
    )
    p2 = ctx.Process(
        target=_mp_helper_worker,
        args=(rt.launcher_path, rt.helper_source_path, rt.identity_path, rt.state_root, rt.docker_bin, rt.trusted_uid, rt.trusted_gid, f_dup, q1),
    )
    p1.start()
    p2.start()
    p1.join(timeout=15)
    p2.join(timeout=15)
    assert p1.exitcode == 0 and p2.exitcode == 0
    res_dup = [q1.get(timeout=5), q1.get(timeout=5)]
    assert sorted(c for c, _ in res_dup) == [0, 1]
    assert sum(1 for _, r in res_dup if r["status"] == "success") == 1
    assert sum(1 for _, r in res_dup if r["status"] == "authorization_refusal") == 1

    # 1b. Two concurrent processes sending DIFFERENT valid request_ids exhaust max_requests=2 accurately.
    rt_diff, _, _, _, nonce_diff = _install_and_authorize(
        tmp_path / "mp-diff", op_class="same_candidate_recovery", max_requests=2, cmd_runner=_ok_cmd_runner
    )
    f_d1 = rec.encode_request_frame(_req_payload(nonce=nonce_diff, request_id="req-mp-diff-1"))
    f_d2 = rec.encode_request_frame(_req_payload(nonce=nonce_diff, request_id="req-mp-diff-2"))
    q2: Any = ctx.Queue()
    pa = ctx.Process(
        target=_mp_helper_worker,
        args=(rt_diff.launcher_path, rt_diff.helper_source_path, rt_diff.identity_path, rt_diff.state_root, rt_diff.docker_bin, rt_diff.trusted_uid, rt_diff.trusted_gid, f_d1, q2),
    )
    pb = ctx.Process(
        target=_mp_helper_worker,
        args=(rt_diff.launcher_path, rt_diff.helper_source_path, rt_diff.identity_path, rt_diff.state_root, rt_diff.docker_bin, rt_diff.trusted_uid, rt_diff.trusted_gid, f_d2, q2),
    )
    pa.start()
    pb.start()
    pa.join(timeout=15)
    pb.join(timeout=15)
    assert pa.exitcode == 0 and pb.exitcode == 0
    res_diff = [q2.get(timeout=5), q2.get(timeout=5)]
    assert [c for c, _ in res_diff] == [0, 0]
    assert sorted(r["authorization_state"] for _, r in res_diff) == ["active", "exhausted"]
    c_th, r_th = _run_frame(rt_diff, _req_payload(nonce=nonce_diff, request_id="req-mp-diff-3"))
    assert c_th == 1 and r_th["status"] == "authorization_refusal"

    # 2. Audit persistence failures (write / fsync / dir_fsync) never emit false success.
    for fail_stage in ("audit_record", "audit_record:fsync", "audit_record:dir_fsync"):
        rt_aud, _, _, _, nonce_aud = _install_and_authorize(
            tmp_path / f"aud-{fail_stage.replace(':', '_')}",
            op_class="same_candidate_recovery",
            cmd_runner=_ok_cmd_runner,
            io_fault_hook=lambda stg, target=fail_stage: (_ for _ in ()).throw(OSError("ENOSPC")) if stg == target else None,
        )
        c_aud, r_aud = _run_frame(
            rt_aud,
            _req_payload(
                nonce=nonce_aud,
                request_id="req-aud-fail-mut",
                operation="service-stop",
                operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
            ),
        )
        assert c_aud == 1
        assert r_aud["status"] == "unknown_or_ambiguous_outcome"
        assert r_aud["authorization_state"] == "interrupted"
        assert r_aud["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR
        assert r_aud["audit_id"] == ""

    # 3. Authorization sealing failure never leaves verified/recovered clean posture.
    for seal_stage in ("state_posture_verified", "authorization_seal"):
        rt_seal, _, _, _, nonce_seal = _install_and_authorize(
            tmp_path / f"seal-{seal_stage}",
            op_class="post_recovery_verification",
            cmd_runner=_ok_cmd_runner,
            io_fault_hook=lambda stg, target=seal_stage: (_ for _ in ()).throw(OSError("EIO")) if stg == target else None,
        )
        c_sl, r_sl = _run_frame(
            rt_seal,
            _req_payload(nonce=nonce_seal, request_id="req-seal-fail", operation="seal-authorization", operands={}),
        )
        assert c_sl == 1
        assert r_sl["status"] != "success"
        assert r_sl["environment_posture"] != rec.ENV_POSTURE_VERIFIED
        posture_on_disk = json.loads((Path(rt_seal.state_root) / "state" / "posture.json").read_text())
        assert posture_on_disk["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR

    # 3b. seal-authorization with audit_record OSError also never leaves verified posture.
    rt_sa, _, _, _, nonce_sa = _install_and_authorize(
        tmp_path / "seal-audit-fail",
        op_class="post_recovery_verification",
        cmd_runner=_ok_cmd_runner,
        io_fault_hook=lambda stg: (_ for _ in ()).throw(OSError("ENOSPC")) if stg == "audit_record" else None,
    )
    c_sa, r_sa = _run_frame(
        rt_sa,
        _req_payload(nonce=nonce_sa, request_id="req-seal-audit-fail", operation="seal-authorization", operands={}),
    )
    assert c_sa == 1 and r_sa["status"] != "success"
    assert json.loads((Path(rt_sa.state_root) / "state" / "posture.json").read_text())["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR

    # 3c. Response emission failure on completed mutation or seal raises conservative error on controller without retry.
    class _BrokenStdoutProc:
        def __init__(self, argv: Any, **kwargs: Any) -> None:
            self.stdin = io.BytesIO()
            self.stdout = io.BytesIO(b"")
            self.stderr = io.BytesIO(b"")

        def poll(self) -> int:
            return 0

        def terminate(self) -> None:
            return None

        def kill(self) -> None:
            return None

        def wait(self, timeout: float | None = None) -> int:
            return 0

    ssh_broken = rec.SystemSSHRunner(
        ssh_target="ubuntu@home-core-dev.example",
        connect_timeout=10,
        process_factory=_BrokenStdoutProc,
    )
    docker_broken = rec.ProductionDockerRunner(
        ssh=ssh_broken,
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        bundle_root="/srv/tiny",
        deployment_root="/srv/deploy",
        secret_root="/srv/secrets",
        candidate_id=CANDIDATE_ID,
        manifest_sha256=MANIFEST_SHA,
        authorization_id="auth-m05-stdout",
        authorization_nonce="N" * 44,
    )
    with pytest.raises(rec.RunnerUnknownOutcomeError):
        docker_broken.run_compose(
            {"action": "service-stop", "project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
            timeout_seconds=30,
        )
    with pytest.raises(rec.RecoveryError):
        docker_broken.seal_authorization(timeout_seconds=30)

    # 4. Pre-launch request / authorization / posture persistence failures fail closed BEFORE child launch.
    for pre_stage in ("request_consumption", "authorization_consume", "state_posture"):
        child_ran: list[list[str]] = []

        def _pre_cmd(
            argv: list[str],
            *,
            env: dict[str, str],
            timeout_seconds: int,
            _log: list[list[str]] = child_ran,
        ) -> tuple[int, str, str]:
            _log.append(argv)
            return _ok_cmd_runner(argv, env=env, timeout_seconds=timeout_seconds)

        rt_pre, _, _, _, nonce_pre = _install_and_authorize(
            tmp_path / f"pre-{pre_stage}",
            op_class="same_candidate_recovery",
            cmd_runner=_pre_cmd,
            io_fault_hook=lambda stg, target=pre_stage: (_ for _ in ()).throw(OSError("ENOSPC")) if stg == target else None,
        )
        c_pr, _r_pr = _run_frame(
            rt_pre,
            _req_payload(
                nonce=nonce_pre,
                request_id="req-pre-fail",
                operation="service-stop",
                operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
            ),
        )
        assert c_pr == 1 and child_ran == []


# --- 12. Corrections m-01, m-02, m-03 ---

def test_m01_m02_m03_remote_validation_lock_mode_and_service_start_removal(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    # m-02: Tampered helper.lock mode (0644 instead of 0600) must fail closed, not silently chmod back to 0600.
    rt, _, _, _, nonce = _install_and_authorize(tmp_path, cmd_runner=_ok_cmd_runner)
    lock_file = Path(rt.state_root) / "state" / "helper.lock"
    lock_file.write_text("")
    os.chmod(lock_file, 0o644)
    c_lk, r_lk = _run_frame(rt, _req_payload(nonce=nonce, request_id="req-m02-lock"))
    assert c_lk == 1 and r_lk["status"] == "prerequisite_block"
    assert "trust check failed" in r_lk["error"]
    assert stat.S_IMODE(os.stat(lock_file).st_mode) == 0o644

    # m-03: Unused service-start removed from allowlist, template, controller, and helper.
    os.chmod(lock_file, 0o600)
    assert "service-start" not in helper_mod.ALLOWED_OPERATIONS
    assert "service-start" not in rec.HELPER_OPERATIONS
    bad_start_frame = (
        json.dumps(
            _req_payload(
                nonce=nonce,
                request_id="req-m03-start",
                operation="service-start",
                operands={"project": EXPECTED_COMPOSE_PROJECT, "service": "orchestrator"},
            ),
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")
    c_st, out_st = helper_mod.handle_stdin_bytes(bad_start_frame, runtime=rt)
    assert c_st == 1 and json.loads(out_st)["status"] == "authorization_refusal"


def test_f01_helper_source_bytes_bound_maintenance_headroom() -> None:
    assert rec.MAX_HELPER_SOURCE_BYTES == 196608
    assert type(rec.MAX_HELPER_SOURCE_BYTES) is int
    assert len(rec.HELPER_SOURCE_BYTES) < rec.MAX_HELPER_SOURCE_BYTES
    assert rec.validate_helper_source_bytes(b"x" * rec.MAX_HELPER_SOURCE_BYTES)
    with pytest.raises(RuntimeError, match="MAX_HELPER_SOURCE_BYTES"):
        rec.validate_helper_source_bytes(b"x" * (rec.MAX_HELPER_SOURCE_BYTES + 1))


def _make_real_generated_secret_tree(tmp_path: Path) -> tuple[Path, Path, gen_secrets.GenerationInfo, int, int]:
    root = Path(os.path.realpath(tmp_path)) / "real-parity"
    bundle_dir = root / "deployments" / CANDIDATE_ID
    bundle_dir.mkdir(parents=True)
    (bundle_dir / "compose.release.yaml").write_text("services: {}\n")
    secret_root = root / "secrets" / "redis"
    gen_secrets.generate_secrets(secret_root)
    info = gen_secrets.get_generation_info(secret_root)
    uid = os.getuid()
    gid = os.getgid()
    return root, bundle_dir, info, uid, gid


def test_secret_root_parity_with_real_generator_and_production_guard(safe_tmp_path: Path) -> None:
    root, bundle_dir, info, uid, gid = _make_real_generated_secret_tree(safe_tmp_path)
    secret_root = root / "secrets" / "redis"
    guard_assessment = assess_host_secret_root(
        secret_root,
        bundle_root=bundle_dir,
        expected_uid=uid,
        expected_gid=gid,
    )
    assert guard_assessment.generation_id == info.generation_id
    assert guard_assessment.identities == helper_mod.REDIS_IDENTITIES
    assert guard_assessment.ownership_assessed is True
    assert set(info.identity_generations) == set(helper_mod.REDIS_IDENTITIES)
    assert all(helper_mod.GEN_ID_RE.match(v) for v in info.identity_generations.values())

    helper_fact = helper_mod._validate_secret_root(
        str(secret_root),
        str(bundle_dir),
        accepted_ancestor_uids=frozenset({0, uid}),
        accepted_deployment_uids=frozenset({0, uid}),
        deployment_root=str(root),
        expected_uid=uid,
        expected_gid=gid,
    )
    assert helper_fact == {
        "generation_id": info.generation_id,
        "leaf_count": len(helper_mod.REDIS_IDENTITIES),
    }


def test_secret_root_refuses_stale_metadata_json_only(safe_tmp_path: Path) -> None:
    root, bundle_dir, info, uid, gid = _make_real_generated_secret_tree(safe_tmp_path)
    secret_root = root / "secrets" / "redis"
    gen_file = info.path / "generation.json"
    stale_file = info.path / "metadata.json"
    stale_file.write_bytes(gen_file.read_bytes())
    os.chmod(stale_file, 0o600)
    gen_file.unlink()

    with pytest.raises(
        GuardError,
        match=r"secret generation metadata is missing or unreadable:.*generation\.json$",
    ):
        assess_host_secret_root(
            secret_root,
            bundle_root=bundle_dir,
            expected_uid=uid,
            expected_gid=gid,
        )
    with pytest.raises(
        helper_mod.HelperError,
        match=r"^secret generation leaf inventory mismatch$",
    ):
        helper_mod._validate_secret_root(
            str(secret_root),
            str(bundle_dir),
            accepted_ancestor_uids=frozenset({0, uid}),
            accepted_deployment_uids=frozenset({0, uid}),
            deployment_root=str(root),
            expected_uid=uid,
            expected_gid=gid,
        )


def test_secret_root_refuses_both_generation_and_metadata_json(safe_tmp_path: Path) -> None:
    root, bundle_dir, info, uid, gid = _make_real_generated_secret_tree(safe_tmp_path)
    secret_root = root / "secrets" / "redis"
    extra_file = info.path / "metadata.json"
    extra_file.write_bytes((info.path / "generation.json").read_bytes())
    os.chmod(extra_file, 0o600)

    with pytest.raises(GuardError):
        assess_host_secret_root(
            secret_root,
            bundle_root=bundle_dir,
            expected_uid=uid,
            expected_gid=gid,
        )
    with pytest.raises(helper_mod.HelperError, match="inventory mismatch"):
        helper_mod._validate_secret_root(
            str(secret_root),
            str(bundle_dir),
            accepted_ancestor_uids=frozenset({0, uid}),
            accepted_deployment_uids=frozenset({0, uid}),
            deployment_root=str(root),
            expected_uid=uid,
            expected_gid=gid,
        )
