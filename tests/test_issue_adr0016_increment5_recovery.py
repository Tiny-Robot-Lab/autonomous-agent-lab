"""ADR-0016 Increment 5 Checkpoint 2 focused tests (offline fakes and mocked boundaries).

No test invokes a live host, SSH, Docker, Cloudflare, or any public
endpoint. Controller orchestration uses injected fakes while production
runner, helper streaming, HTTP, and CLI tests mock low-level process
or URL opener boundaries exclusively.
"""

from __future__ import annotations

import ast
import json
import os
import shutil
import stat
import sys
import tempfile
from pathlib import Path
from typing import Any, Self

import pytest

from scripts import candidate_preprod_recovery as rec
from scripts.candidate_production_guards import (
    EXPECTED_COMPOSE_PROJECT,
    EXPECTED_RESOLVED_NETWORK,
    EXPECTED_RESOLVED_REDIS_VOLUME,
    PRODUCTION_LOCK_CANONICAL_PATH,
    GuardError,
)


def _hex(n: str, length: int = 64) -> str:
    return (n * ((length // len(n)) + 1))[:length]


MANIFEST = _hex("ab")
COMMIT = _hex("cd", 40)
IMAGES = {
    "redis": "docker.io/library/redis@sha256:" + _hex("55"),
    "orchestrator": "ghcr.io/tiny/orchestrator@sha256:" + _hex("11"),
    "worker": "ghcr.io/tiny/worker@sha256:" + _hex("22"),
    "research-agent": "ghcr.io/tiny/research@sha256:" + _hex("33"),
    "research-agent-2": "ghcr.io/tiny/research2@sha256:" + _hex("44"),
    "analysis-agent": "ghcr.io/tiny/analysis@sha256:" + _hex("45"),
}

GENERAL_TASK = "task-general-1"
COLLAB_TASK = "task-collab-1"
CHILD_TASKS = ["task-child-1", "task-child-2"]
SMOKE_TASK = "task-smoke-1"
AGENTS = [
    {"agent_id": "worker-1"},
    {"agent_id": "research-agent-1"},
    {"agent_id": "research-agent-2"},
    {"agent_id": "analysis-agent-1"},
]


_ARTIFACT_COUNTER = 0


def _fresh_path(tmp_path: Path, stem: str) -> str:
    global _ARTIFACT_COUNTER
    _ARTIFACT_COUNTER += 1
    return str(tmp_path / f"{stem}-{_ARTIFACT_COUNTER}.json")


def make_spec(tmp_path: Path, **over: object) -> dict:
    spec: dict = {
        "repository_root": "/repo",
        "expected_source_commit": COMMIT,
        "ssh_target": "operator@preprod.example",
        "candidate_id": "cand-001",
        "manifest_sha256": MANIFEST,
        "bundle_root": "/bundles/cand-001",
        "deployment_root": "/srv/tiny",
        "secret_root": "/run/secrets/tiny",
        "compose_file": "/srv/tiny/docker-compose.yml",
        "compose_project": EXPECTED_COMPOSE_PROJECT,
        "redis_volume": EXPECTED_RESOLVED_REDIS_VOLUME,
        "network": EXPECTED_RESOLVED_NETWORK,
        "expected_arch": "linux/arm64",
        "expected_images": dict(IMAGES),
        "known_general_task_id": GENERAL_TASK,
        "known_collaboration_id": COLLAB_TASK,
        "known_child_ids": list(CHILD_TASKS),
        "cloudflared_expected_absent": True,
        "public_base_url": "https://agents-dev.example.invalid",
        "lock_path": _fresh_path(tmp_path, "preprod-recovery"),
        "recover_artifact_path": _fresh_path(tmp_path, "recover"),
        "verify_artifact_path": _fresh_path(tmp_path, "verify"),
        "connect_timeout": 10,
        "phase_timeout": 120,
        "http_timeout": 20,
        "poll_attempts": 3,
        "poll_interval": 5,
        "deployment_env": _valid_env(),
    }
    spec.update(over)
    return spec


def ok_result(argv: tuple[str, ...] = ("ok",)) -> rec.CommandResult:
    return rec.CommandResult(argv=argv, exit_code=0, stdout=b"", stderr=b"")


def status_payload(spec: dict, *, running: bool = True, healthy: bool = True) -> bytes:
    return json.dumps(
        {
            "service": "redis",
            "running": running,
            "healthy": healthy,
            "container": rec.exact_redis_container_name(spec["compose_project"]),
            "image": spec["expected_images"]["redis"],
        }
    ).encode()


def volume_payload(spec: dict) -> bytes:
    # Bare `docker inspect` returns a single-element JSON array.
    return json.dumps(
        [
            {
                "name": spec["redis_volume"],
                "driver": "local",
                "mountpoint": f"/var/lib/docker/volumes/{spec['redis_volume']}/_data",
            }
        ]
    ).encode()


def container_payload(spec: dict, *, volumes: list[str] | None = None) -> bytes:
    attached = volumes if volumes is not None else [spec["redis_volume"]]
    return json.dumps(
        [
            {
                "image": spec["expected_images"]["redis"],
                "mounts": [{"source": v, "destination": "/data"} for v in attached],
            }
        ]
    ).encode()


def config_payload(spec: dict, *, extra_service: str | None = None) -> bytes:
    services = {name: {"image": ref} for name, ref in spec["expected_images"].items()}
    if extra_service is not None:
        services[extra_service] = {"image": "docker.io/library/cloudflared@sha256:" + _hex("99")}
    return json.dumps(
        {"project_name": spec["compose_project"], "services": services}
    ).encode()


def op_key(**fields: object) -> str:
    base: dict[str, object] = {
        "action": None,
        "project": None,
        "service": None,
        "image": None,
        "container": None,
    }
    base.update(fields)
    shape = {k: v for k, v in base.items() if k in ("action", "project", "service", "image", "container")}
    if "extra" in fields:
        shape["extra"] = fields["extra"]  # type: ignore[assignment]
    return json.dumps(shape, sort_keys=True)


def build_fakes(spec: dict) -> tuple[dict, dict]:
    """Build the full fake bundle for one spec; returns (bundle, handles)."""
    repo = spec["repository_root"]
    local = rec.FakeLocalRunner(
        outputs={
            ("git", "-C", repo, "rev-parse", "HEAD"): rec.CommandResult(
                argv=("git",), exit_code=0,
                stdout=(spec["expected_source_commit"] + "\n").encode(), stderr=b"",
            ),
            ("git", "-C", repo, "status", "--porcelain"): ok_result(),
        }
    )
    docker = rec.FakeDockerRunner()
    project = spec["compose_project"]
    for service in (*rec.STOP_ORDER, "redis", "orchestrator", *rec.RECREATE_AGENT_SERVICES):
        for action in ("service-stop", "service-create"):
            docker.outputs[
                op_key(action=action, project=project, service=service)
            ] = ok_result(argv=(action,))
    docker.outputs[op_key(action="status-query", project=project, service="redis")] = (
        rec.CommandResult(argv=("status-query",), exit_code=0,
                          stdout=status_payload(spec), stderr=b"")
    )
    redis_container = rec.exact_redis_container_name(project)
    docker.outputs[
        op_key(action="container-rm", project=project, service="redis",
               container=redis_container,
               extra={"expected_container": redis_container})
    ] = ok_result(argv=("container-rm",))
    docker.outputs[
        op_key(action="inspect", project=project,
               extra={"kind": "volume", "target": spec["redis_volume"]})
    ] = rec.CommandResult(argv=("inspect",), exit_code=0,
                          stdout=volume_payload(spec), stderr=b"")
    docker.outputs[
        op_key(action="inspect", project=project,
               extra={"kind": "container", "target": redis_container})
    ] = rec.CommandResult(argv=("inspect",), exit_code=0,
                          stdout=container_payload(spec), stderr=b"")
    docker.outputs[op_key(action="compose-config", project=project)] = rec.CommandResult(
        argv=("compose-config",), exit_code=0, stdout=config_payload(spec), stderr=b""
    )
    docker.outputs[op_key(action="probe-prerequisites", project=project)] = rec.CommandResult(
        argv=("probe-prerequisites",),
        exit_code=0,
        stdout=json.dumps({
            "python_version": "3.11.9",
            "uid": 0,
            "euid": 0,
            "gid": 0,
            "invoking_uid": 1000,
            "helper_identity_verified": True,
            "filesystem_trust_verified": True,
            "helper_sha256": rec.HELPER_SOURCE_SHA256,
            "platform": "linux",
            "machine": "aarch64",
            "docker_os": "linux",
            "docker_arch": "arm64",
            "compose_version": "2.29.0",
            "secret_root": {"generation_id": "a" * 32, "leaf_count": 6},
            "target_env": {"mode": "0o600", "key_count": 7, "runtime_group": {"provisioned": True, "member_count": 7}},
            "cloudflared_containers": [],
            "local_http": {"reachable": True, "status": 200},
            "json_only_framing": True,
        }).encode(),
        stderr=b"",
    )
    docker.outputs[
        op_key(action="redis-healthcheck", project=project, service="redis",
               container=redis_container, extra={"expected_container": redis_container})
    ] = rec.CommandResult(
        argv=("redis-healthcheck",),
        exit_code=0,
        stdout=json.dumps({"container": redis_container, "returncode": 0, "healthy": True}).encode(),
        stderr=b"",
    )
    ssh = rec.FakeSSHRunner(
        outputs={
            (spec["ssh_target"], tuple(rec.REDIS_HEALTHCHECK_ARGV)): ok_result(),
        }
    )
    http = rec.FakeHTTPRunner(
        gets={
            rec.TARGET_HEALTH_URL: {"status": "ok"},
            rec.TARGET_AGENTS_URL: list(AGENTS),
            f"{rec.TARGET_TASKS_URL}/{GENERAL_TASK}/result": {
                "status": "completed", "sources": None, "task_id": GENERAL_TASK,
            },
            f"{rec.TARGET_TASKS_URL}/{COLLAB_TASK}/collaboration": {
                "partners": ["research-agent-1"], "strategy": "fan-out",
            },
            f"{rec.TARGET_TASKS_URL}/{COLLAB_TASK}/children": {
                "parent_task_id": COLLAB_TASK, "child_task_ids": list(CHILD_TASKS),
            },
            f"{rec.TARGET_TASKS_URL}/{SMOKE_TASK}/result": {
                "status": "completed", "sources": None, "task_id": SMOKE_TASK,
            },
        },
        posts={
            rec.TARGET_TASKS_URL: {"task_id": SMOKE_TASK, "status": "accepted"},
        },
    )
    external = rec.FakeHTTPRunner(
        gets={
            str(spec["public_base_url"]) + "/health": {"status": "ok"},
            str(spec["public_base_url"]) + "/api/agents": list(AGENTS),
        }
    )
    bundle = {
        "local": local,
        "ssh": ssh,
        "docker": docker,
        "http": http,
        "external_http": external,
        "clock": rec.FakeClock(),
        "evidence": rec.FakeEvidenceWriter(),
    }
    return bundle, {"local": local, "docker": docker, "ssh": ssh, "http": http,
                    "external": external}


def make_ctx(spec: dict, **over: object) -> tuple[rec.RecoveryContext, dict]:
    """Build a fully stubbed success-path context; returns (ctx, handles)."""
    bundle, handles = build_fakes(spec)
    for key, value in over.items():
        bundle[key] = value
    ctx = rec.RecoveryContext(
        spec=dict(spec),
        local=bundle["local"],
        ssh=bundle["ssh"],
        docker=bundle["docker"],
        http=bundle["http"],
        external_http=bundle["external_http"],
        clock=bundle["clock"],
        # The production atomic writer is offline-safe on tmp paths and
        # exercises the hardened evidence path in golden flows.
        evidence=rec.ProductionEvidenceWriter(),
    )
    return ctx, handles


def write_inspect_artifact(tmp_path: Path, spec: dict) -> tuple[dict, str]:
    """Run inspect and persist its artifact; returns (artifact, path)."""
    ctx, _ = make_ctx(spec)
    path = _fresh_path(tmp_path, "inspect")
    artifact = rec.run_inspect(ctx, inspect_artifact_path=path)
    return artifact, path


def run_golden_recover(tmp_path: Path, spec: dict) -> tuple[dict, dict, str]:
    """Run the golden inspect+recover pair; returns (inspect, recover, path)."""
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, _handles = make_ctx(spec)
    recover_path = _fresh_path(tmp_path, "golden-recover")
    ctx.spec["recover_artifact_path"] = recover_path
    artifact = rec.run_recover(
        ctx,
        inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    return inspect_artifact, artifact, recover_path


# --- Artifact handoff (F2) -----------------------------------------------------


def test_inspect_artifact_closed_schema_and_digest(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    artifact, _ = write_inspect_artifact(tmp_path, spec)
    assert artifact["artifact_type"] == "inspect"
    assert artifact["artifact_digest"] == rec.canonical_hash(
        {k: v for k, v in artifact.items() if k != "artifact_digest"}
    )
    assert set(artifact) == set(rec.INSPECT_ARTIFACT_KEYS) | {"artifact_digest"}


def test_recover_consumes_exact_inspect_artifact(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, artifact, _ = run_golden_recover(tmp_path, spec)
    assert artifact["artifact_type"] == "recover"
    assert artifact["final_classification"] == "RECOVERED-verify-required"
    assert artifact["lock_completed"] is True
    assert artifact["failure_phase"] is None
    assert artifact["secondary_failures"] == []


def test_verify_consumes_exact_recover_artifact(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, recover_artifact, recover_path = run_golden_recover(tmp_path, spec)
    ctx, _ = make_ctx(spec, clock=rec.FakeClock(start="2026-01-02T00:00:00Z"))
    verify_path = str(tmp_path / "verify-out.json")
    ctx.spec["verify_artifact_path"] = verify_path
    artifact = rec.run_verify(
        ctx,
        recover_artifact_path=recover_path,
        expected_recover_digest=recover_artifact["artifact_digest"],
    )
    assert artifact["final_disposition"] == "verified"
    assert artifact["artifact_type"] == "verify"


def test_load_refuses_missing_and_malformed(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(tmp_path / "absent.json"), expected_digest="sha256:" + "0" * 64,
            spec=spec,
        )
    bad = tmp_path / "bad.json"
    bad.write_text("{not json")
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(bad), expected_digest="sha256:" + "0" * 64, spec=spec
        )
    with pytest.raises(rec.RecoveryError):
        rec.load_recover_artifact(
            str(tmp_path / "absent.json"), expected_digest="sha256:" + "0" * 64,
            spec=spec,
        )


def test_load_refuses_wrong_type_and_schema(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    artifact, _path = write_inspect_artifact(tmp_path, spec)
    wrong_type = dict(artifact)
    wrong_type["artifact_type"] = "recover"
    wrong_type["artifact_digest"] = rec.canonical_hash(wrong_type)
    typed_path = tmp_path / "typed.json"
    typed_path.write_text(json.dumps(wrong_type))
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(typed_path), expected_digest=wrong_type["artifact_digest"], spec=spec
        )
    wrong_schema = dict(artifact)
    wrong_schema["schema_version"] = 999
    wrong_schema["artifact_digest"] = rec.canonical_hash(wrong_schema)
    schema_path = tmp_path / "schema.json"
    schema_path.write_text(json.dumps(wrong_schema))
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(schema_path), expected_digest=wrong_schema["artifact_digest"], spec=spec
        )
    extra = dict(artifact)
    extra["unapproved_field"] = True
    extra["artifact_digest"] = rec.canonical_hash(extra)
    extra_path = tmp_path / "extra.json"
    extra_path.write_text(json.dumps(extra))
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(extra_path), expected_digest=extra["artifact_digest"], spec=spec
        )


def test_load_refuses_tampered_content_and_wrong_approved_digest(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    artifact, path = write_inspect_artifact(tmp_path, spec)
    tampered = dict(artifact)
    tampered["candidate_id"] = "cand-999"
    tampered_path = tmp_path / "tampered.json"
    tampered_path.write_text(json.dumps(tampered))
    # Recorded digest no longer matches content: tampering refused.
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(tampered_path), expected_digest=artifact["artifact_digest"], spec=spec
        )
    # Valid artifact but an unapproved digest: refused.
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(path), expected_digest="sha256:" + "1" * 64, spec=spec
        )


IDENTITY_TAMPER_CASES = [
    "candidate_id",
    "manifest_sha256",
    "source_commit",
    "repository_root",
    "bundle_root",
    "deployment_root",
    "secret_root",
    "compose_file",
    "compose_project",
    "redis_volume",
    "network",
    "ssh_target",
    "expected_arch",
    "known_general_task_id",
    "known_collaboration_id",
    "cloudflared_expected_absent",
]


@pytest.mark.parametrize("field", IDENTITY_TAMPER_CASES)
def test_inspect_identity_tamper_refused(tmp_path: Path, field: str) -> None:
    spec = make_spec(tmp_path)
    artifact, _ = write_inspect_artifact(tmp_path, spec)
    tampered = dict(artifact)
    current = tampered[field]
    tampered[field] = (not current) if isinstance(current, bool) else "tampered-value"
    tampered["artifact_digest"] = rec.canonical_hash(tampered)
    tampered_path = tmp_path / f"tamper-{field}.json"
    tampered_path.write_text(json.dumps(tampered))
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(tampered_path), expected_digest=tampered["artifact_digest"], spec=spec
        )


@pytest.mark.parametrize("service", sorted(IMAGES))
def test_inspect_image_tamper_refused(tmp_path: Path, service: str) -> None:
    spec = make_spec(tmp_path)
    artifact, _ = write_inspect_artifact(tmp_path, spec)
    tampered = dict(artifact)
    images = dict(tampered["expected_images"])
    images[service] = "docker.io/library/redis@sha256:" + _hex("ff")
    tampered["expected_images"] = images
    tampered["artifact_digest"] = rec.canonical_hash(tampered)
    tampered_path = tmp_path / f"tamper-{service}.json"
    tampered_path.write_text(json.dumps(tampered))
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(tampered_path), expected_digest=tampered["artifact_digest"], spec=spec
        )


def test_inspect_child_ids_tamper_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    artifact, _ = write_inspect_artifact(tmp_path, spec)
    tampered = dict(artifact)
    tampered["known_child_ids"] = ["task-child-1"]
    tampered["artifact_digest"] = rec.canonical_hash(tampered)
    tampered_path = tmp_path / "tamper-children.json"
    tampered_path.write_text(json.dumps(tampered))
    with pytest.raises(rec.RecoveryError):
        rec.load_inspect_artifact(
            str(tampered_path), expected_digest=tampered["artifact_digest"], spec=spec
        )


def test_verify_refuses_failed_and_incomplete_recovery(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="worker"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.CommandResult(
        argv=("service-stop",), exit_code=1, stdout=b"", stderr=b"boom"
    )
    recover_path = str(tmp_path / "failed-recover.json")
    ctx.spec["recover_artifact_path"] = recover_path
    failed = rec.run_recover(
        ctx,
        inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert failed["failure_phase"] is not None
    ctx2, _ = make_ctx(spec)
    ctx2.spec["verify_artifact_path"] = str(tmp_path / "verify-x.json")
    with pytest.raises(rec.RecoveryError):
        rec.run_verify(
            ctx2, recover_artifact_path=recover_path,
            expected_recover_digest=failed["artifact_digest"],
        )


def test_verify_refuses_unresolved_lock(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, recover_artifact, recover_path = run_golden_recover(tmp_path, spec)
    ctx, _ = make_ctx(spec, clock=rec.FakeClock(start="2026-01-02T00:00:00Z"))
    ctx.spec["verify_artifact_path"] = str(tmp_path / "verify-locked.json")
    artifact = rec.run_verify(
        ctx, recover_artifact_path=recover_path,
        expected_recover_digest=recover_artifact["artifact_digest"],
        # lock_path omitted: retention unverified caveat, still verified
    )
    assert artifact["final_disposition"] == "verified"
    # An interrupted retained lock refuses certification.
    from scripts import candidate_production_guards as guards

    locked = str(tmp_path / "held.json")
    record = rec.preprod_lock_record(
        lock_id="preprod-cand-001", candidate_id="cand-001",
        manifest_sha256=MANIFEST, holder="op@host:recover",
        now_iso="2026-01-01T00:00:00Z",
    )
    guards.acquire_lock(locked, record)
    guards.mark_interrupted(
        locked, expected_lock_id="preprod-cand-001",
        expected_candidate_id="cand-001",
        expected_manifest_sha256=MANIFEST, expected_holder="op@host:recover",
        expected_updated_at="2026-01-01T00:00:00Z", now="2026-01-01T00:05:00Z",
    )
    spec2 = make_spec(tmp_path, lock_path=locked)
    _, recover2, _recover_path2 = run_golden_recover(tmp_path, spec2)
    assert recover2["final_classification"] == "READ_ONLY_THIS_ATTEMPT-refused-unresolved-prior-lock"
    assert recover2["attempt_posture"] == rec.ATTEMPT_READ_ONLY
    assert recover2["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR
    ctx3, _ = make_ctx(spec2, clock=rec.FakeClock(start="2026-01-02T00:00:00Z"))
    ctx3.spec["verify_artifact_path"] = str(tmp_path / "verify-locked2.json")
    # A completed recover artifact bound to a different run still verifies
    # facts but reports the unresolved lock from its own lock path.
    artifact3 = rec.run_verify(
        ctx3, recover_artifact_path=recover_path,
        expected_recover_digest=recover_artifact["artifact_digest"],
    )
    assert artifact3["final_disposition"] == "refused-unresolved-lock"


# --- Environment parser -------------------------------------------------------


def test_env_json_quotes_spaces_equals_unicode_lf_no_trailing_newline() -> None:
    raw = (
        '# comment line\nAPP_ENV=development\nJSON={"a": 1, "b": [1, 2]}\n'
        'QUOTED="say \\"hi\\" there"\nSPACED=hello world\nMULTI=a=b=c\n'
        'UNICODE=caf\u00e9 \u6f22\u5b57\nEMPTY_OPT=\nLAST=no-newline'
    ).encode("utf-8")
    parsed = rec.parse_dotenv_bytes(raw)
    assert parsed["JSON"] == '{"a": 1, "b": [1, 2]}'
    assert parsed["QUOTED"] == '"say \\"hi\\" there"'
    assert parsed["SPACED"] == "hello world"
    assert parsed["MULTI"] == "a=b=c"
    assert rec.parse_dotenv_bytes(b"EQ==v\n")["EQ"] == "=v"
    assert parsed["UNICODE"] == "caf\u00e9 \u6f22\u5b57"
    assert parsed["EMPTY_OPT"] == ""
    assert parsed["LAST"] == "no-newline"


def test_env_crlf_accepted() -> None:
    parsed = rec.parse_dotenv_bytes(b"A=1\r\nB=2\r\n")
    assert parsed == {"A": "1", "B": "2"}


@pytest.mark.parametrize(
    "raw",
    [
        b"A=1\nA=2\n",
        b"9BAD=x\n",
        b"NOEQUALS\n",
        b"export A=1\n",
        b"A+=1\n",
        b"=novalue\n",
        b"\x00A=1\n",
    ],
)
def test_env_rejections(raw: bytes) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.parse_dotenv_bytes(raw)


def test_env_non_utf8_rejected() -> None:
    with pytest.raises(rec.RecoveryError):
        rec.parse_dotenv_bytes(b"A=\xff\xfe\n")


def test_env_lone_cr_rejected() -> None:
    with pytest.raises(rec.RecoveryError):
        rec.parse_dotenv_bytes(b"A=1\rB=2\n")


def test_env_shell_operators_rejected() -> None:
    for raw in (b"A$(x)=1\n", b"A`x`=1\n", b"A&&B=1\n"):
        with pytest.raises(rec.RecoveryError):
            rec.parse_dotenv_bytes(raw)


# --- Credential validation (authoritative parity, F10) -------------------------


def _valid_env() -> dict[str, str]:
    import hashlib
    import hmac

    pepper = "A" * 32

    def digest(token: str) -> str:
        return hmac.new(pepper.encode(), token.encode(), hashlib.sha256).hexdigest()

    tokens = {
        "RUNTIME_TOKEN_WORKER": "tok-worker-00000000000000000001",
        "RUNTIME_TOKEN_RESEARCH_1": "tok-research1-000000000000000001",
        "RUNTIME_TOKEN_RESEARCH_2": "tok-research2-000000000000000001",
        "RUNTIME_TOKEN_ANALYSIS_1": "tok-analysis1-00000000000000001",
    }
    principals = {
        "principal-worker-1": {
            "token_digest": digest(tokens["RUNTIME_TOKEN_WORKER"]),
            "bound_agent_id": "worker-1",
            "authorized_capabilities": ["general"],
            "active": True,
        },
        "principal-research-1": {
            "token_digest": digest(tokens["RUNTIME_TOKEN_RESEARCH_1"]),
            "bound_agent_id": "research-agent-1",
            "authorized_capabilities": ["research"],
            "active": True,
        },
        "principal-research-2": {
            "token_digest": digest(tokens["RUNTIME_TOKEN_RESEARCH_2"]),
            "bound_agent_id": "research-agent-2",
            "authorized_capabilities": ["research"],
            "active": True,
        },
        "principal-analysis-1": {
            "token_digest": digest(tokens["RUNTIME_TOKEN_ANALYSIS_1"]),
            "bound_agent_id": "analysis-agent-1",
            "authorized_capabilities": ["analysis"],
            "active": True,
        },
    }
    return {
        "RUNTIME_CREDENTIAL_PEPPER": pepper,
        "ASSIGNMENT_PROOF_PEPPER": "B" * 32,
        "RUNTIME_PRINCIPALS_JSON": json.dumps(principals),
        **tokens,
    }


def test_credential_complete_valid_group() -> None:
    assert rec.validate_atomic_runtime_group(_valid_env())["provisioned"] is True


def test_credential_absent_group_permitted() -> None:
    assert rec.validate_atomic_runtime_group({}) == {"provisioned": False, "member_count": 0}


def test_credential_partial_group_rejected() -> None:
    env = _valid_env()
    del env["RUNTIME_TOKEN_WORKER"]
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_blank_member_rejected() -> None:
    env = _valid_env()
    env["RUNTIME_TOKEN_WORKER"] = "   "
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_malformed_pepper_rejected() -> None:
    env = _valid_env()
    env["RUNTIME_CREDENTIAL_PEPPER"] = "short"
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_base64_pepper_accepted() -> None:
    import base64
    import hashlib
    import hmac

    raw_pepper = os.urandom(32)
    pepper = base64.b64encode(raw_pepper).decode("ascii")
    env = _valid_env()
    env["RUNTIME_CREDENTIAL_PEPPER"] = pepper
    principals = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    token_by_principal = {
        "principal-worker-1": env["RUNTIME_TOKEN_WORKER"],
        "principal-research-1": env["RUNTIME_TOKEN_RESEARCH_1"],
        "principal-research-2": env["RUNTIME_TOKEN_RESEARCH_2"],
        "principal-analysis-1": env["RUNTIME_TOKEN_ANALYSIS_1"],
    }
    for pid, token in token_by_principal.items():
        # Digests bind the pepper string form, matching compute_token_digest.
        principals[pid]["token_digest"] = hmac.new(
            pepper.encode(), token.encode(), hashlib.sha256).hexdigest()
    env["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals)
    # The authoritative pepper contract accepts base64 material; the old
    # incompatible character-class regex would have rejected it.
    assert rec.validate_atomic_runtime_group(env)["provisioned"] is True


def test_credential_parity_with_authoritative_helpers() -> None:
    from orchestrator.domain.principal import (
        compute_token_digest,
        parse_master_secret,
        validate_principal_config_registry,
        verify_token,
    )

    env = _valid_env()
    pepper = env["RUNTIME_CREDENTIAL_PEPPER"]
    assert parse_master_secret(pepper)
    registry = validate_principal_config_registry(json.loads(env["RUNTIME_PRINCIPALS_JSON"]))
    assert set(registry) == {
        "principal-worker-1", "principal-research-1",
        "principal-research-2", "principal-analysis-1",
    }
    assert verify_token(
        env["RUNTIME_TOKEN_WORKER"], pepper,
        registry["principal-worker-1"]["token_digest"],
    )
    assert not verify_token(env["RUNTIME_TOKEN_WORKER"], pepper, "0" * 64)
    assert compute_token_digest(env["RUNTIME_TOKEN_WORKER"], pepper) == (
        registry["principal-worker-1"]["token_digest"]
    )
    assert rec.validate_atomic_runtime_group(env)["provisioned"] is True


def test_credential_authoritative_registry_vectors_rejected() -> None:
    env = _valid_env()
    principals = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    principals["principal-worker-1"]["authorized_capabilities"] = ["trace_reader"]
    env["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals)
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)
    env2 = _valid_env()
    principals2 = json.loads(env2["RUNTIME_PRINCIPALS_JSON"])
    principals2["principal-worker-1"]["active"] = "yes"
    env2["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals2)
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env2)


def test_credential_malformed_registry_rejected() -> None:
    env = _valid_env()
    env["RUNTIME_PRINCIPALS_JSON"] = "{not json"
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_inactive_principal_rejected() -> None:
    env = _valid_env()
    principals = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    principals["principal-worker-1"]["active"] = False
    env["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals)
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_wrong_capability_rejected() -> None:
    env = _valid_env()
    principals = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    principals["principal-worker-1"]["authorized_capabilities"] = ["research"]
    env["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals)
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_wrong_agent_rejected() -> None:
    env = _valid_env()
    principals = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    principals["principal-worker-1"]["bound_agent_id"] = "worker-2"
    env["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals)
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_duplicate_tokens_rejected() -> None:
    env = _valid_env()
    env["RUNTIME_TOKEN_RESEARCH_1"] = env["RUNTIME_TOKEN_WORKER"]
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_digest_mismatch_rejected() -> None:
    env = _valid_env()
    principals = json.loads(env["RUNTIME_PRINCIPALS_JSON"])
    principals["principal-worker-1"]["token_digest"] = "0" * 64
    env["RUNTIME_PRINCIPALS_JSON"] = json.dumps(principals)
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_whitespace_token_rejected() -> None:
    env = _valid_env()
    env["RUNTIME_TOKEN_WORKER"] = " tok-with-space "
    with pytest.raises(rec.RecoveryError):
        rec.validate_atomic_runtime_group(env)


def test_credential_redaction() -> None:
    env = _valid_env()
    redacted = rec.redact_env(env)
    for key, val in redacted.items():
        assert env[key] not in val
        assert "redacted" in val


# --- Identity and inventory ----------------------------------------------------


def test_identity_missing_fields_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    del spec["candidate_id"]
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)
    spec2 = make_spec(tmp_path)
    del spec2["known_general_task_id"]
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec2, for_recover=True)


@pytest.mark.parametrize("field", ["compose_project", "redis_volume", "network"])
def test_identity_inference_refused(tmp_path: Path, field: str) -> None:
    spec = make_spec(tmp_path)
    spec[field] = "guessed-value"
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)


def test_identity_wrong_arch_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path, expected_arch="linux/riscv")
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)
    assert rec.validate_required_identities(
        make_spec(tmp_path, expected_arch="linux/amd64"), for_recover=True
    )["expected_arch"] == "linux/amd64"


def test_identity_mutable_image_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    spec["expected_images"] = dict(IMAGES, redis="redis:7.4.12-alpine")
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)


def test_identity_image_tag_after_slash_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    images = dict(IMAGES)
    images["worker"] = "ghcr.io/tiny/worker:latest@sha256:" + _hex("22")
    spec["expected_images"] = images
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)


def test_identity_image_map_must_be_exact_six(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    images = dict(IMAGES)
    del images["analysis-agent"]
    spec["expected_images"] = images
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)
    spec2 = make_spec(tmp_path)
    images2 = dict(IMAGES)
    images2["cloudflared"] = "docker.io/library/cloudflared@sha256:" + _hex("99")
    spec2["expected_images"] = images2
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec2, for_recover=True)


def test_identity_unknown_service_refused(tmp_path: Path) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.validate_service_name("cloudflared")
    for service in rec.SIX_SERVICE_ALLOWLIST:
        assert rec.validate_service_name(service) == service


def test_identity_wrong_manifest_or_commit_refused(tmp_path: Path) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(
            make_spec(tmp_path, manifest_sha256="0" * 63 + "g"), for_recover=True
        )
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(
            make_spec(tmp_path, expected_source_commit="short"), for_recover=True
        )


def test_identity_authoritative_candidate_validator(tmp_path: Path) -> None:
    assert rec.validate_candidate_field("cand-001") == "cand-001"
    for bad in ["", "has space", "trailing-", "../escape", "a" * 129]:
        with pytest.raises(rec.RecoveryError):
            rec.validate_candidate_field(bad)


def test_production_lock_path_untouched(tmp_path: Path) -> None:
    spec = make_spec(tmp_path, lock_path=PRODUCTION_LOCK_CANONICAL_PATH)
    with pytest.raises(rec.RecoveryError):
        rec.validate_required_identities(spec, for_recover=True)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(PRODUCTION_LOCK_CANONICAL_PATH)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_read(PRODUCTION_LOCK_CANONICAL_PATH)


def test_inspect_wrong_commit_and_dirty_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    ctx, _ = make_ctx(spec)
    ctx.local.outputs[("git", "-C", "/repo", "rev-parse", "HEAD")] = rec.CommandResult(
        argv=("git",), exit_code=0, stdout=b"0" * 40 + b"\n", stderr=b""
    )
    with pytest.raises(rec.RecoveryError):
        rec.run_inspect(ctx, inspect_artifact_path=str(tmp_path / "i.json"))
    ctx2, _ = make_ctx(spec)
    ctx2.local.outputs[("git", "-C", "/repo", "status", "--porcelain")] = (
        rec.CommandResult(argv=("git",), exit_code=0, stdout=b" M dirty\n", stderr=b"")
    )
    with pytest.raises(rec.RecoveryError):
        rec.run_inspect(ctx2, inspect_artifact_path=str(tmp_path / "i2.json"))


def test_derive_lock_id_handles_uppercase_candidates() -> None:
    assert rec.derive_lock_id("Cand.001_X") == "preprod-cand-001-x"
    assert rec.derive_lock_id("cand-001") == "preprod-cand-001"


# --- SSH target and remote argv strictness (F4) ---------------------------------

SSH_INJECTION_CORPUS = [
    "-oProxyCommand=evil",
    "operator@host; rm -rf /",
    "operator@host && id",
    "operator@host | id",
    "operator@host`id`",
    "operator@host$(id)",
    "operator@host${HOME}",
    "operator@host\nmalicious",
    "operator@host\rmalicious",
    "operator@host\targ",
    "operator@host extra-token",
    "-operator@host",
    "operator@",
    "@host",
    "operator@@host",
    "operator@host@extra",
    "operator@-leadingdash.example",
    "operator@host..example",
    "operator@host_name!",
    "",
    "   ",
    "operator@h ost",
    "op erator@host",
    "--",
    "operator@host -- --nope",
    "operator@host;>",
    "operator@host~user",
    "operator@host'quote",
    'operator@host"quote',
    "operator@host\\escape",
    "operator@host*wild",
    "operator@host?wild",
    "operator@ho$st",
    "operator@/abs/path",
    "operator@host:22",
    "-o",
]


@pytest.mark.parametrize("target", SSH_INJECTION_CORPUS)
def test_ssh_target_injection_corpus_refused(target: str) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.split_ssh_target(target)
    with pytest.raises(rec.RecoveryError):
        rec.build_ssh_argv(target, ["/bin/sh", "x"])


def test_ssh_user_host_validated_separately() -> None:
    user, host = rec.split_ssh_target("operator@preprod.example")
    assert (user, host) == ("operator", "preprod.example")
    with pytest.raises(rec.RecoveryError):
        rec.validate_ssh_user("-operator")
    with pytest.raises(rec.RecoveryError):
        rec.validate_ssh_user("op erator")
    with pytest.raises(rec.RecoveryError):
        rec.validate_ssh_user("")
    with pytest.raises(rec.RecoveryError):
        rec.validate_ssh_host("-bad.example")
    with pytest.raises(rec.RecoveryError):
        rec.validate_ssh_host("bad..example")
    with pytest.raises(rec.RecoveryError):
        rec.validate_ssh_host("")
    assert rec.validate_ssh_host("10.0.0.5") == "10.0.0.5"
    assert rec.validate_ssh_host("preprod") == "preprod"


def test_ssh_argv_positions_and_strict_options() -> None:
    argv = rec.build_ssh_argv(
        "operator@preprod.example", list(rec.FIXED_SUDO_HELPER_ARGV),
        port=2222, identity_file="/home/op/.ssh/id",
        known_hosts_file="/home/op/.ssh/known_hosts", connect_timeout=10,
    )
    assert argv[:2] == ("ssh", "-o")
    assert "StrictHostKeyChecking=yes" in argv
    assert "BatchMode=yes" in argv
    assert argv[argv.index("-p") + 1] == "2222"
    assert argv[argv.index("-i") + 1] == "/home/op/.ssh/id"
    assert "UserKnownHostsFile=/home/op/.ssh/known_hosts" in argv
    target_index = argv.index("operator@preprod.example")
    assert argv[target_index + 1] == "--"
    assert tuple(argv[target_index + 2:]) == rec.FIXED_SUDO_HELPER_ARGV


def test_ssh_remote_token_grammar() -> None:
    for bad in [[""], ["ok", ""], ["semi;colon"], ["a b"], ["$x"], ["`x`"],
                ["a|b"], ["a&b"], ["a>b"], ["--"],
                ["\xc3\xa9nicode"], ["tab\there"], ["new\nline"]]:
        with pytest.raises(rec.RecoveryError):
            rec.validate_remote_argv(bad)
        with pytest.raises(rec.RecoveryError):
            rec.validate_compose_translation_argv(bad)
    # validate_remote_argv allows ONLY FIXED_SUDO_HELPER_ARGV (refuses /bin/sh and docker).
    assert rec.validate_remote_argv(rec.FIXED_SUDO_HELPER_ARGV) == rec.FIXED_SUDO_HELPER_ARGV
    for non_fixed in (
        ["/bin/sh", "/usr/local/bin/redis-healthcheck.sh"],
        ["docker", "compose", "--project-name"],
        ["docker", "ps"],
        ["sudo", "sh"],
    ):
        with pytest.raises(rec.RecoveryError):
            rec.validate_remote_argv(non_fixed)
    with pytest.raises(rec.RecoveryError):
        rec.build_ssh_argv("-oProxyCommand=x", list(rec.FIXED_SUDO_HELPER_ARGV))
    assert rec.validate_compose_translation_argv(["docker", "compose", "--project-name"])


def test_ssh_translation_uses_validated_target_and_remote() -> None:
    runner = rec.SystemSSHRunner(ssh_target="operator@preprod.example")
    argv = runner.build_remote(rec.FIXED_SUDO_HELPER_ARGV)
    assert argv[0] == "ssh"
    assert "operator@preprod.example" in argv
    assert tuple(argv[-4:]) == rec.FIXED_SUDO_HELPER_ARGV
    with pytest.raises(rec.RecoveryError):
        runner.build_remote(["docker", "ps"])
    with pytest.raises(rec.RecoveryError):
        rec.SystemSSHRunner(ssh_target="operator@host; evil")


# --- Lock paths without realpath weakening (F5) ---------------------------------

def test_lock_parent_rules(tmp_path: Path) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire("relative/path.json")
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(tmp_path / "missing-dir" / "x.json"))


def test_lock_refuses_symlink_at_path_parent_and_ancestors(tmp_path: Path) -> None:
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    link_dir = tmp_path / "linked"
    os.symlink(real_dir, link_dir)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(link_dir / "x.json"))
    parent_link = tmp_path / "parent-link"
    os.symlink(real_dir, parent_link)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(parent_link / "sub" / "x.json"))
    ancestor = tmp_path / "anc"
    ancestor.mkdir()
    evil = ancestor / "evil"
    os.symlink(real_dir, evil)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(evil / "sub" / "x.json"))
    target_file = real_dir / "lock.json"
    target_file.write_text("{}")
    link_file = tmp_path / "lock-link.json"
    os.symlink(target_file, link_file)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(link_file))
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_read(str(link_file))
    non_dir = tmp_path / "afile"
    non_dir.write_text("x")
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(non_dir / "x.json"))


def test_lock_refuses_world_writable_parent(tmp_path: Path) -> None:
    open_parent = tmp_path / "open"
    open_parent.mkdir()
    os.chmod(open_parent, 0o777)
    try:
        with pytest.raises(rec.RecoveryError):
            rec.validate_lock_path_for_acquire(str(open_parent / "x.json"))
    finally:
        os.chmod(open_parent, 0o755)


def test_lock_real_dirs_validate_without_false_refusal(tmp_path: Path) -> None:
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)
    assert rec.validate_lock_path_for_acquire(str(nested / "x.json"))


def test_lock_acquire_refuses_existing_path_in_any_form(tmp_path: Path) -> None:
    existing = tmp_path / "exists.json"
    existing.write_text("{}")
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(existing))
    link_target = tmp_path / "t.json"
    link_target.write_text("{}")
    link = tmp_path / "l.json"
    os.symlink(link_target, link)
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(link))
    directory = tmp_path / "d"
    directory.mkdir()
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_acquire(str(directory))


def test_lock_read_refuses_missing_and_nonregular(tmp_path: Path) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_read(str(tmp_path / "absent.json"))
    directory = tmp_path / "d2"
    directory.mkdir()
    with pytest.raises(rec.RecoveryError):
        rec.validate_lock_path_for_read(str(directory))


# --- Exact-next state machine (F12) ----------------------------------------------

def test_state_exact_next_transitions() -> None:
    state = rec.RecoveryState()
    assert state.phase == rec.RECOVERY_PHASES[0]
    assert state.posture() == rec.READ_ONLY
    with pytest.raises(rec.RecoveryError):
        state.advance("verify-repo")
    with pytest.raises(rec.RecoveryError):
        state.advance("verify-bundle-contract")
    with pytest.raises(rec.RecoveryError):
        state.advance("no-such-phase")
    state.advance("verify-candidate")
    assert state.phase == "verify-candidate"
    with pytest.raises(rec.RecoveryError):
        state.advance("verify-repo")
    with pytest.raises(rec.RecoveryError):
        state.advance("verify-candidate")
    state.advance("verify-bundle-contract")


def test_state_seal_and_terminal() -> None:
    state = rec.RecoveryState()
    with pytest.raises(rec.RecoveryError):
        state.seal()
    for name in rec.RECOVERY_PHASES[1:]:
        state.advance(name)
    assert state.phase == rec.RECOVERY_PHASES[-1]
    state.seal()
    assert state.is_terminal is True
    with pytest.raises(rec.RecoveryError):
        state.advance(rec.RECOVERY_PHASES[-1])


def test_state_direct_mutation_refused() -> None:
    state = rec.RecoveryState()
    with pytest.raises(AttributeError):
        state.phase = "verify-candidate"  # type: ignore[misc]
    with pytest.raises(AttributeError):
        state.mutation_started = True  # type: ignore[misc]
    with pytest.raises(AttributeError):
        state.redis_write_assumed = True  # type: ignore[misc]
    with pytest.raises(AttributeError):
        state.failure_phase = "x"  # type: ignore[misc]


def test_redis_write_requires_mutation_first() -> None:
    state = rec.RecoveryState()
    with pytest.raises(rec.RecoveryError):
        state.mark_redis_write_assumed()
    state.mark_mutation_started()
    assert state.posture() == rec.MUTATION_STARTED
    state.mark_redis_write_assumed()
    assert state.posture() == rec.REDIS_WRITE_ASSUMED
    assert state.mutation_started is True


# --- Conservative mutation classification (F3) -----------------------------------

def test_recover_success_sets_boundaries(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, artifact, _ = run_golden_recover(tmp_path, spec)
    assert artifact["mutation_started"] is True
    assert artifact["redis_write_assumed"] is True
    assert artifact["failure_phase"] is None
    assert artifact["final_classification"] == "RECOVERED-verify-required"
    assert artifact.get("lock_completed") is True
    assert [op["phase"] for op in artifact["operations"]][:1] == ["verify-repo"]
    assert [entry for entry in artifact["phase_history"]] == list(rec.RECOVERY_PHASES)


def test_failure_before_first_stop_stays_read_only(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    del spec["deployment_env"]
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, _ = make_ctx(spec)
    recover_path = str(tmp_path / "recover-ro.json")
    ctx.spec["recover_artifact_path"] = recover_path
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is False
    assert artifact["redis_write_assumed"] is False
    assert artifact["attempt_posture"] == rec.ATTEMPT_READ_ONLY
    assert artifact["environment_posture"] == rec.ENV_POSTURE_CLEAR
    assert artifact["final_classification"] == "READ_ONLY_THIS_ATTEMPT-aborted-pre-mutation"
    assert artifact["failure_phase"] == "validate-env"
    assert artifact["secondary_failures"] == []


def test_first_stop_sets_mutation_and_later_failures_retain(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="worker"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.CommandResult(
        argv=("service-stop",), exit_code=1, stdout=b"", stderr=b"boom"
    )
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r2.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assert artifact["failure_phase"] == "stop-applications"
    assert "human-review-required" in artifact["final_classification"]
    assert artifact["secondary_failures"] == []


def test_mutation_flag_durable_before_first_stop_call(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="orchestrator"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.CommandResult(
        argv=("service-stop",), exit_code=1, stdout=b"", stderr=b"stop failed"
    )
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r3.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assessment = guards.read_lock(
        spec["lock_path"], now="2026-01-01T00:05:00Z",
        requested_candidate_id="cand-001", requested_manifest_sha256=MANIFEST,
    )
    assert assessment.status == "interrupted"
    # The retained lock file durably described the attempted next operation.
    with open(spec["lock_path"], encoding="utf-8") as handle:
        retained = json.load(handle)
    assert retained["status"] == "interrupted"
    assert "MUTATION_STARTED" in retained["detail"] or "stop" in retained["detail"]


@pytest.mark.parametrize("effect", ["timeout", "truncated", "connlost", "unknown"])
def test_mutation_unknown_outcomes_require_review(tmp_path: Path, effect: str) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="orchestrator"
    )
    key = json.dumps(op, sort_keys=True)
    if effect == "timeout":
        handles["docker"].outputs[key] = TimeoutError("dial timed out")
    elif effect == "truncated":
        truncated = rec.CommandResult(argv=("x",), exit_code=0, stdout=b"y", stderr=b"")
        object.__setattr__(truncated, "truncated", True)
        handles["docker"].outputs[key] = truncated
    elif effect == "connlost":
        handles["docker"].outputs[key] = ConnectionError("connection lost")
    else:
        handles["docker"].outputs[key] = rec.RunnerUnknownOutcomeError("effect unknown")
    ctx.spec["recover_artifact_path"] = str(tmp_path / f"r-{effect}.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assert artifact["final_classification"] == "MUTATION_STARTED-human-review-required"
    failure_ops = [op for op in artifact["operations"] if op["kind"] == "failure"]
    assert failure_ops and failure_ops[0]["outcome"] == "unknown"


def test_redis_create_unknown_stays_write_assumed(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-create", project=spec["compose_project"], service="redis"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.RunnerUnknownOutcomeError(
        "create effect unknown"
    )
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-redis.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assert artifact["redis_write_assumed"] is True
    assert artifact["failure_phase"] == "recreate-redis"
    assert "human-review-required" in artifact["final_classification"]


def test_no_retry_resume_or_rollback_in_success_artifact(tmp_path: Path) -> None:
    _, artifact, _ = run_golden_recover(tmp_path, make_spec(tmp_path))
    text = json.dumps(artifact)
    # Path-valued fields embed tmp_path (which contains this test's name);
    # strip them so the capability-word scan is meaningful.
    for value in (artifact.get("lock_path"), artifact.get("retained_evidence_path")):
        if value:
            text = text.replace(str(value), "")
    for op in artifact["operations"]:
        shape = op.get("shape", {})
        if isinstance(shape, dict) and shape.get("lock_path"):
            text = text.replace(str(shape["lock_path"]), "")
    rendered = text.lower()
    for word in ("retry", "resume", "rollback", "cleanup", "restart"):
        assert word not in rendered


# --- Real retained-lock heartbeats (F6) ------------------------------------------

def test_heartbeat_chains_revision_and_gaps_ok(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, artifact, _ = run_golden_recover(tmp_path, spec)
    assert artifact["lock_completed"] is True
    from scripts import candidate_production_guards as guards

    assessment = guards.read_lock(
        spec["lock_path"], now="2026-01-01T00:05:00Z",
        requested_candidate_id="cand-001", requested_manifest_sha256=MANIFEST,
    )
    assert assessment.status == "completed"


def test_heartbeat_gaps_bounded_over_advancing_clock(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    bundle, _ = build_fakes(spec)
    ctx = rec.RecoveryContext(
        spec=dict(spec), local=bundle["local"], ssh=bundle["ssh"],
        docker=bundle["docker"], http=bundle["http"],
        external_http=bundle["external_http"], clock=rec.FakeClock(tick_seconds=45),
        evidence=bundle["evidence"],
    )
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-clock.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["final_classification"] == "RECOVERED-verify-required"
    assert ctx.heartbeat_gaps_ok()
    instants = [entry["at"] for entry in ctx.heartbeat_log]
    assert len(instants) > 30
    total = (
        rec._iso_to_dt(instants[-1]) - rec._iso_to_dt(instants[0])
    ).total_seconds()
    assert total > 300


def test_heartbeat_revision_conflict_stays_conservative(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    external_advanced = {"done": False}

    real_run = handles["docker"].run_compose

    def advancing_run(operation: object, *, timeout_seconds: int) -> rec.CommandResult:
        result = real_run(operation, timeout_seconds=timeout_seconds)  # type: ignore[arg-type]
        if not external_advanced["done"]:
            external_advanced["done"] = True
            guards.heartbeat_lock(
                spec["lock_path"],
                expected_lock_id=rec.derive_lock_id(spec["candidate_id"]),
                expected_candidate_id=spec["candidate_id"],
                expected_manifest_sha256=spec["manifest_sha256"],
                expected_holder="op@host:recover",
                expected_updated_at=ctx.expected_updated_at,
                now=ctx.clock.now_iso(),
            )
        return result

    handles["docker"].run_compose = advancing_run  # type: ignore[method-assign]
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-conflict.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assert "human-review-required" in artifact["final_classification"]


def test_heartbeat_failure_after_mutation_marks_interrupted(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    real_run = handles["docker"].run_compose

    def deleting_run(operation: object, *, timeout_seconds: int) -> rec.CommandResult:
        result = real_run(operation, timeout_seconds=timeout_seconds)  # type: ignore[arg-type]
        try:
            os.unlink(spec["lock_path"])
        except OSError:
            pass
        return result

    handles["docker"].run_compose = deleting_run  # type: ignore[method-assign]
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-del.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assert "human-review-required" in artifact["final_classification"]
    assert any(
        entry["stage"] in ("mark-interrupted", "lock-refresh")
        for entry in artifact["secondary_failures"]
    )


# --- Universal operational failure handling (F8) ------------------------------------

def test_runner_exceptions_normalized_without_masking(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="worker"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = OSError("disk gone")
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-os.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    rendered = json.dumps(artifact)
    assert "disk gone" in rendered or "failed" in rendered
    assert artifact["final_classification"] == "MUTATION_STARTED-human-review-required"


def test_evidence_write_failure_does_not_mask_primary(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="worker"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = OSError("stop blew up")
    recover_path = str(tmp_path / "r-ev.json")
    ctx.spec["recover_artifact_path"] = recover_path
    ctx.evidence = rec.FakeEvidenceWriter(fail_on={recover_path})
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert "stop blew up" in json.dumps(artifact) or "failed" in json.dumps(artifact)
    assert artifact["final_classification"] == "MUTATION_STARTED-human-review-required"
    assert any(
        entry["stage"] == "failure-evidence-write"
        for entry in artifact["secondary_failures"]
    )


def test_evidence_writer_raw_error_normalized(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    ctx, _ = make_ctx(spec)
    ctx.evidence = rec.FakeEvidenceWriter(
        error_on={str(tmp_path / "i-raw.json"): OSError("raw disk failure")}
    )
    with pytest.raises(rec.RecoveryError):
        rec.run_inspect(ctx, inspect_artifact_path=str(tmp_path / "i-raw.json"))


def test_keyboard_interrupt_propagates_and_marks_interrupted(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)

    def interrupting_run(operation: object, *, timeout_seconds: int) -> rec.CommandResult:
        raise KeyboardInterrupt("operator stop")

    handles["docker"].run_compose = interrupting_run  # type: ignore[method-assign]
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-ki.json")
    with pytest.raises(KeyboardInterrupt):
        rec.run_recover(
            ctx, inspect_artifact_path=inspect_path,
            expected_inspect_digest=inspect_artifact["artifact_digest"],
            holder="op@host:recover",
        )
    assessment = guards.read_lock(
        spec["lock_path"], now="2026-01-01T00:05:00Z",
        requested_candidate_id="cand-001", requested_manifest_sha256=MANIFEST,
    )
    assert assessment.status == "interrupted"


# --- Every verification phase gathers facts (F9) ---------------------------------

def test_full_phase_effect_assertions(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, artifact, _ = run_golden_recover(tmp_path, spec)
    facts = artifact["verification_facts"]
    for key in (
        "redis_pre", "volume_post_removal", "volume_post_recreate", "redis_post",
        "orchestrator_health", "agents", "images", "deployment",
        "volume_attachment", "persisted_general", "persisted_collaboration",
        "functional_task", "local_ingress", "external_ingress", "cloudflared",
        "inventory", "env",
    ):
        assert key in facts, f"missing verification fact: {key}"
    assert facts["redis_pre"]["healthy"] is True
    assert facts["volume_post_removal"] == facts["volume_post_recreate"]
    assert facts["persisted_general"]["task_id"] == GENERAL_TASK
    assert facts["persisted_collaboration"]["child_ids"] == sorted(CHILD_TASKS)
    assert facts["functional_task"]["task_id"] == SMOKE_TASK
    assert facts["agents"] == sorted(e["agent_id"] for e in AGENTS)
    assert facts["local_ingress"]["agent_ids"] == sorted(e["agent_id"] for e in AGENTS)
    assert facts["external_ingress"]["agent_ids"] == sorted(e["agent_id"] for e in AGENTS)
    assert facts["cloudflared"] == {
        "expected_absent": True, "present": False, "inspect_had_cloudflared": False,
    }
    phases_in_ops = {op["phase"] for op in artifact["operations"]}
    assert set(rec.RECOVERY_PHASES) <= phases_in_ops | {"verify-repo"}


def test_volume_drift_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    drifted_list = json.loads(volume_payload(spec).decode())
    drifted_list[0]["mountpoint"] = "/different/mountpoint"
    drifted = json.dumps(drifted_list).encode()
    real_outputs = dict(handles["docker"].outputs)
    inspects = {"n": 0}

    def volume_run(operation: object, *, timeout_seconds: int) -> rec.CommandResult:
        assert isinstance(operation, dict)
        if operation.get("action") != "inspect":
            key = json.dumps(operation, sort_keys=True)
            stored = real_outputs[key]
            assert isinstance(stored, rec.CommandResult)
            return stored
        inspects["n"] += 1
        payload = volume_payload(spec) if inspects["n"] == 1 else drifted
        return rec.CommandResult(argv=("inspect",), exit_code=0,
                                 stdout=payload, stderr=b"")

    handles["docker"].run_compose = volume_run  # type: ignore[method-assign]
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-drift.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["failure_phase"] == "verify-persisted-state"
    assert "human-review-required" in artifact["final_classification"]


def test_functional_task_exhaustion_is_unknown(tmp_path: Path) -> None:
    spec = make_spec(tmp_path, poll_attempts=2)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    handles["http"].gets[f"{rec.TARGET_TASKS_URL}/{SMOKE_TASK}/result"] = {
        "status": "pending", "sources": None, "task_id": SMOKE_TASK,
    }
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-pending.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["failure_phase"] == "functional-task"
    failure_ops = [op for op in artifact["operations"] if op["kind"] == "failure"]
    assert failure_ops and failure_ops[0]["outcome"] == "unknown"


def test_external_ingress_uses_operator_side_runner_only(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, recover_artifact, recover_path = run_golden_recover(tmp_path, spec)
    ctx, handles = make_ctx(spec, clock=rec.FakeClock(start="2026-01-02T00:00:00Z"))
    ctx.spec["verify_artifact_path"] = str(tmp_path / "v-ext.json")
    artifact = rec.run_verify(
        ctx, recover_artifact_path=recover_path,
        expected_recover_digest=recover_artifact["artifact_digest"],
    )
    assert artifact["final_disposition"] == "verified"
    public = str(spec["public_base_url"])
    assert all(not url.startswith(public) for url in handles["http"].get_calls)
    assert any(url.startswith(public) for url in handles["external"].get_calls)


def test_target_http_cannot_substitute_for_external_proof(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, recover_artifact, recover_path = run_golden_recover(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    handles["external"].gets.clear()
    ctx.spec["verify_artifact_path"] = str(tmp_path / "v-noext.json")
    with pytest.raises(rec.RecoveryError):
        rec.run_verify(
            ctx, recover_artifact_path=recover_path,
            expected_recover_digest=recover_artifact["artifact_digest"],
        )


def test_cloudflared_presence_refused_when_expected_absent(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    key = op_key(action="compose-config", project=spec["compose_project"])
    handles["docker"].outputs[key] = rec.CommandResult(
        argv=("compose-config",), exit_code=0,
        stdout=config_payload(spec, extra_service="cloudflared"), stderr=b"",
    )
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-cf.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["failure_phase"] == "verify-cloudflared-noninterference"


def test_known_task_bindings_exact(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    _, artifact, _ = run_golden_recover(tmp_path, spec)
    assert artifact["verification_facts"]["persisted_general"]["status"] == "completed"
    collab = artifact["verification_facts"]["persisted_collaboration"]
    assert collab["task_id"] == COLLAB_TASK
    assert collab["child_ids"] == sorted(CHILD_TASKS)
    spec2 = make_spec(tmp_path)
    inspect2, inspect_path2 = write_inspect_artifact(tmp_path, spec2)
    ctx2, handles2 = make_ctx(spec2)
    handles2["http"].gets[f"{rec.TARGET_TASKS_URL}/{COLLAB_TASK}/children"] = {
        "parent_task_id": COLLAB_TASK, "child_task_ids": ["task-child-1"],
    }
    ctx2.spec["recover_artifact_path"] = str(tmp_path / "r-collab.json")
    artifact2 = rec.run_recover(
        ctx2, inspect_artifact_path=inspect_path2,
        expected_inspect_digest=inspect2["artifact_digest"], holder="op@host:recover",
    )
    assert artifact2["failure_phase"] == "verify-persisted-collaboration"


# --- Docker policy and exact argv translation (F7) ----------------------------------

def test_docker_exact_vectors_pass(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    for service in ("redis", "orchestrator", "worker"):
        rec.build_compose_operation(
            action="service-stop", project=spec["compose_project"], service=service
        )
    redis_container = rec.exact_redis_container_name(spec["compose_project"])
    rec.build_compose_operation(
        action="container-rm",
        project=spec["compose_project"],
        service="redis",
        container=redis_container,
        extra={"expected_container": redis_container},
    )


@pytest.mark.parametrize(
    "tokens",
    [
        ["docker", "compose", "down"],
        ["docker", "volume", "rm", "x"],
        ["up", "--remove-orphans"],
        ["up", "--build"],
        ["up", "--pull"],
        ["docker", "system", "prune"],
        ["prune"],
        ["docker", "compose", "down", "--volumes"],
    ],
)
def test_docker_prohibited_final_argv_refused(tokens: list[str]) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.refuse_prohibited_final_argv(tokens)
    # The substrings must not false-positive on legitimate tokens.
    rec.refuse_prohibited_final_argv(["docker", "compose", "--no-build", "up"])


def test_docker_no_build_substring_false_positive() -> None:
    rec.refuse_prohibited_final_argv(
        ["docker", "compose", "up", "--detach", "--no-deps", "--no-build", "redis"]
    )


def test_docker_wrong_container_removal_refused(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    with pytest.raises(rec.RecoveryError):
        rec.build_compose_operation(
            action="container-rm",
            project=spec["compose_project"],
            service="redis",
            container="autonomous-agent-lab-orchestrator-1",
            extra={"expected_container": rec.exact_redis_container_name(spec["compose_project"])},
        )


def _expected_argv() -> dict[tuple[str, ...], tuple[str, ...]]:
    project = EXPECTED_COMPOSE_PROJECT
    project_dir = "/srv/tiny"
    compose_file = "/srv/tiny/docker-compose.yml"
    base = (
        "docker", "compose", "--project-name", project,
        "--project-directory", project_dir, "-f", compose_file,
    )
    redis_container = f"{project}-redis-1"
    return {
        ("stop", "orchestrator"): (*base, "stop", "orchestrator"),
        ("up", "redis"): (
            *base, "up", "--detach", "--no-deps", "--no-build", "--pull", "never", "redis"
        ),
        ("up", "worker"): (
            *base, "up", "--detach", "--no-deps", "--no-build", "--pull", "never", "worker"
        ),
        ("ps", "redis"): (*base, "ps", "--format", "json", "redis"),
        ("config",): (*base, "config", "--no-interpolate", "--format", "json"),
        ("ps",): (*base, "ps", "--format", "json"),
        ("inspect-volume",): ("docker", "inspect",
                              EXPECTED_RESOLVED_REDIS_VOLUME),
        ("rm",): ("docker", "rm", redis_container),
        ("redis-healthcheck",): (
            "docker", "exec", redis_container, "/bin/sh", "/usr/local/bin/redis-healthcheck.sh"
        ),
    }


def _op_for(key: tuple[str, ...], project: str) -> dict[str, object]:
    if key[0] == "stop":
        return rec.build_compose_operation(
            action="service-stop", project=project, service=key[1])
    if key[0] == "up":
        return rec.build_compose_operation(
            action="service-create", project=project, service=key[1])
    if key[0] == "ps" and len(key) == 2:
        return rec.build_compose_operation(
            action="status-query", project=project, service=key[1])
    if key == ("config",):
        return rec.build_compose_operation(action="compose-config", project=project)
    if key == ("ps",):
        return rec.build_compose_operation(action="compose-ps", project=project)
    if key == ("inspect-volume",):
        return rec.build_compose_operation(
            action="inspect", project=project,
            extra={"kind": "volume", "target": EXPECTED_RESOLVED_REDIS_VOLUME})
    if key == ("rm",):
        container = f"{project}-redis-1"
        return rec.build_compose_operation(
            action="container-rm", project=project, service="redis",
            container=container, extra={"expected_container": container})
    if key == ("redis-healthcheck",):
        container = f"{project}-redis-1"
        return rec.build_compose_operation(
            action="redis-healthcheck", project=project, service="redis",
            container=container, extra={"expected_container": container})
    raise AssertionError(key)


@pytest.mark.parametrize("key", sorted(_expected_argv()))
def test_translator_exact_argv(key: tuple[str, ...]) -> None:
    expected = _expected_argv()[key]
    observed = rec.translate_compose_operation_to_argv(
        _op_for(key, EXPECTED_COMPOSE_PROJECT),
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        project_directory="/srv/tiny",
    )
    assert observed == expected


def test_translator_negative_cases() -> None:
    project = EXPECTED_COMPOSE_PROJECT
    compose_file = "/srv/tiny/docker-compose.yml"
    pull = rec.build_compose_operation(
        action="pull", project=project, image="x@sha256:" + "0" * 64)
    with pytest.raises(rec.RecoveryError):
        rec.translate_compose_operation_to_argv(
            pull, compose_file=compose_file, project=project)
    with pytest.raises(rec.RecoveryError):
        rec.translate_compose_operation_to_argv(
            {"action": "compose-down", "project": project},
            compose_file=compose_file, project=project)
    with pytest.raises(rec.RecoveryError):
        rec.translate_compose_operation_to_argv(
            _op_for(("stop", "orchestrator"), project),
            compose_file=compose_file, project="other-project")
    wrong_rm = {"action": "container-rm", "project": project, "service": "redis",
                "container": f"{project}-worker-1",
                "extra": {"expected_container": f"{project}-redis-1"}}
    with pytest.raises(rec.RecoveryError):
        rec.translate_compose_operation_to_argv(
            wrong_rm, compose_file=compose_file, project=project)
    down = list(_expected_argv()[("stop", "orchestrator")])
    down[down.index("stop")] = "down"
    with pytest.raises(rec.RecoveryError):
        rec.refuse_prohibited_final_argv(down)
    with pytest.raises(rec.RecoveryError):
        rec.translate_compose_operation_to_argv(
            {"action": "service-start", "project": project, "service": "redis"},
            compose_file=compose_file, project=project)


def test_production_runners_constructed_and_fail_closed_for_unapproved(tmp_path: Path) -> None:
    nonce_file = tmp_path / "auth.nonce"
    nonce_file.write_text(("A" * 44) + "\n")
    os.chmod(nonce_file, 0o600)
    spec = make_spec(
        tmp_path,
        ssh_port=2222,
        ssh_identity_file="/home/op/.ssh/id_test",
        ssh_known_hosts_file="/home/op/.ssh/known_hosts_test",
        authorization_id="auth-test-0001",
        authorization_nonce_file=str(nonce_file),
    )
    bundle = rec.build_runner_bundle(spec)
    assert set(bundle) == {"local", "ssh", "docker", "http", "external_http",
                           "clock", "evidence"}
    assert isinstance(bundle["local"], rec.SubprocessLocalRunner)
    assert isinstance(bundle["ssh"], rec.SystemSSHRunner)
    assert isinstance(bundle["docker"], rec.ProductionDockerRunner)
    assert isinstance(bundle["http"], rec.TargetHelperHTTPRunner)
    assert isinstance(bundle["external_http"], rec.UrllibHTTPRunner)
    # B3: ProductionDockerRunner and TargetHelperHTTPRunner reuse configured SSH runner.
    assert bundle["docker"]._ssh is bundle["ssh"]
    assert bundle["http"]._ssh is bundle["ssh"]
    assert bundle["ssh"].port == 2222
    assert bundle["ssh"].identity_file == "/home/op/.ssh/id_test"
    assert bundle["ssh"].known_hosts_file == "/home/op/.ssh/known_hosts_test"
    # Missing authorization fails closed.
    with pytest.raises(rec.RecoveryError):
        rec.build_runner_bundle(make_spec(tmp_path))
    # Arbitrary / unapproved surfaces still refuse.
    with pytest.raises(rec.RecoveryError):
        bundle["local"].run(["/bin/sh", "-c", "id"], timeout_seconds=10)
    with pytest.raises(rec.RecoveryError):
        bundle["ssh"].run(spec["ssh_target"], ["/bin/sh", "x"], timeout_seconds=10)
    with pytest.raises(rec.RecoveryError):
        bundle["http"].get("http://orchestrator:8080/health", timeout_seconds=10)
    with pytest.raises(rec.RecoveryError):
        bundle["external_http"].get("http://insecure.example/health", timeout_seconds=10)
    remote = bundle["docker"].build_remote_argv(
        {"action": "status-query", "project": spec["compose_project"],
         "service": "redis", "image": None, "container": None})
    assert remote == (
        "docker", "compose", "--project-name", spec["compose_project"],
        "--project-directory", spec["bundle_root"], "-f", spec["compose_file"],
        "ps", "--format", "json", "redis",
    )
    with pytest.raises(rec.RecoveryError):
        rec.build_runner_bundle(dict(spec, ssh_target="bad target!!"))


def test_docker_production_constants_unaltered() -> None:
    assert EXPECTED_COMPOSE_PROJECT == "autonomous-agent-lab"
    assert EXPECTED_RESOLVED_REDIS_VOLUME == "autonomous-agent-lab_redis_data"
    assert EXPECTED_RESOLVED_NETWORK == "autonomous-agent-lab_agent_net"


# --- Locks -------------------------------------------------------------------------


def test_lock_acquire_heartbeat_completion(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    lock_path = str(tmp_path / "ops" / "preprod.json")
    os.makedirs(str(tmp_path / "ops"))
    now = "2026-01-01T00:00:00Z"
    record = rec.preprod_lock_record(
        lock_id="preprod-cand-001",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        holder="op@host:recover",
        now_iso=now,
    )
    rec.validate_lock_path_for_acquire(lock_path)
    rec.validate_holder("op@host:recover")
    acquired = guards.acquire_lock(lock_path, record)
    assert acquired.status == "active"
    assert stat.S_IMODE(os.lstat(lock_path).st_mode) == 0o600
    updated = guards.heartbeat_lock(
        lock_path,
        expected_lock_id="preprod-cand-001",
        expected_candidate_id="cand-001",
        expected_manifest_sha256=MANIFEST,
        expected_holder="op@host:recover",
        expected_updated_at=now,
        now="2026-01-01T00:05:00Z",
    )
    assert updated.status == "active"
    done = guards.mark_completed(
        lock_path,
        expected_lock_id="preprod-cand-001",
        expected_candidate_id="cand-001",
        expected_manifest_sha256=MANIFEST,
        expected_holder="op@host:recover",
        expected_updated_at="2026-01-01T00:05:00Z",
        now="2026-01-01T00:06:00Z",
    )
    assert done.status == "completed"


def test_lock_occupied_path_refusal_and_rerun_refusal(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    os.makedirs(str(tmp_path / "ops"))
    lock_path = str(tmp_path / "ops" / "preprod.json")
    now = "2026-01-01T00:00:00Z"
    record = rec.preprod_lock_record(
        lock_id="preprod-cand-001",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        holder="op@host:recover",
        now_iso=now,
    )
    guards.acquire_lock(lock_path, record)
    with pytest.raises(GuardError):
        guards.acquire_lock(lock_path, record)
    spec = make_spec(tmp_path, lock_path=lock_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, _ = make_ctx(spec)
    recover_path = str(tmp_path / "r-occupied.json")
    ctx.spec["recover_artifact_path"] = recover_path
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["final_classification"] == "READ_ONLY_THIS_ATTEMPT-refused-unresolved-prior-lock"
    assert artifact["attempt_posture"] == rec.ATTEMPT_READ_ONLY
    assert artifact["environment_posture"] == rec.ENV_POSTURE_UNRESOLVED_PRIOR
    assert artifact["failure_phase"] == "acquire-lock"
    assert artifact["mutation_started"] is False


def test_lock_interruption_on_post_mutation_failure(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="worker"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.CommandResult(
        argv=("x",), exit_code=1, stdout=b"", stderr=b"stop failed"
    )
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-int.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assessment = guards.read_lock(
        spec["lock_path"],
        now="2026-01-01T00:05:00Z",
        requested_candidate_id="cand-001",
        requested_manifest_sha256=MANIFEST,
    )
    assert assessment.status == "interrupted"


def test_lock_identity_mismatch_and_holder_refused(tmp_path: Path) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.validate_holder("not-a-holder")
    record = rec.preprod_lock_record(
        lock_id="preprod-cand-001",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        holder="op@host:recover",
        now_iso="2026-01-01T00:00:00Z",
    )
    assert record["holder"] == "op@host:recover"
    with pytest.raises(rec.RecoveryError):
        rec.preprod_lock_record(
            lock_id="preprod-cand-001",
            candidate_id="cand-001",
            manifest_sha256="short",
            holder="op@host:recover",
            now_iso="2026-01-01T00:00:00Z",
        )


def test_lock_heartbeat_stale_revision_refused(tmp_path: Path) -> None:
    from scripts import candidate_production_guards as guards

    lock_path = str(tmp_path / "stale.json")
    record = rec.preprod_lock_record(
        lock_id="preprod-cand-001", candidate_id="cand-001",
        manifest_sha256=MANIFEST, holder="op@host:recover",
        now_iso="2026-01-01T00:00:00Z",
    )
    guards.acquire_lock(lock_path, record)
    with pytest.raises(GuardError):
        guards.heartbeat_lock(
            lock_path, expected_lock_id="preprod-cand-001",
            expected_candidate_id="cand-001", expected_manifest_sha256=MANIFEST,
            expected_holder="op@host:recover",
            expected_updated_at="2026-01-01T00:00:01Z",
            now="2026-01-01T00:05:00Z",
        )


# --- Evidence (F11) ---------------------------------------------------------------------

def test_evidence_canonical_deterministic_and_linked(tmp_path: Path) -> None:
    _, artifact, _ = run_golden_recover(tmp_path, make_spec(tmp_path))
    digest = artifact["artifact_digest"]
    assert digest == rec.canonical_hash(
        {k: v for k, v in artifact.items() if k != "artifact_digest"}
    )
    assert artifact["inspect_digest"].startswith("sha256:")


def test_evidence_tamper_refused() -> None:
    doc = {"a": 1, "artifact_digest": "sha256:" + "0" * 64}
    assert rec.canonical_hash(doc) != doc["artifact_digest"]


def test_evidence_atomic_write_and_mode(tmp_path: Path) -> None:
    path = tmp_path / "inspect.json"
    doc = {"schema_version": 1, "candidate_id": "cand-001"}
    digest = rec.atomic_write_json(path, doc)
    assert stat.S_IMODE(os.lstat(str(path)).st_mode) == 0o600
    assert json.loads(path.read_text())["candidate_id"] == "cand-001"
    assert digest == rec.canonical_hash(doc)


def test_evidence_refuses_existing_target_in_any_form(tmp_path: Path) -> None:
    existing = tmp_path / "exists.json"
    existing.write_text("{}")
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(existing, {"a": 1})
    link_target = tmp_path / "t.json"
    link_target.write_text("{}")
    link = tmp_path / "l.json"
    os.symlink(link_target, link)
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(link, {"a": 1})
    directory = tmp_path / "d"
    directory.mkdir()
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(directory, {"a": 1})


def test_evidence_temp_collision_skipped_and_never_followed(tmp_path: Path) -> None:
    target = tmp_path / "staged.json"
    predicted = tmp_path / f"staged.json.tmp.{os.getpid()}.{rec._TEMP_COUNTER + 1}"
    predicted.write_text("unrelated-occupant")
    link_predicted = tmp_path / f"staged.json.tmp.{os.getpid()}.{rec._TEMP_COUNTER + 2}"
    os.symlink(target, link_predicted)
    rec.atomic_write_json(target, {"a": 1})
    assert json.loads(target.read_text())["a"] == 1
    assert predicted.read_text() == "unrelated-occupant"
    assert os.path.islink(link_predicted)


def test_evidence_short_write_and_fsync_failures(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real_write = os.write
    monkeypatch.setattr(os, "write", lambda fd, data: 0)
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(tmp_path / "short.json", {"a": 1})
    monkeypatch.setattr(os, "write", real_write)
    monkeypatch.setattr(os, "fsync", lambda fd: (_ for _ in ()).throw(OSError("fsync down")))
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(tmp_path / "fsync.json", {"a": 1})


def test_evidence_replace_failure_cleans_up_owned_temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os, "replace", lambda src, dst: (_ for _ in ()).throw(OSError("nope")))
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(tmp_path / "repl.json", {"a": 1})
    leftovers = [p for p in tmp_path.iterdir() if ".tmp." in p.name]
    assert leftovers == []
    assert not (tmp_path / "repl.json").exists()


def test_evidence_install_verification(tmp_path: Path) -> None:
    target = tmp_path / "v.json"
    rec.atomic_write_json(target, {"a": 1})
    payload = (json.dumps({"a": 1}, sort_keys=True, separators=(",", ":")) + "\n").encode()
    rec._verify_installed(str(target), payload)
    with open(target, "ab") as handle:
        handle.write(b"tampered")
    with pytest.raises(rec.RecoveryError):
        rec._verify_installed(str(target), payload)


def test_evidence_parent_fsync_failure_reported(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real_fsync = os.fsync
    calls = {"n": 0}

    def flaky_fsync(fd: int) -> None:
        calls["n"] += 1
        if calls["n"] >= 2:
            raise OSError("parent fsync down")
        return real_fsync(fd)

    monkeypatch.setattr(os, "fsync", flaky_fsync)
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(tmp_path / "pf.json", {"a": 1})
    assert (tmp_path / "pf.json").exists()


def test_evidence_secret_scan_refusal(tmp_path: Path) -> None:
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(
            tmp_path / "bad.json", {"runtime_token": "tok-secret-value-0001"}
        )
    with pytest.raises(rec.RecoveryError):
        rec.scan_for_secret_patterns({"redis_password": "hunter2-hunter2-hunter2-x"})


def test_evidence_failure_preserved_and_no_leak(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    op = rec.build_compose_operation(
        action="service-stop", project=spec["compose_project"], service="worker"
    )
    handles["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.CommandResult(
        argv=("x",), exit_code=1, stdout=b"", stderr=b"RUNTIME_TOKEN_WORKER=secret"
    )
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-leak.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    rendered = json.dumps(artifact)
    assert "RUNTIME_TOKEN_WORKER=secret" not in rendered
    assert "[redacted" in rendered
    assert artifact["failure_phase"] is not None


# --- Controlled subprocess environment (F13) ---------------------------------------

def test_subprocess_env_allowlist_and_determinism(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATH", "/usr/bin:/bin")
    monkeypatch.setenv("HOME", "/home/operator")
    env = rec.build_subprocess_env(purpose="git")
    assert env["LANG"] == "C.UTF-8"
    assert env["PATH"] == "/usr/bin:/bin"
    assert env["HOME"] == "/home/operator"
    for key in ("RUNTIME_TOKEN_WORKER", "RUNTIME_CREDENTIAL_PEPPER"):
        assert key not in env
    assert "RUNTIME_TOKEN" not in json.dumps(env)


def test_subprocess_env_deployment_values_compose_only() -> None:
    secrets = {"RUNTIME_TOKEN_WORKER": "s3cret", "SOME_FLAG": "1"}
    composed = rec.build_subprocess_env(purpose="compose", deployment_values=secrets)
    assert composed["SOME_FLAG"] == "1"
    for purpose in ("git", "ssh", "inspect", "http"):
        with pytest.raises(rec.RecoveryError):
            rec.build_subprocess_env(purpose=purpose, deployment_values=secrets)
        clean = rec.build_subprocess_env(purpose=purpose)
        assert "RUNTIME_TOKEN_WORKER" not in clean
        assert "s3cret" not in json.dumps(clean)


def test_subprocess_env_refuses_allowlist_override_and_unknown_purpose() -> None:
    with pytest.raises(rec.RecoveryError):
        rec.build_subprocess_env(
            purpose="compose", deployment_values={"PATH": "/evil"})
    with pytest.raises(rec.RecoveryError):
        rec.build_subprocess_env(purpose="tunnel")
    with pytest.raises(rec.RecoveryError):
        rec.build_subprocess_env(
            purpose="compose", deployment_values={"BAD KEY": "x"})


# --- API facts ---------------------------------------------------------------------------

def test_api_shapes_and_sources_null_accepted() -> None:
    assert rec.validate_health_payload({"status": "ok"}) == {"status": "ok"}
    with pytest.raises(rec.RecoveryError):
        rec.validate_health_payload({"status": "down"})
    assert len(rec.validate_agents_payload(list(AGENTS))) == 4
    with pytest.raises(rec.RecoveryError):
        rec.validate_agents_payload([{"agent_id": "worker-1"}])
    ok_result_shape = rec.validate_task_result_payload(
        {"status": "completed", "sources": None, "task_id": "t"}
    )
    assert ok_result_shape["sources"] is None
    with pytest.raises(rec.RecoveryError):
        rec.validate_task_result_payload({"status": "failed"})
    children = rec.validate_task_children_payload(
        {"parent_task_id": "p", "child_task_ids": ["c1"]}, parent_task_id="p"
    )
    assert children["child_count"] == 1
    collab = rec.validate_task_collaboration_payload({"full": "status"})
    assert collab["present"] is True
    with pytest.raises(rec.RecoveryError):
        rec.validate_task_collaboration_payload({})


def test_functional_task_failure_and_ingress_divergence(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, handles = make_ctx(spec)
    handles["http"].gets[f"{rec.TARGET_TASKS_URL}/{SMOKE_TASK}/result"] = {
        "status": "failed", "sources": None, "task_id": SMOKE_TASK,
    }
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-div1.json")
    artifact = rec.run_recover(
        ctx, inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
    )
    assert artifact["mutation_started"] is True
    assert artifact["failure_phase"] == "functional-task"
    spec2 = make_spec(tmp_path, poll_attempts=2)
    inspect2, inspect_path2 = write_inspect_artifact(tmp_path, spec2)
    ctx2, handles2 = make_ctx(spec2)
    handles2["external"].gets[str(spec2["public_base_url"]) + "/health"] = {"status": "down"}
    ctx2.spec["recover_artifact_path"] = str(tmp_path / "r-div2.json")
    artifact2 = rec.run_recover(
        ctx2, inspect_artifact_path=inspect_path2,
        expected_inspect_digest=inspect2["artifact_digest"], holder="op@host:recover",
    )
    assert artifact2["failure_phase"] == "verify-external-ingress"


def test_status_volume_container_config_facts() -> None:
    with pytest.raises(rec.RecoveryError):
        rec.validate_status_fact({"service": "redis"}, field="x")
    bad = {"service": "redis", "running": True, "healthy": "yes",
           "container": "c", "image": "i"}
    with pytest.raises(rec.RecoveryError):
        rec.validate_status_fact(bad, field="x")
    with pytest.raises(rec.RecoveryError):
        rec.validate_volume_fact({"name": "v"})
    with pytest.raises(rec.RecoveryError):
        rec.validate_container_fact({"image": "i", "mounts": [{}]})
    with pytest.raises(rec.RecoveryError):
        rec.validate_compose_config_fact({"project_name": "other", "services": {}})


# --- Strict CLI validation (F14) ----------------------------------------------------------

def _cli_base(spec: dict) -> list[str]:
    args = [
        f"--repository-root={spec['repository_root']}",
        f"--expected-source-commit={spec['expected_source_commit']}",
        f"--ssh-target={spec['ssh_target']}",
        f"--candidate-id={spec['candidate_id']}",
        f"--manifest-sha256={spec['manifest_sha256']}",
        f"--bundle-root={spec['bundle_root']}",
        f"--deployment-root={spec['deployment_root']}",
        f"--stable-redis-secret-root={spec['secret_root']}",
        f"--compose-file={spec['compose_file']}",
        f"--compose-project={spec['compose_project']}",
        f"--redis-volume={spec['redis_volume']}",
        f"--network={spec['network']}",
        f"--expected-arch={spec['expected_arch']}",
        f"--known-general-task-id={spec['known_general_task_id']}",
        f"--known-collaboration-id={spec['known_collaboration_id']}",
        f"--known-child-id={CHILD_TASKS[0]}",
        f"--known-child-id={CHILD_TASKS[1]}",
        "--cloudflared-expected-absent",
        f"--public-base-url={spec['public_base_url']}",
    ]
    for service, ref in spec["expected_images"].items():
        args.append(f"--expected-image={service}={ref}")
    return args


def test_cli_url_uid_image_timeout_negatives(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    base = ["verify", *_cli_base(spec), "--recover-artifact=x.json",
            "--approved-recover-digest=sha256:" + "0" * 64,
            "--verify-artifact=y.json"]
    url_index = next(
        i for i, a in enumerate(base) if a.startswith("--public-base-url"))
    for bad_url in ("http://insecure.example/", "https://user:pass@example.example/",
                    "https://example.example/#frag", "not-a-url"):
        argv = list(base)
        argv[url_index] = f"--public-base-url={bad_url}"
        assert rec.main(argv, runner_factory=lambda spec: {}) == 2
    with pytest.raises(rec.RecoveryError):
        rec.validate_uid_gid_pair(1, None)
    with pytest.raises(rec.RecoveryError):
        rec.validate_uid_gid_pair(-1, 0)
    with pytest.raises(rec.RecoveryError):
        rec.validate_uid_gid_pair(True, 0)
    with pytest.raises(rec.RecoveryError):
        rec.validate_uid_gid_pair(0, 2**32)
    assert rec.validate_uid_gid_pair(1000, 1000) == (1000, 1000)
    assert rec.validate_uid_gid_pair(None, None) == (None, None)
    with pytest.raises(rec.RecoveryError):
        rec.validate_bounded_int("poll_attempts", True, 1, 60)
    with pytest.raises(rec.RecoveryError):
        rec.validate_bounded_int("poll_attempts", 0, 1, 60)
    with pytest.raises(rec.RecoveryError):
        rec.validate_bounded_int("poll_attempts", 61, 1, 60)
    with pytest.raises(rec.RecoveryError):
        rec.validate_image_map(dict(spec["expected_images"], bogus="x@sha256:" + "0" * 64))
    dup_args = ["--expected-image=redis=a", "--expected-image=redis=b"]
    with pytest.raises(rec.RecoveryError):
        rec._images_from_args(dup_args)


def test_cli_recover_requires_holder_and_lock(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    with pytest.raises(SystemExit):
        rec.main(["recover", *_cli_base(spec),
                  "--inspect-artifact=i.json", "--approved-inspect-digest=sha256:" + "0" * 64,
                  "--recover-artifact=r.json"])
    with pytest.raises(SystemExit):
        rec.main(["recover", *_cli_base(spec),
                  "--inspect-artifact=i.json", "--approved-inspect-digest=sha256:" + "0" * 64,
                  "--recover-artifact=r.json", "--holder=op@host:recover"])


# --- CLI dispatch with injected fakes (F1) ---------------------------------------------------

def _env_file_for(env: dict[str, str], tmp_path: Path, name: str) -> str:
    path = tmp_path / name
    path.write_text("".join(f"{k}={v}\n" for k, v in env.items()))
    return str(path)


def test_cli_dispatch_inspect_recover_verify(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    env_file = _env_file_for(_valid_env(), tmp_path, "deployment.env")

    shared_clock = rec.FakeClock(start="2026-01-01T12:00:00Z")

    def factory(validated: dict) -> dict:
        bundle, _ = build_fakes(validated)
        bundle["evidence"] = rec.ProductionEvidenceWriter()
        bundle["clock"] = shared_clock
        return bundle

    inspect_path = str(tmp_path / "cli-inspect.json")
    argv_inspect = ["inspect", *_cli_base(spec), f"--inspect-artifact={inspect_path}"]
    assert rec.main(argv_inspect, runner_factory=factory) == 0
    inspect_doc = json.loads(Path(inspect_path).read_text())
    digest = inspect_doc["artifact_digest"]
    recover_path = str(tmp_path / "cli-recover.json")
    lock_path = str(tmp_path / "cli-lock.json")
    argv_recover = [
        "recover", *_cli_base(spec), f"--inspect-artifact={inspect_path}",
        f"--approved-inspect-digest={digest}", f"--recover-artifact={recover_path}",
        f"--preprod-lock-path={lock_path}", "--holder=op@host:recover",
        f"--deployment-env-file={env_file}",
        f"--expected-uid={os.getuid()}", f"--expected-gid={os.getgid()}",
    ]
    assert rec.main(argv_recover, runner_factory=factory) == 0
    recover_doc = json.loads(Path(recover_path).read_text())
    assert recover_doc["final_classification"] == "RECOVERED-verify-required"
    verify_path = str(tmp_path / "cli-verify.json")
    argv_verify = [
        "verify", *_cli_base(spec), f"--recover-artifact={recover_path}",
        f"--approved-recover-digest={recover_doc['artifact_digest']}",
        f"--verify-artifact={verify_path}", f"--preprod-lock-path={lock_path}",
    ]
    assert rec.main(argv_verify, runner_factory=factory) == 0
    verify_doc = json.loads(Path(verify_path).read_text())
    assert verify_doc["final_disposition"] == "verified"


def test_cli_recover_failure_returns_one_with_artifact(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)

    shared_clock = rec.FakeClock(start="2026-01-01T12:00:00Z")

    def factory(validated: dict) -> dict:
        bundle, _ = build_fakes(validated)
        bundle["evidence"] = rec.ProductionEvidenceWriter()
        bundle["clock"] = shared_clock
        op = rec.build_compose_operation(
            action="service-stop", project=validated["compose_project"],
            service="orchestrator")
        bundle["docker"].outputs[json.dumps(op, sort_keys=True)] = rec.CommandResult(
            argv=("x",), exit_code=1, stdout=b"", stderr=b"nope")
        return bundle

    inspect_path = str(tmp_path / "cli-inspect2.json")
    assert rec.main(["inspect", *_cli_base(spec), f"--inspect-artifact={inspect_path}"],
                    runner_factory=factory) == 0
    digest = json.loads(Path(inspect_path).read_text())["artifact_digest"]
    recover_path = str(tmp_path / "cli-recover2.json")
    code = rec.main(
        ["recover", *_cli_base(spec), f"--inspect-artifact={inspect_path}",
         f"--approved-inspect-digest={digest}", f"--recover-artifact={recover_path}",
         f"--preprod-lock-path={tmp_path}/cli-lock2.json", "--holder=op@host:recover",
         f"--deployment-env-file={_env_file_for(_valid_env(), tmp_path, 'dep2.env')}"],
        runner_factory=factory,
    )
    assert code == 1
    doc = json.loads(Path(recover_path).read_text())
    assert doc["final_classification"] == "MUTATION_STARTED-human-review-required"


def test_cli_no_live_invocation_with_fakes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import subprocess

    def _forbidden(*args: object, **kwargs: object) -> object:
        raise AssertionError("live subprocess is forbidden in Checkpoint 2 tests")

    monkeypatch.setattr(subprocess, "run", _forbidden)
    monkeypatch.setattr(subprocess, "Popen", _forbidden)
    monkeypatch.setattr(subprocess, "call", _forbidden)
    import socket
    monkeypatch.setattr(socket, "socket", _forbidden)
    monkeypatch.setattr(socket, "create_connection", _forbidden)
    spec = make_spec(tmp_path)
    env_file = _env_file_for(_valid_env(), tmp_path, "deployment3.env")

    shared_clock = rec.FakeClock(start="2026-01-01T12:00:00Z")

    def factory(validated: dict) -> dict:
        bundle, _ = build_fakes(validated)
        bundle["evidence"] = rec.ProductionEvidenceWriter()
        bundle["clock"] = shared_clock
        return bundle

    inspect_path = str(tmp_path / "nl-inspect.json")
    assert rec.main(["inspect", *_cli_base(spec), f"--inspect-artifact={inspect_path}"],
                    runner_factory=factory) == 0
    digest = json.loads(Path(inspect_path).read_text())["artifact_digest"]
    recover_path = str(tmp_path / "nl-recover.json")
    assert rec.main(
        ["recover", *_cli_base(spec), f"--inspect-artifact={inspect_path}",
         f"--approved-inspect-digest={digest}", f"--recover-artifact={recover_path}",
         f"--preprod-lock-path={tmp_path}/nl-lock.json", "--holder=op@host:recover",
         f"--deployment-env-file={env_file}"],
        runner_factory=factory,
    ) == 0
    verify_path = str(tmp_path / "nl-verify.json")
    recover_digest = json.loads(Path(recover_path).read_text())["artifact_digest"]
    assert rec.main(
        ["verify", *_cli_base(spec), f"--recover-artifact={recover_path}",
         f"--approved-recover-digest={recover_digest}",
         f"--verify-artifact={verify_path}",
         f"--preprod-lock-path={tmp_path}/nl-lock.json"],
        runner_factory=factory,
    ) == 0


# --- Documentation and help parity (F15) -------------------------------------------------------

def test_doc_claim_checklist() -> None:
    from pathlib import Path as _Path

    doc = (_Path(__file__).resolve().parents[1] / "docs" /
           "candidate-preprod-recovery-increment-5.md").read_text()
    for phrase in (
        "MUTATION_STARTED", "REDIS_WRITE_ASSUMED", "human review",
        "no automatic", "inspect", "recover", "verify",
        "retained lock", "no rollback", "digest",
    ):
        assert phrase.lower() in doc.lower(), f"doc missing claim: {phrase}"
    for phase in rec.RECOVERY_PHASES:
        assert phase in doc, f"doc missing phase: {phase}"
    parser = rec.build_parser()
    import io
    from contextlib import redirect_stdout

    for sub in ("recover", "verify"):
        buffer = io.StringIO()
        with pytest.raises(SystemExit) as exc, redirect_stdout(buffer):
            parser.parse_args([sub, "--help"])
        assert exc.value.code == 0
        text = buffer.getvalue() + rec.RECOVER_HELP + rec.VERIFY_HELP
        assert "human review" in text.lower()
        assert "rollback" in text.lower()


def test_default_fakes_only_no_live_invocation(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    ctx, handles = make_ctx(spec)
    rec.run_inspect(ctx, inspect_artifact_path=str(tmp_path / "d.json"))
    assert handles["local"].calls and all(
        call[0] in ("git",) for call in handles["local"].calls
    )
    assert handles["docker"].calls == [
        {
            "action": "probe-prerequisites",
            "project": spec["compose_project"],
            "service": None,
            "image": None,
            "container": None,
        }
    ]


# --- Neon B1-B3, R1-R6, N1-N4, C1-C3 tests ------------------------------------


def _load_helper_namespace() -> dict[str, Any]:
    from scripts import tiny_agent_lab_preprod_recovery_helper as helper_mod

    return vars(helper_mod)


def _valid_env_bytes() -> bytes:
    return ("\n".join(f"{k}={v}" for k, v in _valid_env().items()) + "\n").encode("utf-8")


def _make_fake_popen_class(
    *,
    stdout: bytes = b"",
    stderr: bytes = b"",
    returncode: int = 0,
    recorded_calls: list[dict[str, Any]] | None = None,
    raise_on_wait: BaseException | None = None,
    hang_forever: bool = False,
) -> Any:
    import io
    import subprocess as _sub

    class _FakeProc:
        def __init__(self, argv: Any, **kwargs: Any) -> None:
            self.argv = list(argv)
            self.kwargs = kwargs
            self.stdin = io.BytesIO()
            self._orig_close = self.stdin.close
            self._captured_stdin = b""

            def _capture_close() -> None:
                self._captured_stdin = self.stdin.getvalue()
                self._orig_close()

            self.stdin.close = _capture_close  # type: ignore[method-assign]
            self.stdout = io.BytesIO(stdout)
            self.stderr = io.BytesIO(stderr)
            self.terminated = False
            self.killed = False
            self._done = False
            if recorded_calls is not None:
                recorded_calls.append({"argv": self.argv, "kwargs": self.kwargs, "proc": self})

        def poll(self) -> int | None:
            return returncode if self._done and not hang_forever else None

        def terminate(self) -> None:
            self.terminated = True

        def kill(self) -> None:
            self.killed = True

        def wait(self, timeout: float | None = None) -> int:
            if raise_on_wait is not None:
                raise raise_on_wait
            if hang_forever and not self.killed:
                raise _sub.TimeoutExpired(self.argv, timeout or 1.0)
            self._done = True
            return returncode

    return _FakeProc


def test_b1_no_arbitrary_privilege_escalation_in_controller_or_helper() -> None:
    from pathlib import Path as _Path

    src = (_Path(__file__).resolve().parents[1] / "scripts" / "candidate_preprod_recovery.py").read_text()
    for term in ("pkexec", "doas"):
        assert term not in src
        assert term not in rec.HELPER_SOURCE.lower()
    # Controller allows ONLY the single fixed no-argument sudo invocation.
    with pytest.raises(rec.RecoveryError):
        rec.validate_remote_argv(["sudo", "sh"])
    with pytest.raises(rec.RecoveryError):
        rec.validate_remote_argv(["sudo", "python3", "-I", "-"])
    with pytest.raises(rec.RecoveryError):
        rec.validate_remote_argv(["sudo", "-n", "--", rec.HELPER_INSTALLED_PATH, "--arg"])
    assert rec.validate_remote_argv(rec.FIXED_SUDO_HELPER_ARGV) == rec.FIXED_SUDO_HELPER_ARGV
    for source_text in (src, rec.HELPER_SOURCE):
        tree = ast.parse(source_text)
        for node in ast.walk(tree):
            if isinstance(node, ast.keyword) and node.arg == "shell":
                assert isinstance(node.value, ast.Constant) and node.value.value is False
    # Helper code must never invoke sudo/su/pkexec/doas as a child command.
    helper_tree = ast.parse(rec.HELPER_SOURCE)
    for node in ast.walk(helper_tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            assert node.value not in ("sudo", "su", "pkexec", "doas")


def test_r1_hardened_ssh_options_and_no_config() -> None:
    argv = rec.build_ssh_argv(
        "op@preprod.example",
        rec.FIXED_SUDO_HELPER_ARGV,
        port=2222,
        identity_file="/home/op/.ssh/id_ed25519",
        known_hosts_file="/home/op/.ssh/known_hosts",
        connect_timeout=10,
    )
    for opt in (
        "BatchMode=yes",
        "StrictHostKeyChecking=yes",
        "ClearAllForwardings=yes",
        "ForwardAgent=no",
        "ForwardX11=no",
        "RequestTTY=no",
        "ControlMaster=no",
        "ControlPath=none",
        "ServerAliveInterval=15",
        "ServerAliveCountMax=3",
        "IdentitiesOnly=yes",
    ):
        assert opt in argv
    assert "-T" in argv
    f_idx = argv.index("-F")
    assert argv[f_idx + 1] == "/dev/null"
    assert not any("SendEnv" in item for item in argv)
    assert argv[-4:] == ("sudo", "-n", "--", rec.HELPER_INSTALLED_PATH)


def test_r2_timeout_hierarchy_validation() -> None:
    base = {
        "connect_timeout": 10,
        "phase_timeout": 30,
        "http_timeout": 10,
        "poll_attempts": 3,
        "poll_interval": 1,
    }
    assert rec.validate_runner_knobs(base)["phase_timeout"] == 30
    assert rec.derive_helper_inner_timeout(30) == 20
    for bad in (
        dict(base, phase_timeout=300),
        dict(base, phase_timeout=241),
        dict(base, connect_timeout=30, phase_timeout=30),
        dict(base, http_timeout=21, phase_timeout=30),
    ):
        with pytest.raises(rec.RecoveryError):
            rec.validate_runner_knobs(bad)


def test_r3_request_frame_codec_bounds_and_canonical_rejection() -> None:
    payload = {
        "schema_version": rec.HELPER_REQUEST_SCHEMA_VERSION,
        "protocol": rec.HELPER_PROTOCOL_VERSION,
        "authorization_id": "auth-check-0001",
        "authorization_nonce": "N" * 44,
        "request_id": "req-frame-check-1",
        "operation": "compose-config",
        "candidate_id": "cand-001",
        "manifest_sha256": MANIFEST,
        "helper_sha256": rec.HELPER_SOURCE_SHA256,
        "inner_timeout": 20,
        "operands": {
            "project": EXPECTED_COMPOSE_PROJECT,
        },
    }
    frame = rec.encode_request_frame(payload)
    assert frame.endswith(b"\n")
    assert len(frame) <= rec.MAX_HELPER_REQUEST_BYTES
    assert rec.decode_request_frame(frame)["operation"] == "compose-config"

    # Reordered (non-canonical) JSON bytes must be refused.
    non_canonical = json.dumps(payload, sort_keys=False, indent=2).encode("utf-8") + b"\n"
    with pytest.raises(rec.RecoveryError):
        rec.decode_request_frame(non_canonical)

    for bad_frame in (
        frame.rstrip(b"\n"),
        frame + frame,
        frame + b"trailing",
        frame.replace(b"compose-config", b"compose\x00config"),
        b"{}\n" * 4096,
    ):
        with pytest.raises(rec.RecoveryError):
            rec.decode_request_frame(bad_frame)

    # Unknown fields, path operands, secret operands, and unapproved operations refused.
    with pytest.raises(rec.RecoveryError):
        rec.encode_request_frame(dict(payload, unexpected="x"))
    bad_ops = dict(payload)
    bad_ops["operands"] = dict(payload["operands"], compose_file="/tmp/evil.yml")
    with pytest.raises(rec.RecoveryError):
        rec.encode_request_frame(bad_ops)
    bad_action = dict(payload, operation="compose-down")
    with pytest.raises(rec.RecoveryError):
        rec.encode_request_frame(bad_action)


def test_r3_helper_response_identity_bindings() -> None:
    good = json.dumps({
        "schema_version": rec.HELPER_RESPONSE_SCHEMA_VERSION,
        "protocol": rec.HELPER_PROTOCOL_VERSION,
        "request_id": "req-resp-0001",
        "authorization_id": "auth-resp-0001",
        "helper_sha256": rec.HELPER_SOURCE_SHA256,
        "operation": "compose-config",
        "status": "success",
        "authorization_state": "active",
        "attempt_posture": rec.ATTEMPT_READ_ONLY,
        "environment_posture": rec.ENV_POSTURE_CLEAR,
        "audit_id": "aud-0001",
        "result": {"project_name": EXPECTED_COMPOSE_PROJECT, "services": {}},
        "error": None,
    }).encode("utf-8")
    parsed = rec.validate_helper_response(
        good,
        expected_request_id="req-resp-0001",
        expected_operation="compose-config",
        expected_authorization_id="auth-resp-0001",
    )
    assert parsed["status"] == "success"

    # Mutated hash, protocol, request_id, auth_id, operation, status, or N1 banner refused.
    for mut in (
        {"helper_sha256": "0" * 64},
        {"protocol": "other-v0"},
        {"request_id": "req-other-0002"},
        {"authorization_id": "auth-other-0002"},
        {"operation": "inspect"},
        {"status": "bogus_status"},
    ):
        obj = json.loads(good.decode("utf-8"))
        obj.update(mut)
        with pytest.raises(rec.RecoveryError):
            rec.validate_helper_response(
                json.dumps(obj).encode("utf-8"),
                expected_request_id="req-resp-0001",
                expected_operation="compose-config",
                expected_authorization_id="auth-resp-0001",
            )
    # N1 startup banner contamination.
    with pytest.raises(rec.RecoveryError):
        rec.validate_helper_response(
            b"Welcome to Ubuntu 24.04 LTS\n" + good,
            expected_request_id="req-resp-0001",
            expected_operation="compose-config",
            expected_authorization_id="auth-resp-0001",
        )


def test_c1_c2_real_runners_execute_via_mocked_popen(tmp_path: Path) -> None:
    calls: list[dict[str, Any]] = []
    # 1. Local git runner via mocked Popen.
    git_popen = _make_fake_popen_class(
        stdout=b"abc123\n", stderr=b"", returncode=0, recorded_calls=calls
    )
    local = rec.SubprocessLocalRunner(repository_root=str(tmp_path), process_factory=git_popen)
    res = local.run(["git", "-C", str(tmp_path), "rev-parse", "HEAD"], timeout_seconds=10)
    assert res.exit_code == 0 and res.stdout == b"abc123\n"
    assert calls[0]["kwargs"]["shell"] is False

    # 2. SSH + ProductionDockerRunner + TargetHelperHTTPRunner reusing full SSH config.
    ssh_calls: list[dict[str, Any]] = []

    class _DynamicHelperProc:
        def __init__(self, argv: Any, **kwargs: Any) -> None:
            import io

            self.argv = list(argv)
            self.kwargs = kwargs
            self.stdin = io.BytesIO()
            self._orig_close = self.stdin.close
            self._captured_stdin = b""
            self.stderr = io.BytesIO(b"")
            self.stdout = io.BytesIO()
            self._done = False

            def _capture_close() -> None:
                self._captured_stdin = self.stdin.getvalue()
                decoded = rec.decode_request_frame(self._captured_stdin)
                result: Any = {"project_name": EXPECTED_COMPOSE_PROJECT, "services": {}}
                if decoded["operation"] == "local-http-get":
                    result = {"status": 200, "body": {"status": "ok"}}
                resp_bytes = (
                    json.dumps({
                        "schema_version": rec.HELPER_RESPONSE_SCHEMA_VERSION,
                        "protocol": rec.HELPER_PROTOCOL_VERSION,
                        "request_id": decoded["request_id"],
                        "authorization_id": decoded["authorization_id"],
                        "helper_sha256": rec.HELPER_SOURCE_SHA256,
                        "operation": decoded["operation"],
                        "status": "success",
                        "authorization_state": "active",
                        "attempt_posture": rec.ATTEMPT_READ_ONLY,
                        "environment_posture": rec.ENV_POSTURE_CLEAR,
                        "audit_id": "aud-c1c2-0001",
                        "result": result,
                        "error": None,
                    })
                    + "\n"
                ).encode("utf-8")
                self.stdout = io.BytesIO(resp_bytes)
                self._orig_close()

            self.stdin.close = _capture_close  # type: ignore[method-assign]
            ssh_calls.append({"argv": self.argv, "kwargs": self.kwargs, "proc": self})

        def poll(self) -> int | None:
            return 0 if self._done else None

        def terminate(self) -> None:
            return None

        def kill(self) -> None:
            return None

        def wait(self, timeout: float | None = None) -> int:
            self._done = True
            return 0

    ssh = rec.SystemSSHRunner(
        ssh_target="op@preprod.example",
        port=2222,
        identity_file="/home/op/.ssh/id_test",
        known_hosts_file="/home/op/.ssh/known_hosts_test",
        connect_timeout=10,
        process_factory=_DynamicHelperProc,
    )
    docker = rec.ProductionDockerRunner(
        ssh=ssh,
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        bundle_root="/srv/tiny",
        deployment_root="/srv/deploy",
        secret_root="/srv/secrets",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        authorization_id="auth-c1c2-0001",
        authorization_nonce="N" * 44,
    )
    dres = docker.run_compose(
        {"action": "compose-config", "project": EXPECTED_COMPOSE_PROJECT},
        timeout_seconds=30,
    )
    assert json.loads(dres.stdout.decode())["project_name"] == EXPECTED_COMPOSE_PROJECT
    assert dres.audit_id == "aud-c1c2-0001"
    assert dres.helper_sha256 == rec.HELPER_SOURCE_SHA256
    sent_argv = ssh_calls[0]["argv"]
    assert "UserKnownHostsFile=/home/op/.ssh/known_hosts_test" in sent_argv
    assert "-p" in sent_argv and "2222" in sent_argv
    assert tuple(sent_argv[-4:]) == rec.FIXED_SUDO_HELPER_ARGV
    decoded_sent = rec.decode_request_frame(ssh_calls[0]["proc"]._captured_stdin)
    assert decoded_sent["operation"] == "compose-config"
    assert decoded_sent["authorization_id"] == "auth-c1c2-0001"

    http_runner = rec.TargetHelperHTTPRunner(
        ssh=ssh,
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        bundle_root="/srv/tiny",
        deployment_root="/srv/deploy",
        secret_root="/srv/secrets",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        authorization_id="auth-c1c2-0001",
        authorization_nonce="N" * 44,
    )
    assert http_runner.get(rec.TARGET_HEALTH_URL, timeout_seconds=30) == {"status": "ok"}


def test_r2_n3_streaming_caps_timeouts_and_unknown_outcomes(tmp_path: Path) -> None:
    # Stdout/stderr flood via real OS pipe cat/python subprocess or mocked stream.
    flood_popen = _make_fake_popen_class(stdout=b"X" * (rec.MAX_HELPER_RESPONSE_BYTES + 10))
    ssh = rec.SystemSSHRunner(
        ssh_target="op@preprod.example", connect_timeout=10, process_factory=flood_popen
    )
    docker = rec.ProductionDockerRunner(
        ssh=ssh,
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        bundle_root="/srv/tiny",
        deployment_root="/srv/deploy",
        secret_root="/srv/secrets",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        authorization_id="auth-n3-0001",
        authorization_nonce="N" * 44,
        target_env_file="/srv/deploy/.env",
    )
    # Mutation-capable op hitting stdout flood raises RunnerUnknownOutcomeError (N3 orphan risk).
    with pytest.raises(rec.RunnerUnknownOutcomeError):
        docker.run_compose(
            {"action": "service-stop", "project": EXPECTED_COMPOSE_PROJECT, "service": "worker"},
            timeout_seconds=30,
        )
    # Stderr flood on mutation-capable op also yields RunnerUnknownOutcomeError.
    err_flood = _make_fake_popen_class(stderr=b"E" * 70000)
    ssh_err = rec.SystemSSHRunner(
        ssh_target="op@preprod.example", connect_timeout=10, process_factory=err_flood
    )
    docker_err = rec.ProductionDockerRunner(
        ssh=ssh_err,
        compose_file="/srv/tiny/docker-compose.yml",
        project=EXPECTED_COMPOSE_PROJECT,
        bundle_root="/srv/tiny",
        deployment_root="/srv/deploy",
        secret_root="/srv/secrets",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        authorization_id="auth-n3-0002",
        authorization_nonce="N" * 44,
        target_env_file="/srv/deploy/.env",
    )
    with pytest.raises(rec.RunnerUnknownOutcomeError):
        docker_err.run_compose(
            {"action": "service-create", "project": EXPECTED_COMPOSE_PROJECT, "service": "redis"},
            timeout_seconds=30,
        )
    # Failed child termination after cap hit also raises RunnerUnknownOutcomeError.
    hang_popen = _make_fake_popen_class(stdout=b"X" * 2048, raise_on_wait=OSError("kill failed"))
    with pytest.raises(rec.RunnerUnknownOutcomeError):
        rec._run_bounded_subprocess(
            ["ssh", "op@host"],
            env={"PATH": "/usr/bin"},
            stdin_bytes=b"",
            timeout_seconds=5,
            max_stdout_bytes=1024,
            max_stderr_bytes=1024,
            what="test",
            process_factory=hang_popen,
            unknown_on_transport_error=True,
        )
    # Clean termination vs real OS-pipe concurrent stdout+stderr flood via local python3.
    calls_clean: list[dict[str, Any]] = []
    with pytest.raises(rec.RecoveryError):
        rec._run_bounded_subprocess(
            ["python3", "-I"],
            env={"PATH": "/usr/bin"},
            stdin_bytes=b"",
            timeout_seconds=5,
            max_stdout_bytes=512,
            max_stderr_bytes=512,
            what="clean-cap",
            process_factory=lambda a, **kw: _make_fake_popen_class(
                stdout=b"X" * 2048, recorded_calls=calls_clean
            )(a, **kw),
        )
    assert calls_clean[0]["proc"].terminated is True
    # Real OS pipe timeout and concurrent stream cap test (local python3 only, no SSH/network).
    with pytest.raises(rec.RunnerUnknownOutcomeError):
        rec._run_bounded_subprocess(
            [
                sys.executable,
                "-I",
                "-c",
                "import sys; sys.stdout.buffer.write(b'A'*4096); sys.stderr.buffer.write(b'B'*4096)",
            ],
            env=rec.build_subprocess_env(purpose="inspect"),
            stdin_bytes=b"",
            timeout_seconds=5,
            max_stdout_bytes=512,
            max_stderr_bytes=512,
            what="real-pipe-flood",
            unknown_on_transport_error=True,
        )


def test_b2_target_projections_strip_sentinel_secrets() -> None:
    ns = _load_helper_namespace()
    sentinel = "SENTINEL_SECRET_VALUE_MUST_NEVER_ESCAPE_TARGET"
    raw_compose = json.dumps({
        "name": EXPECTED_COMPOSE_PROJECT,
        "services": {
            "orchestrator": {
                "image": "ghcr.io/tiny/orchestrator@sha256:" + "a" * 64,
                "restart": "unless-stopped",
                "environment": {"RUNTIME_CREDENTIAL_PEPPER": sentinel, "DB_PASS": sentinel},
                "secrets": [{"source": sentinel}],
                "labels": {"secret_label": sentinel},
                "networks": {"agent_net": {}},
                "volumes": [{"type": "volume", "source": EXPECTED_RESOLVED_REDIS_VOLUME, "target": "/data"}],
                "ports": [{"published": "8080", "target": 8080, "protocol": "tcp"}],
            }
        },
        "volumes": {EXPECTED_RESOLVED_REDIS_VOLUME: {}},
        "networks": {"agent_net": {}},
    })
    proj_compose = ns["_project_compose_config"](
        raw_compose, project=EXPECTED_COMPOSE_PROJECT, bundle_root="/srv/tiny"
    )
    assert sentinel not in json.dumps(proj_compose)
    assert proj_compose["project_name"] == EXPECTED_COMPOSE_PROJECT
    assert proj_compose["services"]["orchestrator"]["image"] == (
        "ghcr.io/tiny/orchestrator@sha256:" + "a" * 64
    )

    raw_inspect = json.dumps([{
        "Id": "cid-123",
        "Name": f"/{EXPECTED_COMPOSE_PROJECT}-redis-1",
        "Image": "sha256:" + "b" * 64,
        "RestartCount": 0,
        "State": {"Status": "running", "Health": {"Status": "healthy"}},
        "Config": {
            "Image": "ghcr.io/tiny/redis@sha256:" + "b" * 64,
            "Env": [f"REDIS_PASSWORD={sentinel}", f"RUNTIME_TOKEN_WORKER={sentinel}"],
            "Labels": {
                "com.docker.compose.service": "redis",
                "com.custom.secret": sentinel,
            },
        },
        "Mounts": [
            {"Type": "volume", "Name": EXPECTED_RESOLVED_REDIS_VOLUME,
             "Source": EXPECTED_RESOLVED_REDIS_VOLUME, "Destination": "/data"}
        ],
        "NetworkSettings": {"Networks": {"agent_net": {}}, "Ports": {}},
    }])
    proj_inspect = ns["_project_inspect"](raw_inspect, kind="container")
    assert sentinel not in json.dumps(proj_inspect)
    assert proj_inspect[0]["mounts"][0]["source"] == EXPECTED_RESOLVED_REDIS_VOLUME


def test_b3_parity_dotenv_and_atomic_runtime_validation() -> None:
    ns = _load_helper_namespace()
    valid_bytes = _valid_env_bytes()
    assert ns["_parse_dotenv_bytes"](valid_bytes) == rec.parse_dotenv_bytes(valid_bytes)
    assert ns["_validate_atomic_runtime"](rec.parse_dotenv_bytes(valid_bytes)) == {
        "provisioned": True, "member_count": 7
    }
    bad_env_vectors = [
        b"export FOO=bar\n",
        b"KEY=val\r\nBAD\rLINE=1\n",
        b"KEY=1\nKEY=2\n",
        b"BAD+=1\n",
        b"\x00KEY=1\n",
        b"UNDECODABLE=\xff\n",
    ]
    for vec in bad_env_vectors:
        with pytest.raises(rec.RecoveryError):
            rec.parse_dotenv_bytes(vec)
        with pytest.raises(ns["HelperError"]):
            ns["_parse_dotenv_bytes"](vec)

    # Atomic runtime parity: duplicate tokens, mismatched digest, short pepper, missing member.
    parsed = rec.parse_dotenv_bytes(valid_bytes)
    broken_cases = [
        dict(parsed, RUNTIME_CREDENTIAL_PEPPER="too-short"),
        dict(parsed, RUNTIME_TOKEN_ANALYSIS_1=parsed["RUNTIME_TOKEN_WORKER"]),
        dict(parsed, RUNTIME_TOKEN_WORKER="wrong-token-value"),
        {k: v for k, v in parsed.items() if k != "RUNTIME_TOKEN_RESEARCH_2"},
    ]
    for case in broken_cases:
        with pytest.raises(rec.RecoveryError):
            rec.validate_atomic_runtime_group(case)
        with pytest.raises(ns["HelperError"]):
            ns["_validate_atomic_runtime"](case)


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


def test_r4_target_env_and_secret_root_and_http_safety(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    ns = _load_helper_namespace()
    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir()
    compose = bundle_dir / "docker-compose.yml"
    compose.write_text("services: {}\n")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    env_file = deploy_dir / ".env"
    env_file.write_bytes(_valid_env_bytes())
    os.chmod(env_file, 0o600)
    _, fact = ns["_validate_target_env"](str(env_file))
    assert fact["mode"] == "0o600"
    assert fact["runtime_group"]["provisioned"] is True

    # 0640 denied unless allow_0640=True paired with exact expected_gid.
    os.chmod(env_file, 0o640)
    with pytest.raises(ns["HelperError"]):
        ns["_validate_target_env"](str(env_file))
    gid = os.stat(env_file).st_gid
    _, fact640 = ns["_validate_target_env"](
        str(env_file), expected_gid=gid, allow_0640=True
    )
    assert fact640["mode"] == "0o640"

    # Symlinked .env or .env inside bundle_root refused.
    env_link = deploy_dir / ".env.link"
    os.symlink(env_file, env_link)
    with pytest.raises(ns["HelperError"]):
        ns["_validate_target_env"](str(env_link))
    (bundle_dir / ".env").write_text("FOO=bar\n")
    with pytest.raises(ns["HelperError"]):
        ns["_validate_bundle_root"](str(bundle_dir), str(compose))

    # UrllibHTTPRunner refuses 3xx redirects, plain http, and oversize bodies.
    class _FakeResp:
        def __init__(self, status: int, body: bytes) -> None:
            self.status = status
            self._body = body
            self.headers = {"Content-Type": "application/json"}

        def read(self, n: int = -1) -> bytes:
            return self._body[:n] if n >= 0 else self._body

        def __enter__(self) -> Self:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    class _FakeOpener:
        def __init__(self, status: int, body: bytes) -> None:
            self._status = status
            self._body = body

        def open(self, req: Any, timeout: float = 10) -> _FakeResp:
            return _FakeResp(self._status, self._body)

    ext = rec.UrllibHTTPRunner(
        allowed_authority="agents.example.test",
        opener=_FakeOpener(200, b'{"status":"ok"}'),
    )
    assert ext.get("https://agents.example.test/health", timeout_seconds=10) == {"status": "ok"}
    with pytest.raises(rec.RecoveryError):
        ext.get("https://other-authority.example/health", timeout_seconds=10)
    redir = rec.UrllibHTTPRunner(
        allowed_authority="agents.example.test",
        opener=_FakeOpener(302, b""),
    )
    with pytest.raises(rec.RecoveryError):
        redir.get("https://agents.example.test/health", timeout_seconds=10)


def test_c3_evidence_parent_symlink_and_permissions_refused(tmp_path: Path) -> None:
    real_dir = tmp_path / "real-evidence"
    real_dir.mkdir(mode=0o700)
    symlink_parent = tmp_path / "sym-parent"
    os.symlink(real_dir, symlink_parent)
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(str(symlink_parent / "inspect.json"), {"ok": True})

    # Caller-controlled ancestor symlink refused.
    nested_sym = symlink_parent / "sub"
    with pytest.raises(rec.RecoveryError):
        rec.atomic_write_json(str(nested_sym / "inspect.json"), {"ok": True})

    # World-writable parent refused.
    ww_dir = tmp_path / "world-writable"
    ww_dir.mkdir(mode=0o777)
    os.chmod(ww_dir, 0o777)
    if os.stat(ww_dir).st_mode & 0o002:
        with pytest.raises(rec.RecoveryError):
            rec.atomic_write_json(str(ww_dir / "inspect.json"), {"ok": True})


def test_r5_mark_completed_ownership_parity(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    spec["expected_uid"] = os.getuid()
    spec["expected_gid"] = os.getgid()
    inspect_artifact, inspect_path = write_inspect_artifact(tmp_path, spec)
    ctx, _ = make_ctx(spec)
    ctx.spec["recover_artifact_path"] = str(tmp_path / "r-own.json")
    artifact = rec.run_recover(
        ctx,
        inspect_artifact_path=inspect_path,
        expected_inspect_digest=inspect_artifact["artifact_digest"],
        holder="op@host:recover",
        expected_uid=os.getuid(),
        expected_gid=os.getgid(),
    )
    assert artifact["lock_completed"] is True


def test_r6_inspect_blocks_on_missing_prerequisite_and_preserves_env_posture(tmp_path: Path) -> None:
    spec = make_spec(tmp_path)
    ctx, handles = make_ctx(spec)
    handles["docker"].outputs[
        op_key(action="probe-prerequisites", project=spec["compose_project"])
    ] = rec.CommandResult(
        argv=("probe-prerequisites",),
        exit_code=0,
        stdout=json.dumps({
            "python_version": "3.11.9",
            "uid": 0,
            "euid": 0,
            "gid": 0,
            "invoking_uid": 1000,
            "helper_identity_verified": True,
            "filesystem_trust_verified": True,
            "helper_sha256": rec.HELPER_SOURCE_SHA256,
            "docker_os": "linux",
            "docker_arch": "amd64",
            "compose_version": "2.29.0",
            "secret_root": {"generation_id": "a" * 32, "leaf_count": 6},
            "local_http": {"reachable": True, "status": 200},
            "json_only_framing": True,
        }).encode(),
        stderr=b"",
    )
    with pytest.raises(rec.RecoveryError, match="BLOCKED:"):
        rec.run_inspect(ctx, inspect_artifact_path=str(tmp_path / "blocked.json"))


def test_n4_offline_persistent_helper_real_execution(safe_tmp_path: Path) -> None:
    tmp_path = safe_tmp_path
    from scripts import recovery_helper_admin as admin
    from scripts import tiny_agent_lab_preprod_recovery_helper as helper_mod

    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    docker_script = fake_bin / "docker"
    log_path = tmp_path / "docker_calls.jsonl"
    raw_compose_file = tmp_path / "raw_compose.json"
    raw_compose_file.write_text(json.dumps({
        "name": EXPECTED_COMPOSE_PROJECT,
        "services": {
            "redis": {"image": "ghcr.io/tiny/redis@sha256:" + "1" * 64, "environment": {"SECRET_K": "NO_LEAK"}},
        },
        "volumes": {EXPECTED_RESOLVED_REDIS_VOLUME: {}},
        "networks": {EXPECTED_RESOLVED_NETWORK: {}},
    }))
    docker_script.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        f"with open({str(log_path)!r}, 'a') as f:\n"
        "    f.write(json.dumps(sys.argv[1:]) + '\\n')\n"
        f"if sys.argv[1:3] == ['exec', '{EXPECTED_COMPOSE_PROJECT}-redis-1']:\n"
        "    print('PONG')\n"
        "    sys.exit(0)\n"
        "if 'config' in sys.argv:\n"
        f"    print(open({str(raw_compose_file)!r}).read())\n"
        "    sys.exit(0)\n"
        "sys.exit(0)\n"
    )
    os.chmod(docker_script, 0o755)

    bundle_dir = tmp_path / "bundle"
    bundle_dir.mkdir()
    compose_path = bundle_dir / "compose.release.yaml"
    compose_path.write_text("services: {}\n")
    deploy_dir = tmp_path / "deploy"
    deploy_dir.mkdir()
    secret_dir = tmp_path / "secrets"
    secret_dir.mkdir()

    root_sim = tmp_path / "host-sim"
    runtime = helper_mod.HelperRuntime(
        launcher_path=str(root_sim / "libexec" / "helper"),
        helper_source_path=str(root_sim / "libexec" / "helper.py"),
        identity_path=str(root_sim / "etc" / "helper-identity.json"),
        state_root=str(root_sim / "var" / "state"),
        docker_bin=str(docker_script),
        trusted_uid=os.getuid(),
        trusted_gid=os.getgid(),
        accepted_ancestor_uids=frozenset({0, os.getuid()}),
        accepted_deployment_uids=frozenset({0, os.getuid()}),
        require_root_euid=False,
    )
    admin.install_helper_offline(
        launcher_bytes=rec.HELPER_LAUNCHER_BYTES,
        reviewed_launcher_sha256=rec.HELPER_LAUNCHER_SHA256,
        source_bytes=rec.HELPER_SOURCE_BYTES,
        reviewed_helper_sha256=rec.HELPER_SOURCE_SHA256,
        source_commit=COMMIT,
        installation_generation=1,
        installed_at="2026-12-09T20:00:00Z",
        installed_by="tom",
        runtime=runtime,
    )
    _auth, raw_nonce = admin.create_authorization(
        runtime=runtime,
        authorization_id="auth-n4-0001",
        candidate_id="cand-001",
        manifest_sha256=MANIFEST,
        helper_sha256=rec.HELPER_SOURCE_SHA256,
        operation_class="post_recovery_verification",
        created_by="tom",
        deployment={
            "compose_project": EXPECTED_COMPOSE_PROJECT,
            "redis_volume": EXPECTED_RESOLVED_REDIS_VOLUME,
            "redis_container": f"{EXPECTED_COMPOSE_PROJECT}-redis-1",
            "network": EXPECTED_RESOLVED_NETWORK,
            "bundle_root": str(bundle_dir),
            "compose_file": str(compose_path),
            "deployment_root": str(deploy_dir),
            "secret_root": str(secret_dir),
            "target_env_file": None,
            "expected_uid": None,
            "expected_gid": None,
            "allow_env_0640": False,
        },
    )

    old_path = os.environ.get("PATH", "")
    os.environ["PATH"] = "/nonexistent"
    try:
        for op, operands in (
            ("compose-config", {"project": EXPECTED_COMPOSE_PROJECT}),
            ("redis-healthcheck", {
                "project": EXPECTED_COMPOSE_PROJECT,
                "container": f"{EXPECTED_COMPOSE_PROJECT}-redis-1",
            }),
        ):
            req_id = f"offline-n4-{op}"
            frame = rec.encode_request_frame({
                "schema_version": rec.HELPER_REQUEST_SCHEMA_VERSION,
                "protocol": rec.HELPER_PROTOCOL_VERSION,
                "authorization_id": "auth-n4-0001",
                "authorization_nonce": raw_nonce,
                "request_id": req_id,
                "operation": op,
                "candidate_id": "cand-001",
                "manifest_sha256": MANIFEST,
                "helper_sha256": rec.HELPER_SOURCE_SHA256,
                "inner_timeout": 20,
                "operands": operands,
            })
            code, stdout_bytes = helper_mod.handle_stdin_bytes(frame, runtime=runtime)
            assert code == 0, stdout_bytes.decode()
            resp = rec.validate_helper_response(
                stdout_bytes,
                expected_request_id=req_id,
                expected_operation=op,
                expected_authorization_id="auth-n4-0001",
            )
            assert resp["status"] == "success"
            assert resp["audit_id"].startswith("aud-")
            assert "NO_LEAK" not in stdout_bytes.decode()
    finally:
        os.environ["PATH"] = old_path
    recorded = [json.loads(line) for line in log_path.read_text().splitlines()]
    assert recorded[0] == [
        "compose", "--project-name", EXPECTED_COMPOSE_PROJECT,
        "--project-directory", str(bundle_dir), "-f", str(compose_path),
        "config", "--no-interpolate", "--format", "json",
    ]
    assert recorded[1] == [
        "exec", f"{EXPECTED_COMPOSE_PROJECT}-redis-1",
        "/bin/sh", "/usr/local/bin/redis-healthcheck.sh",
    ]


def test_default_cli_wires_real_runners_and_runs_through_mocked_popen(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spec = make_spec(tmp_path)
    inspect_out = tmp_path / "cli-inspect.json"
    nonce_file = tmp_path / "auth.nonce"
    nonce_file.write_text("N" * 44)
    os.chmod(nonce_file, 0o600)

    def _mock_popen(argv: Any, **kwargs: Any) -> Any:
        if argv and argv[0] == "git":
            out = (spec["expected_source_commit"] + "\n").encode() if "rev-parse" in argv else b""
            return _make_fake_popen_class(stdout=out)(argv, **kwargs)
        import io

        class _Proc:
            def __init__(self, a: Any, **kw: Any) -> None:
                self.argv = list(a)
                self.stdin = io.BytesIO()
                self._orig_close = self.stdin.close
                self.stdout = io.BytesIO()
                self.stderr = io.BytesIO(b"")
                self._done = False

                def _cap() -> None:
                    decoded = rec.decode_request_frame(self.stdin.getvalue())
                    result: Any = {"sealed": True, "authorization_id": decoded["authorization_id"]}
                    if decoded["operation"] == "probe-prerequisites":
                        result = {
                            "python_version": "3.11.9",
                            "uid": 0,
                            "euid": 0,
                            "gid": 0,
                            "invoking_uid": 1000,
                            "helper_identity_verified": True,
                            "filesystem_trust_verified": True,
                            "helper_sha256": rec.HELPER_SOURCE_SHA256,
                            "docker_os": "linux",
                            "docker_arch": "arm64",
                            "compose_version": "2.29.0",
                            "secret_root": {"generation_id": "a" * 32, "leaf_count": 6},
                            "local_http": {"reachable": True, "status": 200},
                            "json_only_framing": True,
                        }
                    resp = json.dumps({
                        "schema_version": rec.HELPER_RESPONSE_SCHEMA_VERSION,
                        "protocol": rec.HELPER_PROTOCOL_VERSION,
                        "request_id": decoded["request_id"],
                        "authorization_id": decoded["authorization_id"],
                        "helper_sha256": rec.HELPER_SOURCE_SHA256,
                        "operation": decoded["operation"],
                        "status": "success",
                        "authorization_state": "active",
                        "attempt_posture": rec.ATTEMPT_READ_ONLY,
                        "environment_posture": rec.ENV_POSTURE_CLEAR,
                        "audit_id": "aud-cli-0001",
                        "result": result,
                        "error": None,
                    }).encode("utf-8") + b"\n"
                    self.stdout = io.BytesIO(resp)
                    self._orig_close()

                self.stdin.close = _cap  # type: ignore[method-assign]

            def poll(self) -> int | None:
                return 0 if self._done else None

            def terminate(self) -> None:
                return None

            def kill(self) -> None:
                return None

            def wait(self, timeout: float | None = None) -> int:
                self._done = True
                return 0

        return _Proc(argv, **kwargs)

    monkeypatch.setattr(rec.subprocess, "Popen", _mock_popen)
    rc = rec.main([
        "inspect",
        *_cli_base(spec),
        "--inspect-artifact",
        str(inspect_out),
        "--authorization-id",
        "auth-cli-0001",
        "--authorization-nonce-file",
        str(nonce_file),
    ])
    assert rc == 0
    saved = json.loads(inspect_out.read_text())
    assert saved["helper_source_sha256"] == rec.HELPER_SOURCE_SHA256
    assert saved["attempt_posture"] == rec.ATTEMPT_READ_ONLY
    assert saved["prerequisites"]["helper_audit"]["audit_id"] == "aud-cli-0001"
    assert ("N" * 44) not in json.dumps(saved)
