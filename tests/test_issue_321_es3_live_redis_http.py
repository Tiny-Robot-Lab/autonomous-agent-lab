"""ES-3 bounded local exercise: real uvicorn + real Redis ACL + real HTTP (Issue #321).

Opt-in (``live_redis_acl``, needs Docker). Everything is local and disposable:

* Redis 7.4.12 from the repository harness with the real ``users.acl.template``
  and synthetic secrets, published on a loopback ephemeral port only.
* The real entry point ``uvicorn orchestrator.presentation.api:app`` started as a
  subprocess, configured only through ``Settings.from_env`` environment variables
  (``REDIS_USERNAME=orchestrator`` with a password *file*), bound to 127.0.0.1.
* A second uvicorn started from a ``git archive`` of the ES-2 baseline commit,
  used only to compare trace-v1 bytes across revisions on the same Redis data.
* Authoritative records are written through the production use cases and the
  production ``RedisGateway`` (existing Increment 2/4 helpers). The few adverse
  records are tampered through the fixture-admin identity and labelled as such.
* The trace_reader credential is minted by ``scripts/mint_trace_reader_principal.py``
  with a synthetic pepper in a temporary directory. No real credential exists.

Redis evidence is attributed per window: fixture setup and fixture-admin
inspection are outside the read windows; inside a window only HTTP requests run.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import io
import json
import os
import secrets
import shutil
import socket
import subprocess
import sys
import tarfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Self

import httpx
import pytest
from agent_contracts import (
    CompletionCommand,
    TaskResult,
    TraceRootProjectionV2,
    WaveCancellationCommand,
    build_execution_story,
)
from orchestrator.application.use_cases import CancelDelegationWave, CompleteTurn

from scripts import mint_trace_reader_principal as mint
from tests.test_issue_34_increment_4_timeout_cancellation_recovery import (
    PEPPER as ASSIGNMENT_PEPPER_FOR_USE_CASES,
)
from tests.test_issue_34_increment_4_timeout_cancellation_recovery import (
    _accept_wave,
    _claim_and_ack_child,
    _principal,
)

pytestmark = [pytest.mark.live_redis_acl, pytest.mark.anyio]

REPO = Path(__file__).resolve().parents[1]
BASELINE_COMMIT = "f469c051b989d57ed907ae74ab68da5805fa02fb"
SRC_PACKAGES = (
    "services/orchestrator/src",
    "packages/contracts/src",
    "packages/infrastructure/src",
    "packages/policy/src",
)
T1_MESSAGE = (
    "Operational telemetry is not included in this projection. "
    "This does not show that none occurred."
)
RUNTIME_PEPPER = "r" * 40
PROOF_PEPPER = "p" * 40
DT = datetime(2026, 11, 27, 10, 0, 0, tzinfo=UTC)
HTTP_TIMEOUT = httpx.Timeout(15.0)


# --------------------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _digest(token: str) -> str:
    return hmac.new(RUNTIME_PEPPER.encode(), token.encode(), hashlib.sha256).hexdigest()


def _entry(token: str, agent: str, caps: list[str], *, active: bool = True) -> dict[str, Any]:
    return {
        "token_digest": _digest(token),
        "bound_agent_id": agent,
        "authorized_capabilities": caps,
        "active": active,
    }


class Server:
    """One real uvicorn subprocess on loopback, output captured to a file."""

    def __init__(self, name: str, env: dict[str, str], pythonpath: list[str], workdir: Path):
        self.name = name
        self.port = _free_port()
        self.log_path = workdir / f"{name}.log"
        self._log = self.log_path.open("wb")
        full_env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": os.pathsep.join(pythonpath),
            "PYTHONDONTWRITEBYTECODE": "1",
            **env,
        }
        self.proc = subprocess.Popen(
            [
                sys.executable, "-m", "uvicorn", "orchestrator.presentation.api:app",
                "--host", "127.0.0.1", "--port", str(self.port), "--log-level", "info",
            ],
            cwd=workdir,
            env=full_env,
            stdout=self._log,
            stderr=subprocess.STDOUT,
        )
        self.base_url = f"http://127.0.0.1:{self.port}"

    async def wait_ready(self) -> None:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
            for _ in range(100):
                if self.proc.poll() is not None:
                    raise AssertionError(f"{self.name} exited early; see {self.log_path.name}")
                with contextlib.suppress(httpx.TransportError):
                    if (await client.get(f"{self.base_url}/health")).status_code == 200:
                        return
                await asyncio.sleep(0.2)
        raise AssertionError(f"{self.name} did not become ready")

    def sockets(self) -> list[str]:
        if shutil.which("lsof") is None:
            return []
        out = subprocess.run(
            ["lsof", "-nP", "-a", "-p", str(self.proc.pid), "-i"],
            capture_output=True, text=True, check=False,
        ).stdout
        return [line for line in out.splitlines()[1:] if line.strip()]

    def stop(self) -> int | None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=15)
        self._log.close()
        return self.proc.returncode


async def _get(base: str, path: str, token: str | None = None, *, raw: str | None = None) -> dict[str, Any]:
    headers = {}
    if raw is not None:
        headers["Authorization"] = raw
    elif token is not None:
        headers["Authorization"] = f"Bearer {token}"
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT, follow_redirects=False) as client:
        response = await client.get(f"{base}{path}", headers=headers)
    try:
        body: Any = response.json()
    except ValueError:
        body = response.text
    return {
        "status": response.status_code,
        "body": body,
        "bytes": response.content,
        "location": response.headers.get("location"),
    }


async def _state_digest(admin_bytes: Any) -> tuple[str, int]:
    """Digest of every key's DUMP plus whether it has a TTL, over the whole database."""
    digest = hashlib.sha256()
    count = 0
    keys = sorted([k async for k in admin_bytes.scan_iter(match="*", count=500)])
    for key in keys:
        digest.update(key + b"\x00" + (await admin_bytes.dump(key) or b"") + b"\x00")
        digest.update(b"T" if await admin_bytes.pttl(key) >= 0 else b"P")
        count += 1
    return digest.hexdigest(), count


async def _server_stats(admin: Any) -> dict[str, Any]:
    stats = await admin.info("commandstats")
    return {k: v["calls"] for k, v in stats.items()}


async def _is_write_command(admin: Any, name: str) -> bool:
    """True when Redis itself flags the command as ``write`` (COMMAND INFO)."""
    info = await admin.execute_command("COMMAND", "INFO", name.split("|")[0])
    entry = info.get(name.split("|")[0]) if isinstance(info, dict) else None
    if entry is None:
        raise AssertionError(f"COMMAND INFO returned nothing usable for {name!r}: {info!r}")
    return "write" in {f.decode() if isinstance(f, bytes) else f for f in entry["flags"]}


class Window:
    """A read-only observation window: MONITOR + commandstats + ACL LOG + state digest."""

    def __init__(self, admin: Any, admin_bytes: Any, url: str, admin_secret: str, label: str):
        self.admin, self.admin_bytes, self.url = admin, admin_bytes, url
        self.admin_secret, self.label = admin_secret, label
        self.lines: list[dict[str, Any]] = []
        self._task: asyncio.Task[None] | None = None
        self._sentinel = f"es3-sentinel-{secrets.token_hex(6)}"
        self._ready = asyncio.Event()

    async def _listen(self) -> None:
        import redis.asyncio as aioredis

        monitor_client = aioredis.from_url(
            self.url, username="fixture-admin", password=self.admin_secret, decode_responses=True
        )
        try:
            async with monitor_client.monitor() as monitor:
                self._ready.set()
                async for item in monitor.listen():
                    self.lines.append(item)
                    if self._sentinel in item["command"]:
                        return
        finally:
            await monitor_client.aclose()

    async def __aenter__(self) -> Self:
        self.digest_before, self.keys_before = await _state_digest(self.admin_bytes)
        self.dirty_before = (await self.admin.info("persistence"))["rdb_changes_since_last_save"]
        await self.admin.execute_command("ACL", "LOG", "RESET")
        self.stats_before = await _server_stats(self.admin)
        self._task = asyncio.create_task(self._listen())
        await asyncio.wait_for(self._ready.wait(), 10)
        return self

    async def __aexit__(self, *exc: object) -> None:
        clients = await self.admin.execute_command("CLIENT", "LIST")
        self.orchestrator_addrs: set[str] = set()
        for line in clients.splitlines():
            fields = dict(part.split("=", 1) for part in line.split() if "=" in part)
            if fields.get("user") == "orchestrator":
                self.orchestrator_addrs.add(fields["addr"])
        await self.admin.execute_command("ECHO", self._sentinel)
        assert self._task is not None
        await asyncio.wait_for(self._task, 10)
        self.stats_after = await _server_stats(self.admin)
        self.acl_log = await self.admin.execute_command("ACL", "LOG")
        self.dirty_after = (await self.admin.info("persistence"))["rdb_changes_since_last_save"]
        self.digest_after, self.keys_after = await _state_digest(self.admin_bytes)

    # -- derived views ---------------------------------------------------------------

    def orchestrator_lines(self) -> list[dict[str, Any]]:
        return [
            line for line in self.lines
            if f"{line['client_address']}:{line['client_port']}" in self.orchestrator_addrs
            or line["client_type"] == "lua"
        ]

    def orchestrator_commands(self) -> list[str]:
        return [line["command"].split(" ", 1)[0].lower().strip('"') for line in self.orchestrator_lines()]

    def stats_delta(self) -> dict[str, int]:
        keys = set(self.stats_before) | set(self.stats_after)
        return {
            k.removeprefix("cmdstat_"): self.stats_after.get(k, 0) - self.stats_before.get(k, 0)
            for k in keys
            if self.stats_after.get(k, 0) != self.stats_before.get(k, 0)
        }


# --------------------------------------------------------------------------------------
# The exercise
# --------------------------------------------------------------------------------------


async def test_es3_routes_against_real_uvicorn_and_real_redis_acl(
    tmp_path: Path,
) -> None:
    import redis.asyncio as aioredis
    from orchestrator.infrastructure.redis_adapter import RedisGateway

    from scripts.redis_acl_live_harness import LiveRedisAclCluster, _run_docker

    evidence: dict[str, Any] = {"requests": []}
    evidence_dir = os.environ.get("ES3_LIVE_EVIDENCE_DIR")

    def record(label: str, result: dict[str, Any]) -> dict[str, Any]:
        body = result["body"]
        if isinstance(body, dict) and "statements" in body:
            summary: Any = {"story_version": body.get("story_version"), "statements": len(body["statements"])}
        else:
            summary = body
        evidence["requests"].append({"label": label, "status": result["status"], "body": summary})
        return result

    pre_existing = sorted(
        _run_docker(["docker", "ps", "-a", "--format", "{{.Names}}"]).stdout.split()
    )
    # -- credentials (synthetic) ----------------------------------------------------------
    tokens = {
        name: f"synthetic-{name}-{secrets.token_urlsafe(24)}"
        for name in ("worker", "research", "analysis", "inactive")
    }
    pepper_file = tmp_path / "mint-pepper"
    pepper_file.write_bytes(RUNTIME_PEPPER.encode())
    pepper_file.chmod(0o600)
    token_file = tmp_path / "trace-token"
    stdout = io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(io.StringIO()):
        assert mint.main(["--pepper-file", str(pepper_file), "--token-out", str(token_file)]) == 0
    trace_entry_json = stdout.getvalue().strip()
    trace_entry = json.loads(trace_entry_json)
    # The mint pepper is the runtime pepper, so its digest must match _digest().
    trace_token = token_file.read_text()
    assert trace_entry["token_digest"] == _digest(trace_token)

    principals = {
        "principal-worker-1": _entry(tokens["worker"], "worker-1", ["general"]),
        "principal-research-1": _entry(tokens["research"], "research-agent-1", ["research"]),
        "principal-analysis-1": _entry(tokens["analysis"], "analysis-agent-1", ["analysis"]),
        "principal-inactive-1": _entry(tokens["inactive"], "inactive-agent-1", ["general"], active=False),
    }
    baseline_principals = {
        **principals,
        trace_entry["principal_id"]: {k: v for k, v in trace_entry.items() if k != "principal_id"},
    }

    cluster = LiveRedisAclCluster.start(build_service_images=False, publish_host_port=True)
    servers: list[Server] = []
    gateway = None
    admin = admin_bytes = None
    secret_values = [
        RUNTIME_PEPPER, PROOF_PEPPER, trace_token, *tokens.values(),
        cluster.secrets_map["orchestrator"], cluster.admin_secret,
    ]
    cleanup_error: BaseException | None = None
    password_file = tmp_path / "redis-password"
    try:
        evidence["redis_image"] = "redis:7.4.12-alpine"
        password_file.write_bytes(cluster.secrets_map["orchestrator"].encode())
        password_file.chmod(0o600)

        gateway = RedisGateway(
            cluster.redis_url, username="orchestrator", password=cluster.secrets_map["orchestrator"]
        )
        admin = aioredis.from_url(
            cluster.redis_url, username="fixture-admin", password=cluster.admin_secret,
            decode_responses=True,
        )
        admin_bytes = aioredis.from_url(
            cluster.redis_url, username="fixture-admin", password=cluster.admin_secret,
            decode_responses=False,
        )
        evidence["redis_version"] = (await admin.info("server"))["redis_version"]
        assert evidence["redis_version"] == "7.4.12"

        # -- fixture setup: production use cases on the production gateway ---------------
        async def set_authority(task_id: str, record: Any) -> None:
            await admin.set(f"task.authority:{task_id}", record.to_json())

        async def complete_child(child: str, suffix: str, at: int, *, fail: bool = False) -> None:
            principal, claimed = await _claim_and_ack_child(
                gateway, child, DT + timedelta(seconds=at), principal_suffix=suffix
            )
            command = CompletionCommand(
                completion_command_id=f"cmd-{child}",
                assignment_id=claimed.assignment.assignment_id,
                execution_kind="delegated_child",
                **(
                    {"failure_code": "EXECUTION_FAILED"}
                    if fail
                    else {"completed_result": TaskResult(task_id=child, output=f"{child} ok")}
                ),
            )
            await CompleteTurn(
                gateway, gateway, ASSIGNMENT_PEPPER_FOR_USE_CASES,
                clock=lambda: DT + timedelta(seconds=at + 5),
            ).execute(principal, child, command.to_dict(), claimed.assignment_proof)

        async def wave(root: str, children: int, policy: str, fraction: dict[str, int] | None = None) -> Any:
            ctx = await _accept_wave(
                gateway, parent_id=root, max_children=children, barrier_policy=policy,
                required_success_fraction=fraction, proposal_id=f"prop-{root}", now_dt=DT,
                set_authority_fn=set_authority,
            )
            return ctx

        waitall = await wave("ex-waitall-unresolved", 3, "WAIT_ALL")
        await complete_child(waitall["children"][0], "wa1", 10)

        partial = await wave("ex-partial-two-of-three", 3, "PARTIAL", {"numerator": 2, "denominator": 3})
        await complete_child(partial["children"][0], "pt1", 10)
        await complete_child(partial["children"][1], "pt2", 20)

        cancelled = await wave("ex-cancelled", 3, "WAIT_ALL")
        await complete_child(cancelled["children"][0], "cx1", 10)
        await CancelDelegationWave(gateway, clock=lambda: DT + timedelta(seconds=50)).execute(
            _principal("prin-cancel-op", "agent-cancel-op", ("wave_cancel_operator",)),
            WaveCancellationCommand(
                cancellation_decision_id="can-ex-1", parent_task_id=cancelled["parent_id"],
                wave_id=cancelled["wave_id"],
            ),
        )

        adverse_status = await wave("ex-adverse-status", 2, "WAIT_ALL")
        await complete_child(adverse_status["children"][0], "as1", 10)
        await complete_child(adverse_status["children"][1], "as2", 20)
        raw_status = json.loads(await admin.get("task.status:ex-adverse-status"))
        raw_status["status"] = "waiting_for_children"  # fixture tamper: SATISFIED wave, waiting parent
        await admin.set("task.status:ex-adverse-status", json.dumps(raw_status))

        adverse_corrupt = await wave("ex-adverse-corrupt", 2, "WAIT_ALL")
        await admin.set(
            f"task.delegation_wave:ex-adverse-corrupt:{adverse_corrupt['wave_id']}", "{not-json"
        )  # fixture tamper

        now = datetime.now(UTC)
        for ctx in (waitall, partial, cancelled, adverse_status, adverse_corrupt):
            deadline = datetime.fromisoformat(ctx["response"].wave_deadline)
            child_deadline = datetime.fromisoformat(
                ctx["response"].child_claim_deadline
            )
            assert deadline < now and child_deadline < now, "fixture deadlines must be expired"
        evidence["fixture_deadlines_expired_at_read_time"] = True
        telemetry_before = await admin.xlen("agent.events")

        # -- servers: real entry point, Settings.from_env, loopback ------------------------
        redis_env = {
            "REDIS_URL": cluster.redis_url,
            "REDIS_USERNAME": "orchestrator",
            "REDIS_PASSWORD_FILE": str(password_file),
            "TASK_DELIVERY_MODE": "authenticated_claim",
            "RUNTIME_CREDENTIAL_PEPPER": RUNTIME_PEPPER,
            "ASSIGNMENT_PROOF_PEPPER": PROOF_PEPPER,
        }
        branch_dir = tmp_path / "branch"
        base_dir = tmp_path / "baseline"
        branch_dir.mkdir()
        base_dir.mkdir()
        have_baseline = (
            await asyncio.to_thread(
                subprocess.run, ["git", "cat-file", "-e", f"{BASELINE_COMMIT}^{{commit}}"],
                cwd=REPO, capture_output=True, check=False,
            )
        ).returncode == 0
        evidence["baseline_commit_available"] = have_baseline
        archive = b"" if not have_baseline else (
            await asyncio.to_thread(
                subprocess.run,
                ["git", "archive", BASELINE_COMMIT, *[p.split("/src")[0] for p in SRC_PACKAGES]],
                cwd=REPO, capture_output=True, check=True,
            )
        ).stdout
        if have_baseline:
            with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
                tar.extractall(base_dir / "tree", filter="data")
        branch = Server(
            "branch",
            {
                **redis_env,
                "RUNTIME_PRINCIPALS_JSON": json.dumps(principals),
                "TRACE_READER_PRINCIPAL_JSON": trace_entry_json,
            },
            [str(REPO / p) for p in SRC_PACKAGES],
            branch_dir,
        )
        servers.append(branch)
        baseline = None
        if have_baseline:
            baseline = Server(
                "baseline",
                {**redis_env, "RUNTIME_PRINCIPALS_JSON": json.dumps(baseline_principals)},
                [str(base_dir / "tree" / p) for p in SRC_PACKAGES],
                base_dir,
            )
            servers.append(baseline)
        await branch.wait_ready()
        if baseline is not None:
            await baseline.wait_ready()

        roots = {
            "waitall": "ex-waitall-unresolved",
            "partial": "ex-partial-two-of-three",
            "cancelled": "ex-cancelled",
        }
        v2 = lambda root: f"/api/tasks/{root}/trace/v2"
        story = lambda root: f"/api/tasks/{root}/execution-story/v1"
        v1 = lambda root: f"/api/tasks/{root}/trace"

        # ======= Window 0: requests that must be refused before any authoritative read =======
        results: dict[str, dict[str, Any]] = {}
        async with Window(admin, admin_bytes, cluster.redis_url, cluster.admin_secret, "reject") as w0:
            for label, kwargs in {
                "no-bearer": {},
                "bad-token": {"token": "definitely-wrong"},
                "malformed-header": {"raw": "Basic abc"},
                "bearer-no-credentials": {"raw": "Bearer"},
            }.items():
                for route in (v2, story):
                    results[f"401:{label}:{route.__name__}"] = record(
                        f"401 {label} {route('x')}", await _get(branch.base_url, route(roots["partial"]), **kwargs)
                    )
            for who in ("inactive", "worker", "research", "analysis"):
                for route in (v2, story):
                    results[f"403:{who}:{route.__name__}"] = record(
                        f"403 {who}", await _get(branch.base_url, route(roots["partial"]), tokens[who])
                    )
            for bad in (
                "/api/tasks/{r}/trace/v1", "/api/tasks/{r}/trace/v3", "/api/tasks/{r}/trace/V2",
                "/api/tasks/{r}/trace/2", "/api/tasks/{r}/execution-story/v2",
                "/api/tasks/{r}/execution-story/V1", "/api/tasks/{r}/execution-story",
            ):
                path = bad.format(r=roots["partial"])
                for token in (None, trace_token):
                    results[f"404:{bad}:{bool(token)}"] = record(
                        f"404 {bad} token={bool(token)}", await _get(branch.base_url, path, token)
                    )

        # ============ Window 1: trace/v2 + execution-story/v1 (+ errors after authorization) ============
        async with Window(admin, admin_bytes, cluster.redis_url, cluster.admin_secret, "v2+story") as w1:
            for name, root in roots.items():
                results[f"v2:{name}"] = record(f"v2 {name}", await _get(branch.base_url, v2(root), trace_token))
                results[f"story:{name}"] = record(f"story {name}", await _get(branch.base_url, story(root), trace_token))

            results["404:unknown-root:v2"] = record("unknown v2", await _get(branch.base_url, v2("no-such-root"), trace_token))
            results["404:unknown-root:story"] = record("unknown story", await _get(branch.base_url, story("no-such-root"), trace_token))
            child = waitall["children"][0]
            results["400:child:v2"] = record("child v2", await _get(branch.base_url, v2(child), trace_token))
            results["400:child:story"] = record("child story", await _get(branch.base_url, story(child), trace_token))
            results["400:blank:v2"] = record("blank v2", await _get(branch.base_url, v2("%20"), trace_token))
            results["500:status:v2"] = record("adverse status v2", await _get(branch.base_url, v2("ex-adverse-status"), trace_token))
            results["500:status:story"] = record("adverse status story", await _get(branch.base_url, story("ex-adverse-status"), trace_token))
            results["500:corrupt:v2"] = record("adverse corrupt v2", await _get(branch.base_url, v2("ex-adverse-corrupt"), trace_token))
            results["500:corrupt:story"] = record("adverse corrupt story", await _get(branch.base_url, story("ex-adverse-corrupt"), trace_token))

        # ============ Window 2: trace-v1 on the branch and on the ES-2 baseline ============
        v1_branch: dict[str, bytes] = {}
        v1_base: dict[str, bytes] = {}
        async with Window(admin, admin_bytes, cluster.redis_url, cluster.admin_secret, "v1") as w2:
            for root in (*roots.values(), "ex-adverse-status", "ex-adverse-corrupt"):
                a = await _get(branch.base_url, v1(root), trace_token)
                v1_branch[root] = a["bytes"]
                record(f"v1 branch {root}", a)
                if baseline is not None:
                    b = await _get(baseline.base_url, v1(root), trace_token)
                    v1_base[root] = b["bytes"]
                    record(f"v1 baseline {root}", b)
                    assert (a["status"], a["bytes"]) == (b["status"], b["bytes"]), root

        acl_log_whole_run = await admin.execute_command("ACL", "LOG")  # before the controls
        telemetry_after = await admin.xlen("agent.events")

        # Branch v1 bytes are unchanged by having served v2 and the story in between.
        for root in roots.values():
            again = await _get(branch.base_url, v1(root), trace_token)
            assert again["bytes"] == v1_branch[root]

        # ============ Negative controls: prove the instruments can fail ============
        # (Fixture-induced, after every read window; not part of any read-only claim.)
        orchestrator_client = aioredis.from_url(
            cluster.redis_url, username="orchestrator",
            password=cluster.secrets_map["orchestrator"], decode_responses=True,
        )
        try:
            async with Window(admin, admin_bytes, cluster.redis_url, cluster.admin_secret, "control") as wc:
                await admin.set("task.status:es3-control-write", "{}")
                with pytest.raises(aioredis.ResponseError, match="no permissions to run the .flushdb. command"):
                    await orchestrator_client.flushdb()
            await admin.delete("task.status:es3-control-write")
        finally:
            await orchestrator_client.aclose()
        assert wc.digest_before != wc.digest_after, "state digest cannot see a write"
        assert wc.dirty_before != wc.dirty_after, "rdb_changes counter cannot see a write"
        # The control client is a plain redis-py client, whose connect-time CLIENT SETINFO is
        # also denied; only the deliberate FLUSHDB denial is asserted. The production gateway
        # produced no ACL LOG entries in any read window above.
        assert ("orchestrator", "command", "flushdb") in {
            (e.get("username"), e.get("reason"), e.get("object")) for e in wc.acl_log
        }, "ACL LOG did not record the denied command"
        control_writes = [n for n in sorted(wc.stats_delta()) if await _is_write_command(admin, n)]
        assert control_writes, "commandstats cannot see a write"
        evidence["negative_controls"] = {
            "digest_detects_write": True, "dirty_counter_detects_write": True,
            "acl_log_records_denied_command": True, "commandstats_detects_write": True,
        }

        evidence["sockets"] = {s.name: s.sockets() for s in servers}

        # --------------------------- assertions: HTTP behavior ----------------------------
        def ok(key: str) -> dict[str, Any]:
            assert results[key]["status"] == 200, (key, results[key]["status"], results[key]["body"])
            return results[key]["body"]

        for name in roots:
            projection = ok(f"v2:{name}")
            story_body = ok(f"story:{name}")
            assert projection["version"] == 2
            parsed = TraceRootProjectionV2.from_dict(projection)
            assert story_body == build_execution_story(parsed).to_dict()
            assert story_body["trace_version"] == 2 and story_body["story_version"] == 1
            assert story_body["template_registry_version"] == 1
            assert projection["telemetry_status"] == "not_recorded"
            assert T1_MESSAGE in {s["message"] for s in story_body["statements"]}
            assert [s for s in story_body["statements"] if s["category"] == "unknown"]
        def root_entry(name: str) -> dict[str, Any]:
            body = ok(f"v2:{name}")
            entry = next(t for t in body["tasks"] if t["task_id"] == body["root_task_id"])
            assert entry["root_task_id"] == body["root_task_id"]
            return entry

        waitall_root = root_entry("waitall")
        wave_waitall = waitall_root["wave"]
        assert waitall_root["lifecycle_status"] == "waiting_for_children"
        assert wave_waitall["barrier_policy"] == "WAIT_ALL"
        assert "required_success_fraction" not in wave_waitall
        assert "required_success_count" not in wave_waitall
        assert wave_waitall["resolution"] is None
        wave_partial = root_entry("partial")["wave"]
        assert wave_partial["barrier_policy"] == "PARTIAL"
        assert wave_partial["required_success_fraction"] == {"numerator": 2, "denominator": 3}
        assert wave_partial["required_success_count"] == 2
        assert wave_partial["resolution"] == "SATISFIED"
        cancelled_root = root_entry("cancelled")
        assert cancelled_root["wave"]["resolution"] == "CANCELLED"
        assert cancelled_root["lifecycle_status"] == "cancelled"
        evidence["root_lifecycle"] = {
            name: root_entry(name)["lifecycle_status"] for name in roots
        }

        for key, value in results.items():
            if key.startswith("401:"):
                assert value["status"] == 401, key
            elif key.startswith("403:"):
                assert value["status"] == 403, key
            elif key.startswith("404:"):
                assert value["status"] == 404, key
        assert results["400:child:v2"]["status"] == 400
        assert results["400:child:story"]["status"] == 400
        assert results["400:blank:v2"]["status"] == 400
        for key in ("500:status:v2", "500:status:story", "500:corrupt:v2", "500:corrupt:story"):
            assert results[key]["status"] == 500, key
            assert results[key]["body"] == {"detail": "Task records could not be validated."}
        # v1 behavior on the same adverse records (identical to baseline, asserted above).
        assert json.loads(v1_branch["ex-adverse-status"])["version"] == 1
        assert b"corruption" in v1_branch["ex-adverse-corrupt"]
        for root in roots.values():
            assert json.loads(v1_branch[root])["version"] == 1

        # --------------------------- assertions: Redis evidence ---------------------------
        assert w0.orchestrator_lines() == [], (
            "401/403/router-404 requests touched Redis: "
            + "; ".join(
                f"{ln['client_address']}:{ln['client_port']} {ln['client_type']} {ln['command'][:120]}"
                for ln in w0.orchestrator_lines()
            )
            + f" | orchestrator clients: {sorted(w0.orchestrator_addrs)}"
        )
        assert w0.digest_before == w0.digest_after and w0.dirty_before == w0.dirty_after
        assert w0.acl_log == []
        for window in (w1, w2):
            assert window.digest_before == window.digest_after, window.label
            assert window.keys_before == window.keys_after, window.label
            assert window.dirty_before == window.dirty_after, window.label
            assert window.acl_log == [], (window.label, window.acl_log)
            orch = window.orchestrator_lines()
            assert orch, f"{window.label}: no orchestrator Redis traffic was observed"
            names = {c.split("|")[0] for c in window.orchestrator_commands()}
            writes = [n for n in sorted(names) if await _is_write_command(admin, n)]
            assert writes == [], (window.label, writes)
            delta_writes = [
                n for n in sorted(window.stats_delta()) if await _is_write_command(admin, n)
            ]
            assert delta_writes == [], (window.label, delta_writes)
            # Expiry materialization (get_status) runs Lua/transactions; none were issued.
            assert {"eval", "evalsha", "multi", "exec"}.isdisjoint(names), (window.label, names)
        events_touched_w1 = [
            line["command"] for line in w1.orchestrator_lines() if "agent.events" in line["command"]
        ]
        events_touched_w2 = [
            line["command"] for line in w2.orchestrator_lines() if "agent.events" in line["command"]
        ]
        assert events_touched_w1 == [], "trace/v2 and the story must not read telemetry"
        assert events_touched_w2, "trace-v1 is expected to read telemetry"
        assert telemetry_before == telemetry_after
        assert acl_log_whole_run == []

        # Rejected requests make no Redis calls: orchestrator traffic in w1 comes only
        # from the successful and 4xx-after-auth routes; count GETs of the status key.
        evidence["window_v2_story"] = {
            "orchestrator_commands": sorted(set(w1.orchestrator_commands())),
            "orchestrator_command_count": len(w1.orchestrator_commands()),
            "commandstats_delta": w1.stats_delta(),
            "state_digest_unchanged": True,
            "keys": w1.keys_before,
            "rdb_changes_unchanged": w1.dirty_before == w1.dirty_after,
            "acl_log_entries": len(w1.acl_log),
            "agent_events_touched": len(events_touched_w1),
        }
        evidence["window_v1"] = {
            "orchestrator_commands": sorted(set(w2.orchestrator_commands())),
            "commandstats_delta": w2.stats_delta(),
            "acl_log_entries": len(w2.acl_log),
            "agent_events_touched": len(events_touched_w2),
            "v1_branch_equals_baseline_bytes": bool(v1_base) and v1_base == v1_branch,
        }
        evidence["not_reproduced_live"] = ["409 (needs a concurrent mutation inside one request)",
                                           "503 (the slot is always composed in production)"]

        # --------------------------- assertions: logs and secrets -------------------------
        branch_log = branch.log_path.read_text(errors="replace")
        base_log = baseline.log_path.read_text(errors="replace") if baseline else ""
        evidence["server_log_lines"] = {
            "branch": [ln for ln in branch_log.splitlines() if "operator read" in ln],
        }
        assert "outcome=records_invalid exception=CorruptAuthoritativeRecordError" in branch_log
        for log in (branch_log, base_log):
            assert "Traceback" not in log
        scan_targets = {
            "branch.log": branch_log, "baseline.log": base_log,
            "evidence": json.dumps(evidence, default=str),
            "responses": json.dumps([v["body"] for v in results.values()], default=str)
            + "".join(v.decode(errors="replace") for v in v1_branch.values()),
        }
        for name, text in scan_targets.items():
            for secret in secret_values:
                assert secret not in text, f"secret material found in {name}"
        evidence["sockets_checked"] = shutil.which("lsof") is not None
        for server in servers:
            for line in evidence["sockets"][server.name]:
                remote = line.split("->")[-1] if "->" in line else ""
                assert "127.0.0.1" in line or "localhost" in line, line
                if remote:
                    assert remote.split(":")[0] in {"127.0.0.1", "localhost"}, line

        print("\nES3-LIVE-EVIDENCE " + json.dumps(evidence, default=str, sort_keys=True))
        if evidence_dir:
            Path(evidence_dir).mkdir(parents=True, exist_ok=True)
            (Path(evidence_dir) / "es3-live-evidence.json").write_text(
                json.dumps(evidence, default=str, indent=2, sort_keys=True) + "\n"
            )
    finally:
        exit_codes = {s.name: s.stop() for s in servers}
        for client in (admin, admin_bytes):
            if client is not None:
                with contextlib.suppress(Exception):
                    await client.aclose()
        if gateway is not None:
            with contextlib.suppress(Exception):
                await gateway.aclose()
        try:
            cluster.cleanup()
        except BaseException as exc:  # noqa: BLE001
            cleanup_error = exc
        for path in (password_file, token_file, pepper_file):
            with contextlib.suppress(OSError):
                path.unlink()
        remaining = sorted(
            _run_docker(["docker", "ps", "-a", "--format", "{{.Names}}"]).stdout.split()
        )
        volumes = _run_docker(["docker", "volume", "ls", "--format", "{{.Name}}"]).stdout.split()
        networks = _run_docker(["docker", "network", "ls", "--format", "{{.Name}}"]).stdout.split()
        token = cluster.token
        cleanup = {
            "uvicorn_exit_codes": exit_codes,
            "uvicorn_alive": [s.name for s in servers if s.proc.poll() is None],
            "containers_match_pre_run": remaining == pre_existing,
            "leftover_volumes": [v for v in volumes if token in v],
            "leftover_networks": [n for n in networks if token in n],
            "cluster_temp_dir_exists": cluster.temp_dir.exists(),
            "cleanup_error": repr(cleanup_error) if cleanup_error else None,
        }
        print("\nES3-LIVE-CLEANUP " + json.dumps(cleanup, sort_keys=True))
        if evidence_dir and Path(evidence_dir).exists():
            (Path(evidence_dir) / "es3-live-cleanup.json").write_text(
                json.dumps(cleanup, indent=2, sort_keys=True) + "\n"
            )
        shutil.rmtree(tmp_path / "baseline", ignore_errors=True)
        assert cleanup_error is None
        assert cleanup["uvicorn_alive"] == []
        assert cleanup["containers_match_pre_run"]
        assert cleanup["leftover_volumes"] == [] and cleanup["leftover_networks"] == []
        assert cleanup["cluster_temp_dir_exists"] is False
