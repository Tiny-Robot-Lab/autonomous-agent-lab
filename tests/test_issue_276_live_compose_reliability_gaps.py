"""Live Docker Compose validation of Issue #276 lost-hint and restored-claimability gaps.

Exercises real unmodified production container images (orchestrator, worker,
research-agent, research-agent-2, analysis-agent) against a disposable ACL-enforced
Redis 7.4.12 + AOF instance managed by scripts/redis_acl_live_harness.py, with
runtime ORCHESTRATOR_BASE_URL routed through a test-only HTTP fault proxy.

This suite is evidence-gathering only: it proves or disproves bounded non-progress
under ordinary runtime discovery cycles without modifying production code, Redis ACLs,
compose.yaml, or ADRs.
"""

from __future__ import annotations

import base64
import contextlib
import json
import secrets
import shutil
import subprocess
import time
from collections.abc import Generator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from orchestrator.domain.principal import compute_token_digest

from scripts.redis_acl_live_harness import (
    PRODUCTION_IDENTITIES,
    LiveRedisAclCluster,
    _run_docker,
)

pytestmark = [pytest.mark.live_compose]

OBSERVATION_WINDOW_SECONDS = 5.0
HEARTBEAT_INTERVAL_SECONDS = 1.0
CLAIM_DELIVERY_LEASE_SECONDS = 3.0
READINESS_TIMEOUT_SECONDS = 30.0
EVENT_WAIT_TIMEOUT_SECONDS = 25.0

SAFE_CLAIM_FIELDS = (
    "claim_id",
    "assignment_id",
    "task_id",
    "root_task_id",
    "turn_id",
    "runtime_principal_id",
    "bound_agent_id",
    "assigned_capability",
    "execution_kind",
    "continuation_version",
    "fencing_epoch",
    "request_id",
    "state",
    "prior_claimable_status",
    "claimed_at",
    "delivery_expires_at",
    "acknowledged_at",
    "execution_expires_at",
)

ALL_RUNTIME_SERVICES = (
    "worker",
    "research-agent",
    "research-agent-2",
    "analysis-agent",
)

FAULT_PROXY_SCRIPT = '''"""Test-only HTTP fault proxy for Issue #276 live Compose validation."""

from __future__ import annotations

import asyncio
import http.client
import json
import os
import sys
import uuid
from datetime import UTC, datetime
from typing import Any

UPSTREAM_HOST = os.environ.get("UPSTREAM_HOST", "orchestrator")
UPSTREAM_PORT = int(os.environ.get("UPSTREAM_PORT", "8080"))
DATA_PORT = int(os.environ.get("PROXY_DATA_PORT", "8080"))
CONTROL_PORT = int(os.environ.get("PROXY_CONTROL_PORT", "9090"))

FORBIDDEN_LOG_KEYS = frozenset(
    {"authorization", "x-assignment-proof", "assignment_proof", "proof_digest"}
)


def _utc_now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def _extract_safe_metadata(method: str, raw_target: str, body: bytes) -> dict[str, Any]:
    path = raw_target.split("?", 1)[0]
    task_id: str | None = None
    execution_kind: str | None = None
    capability: str | None = None

    if path == "/api/tasks/claim" and body:
        try:
            parsed = json.loads(body.decode("utf-8"))
        except Exception:
            parsed = None
        if isinstance(parsed, dict):
            raw_task_id = parsed.get("task_id")
            if isinstance(raw_task_id, str):
                task_id = raw_task_id.strip() or None
            raw_kind = parsed.get("execution_kind")
            if isinstance(raw_kind, str):
                execution_kind = raw_kind.strip() or None
            raw_cap = parsed.get("capability")
            if isinstance(raw_cap, str):
                capability = raw_cap.strip() or None
    elif path.startswith("/api/tasks/"):
        parts = path.split("/")
        if len(parts) >= 4 and parts[3]:
            task_id = parts[3]
    elif path.startswith("/api/assignments/") and body:
        try:
            parsed = json.loads(body.decode("utf-8"))
        except Exception:
            parsed = None
        if isinstance(parsed, dict):
            raw_task_id = parsed.get("task_id")
            if isinstance(raw_task_id, str):
                task_id = raw_task_id.strip() or None

    return {
        "method": method,
        "path": path,
        "task_id": task_id,
        "execution_kind": execution_kind,
        "capability": capability,
    }


def _rule_matches(rule: dict[str, Any], meta: dict[str, Any]) -> bool:
    if rule.get("method") and rule["method"] != meta["method"]:
        return False
    if rule.get("path") and rule["path"] != meta["path"]:
        return False
    if rule.get("path_suffix") and not meta["path"].endswith(rule["path_suffix"]):
        return False
    if rule.get("task_id") and rule["task_id"] != meta["task_id"]:
        return False
    if rule.get("execution_kind") and rule["execution_kind"] != meta["execution_kind"]:
        return False
    if rule.get("capability") and rule["capability"] != meta["capability"]:
        return False
    return True


def _forward_http(
    method: str,
    raw_target: str,
    headers: list[tuple[str, str]],
    body: bytes,
) -> tuple[int, str, list[tuple[str, str]], bytes]:
    conn = http.client.HTTPConnection(UPSTREAM_HOST, UPSTREAM_PORT, timeout=20.0)
    try:
        fwd_headers: dict[str, str] = {}
        for name, value in headers:
            lower = name.lower()
            if lower in ("host", "connection", "content-length", "transfer-encoding"):
                continue
            fwd_headers[name] = value
        fwd_headers["Host"] = f"{UPSTREAM_HOST}:{UPSTREAM_PORT}"
        fwd_headers["Connection"] = "close"
        if body or method in ("POST", "PUT", "PATCH"):
            fwd_headers["Content-Length"] = str(len(body))
        conn.request(method, raw_target, body=body if body else None, headers=fwd_headers)
        resp = conn.getresponse()
        resp_body = resp.read()
        resp_headers = [
            (k, v)
            for k, v in resp.getheaders()
            if k.lower() not in ("connection", "transfer-encoding", "content-length")
        ]
        return resp.status, resp.reason, resp_headers, resp_body
    finally:
        conn.close()


async def _read_http_request(
    reader: asyncio.StreamReader,
) -> tuple[str, str, str, list[tuple[str, str]], bytes] | None:
    raw_head = await reader.readuntil(b"\\r\\n\\r\\n")
    head_text = raw_head[:-4].decode("latin-1")
    lines = head_text.split("\\r\\n")
    if not lines or not lines[0]:
        return None
    parts = lines[0].split(" ", 2)
    if len(parts) != 3:
        raise ValueError("Malformed HTTP request line")
    method, raw_target, version = parts
    headers: list[tuple[str, str]] = []
    content_length = 0
    for line in lines[1:]:
        if ":" not in line:
            continue
        name, value = line.split(":", 1)
        clean_name = name.strip()
        clean_value = value.strip()
        headers.append((clean_name, clean_value))
        if clean_name.lower() == "content-length":
            content_length = int(clean_value)
    body = await reader.readexactly(content_length) if content_length > 0 else b""
    return method.upper(), raw_target, version, headers, body


def _write_http_response(
    writer: asyncio.StreamWriter,
    status: int,
    reason: str,
    headers: list[tuple[str, str]],
    body: bytes,
) -> None:
    out_lines = [f"HTTP/1.1 {status} {reason}"]
    for name, value in headers:
        out_lines.append(f"{name}: {value}")
    out_lines.append(f"Content-Length: {len(body)}")
    out_lines.append("Connection: close")
    header_bytes = ("\\r\\n".join(out_lines) + "\\r\\n\\r\\n").encode("latin-1")
    writer.write(header_bytes + body)


class ProxyState:
    def __init__(self) -> None:
        self.rules: list[dict[str, Any]] = []
        self.events: list[dict[str, Any]] = []
        self.held: dict[str, asyncio.Future[str]] = {}
        self._seq = 0

    def record_event(
        self,
        meta: dict[str, Any],
        *,
        action: str,
        upstream_status: int | None = None,
        hold_id: str | None = None,
    ) -> dict[str, Any]:
        self._seq += 1
        entry = {
            "seq": self._seq,
            "ts": _utc_now_iso(),
            "method": meta["method"],
            "path": meta["path"],
            "task_id": meta["task_id"],
            "execution_kind": meta["execution_kind"],
            "capability": meta["capability"],
            "upstream_status": upstream_status,
            "action": action,
            "hold_id": hold_id,
        }
        self.events.append(entry)
        return entry

    def match_and_consume_rule(self, meta: dict[str, Any]) -> dict[str, Any] | None:
        for idx, rule in enumerate(self.rules):
            if _rule_matches(rule, meta):
                if rule.get("one_shot", True):
                    return self.rules.pop(idx)
                return rule
        return None


STATE = ProxyState()


async def handle_data(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        parsed = await _read_http_request(reader)
        if parsed is None:
            writer.close()
            return
        method, raw_target, _version, headers, body = parsed
        meta = _extract_safe_metadata(method, raw_target, body)
        rule = STATE.match_and_consume_rule(meta)

        if rule is not None and rule["mode"] == "hold_before_forward":
            hold_id = uuid.uuid4().hex[:12]
            loop = asyncio.get_running_loop()
            fut: asyncio.Future[str] = loop.create_future()
            STATE.held[hold_id] = fut
            STATE.record_event(meta, action="held_before_forward", hold_id=hold_id)
            try:
                decision = await asyncio.wait_for(fut, timeout=60.0)
            except TimeoutError:
                decision = "discard"
            finally:
                STATE.held.pop(hold_id, None)

            if decision == "discard":
                STATE.record_event(meta, action="discarded", hold_id=hold_id)
                writer.transport.abort()
                return

            status, reason, resp_headers, resp_body = await asyncio.to_thread(
                _forward_http, method, raw_target, headers, body
            )
            STATE.record_event(
                meta,
                action="forwarded_after_hold",
                upstream_status=status,
                hold_id=hold_id,
            )
            _write_http_response(writer, status, reason, resp_headers, resp_body)
            await writer.drain()
            writer.close()
            return

        if rule is not None and rule["mode"] == "drop_response_after_commit":
            status, _reason, _resp_headers, _resp_body = await asyncio.to_thread(
                _forward_http, method, raw_target, headers, body
            )
            STATE.record_event(
                meta,
                action="response_dropped_after_commit",
                upstream_status=status,
            )
            writer.transport.abort()
            return

        status, reason, resp_headers, resp_body = await asyncio.to_thread(
            _forward_http, method, raw_target, headers, body
        )
        if meta["path"] != "/health":
            STATE.record_event(meta, action="forwarded", upstream_status=status)
        _write_http_response(writer, status, reason, resp_headers, resp_body)
        await writer.drain()
        writer.close()
    except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
        try:
            writer.transport.abort()
        except Exception:
            pass
    except Exception as exc:
        print(f"[fault-proxy] data error: {type(exc).__name__}", file=sys.stderr, flush=True)
        try:
            writer.transport.abort()
        except Exception:
            pass


async def handle_control(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        parsed = await _read_http_request(reader)
        if parsed is None:
            writer.close()
            return
        method, raw_target, _version, _headers, body = parsed
        path = raw_target.split("?", 1)[0]
        payload = json.loads(body.decode("utf-8")) if body else {}

        if method == "GET" and path == "/__control/health":
            resp = {"status": "ok"}
        elif method == "GET" and path == "/__control/events":
            resp = {
                "events": list(STATE.events),
                "held_ids": sorted(STATE.held.keys()),
                "armed_rules": len(STATE.rules),
            }
        elif method == "POST" and path == "/__control/arm":
            rule_id = uuid.uuid4().hex[:10]
            rule = {
                "rule_id": rule_id,
                "mode": payload["mode"],
                "method": payload.get("method"),
                "path": payload.get("path"),
                "path_suffix": payload.get("path_suffix"),
                "task_id": payload.get("task_id"),
                "execution_kind": payload.get("execution_kind"),
                "capability": payload.get("capability"),
                "one_shot": bool(payload.get("one_shot", True)),
            }
            STATE.rules.append(rule)
            resp = {"rule_id": rule_id}
        elif method == "POST" and path == "/__control/resolve-held":
            hold_id = payload["hold_id"]
            action = payload["action"]
            if action not in ("discard", "forward"):
                raise ValueError("action must be discard or forward")
            fut = STATE.held.get(hold_id)
            if fut is not None and not fut.done():
                fut.set_result(action)
                resolved = True
            else:
                resolved = False
            resp = {"resolved": resolved, "hold_id": hold_id, "action": action}
        elif method == "POST" and path == "/__control/reset":
            STATE.rules.clear()
            for fut in list(STATE.held.values()):
                if not fut.done():
                    fut.set_result("discard")
            STATE.held.clear()
            if payload.get("clear_events", True):
                STATE.events.clear()
                STATE._seq = 0
            resp = {"status": "reset"}
        else:
            resp_bytes = json.dumps({"error": "not_found"}).encode("utf-8")
            _write_http_response(
                writer,
                404,
                "Not Found",
                [("Content-Type", "application/json")],
                resp_bytes,
            )
            await writer.drain()
            writer.close()
            return

        resp_bytes = json.dumps(resp).encode("utf-8")
        _write_http_response(
            writer,
            200,
            "OK",
            [("Content-Type", "application/json")],
            resp_bytes,
        )
        await writer.drain()
        writer.close()
    except Exception as exc:
        resp_bytes = json.dumps({"error": type(exc).__name__}).encode("utf-8")
        _write_http_response(
            writer,
            400,
            "Bad Request",
            [("Content-Type", "application/json")],
            resp_bytes,
        )
        await writer.drain()
        writer.close()


async def main() -> None:
    data_srv = await asyncio.start_server(handle_data, "0.0.0.0", DATA_PORT)
    ctrl_srv = await asyncio.start_server(handle_control, "0.0.0.0", CONTROL_PORT)
    print(
        f"[fault-proxy] listening data={DATA_PORT} control={CONTROL_PORT} upstream={UPSTREAM_HOST}:{UPSTREAM_PORT}",
        flush=True,
    )
    async with data_srv, ctrl_srv:
        await asyncio.gather(data_srv.serve_forever(), ctrl_srv.serve_forever())


if __name__ == "__main__":
    asyncio.run(main())
'''


@dataclass
class Issue276LiveHarness:
    """Disposable Compose application stack + fault proxy over LiveRedisAclCluster."""

    cluster: LiveRedisAclCluster
    app_compose_file: Path
    app_project: str
    proxy_script_path: Path
    runtime_tokens: dict[str, str] = field(repr=False)
    recovery_token: str = field(repr=False)
    runtime_credential_pepper: str = field(repr=False)
    assignment_proof_pepper: str = field(repr=False)
    orchestrator_url: str = ""
    proxy_control_url: str = ""

    def compose(self, *args: str, check: bool = True, timeout: int = 90) -> str:
        proc = _run_docker(
            [
                "docker",
                "compose",
                "--project-name",
                self.app_project,
                "--file",
                str(self.app_compose_file),
                *args,
            ],
            timeout=timeout,
            check=check,
        )
        return proc.stdout

    def resolve_host_urls(self) -> None:
        orch_port = self.compose("port", "orchestrator", "8080").strip()
        proxy_port = self.compose("port", "fault-proxy", "9090").strip()
        assert orch_port.startswith("127.0.0.1:"), f"Unexpected orchestrator port binding: {orch_port}"
        assert proxy_port.startswith("127.0.0.1:"), f"Unexpected proxy port binding: {proxy_port}"
        self.orchestrator_url = f"http://{orch_port}"
        self.proxy_control_url = f"http://{proxy_port}"

    def up_services(self, *services: str, force_recreate: bool = False) -> None:
        cmd = ["up", "-d"]
        if force_recreate:
            cmd.append("--force-recreate")
        cmd.extend(services)
        self.compose(*cmd)

    def kill_services(self, *services: str) -> None:
        if services:
            self.compose("kill", *services, check=False)

    def stop_services(self, *services: str, timeout_seconds: int = 2) -> None:
        if services:
            self.compose("stop", "-t", str(timeout_seconds), *services, check=False)

    def wait_orchestrator_healthy(self, timeout: float = READINESS_TIMEOUT_SECONDS) -> None:
        deadline = time.monotonic() + timeout
        last_err = ""
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.orchestrator_url}/health", timeout=2.0)
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    return
                last_err = f"HTTP {resp.status_code}"
            except httpx.HTTPError as exc:
                last_err = type(exc).__name__
            time.sleep(0.25)
        raise AssertionError(f"Orchestrator /health did not become ready: {last_err}")

    def wait_proxy_healthy(self, timeout: float = READINESS_TIMEOUT_SECONDS) -> None:
        deadline = time.monotonic() + timeout
        last_err = ""
        while time.monotonic() < deadline:
            try:
                resp = httpx.get(f"{self.proxy_control_url}/__control/health", timeout=2.0)
                if resp.status_code == 200 and resp.json().get("status") == "ok":
                    return
                last_err = f"HTTP {resp.status_code}"
            except httpx.HTTPError as exc:
                last_err = type(exc).__name__
            time.sleep(0.25)
        raise AssertionError(f"Fault proxy control API did not become ready: {last_err}")

    # ------------------------------------------------------------------
    # Proxy control operations (safe metadata only)
    # ------------------------------------------------------------------

    def proxy_reset(self, *, clear_events: bool = True) -> None:
        resp = httpx.post(
            f"{self.proxy_control_url}/__control/reset",
            json={"clear_events": clear_events},
            timeout=5.0,
        )
        resp.raise_for_status()

    def proxy_arm(
        self,
        *,
        mode: str,
        method: str = "POST",
        path: str | None = None,
        path_suffix: str | None = None,
        task_id: str | None = None,
        execution_kind: str | None = None,
        capability: str | None = None,
        one_shot: bool = True,
    ) -> str:
        resp = httpx.post(
            f"{self.proxy_control_url}/__control/arm",
            json={
                "mode": mode,
                "method": method,
                "path": path,
                "path_suffix": path_suffix,
                "task_id": task_id,
                "execution_kind": execution_kind,
                "capability": capability,
                "one_shot": one_shot,
            },
            timeout=5.0,
        )
        resp.raise_for_status()
        return str(resp.json()["rule_id"])

    def proxy_events(self) -> list[dict[str, Any]]:
        resp = httpx.get(f"{self.proxy_control_url}/__control/events", timeout=5.0)
        resp.raise_for_status()
        return list(resp.json()["events"])

    def proxy_resolve_held(self, hold_id: str, action: str) -> None:
        resp = httpx.post(
            f"{self.proxy_control_url}/__control/resolve-held",
            json={"hold_id": hold_id, "action": action},
            timeout=5.0,
        )
        resp.raise_for_status()

    def wait_for_proxy_event(
        self,
        *,
        action: str,
        path: str | None = None,
        path_suffix: str | None = None,
        task_id: str | None = None,
        execution_kind: str | None = None,
        capability: str | None = None,
        min_seq: int = 0,
        timeout: float = EVENT_WAIT_TIMEOUT_SECONDS,
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for event in self.proxy_events():
                if int(event["seq"]) <= min_seq:
                    continue
                if event["action"] != action:
                    continue
                if path is not None and event["path"] != path:
                    continue
                if path_suffix is not None and not str(event["path"]).endswith(path_suffix):
                    continue
                if task_id is not None and event["task_id"] != task_id:
                    continue
                if execution_kind is not None and event["execution_kind"] != execution_kind:
                    continue
                if capability is not None and event["capability"] != capability:
                    continue
                return event
            time.sleep(0.1)
        raise AssertionError(
            f"Timed out waiting for proxy event action={action!r} path={path!r} "
            f"task_id={task_id!r} execution_kind={execution_kind!r}"
        )

    # ------------------------------------------------------------------
    # Orchestrator HTTP helpers
    # ------------------------------------------------------------------

    def submit_task(self, prompt: str, *, capability: str) -> str:
        resp = httpx.post(
            f"{self.orchestrator_url}/api/tasks",
            json={"prompt": prompt, "capability": capability},
            timeout=10.0,
        )
        assert resp.status_code == 202, f"Task submission failed ({resp.status_code}): {resp.text}"
        return str(resp.json()["task_id"])

    def get_result_endpoint(self, task_id: str) -> tuple[int, dict[str, Any] | None]:
        resp = httpx.get(f"{self.orchestrator_url}/api/tasks/{task_id}/result", timeout=5.0)
        if resp.status_code == 404:
            return 404, None
        return resp.status_code, resp.json()

    def get_candidates(self, capability: str) -> list[dict[str, Any]]:
        resp = httpx.get(
            f"{self.orchestrator_url}/api/candidates",
            params={"capability": capability},
            timeout=5.0,
        )
        resp.raise_for_status()
        return list(resp.json())

    def evaluate_expiry(self, task_id: str, *, now: str) -> dict[str, Any]:
        resp = httpx.post(
            f"{self.orchestrator_url}/api/tasks/{task_id}/evaluate-expiry",
            json={"now": now},
            headers={"Authorization": f"Bearer {self.recovery_token}"},
            timeout=10.0,
        )
        assert resp.status_code == 200, f"evaluate-expiry failed ({resp.status_code}): {resp.text}"
        return dict(resp.json())

    def resolve_expired_claim(
        self,
        task_id: str,
        *,
        recovery_decision_id: str,
        expired_claim_id: str,
        expired_assignment_id: str,
        expired_fencing_epoch: int,
        disposition: str = "restore_claimable",
    ) -> dict[str, Any]:
        resp = httpx.post(
            f"{self.orchestrator_url}/api/tasks/{task_id}/resolve-expired-claim",
            json={
                "recovery_decision_id": recovery_decision_id,
                "expired_claim_id": expired_claim_id,
                "expired_assignment_id": expired_assignment_id,
                "expired_fencing_epoch": expired_fencing_epoch,
                "disposition": disposition,
            },
            headers={"Authorization": f"Bearer {self.recovery_token}"},
            timeout=10.0,
        )
        assert resp.status_code == 200, (
            f"resolve-expired-claim failed ({resp.status_code}): {resp.text}"
        )
        return dict(resp.json())

    # ------------------------------------------------------------------
    # Exact-key authoritative Redis observation (never KEYS, never SCAN)
    # ------------------------------------------------------------------

    def redis_get_json(self, key: str) -> dict[str, Any] | None:
        res = self.cluster.admin_cli("GET", key)
        assert res.returncode == 0, res.combined
        raw = res.stdout.strip()
        if not raw:
            return None
        return dict(json.loads(raw))

    def redis_get_str(self, key: str) -> str | None:
        res = self.cluster.admin_cli("GET", key)
        assert res.returncode == 0, res.combined
        raw = res.stdout.strip()
        return raw if raw else None

    def redis_exists(self, key: str) -> bool:
        res = self.cluster.admin_cli("EXISTS", key)
        assert res.returncode == 0, res.combined
        return res.stdout.strip() == "1"

    def redis_llen(self, key: str) -> int:
        res = self.cluster.admin_cli("LLEN", key)
        assert res.returncode == 0, res.combined
        return int(res.stdout.strip())

    def redis_smembers(self, key: str) -> set[str]:
        res = self.cluster.admin_cli("SMEMBERS", key)
        assert res.returncode == 0, res.combined
        return {line.strip() for line in res.stdout.splitlines() if line.strip()}

    def redis_hgetall(self, key: str) -> dict[str, str]:
        res = self.cluster.admin_cli("HGETALL", key)
        assert res.returncode == 0, res.combined
        lines = res.stdout.splitlines()
        return {
            lines[idx]: lines[idx + 1]
            for idx in range(0, len(lines) - 1, 2)
        }

    def read_task_status(self, task_id: str) -> str | None:
        data = self.redis_get_json(f"task.status:{task_id}")
        return str(data["status"]) if data is not None else None

    def read_safe_claim(self, task_id: str) -> dict[str, Any] | None:
        """Read task.claim:{task_id} projecting only safe non-secret fields."""
        raw = self.redis_get_json(f"task.claim:{task_id}")
        if raw is None:
            return None
        return {k: raw[k] for k in SAFE_CLAIM_FIELDS if k in raw}

    def read_task_fence(self, task_id: str) -> int | None:
        raw = self.redis_get_str(f"task.fence:{task_id}")
        return int(raw) if raw is not None else None

    def read_claim_expiry(self, task_id: str) -> dict[str, Any] | None:
        return self.redis_get_json(f"task.claim_expiry:{task_id}")

    def read_agent_state(self, agent_id: str) -> dict[str, str]:
        return self.redis_hgetall(f"agent.state:{agent_id}")

    def _eligible_agent_ids(self, capability: str) -> set[str]:
        return {
            item["agent_id"]
            for item in self.get_candidates(capability)
            if item.get("availability", {}).get("is_eligible") is True
        }

    def wait_for_runtime_ready(
        self,
        agent_id: str,
        capability: str,
        *,
        timeout: float = READINESS_TIMEOUT_SECONDS,
    ) -> dict[str, str]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            state = self.read_agent_state(agent_id)
            registered_ids = self.redis_smembers("agent.ids")
            if (
                agent_id in registered_ids
                and state.get("state") == "idle"
                and state.get("updated_at")
                and agent_id in self._eligible_agent_ids(capability)
            ):
                return state
            time.sleep(0.25)
        raise AssertionError(
            f"Runtime {agent_id!r} ({capability}) did not become registered/eligible/idle within {timeout}s"
        )

    def wait_for_task_status(
        self,
        task_id: str,
        expected_status: str,
        *,
        timeout: float = EVENT_WAIT_TIMEOUT_SECONDS,
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.read_task_status(task_id) == expected_status:
                return
            time.sleep(0.15)
        raise AssertionError(
            f"Task {task_id} did not reach status {expected_status!r}; current={self.read_task_status(task_id)!r}"
        )

    def wait_for_agent_idle(
        self,
        agent_id: str,
        *,
        timeout: float = EVENT_WAIT_TIMEOUT_SECONDS,
    ) -> dict[str, str]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            state = self.read_agent_state(agent_id)
            if state.get("state") == "idle":
                return state
            time.sleep(0.15)
        raise AssertionError(f"Agent {agent_id} did not return to idle; state={self.read_agent_state(agent_id)}")

    def assert_bounded_non_progress(
        self,
        *,
        task_id: str,
        expected_status: str,
        expected_fence: int | None,
        agent_id: str,
        capability: str,
        hint_queue: str,
        task_queue: str,
        expect_claim_present: bool = False,
        expected_claim_state: str | None = None,
        observation_seconds: float = OBSERVATION_WINDOW_SECONDS,
        min_distinct_heartbeats: int = 3,
    ) -> dict[str, Any]:
        """Observe multiple ordinary BLPOP + heartbeat cycles and verify non-discovery."""
        initial_state = self.wait_for_runtime_ready(agent_id, capability)
        initial_events = self.proxy_events()
        checkpoint_seq = max((int(ev["seq"]) for ev in initial_events), default=0)

        observed_timestamps: list[str] = []
        if initial_state.get("updated_at"):
            observed_timestamps.append(initial_state["updated_at"])

        start = time.monotonic()
        deadline = start + observation_seconds
        while time.monotonic() < deadline:
            state = self.read_agent_state(agent_id)
            ts = state.get("updated_at")
            if ts and (not observed_timestamps or observed_timestamps[-1] != ts):
                observed_timestamps.append(ts)
            time.sleep(0.4)

        # One final sample after the full window
        final_state = self.read_agent_state(agent_id)
        final_ts = final_state.get("updated_at")
        if final_ts and (not observed_timestamps or observed_timestamps[-1] != final_ts):
            observed_timestamps.append(final_ts)

        elapsed = time.monotonic() - start
        assert elapsed >= 4.5, f"Observation window too short ({elapsed:.2f}s) to exceed two 2s BLPOP cycles"
        assert len(observed_timestamps) >= min_distinct_heartbeats, (
            f"Expected >= {min_distinct_heartbeats} heartbeat updates for {agent_id} over "
            f"{elapsed:.2f}s, saw {len(observed_timestamps)}: {observed_timestamps}"
        )

        # Eligible runtime remains alive and idle
        assert agent_id in self._eligible_agent_ids(capability), (
            f"Runtime {agent_id} lost eligibility during observation"
        )
        assert final_state.get("state") == "idle", f"Expected {agent_id} idle, got {final_state}"

        # No new proxy claim attempts for the stranded task
        post_events = [ev for ev in self.proxy_events() if int(ev["seq"]) > checkpoint_seq]
        new_claim_attempts = [
            ev
            for ev in post_events
            if ev["path"] == "/api/tasks/claim" and ev["task_id"] == task_id
        ]
        assert not new_claim_attempts, (
            f"Expected zero claim attempts for {task_id} during non-progress window, saw {new_claim_attempts}"
        )

        # Queues remain empty
        assert self.redis_llen(hint_queue) == 0, f"Expected empty {hint_queue}"
        assert self.redis_llen(task_queue) == 0, f"Expected empty {task_queue}"

        # Authoritative task state unchanged
        assert self.read_task_status(task_id) == expected_status
        assert self.read_task_fence(task_id) == expected_fence
        safe_claim = self.read_safe_claim(task_id)
        if expect_claim_present:
            assert safe_claim is not None, f"Expected claim present on {task_id}"
            if expected_claim_state is not None:
                assert safe_claim.get("state") == expected_claim_state
        else:
            assert safe_claim is None, f"Expected no claim on {task_id}, got {safe_claim}"

        # No canonical terminal outcome/result
        assert not self.redis_exists(f"task.outcome:{task_id}")
        assert not self.redis_exists(f"task.result:{task_id}")
        res_code, res_body = self.get_result_endpoint(task_id)
        if res_code == 200:
            assert res_body is not None
            assert res_body.get("status") == expected_status
            assert res_body.get("output") is None
        else:
            assert res_code == 404

        return {
            "elapsed_seconds": round(elapsed, 2),
            "heartbeat_observations": len(observed_timestamps),
            "status": self.read_task_status(task_id),
            "fence": self.read_task_fence(task_id),
            "claim": safe_claim,
        }


def _make_ephemeral_pepper() -> str:
    return base64.b64encode(secrets.token_bytes(32)).decode("ascii")


def _write_app_compose_file(
    cluster: LiveRedisAclCluster,
    *,
    compose_path: Path,
    proxy_script_path: Path,
    runtime_tokens: dict[str, str],
    recovery_token: str,
    runtime_credential_pepper: str,
    assignment_proof_pepper: str,
) -> None:
    principals = {
        "worker-1": {
            "principal_id": "worker-1",
            "bound_agent_id": "worker-1",
            "token_digest": compute_token_digest(runtime_tokens["worker-1"], runtime_credential_pepper),
            "authorized_capabilities": ["general"],
            "active": True,
        },
        "research-agent-1": {
            "principal_id": "research-agent-1",
            "bound_agent_id": "research-agent-1",
            "token_digest": compute_token_digest(
                runtime_tokens["research-agent-1"], runtime_credential_pepper
            ),
            "authorized_capabilities": ["research"],
            "active": True,
        },
        "research-agent-2": {
            "principal_id": "research-agent-2",
            "bound_agent_id": "research-agent-2",
            "token_digest": compute_token_digest(
                runtime_tokens["research-agent-2"], runtime_credential_pepper
            ),
            "authorized_capabilities": ["research"],
            "active": True,
        },
        "analysis-agent-1": {
            "principal_id": "analysis-agent-1",
            "bound_agent_id": "analysis-agent-1",
            "token_digest": compute_token_digest(
                runtime_tokens["analysis-agent-1"], runtime_credential_pepper
            ),
            "authorized_capabilities": ["analysis"],
            "active": True,
        },
        "recovery-operator-1": {
            "principal_id": "recovery-operator-1",
            "bound_agent_id": "recovery-operator-1",
            "token_digest": compute_token_digest(recovery_token, runtime_credential_pepper),
            "authorized_capabilities": ["recovery_operator"],
            "active": True,
        },
    }

    secret_base = (cluster.secret_dir / "current").resolve()
    secrets_defs = []
    for identity in PRODUCTION_IDENTITIES:
        if identity == "healthcheck":
            continue
        sec_name = f"redis_{identity.replace('-', '_')}"
        secrets_defs.append(
            f"  {sec_name}:\n    file: {json.dumps(str(secret_base / identity))}"
        )
    secrets_defs.append(
        f"  redis_generation:\n    file: {json.dumps(str(secret_base / 'generation.json'))}"
    )

    compose_data: dict[str, Any] = {
        "services": {
            "orchestrator": {
                "image": cluster.service_images["orchestrator"],
                "stop_grace_period": "2s",
                "ports": ["127.0.0.1::8080"],
                "environment": {
                    "REDIS_URL": "redis://redis:6379/0",
                    "REDIS_AUTH_MODE": "required",
                    "REDIS_USERNAME": "orchestrator",
                    "REDIS_PASSWORD_FILE": "/run/redis-auth/password",
                    "APP_ENV": "development",
                    "TASK_DELIVERY_MODE": "authenticated_claim",
                    "CLAIM_DELIVERY_LEASE_SECONDS": str(CLAIM_DELIVERY_LEASE_SECONDS),
                    "CHILD_CLAIM_DEADLINE_SECONDS": "120.0",
                    "EXECUTION_CLAIM_TIMEOUT_SECONDS": "900.0",
                    "RUNTIME_CREDENTIAL_PEPPER": runtime_credential_pepper,
                    "ASSIGNMENT_PROOF_PEPPER": assignment_proof_pepper,
                    "RUNTIME_PRINCIPALS_JSON": json.dumps(principals),
                },
                "secrets": [
                    {"source": "redis_generation", "target": "redis_generation"},
                    {"source": "redis_orchestrator", "target": "redis_password"},
                ],
                "networks": ["agent_net", "control_net"],
            },
            "fault-proxy": {
                "image": cluster.service_images["orchestrator"],
                "user": "10001:10001",
                "stop_grace_period": "2s",
                "entrypoint": ["python", "-u", "/run/fault-proxy/fault_proxy.py"],
                "volumes": [
                    f"{proxy_script_path}:/run/fault-proxy/fault_proxy.py:ro",
                ],
                "ports": ["127.0.0.1::9090"],
                "environment": {
                    "UPSTREAM_HOST": "orchestrator",
                    "UPSTREAM_PORT": "8080",
                    "PROXY_DATA_PORT": "8080",
                    "PROXY_CONTROL_PORT": "9090",
                },
                "networks": ["agent_net", "control_net"],
            },
            "worker": {
                "image": cluster.service_images["worker"],
                "stop_grace_period": "2s",
                "environment": {
                    "REDIS_URL": "redis://redis:6379/0",
                    "REDIS_AUTH_MODE": "required",
                    "REDIS_USERNAME": "worker-1",
                    "REDIS_PASSWORD_FILE": "/run/redis-auth/password",
                    "AGENT_ID": "worker-1",
                    "TASK_QUEUE": "agent.tasks.general",
                    "HINT_QUEUE": "agent.hints.general",
                    "ORCHESTRATOR_BASE_URL": "http://fault-proxy:8080",
                    "RUNTIME_TOKEN": runtime_tokens["worker-1"],
                    "INFERENCE_PROVIDER": "stub",
                    "HEARTBEAT_INTERVAL_SECONDS": str(HEARTBEAT_INTERVAL_SECONDS),
                    "HEALTH_PROBE_TIMEOUT_SECONDS": "2.0",
                },
                "secrets": [
                    {"source": "redis_generation", "target": "redis_generation"},
                    {"source": "redis_worker_1", "target": "redis_password"},
                ],
                "networks": ["agent_net"],
            },
            "research-agent": {
                "image": cluster.service_images["research-agent"],
                "stop_grace_period": "2s",
                "environment": {
                    "REDIS_URL": "redis://redis:6379/0",
                    "REDIS_AUTH_MODE": "required",
                    "REDIS_USERNAME": "research-agent-1",
                    "REDIS_PASSWORD_FILE": "/run/redis-auth/password",
                    "AGENT_ID": "research-agent-1",
                    "TASK_QUEUE": "agent.tasks.research",
                    "HINT_QUEUE": "agent.hints.research",
                    "ORCHESTRATOR_BASE_URL": "http://fault-proxy:8080",
                    "RUNTIME_TOKEN": runtime_tokens["research-agent-1"],
                    "RESEARCH_EXECUTOR": "stub",
                    "RESEARCH_DELEGATION_MODE": "delegate_analysis",
                    "INFERENCE_PROVIDER": "stub",
                    "HEARTBEAT_INTERVAL_SECONDS": str(HEARTBEAT_INTERVAL_SECONDS),
                    "HEALTH_PROBE_TIMEOUT_SECONDS": "2.0",
                },
                "secrets": [
                    {"source": "redis_generation", "target": "redis_generation"},
                    {"source": "redis_research_agent_1", "target": "redis_password"},
                ],
                "networks": ["agent_net"],
            },
            "research-agent-2": {
                "image": cluster.service_images["research-agent"],
                "stop_grace_period": "2s",
                "environment": {
                    "REDIS_URL": "redis://redis:6379/0",
                    "REDIS_AUTH_MODE": "required",
                    "REDIS_USERNAME": "research-agent-2",
                    "REDIS_PASSWORD_FILE": "/run/redis-auth/password",
                    "AGENT_ID": "research-agent-2",
                    "TASK_QUEUE": "agent.tasks.research",
                    "HINT_QUEUE": "agent.hints.research",
                    "ORCHESTRATOR_BASE_URL": "http://fault-proxy:8080",
                    "RUNTIME_TOKEN": runtime_tokens["research-agent-2"],
                    "RESEARCH_EXECUTOR": "stub",
                    "RESEARCH_DELEGATION_MODE": "delegate_analysis",
                    "INFERENCE_PROVIDER": "stub",
                    "HEARTBEAT_INTERVAL_SECONDS": str(HEARTBEAT_INTERVAL_SECONDS),
                    "HEALTH_PROBE_TIMEOUT_SECONDS": "2.0",
                },
                "secrets": [
                    {"source": "redis_generation", "target": "redis_generation"},
                    {"source": "redis_research_agent_2", "target": "redis_password"},
                ],
                "networks": ["agent_net"],
            },
            "analysis-agent": {
                "image": cluster.service_images["analysis-agent"],
                "stop_grace_period": "2s",
                "environment": {
                    "REDIS_URL": "redis://redis:6379/0",
                    "REDIS_AUTH_MODE": "required",
                    "REDIS_USERNAME": "analysis-agent-1",
                    "REDIS_PASSWORD_FILE": "/run/redis-auth/password",
                    "AGENT_ID": "analysis-agent-1",
                    "TASK_QUEUE": "agent.tasks.analysis",
                    "HINT_QUEUE": "agent.hints.analysis",
                    "ORCHESTRATOR_BASE_URL": "http://fault-proxy:8080",
                    "RUNTIME_TOKEN": runtime_tokens["analysis-agent-1"],
                    "HEARTBEAT_INTERVAL_SECONDS": str(HEARTBEAT_INTERVAL_SECONDS),
                },
                "secrets": [
                    {"source": "redis_generation", "target": "redis_generation"},
                    {"source": "redis_analysis_agent_1", "target": "redis_password"},
                ],
                "networks": ["agent_net"],
            },
        },
        "networks": {
            "agent_net": {
                "name": cluster.network_name,
                "external": True,
            },
            "control_net": {
                "driver": "bridge",
            },
        },
    }

    compose_data["secrets"] = {
        "redis_generation": {"file": str(secret_base / "generation.json")},
        "redis_orchestrator": {"file": str(secret_base / "orchestrator")},
        "redis_worker_1": {"file": str(secret_base / "worker-1")},
        "redis_research_agent_1": {"file": str(secret_base / "research-agent-1")},
        "redis_research_agent_2": {"file": str(secret_base / "research-agent-2")},
        "redis_analysis_agent_1": {"file": str(secret_base / "analysis-agent-1")},
    }
    yaml_text = json.dumps(compose_data, indent=2) + "\n"
    compose_path.write_text(yaml_text, encoding="utf-8")
    compose_path.chmod(0o600)


@pytest.fixture(scope="module")
def live_compose_stack() -> Generator[Issue276LiveHarness, None, None]:
    if shutil.which("docker") is None:
        pytest.skip("live_compose requires Docker; Docker CLI is not installed")
    docker_info = subprocess.run(
        ["docker", "info"],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if docker_info.returncode != 0:
        pytest.skip("live_compose requires a running Docker daemon")

    cluster = LiveRedisAclCluster.start(
        build_service_images=True,
        publish_host_port=False,
        appendonly=True,
        persistent_data=True,
        use_compose=True,
    )
    harness: Issue276LiveHarness | None = None
    try:
        # Verify Redis has zero host-published ports
        redis_ports = _run_docker(["docker", "port", cluster.redis_container], check=False)
        assert redis_ports.stdout.strip() == "", (
            f"Disposable Redis must not publish any host port, got: {redis_ports.stdout!r}"
        )

        proxy_script_path = cluster.temp_dir / "fault_proxy.py"
        proxy_script_path.write_text(FAULT_PROXY_SCRIPT, encoding="utf-8")
        proxy_script_path.chmod(0o644)

        runtime_tokens = {
            "worker-1": f"tok-w1-{secrets.token_urlsafe(24)}",
            "research-agent-1": f"tok-r1-{secrets.token_urlsafe(24)}",
            "research-agent-2": f"tok-r2-{secrets.token_urlsafe(24)}",
            "analysis-agent-1": f"tok-a1-{secrets.token_urlsafe(24)}",
        }
        recovery_token = f"tok-rec-{secrets.token_urlsafe(24)}"
        runtime_pepper = _make_ephemeral_pepper()
        proof_pepper = _make_ephemeral_pepper()

        app_compose_file = cluster.temp_dir / "app-compose.yaml"
        _write_app_compose_file(
            cluster,
            compose_path=app_compose_file,
            proxy_script_path=proxy_script_path,
            runtime_tokens=runtime_tokens,
            recovery_token=recovery_token,
            runtime_credential_pepper=runtime_pepper,
            assignment_proof_pepper=proof_pepper,
        )

        harness = Issue276LiveHarness(
            cluster=cluster,
            app_compose_file=app_compose_file,
            app_project=f"tiny-i276-{cluster.token}",
            proxy_script_path=proxy_script_path,
            runtime_tokens=runtime_tokens,
            recovery_token=recovery_token,
            runtime_credential_pepper=runtime_pepper,
            assignment_proof_pepper=proof_pepper,
        )
        harness.up_services("orchestrator", "fault-proxy")
        harness.resolve_host_urls()
        harness.wait_orchestrator_healthy()
        harness.wait_proxy_healthy()

        yield harness
    finally:
        if harness is not None:
            if harness.proxy_control_url:
                with contextlib.suppress(httpx.HTTPError, OSError):
                    harness.proxy_reset(clear_events=True)
            harness.compose("down", "--volumes", "--remove-orphans", "--timeout", "5", check=False)
        cluster.cleanup()


@pytest.fixture
def isolated_scenario(live_compose_stack: Issue276LiveHarness) -> Generator[Issue276LiveHarness, None, None]:
    """Reset runtimes, fault proxy, and Redis DB 0 before and after each scenario."""
    live_compose_stack.stop_services(*ALL_RUNTIME_SERVICES)
    live_compose_stack.compose("rm", "-f", *ALL_RUNTIME_SERVICES, check=False)
    live_compose_stack.proxy_reset(clear_events=True)
    live_compose_stack.cluster.reset_db()
    try:
        yield live_compose_stack
    finally:
        with contextlib.suppress(httpx.HTTPError, OSError):
            live_compose_stack.proxy_reset(clear_events=True)
        live_compose_stack.stop_services(*ALL_RUNTIME_SERVICES)
        live_compose_stack.compose("rm", "-f", *ALL_RUNTIME_SERVICES, check=False)
        live_compose_stack.cluster.reset_db()


def _future_iso_after(timestamp_iso: str, *, seconds: int = 120) -> str:
    dt = datetime.fromisoformat(timestamp_iso)
    return (dt + timedelta(seconds=seconds)).astimezone(UTC).isoformat().replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# Scenario A: Root hint consumed, runtime killed before claim
# ---------------------------------------------------------------------------


def test_scenario_a_root_hint_consumed_worker_killed_before_claim(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("worker")
    h.wait_for_runtime_ready("worker-1", "general")

    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="initial",
        capability="general",
    )

    task_id = h.submit_task("Summarize general runtime status checks.", capability="general")
    held = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        task_id=task_id,
        execution_kind="initial",
    )

    # Hint was BLPOP'd before claim reached orchestrator
    assert h.redis_llen("agent.hints.general") == 0
    assert h.redis_llen("agent.tasks.general") == 0
    assert h.read_task_status(task_id) == "pending"
    assert h.read_safe_claim(task_id) is None
    assert h.read_task_fence(task_id) is None

    # Kill worker before claim commits and discard held request
    h.kill_services("worker")
    h.proxy_resolve_held(str(held["hold_id"]), "discard")
    h.wait_for_proxy_event(action="discarded", task_id=task_id)

    # Restart unmodified worker without injecting any hint or claiming by ID
    h.up_services("worker")
    evidence = h.assert_bounded_non_progress(
        task_id=task_id,
        expected_status="pending",
        expected_fence=None,
        agent_id="worker-1",
        capability="general",
        hint_queue="agent.hints.general",
        task_queue="agent.tasks.general",
    )
    print(f"\n[Scenario A Evidence] task_id={task_id} {evidence}")


# ---------------------------------------------------------------------------
# Scenario B: Delegated child hint consumed, Analysis killed before claim
# ---------------------------------------------------------------------------


def test_scenario_b_delegated_child_hint_consumed_analysis_killed_before_claim(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("research-agent", "analysis-agent")
    h.wait_for_runtime_ready("research-agent-1", "research")
    h.wait_for_runtime_ready("analysis-agent-1", "analysis")

    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="delegated_child",
        capability="analysis",
    )

    parent_task_id = h.submit_task(
        "Research and investigate delegated child reliability.",
        capability="research",
    )
    held = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        execution_kind="delegated_child",
        capability="analysis",
    )
    child_task_id = str(held["task_id"])
    assert child_task_id and child_task_id != parent_task_id
    assert child_task_id in h.redis_smembers(f"task.children:{parent_task_id}")

    # Verify child hint consumed, parent waiting, child still pending and unclaimed
    assert h.redis_llen("agent.hints.analysis") == 0
    assert h.redis_llen("agent.tasks.analysis") == 0
    assert h.read_task_status(parent_task_id) == "waiting_for_children"
    assert h.read_task_status(child_task_id) == "pending"
    assert h.read_safe_claim(child_task_id) is None
    assert h.read_task_fence(child_task_id) == 0

    h.kill_services("analysis-agent")
    h.proxy_resolve_held(str(held["hold_id"]), "discard")
    h.wait_for_proxy_event(action="discarded", task_id=child_task_id)

    h.up_services("analysis-agent")
    evidence = h.assert_bounded_non_progress(
        task_id=child_task_id,
        expected_status="pending",
        expected_fence=0,
        agent_id="analysis-agent-1",
        capability="analysis",
        hint_queue="agent.hints.analysis",
        task_queue="agent.tasks.analysis",
    )
    assert h.read_task_status(parent_task_id) == "waiting_for_children"
    print(f"\n[Scenario B Evidence] parent={parent_task_id} child={child_task_id} {evidence}")


# ---------------------------------------------------------------------------
# Scenario C: Resumed-parent hint consumed, Research killed before claim
# ---------------------------------------------------------------------------


def test_scenario_c_resumed_parent_hint_consumed_research_killed_before_claim(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("research-agent", "analysis-agent")
    h.wait_for_runtime_ready("research-agent-1", "research")
    h.wait_for_runtime_ready("analysis-agent-1", "analysis")

    # Hold analysis child claim briefly so Research-1 yields deterministically before swap
    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="delegated_child",
        capability="analysis",
    )

    parent_task_id = h.submit_task(
        "Investigate resumed continuation ownership handoff.",
        capability="research",
    )
    held_child = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        execution_kind="delegated_child",
        capability="analysis",
    )
    child_task_id = str(held_child["task_id"])

    h.wait_for_task_status(parent_task_id, "waiting_for_children")
    h.wait_for_agent_idle("research-agent-1")
    assert h.read_safe_claim(parent_task_id) is None

    # Stop original Research runtime and start research-agent-2 so ownership is deterministic
    h.stop_services("research-agent")
    h.up_services("research-agent-2")
    h.wait_for_runtime_ready("research-agent-2", "research")

    # Arm hold on resumed_continuation BEFORE letting analysis-agent complete child
    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        task_id=parent_task_id,
        execution_kind="resumed_continuation",
        capability="research",
    )
    h.proxy_resolve_held(str(held_child["hold_id"]), "forward")

    held_resumed = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        task_id=parent_task_id,
        execution_kind="resumed_continuation",
        capability="research",
    )

    assert h.read_task_status(child_task_id) == "completed"
    assert h.read_task_status(parent_task_id) == "resumable"
    assert h.redis_llen("agent.hints.research") == 0
    assert h.redis_llen("agent.tasks.research") == 0
    assert h.read_safe_claim(parent_task_id) is None
    assert h.read_task_fence(parent_task_id) == 1
    assert h.redis_get_str(f"task.continuation_latest:{parent_task_id}") == "1"
    assert h.redis_exists(f"task.continuation:{parent_task_id}:1")

    h.kill_services("research-agent-2")
    h.proxy_resolve_held(str(held_resumed["hold_id"]), "discard")
    h.wait_for_proxy_event(
        action="discarded",
        task_id=parent_task_id,
        execution_kind="resumed_continuation",
    )

    h.up_services("research-agent-2")
    evidence = h.assert_bounded_non_progress(
        task_id=parent_task_id,
        expected_status="resumable",
        expected_fence=1,
        agent_id="research-agent-2",
        capability="research",
        hint_queue="agent.hints.research",
        task_queue="agent.tasks.research",
    )
    assert h.redis_get_str(f"task.continuation_latest:{parent_task_id}") == "1"
    assert h.redis_exists(f"task.continuation:{parent_task_id}:1")
    print(f"\n[Scenario C Evidence] parent={parent_task_id} child={child_task_id} {evidence}")


# ---------------------------------------------------------------------------
# Scenario D: Claim response lost / pre-acknowledgement failure
# ---------------------------------------------------------------------------


def test_scenario_d_claim_response_lost_pre_acknowledgement_and_lease_expiry(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("worker")
    h.wait_for_runtime_ready("worker-1", "general")

    h.proxy_arm(
        mode="drop_response_after_commit",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="initial",
        capability="general",
    )

    task_id = h.submit_task("Verify lost claim response handling.", capability="general")
    dropped = h.wait_for_proxy_event(
        action="response_dropped_after_commit",
        path="/api/tasks/claim",
        task_id=task_id,
        execution_kind="initial",
    )
    assert dropped["upstream_status"] == 200

    # Wait for worker-1 to remain idle after catching client HTTP error
    h.wait_for_agent_idle("worker-1")

    # Authoritative Redis shows committed unacknowledged claim
    assert h.read_task_status(task_id) == "working"
    claim_before = h.read_safe_claim(task_id)
    assert claim_before is not None
    assert claim_before["state"] == "claimed_unacknowledged"
    assert claim_before["fencing_epoch"] == 1
    assert claim_before["bound_agent_id"] == "worker-1"
    assert h.read_task_fence(task_id) == 1
    assert h.redis_llen("agent.hints.general") == 0
    assert h.redis_llen("agent.tasks.general") == 0

    delivery_expires_at = datetime.fromisoformat(str(claim_before["delivery_expires_at"]))
    remaining_to_lease = max(0.0, (delivery_expires_at - datetime.now(UTC)).total_seconds())
    window_seconds = max(OBSERVATION_WINDOW_SECONDS, remaining_to_lease + 2.0)

    # Observe across both delivery lease expiry AND >2 BLPOP cycles
    evidence = h.assert_bounded_non_progress(
        task_id=task_id,
        expected_status="working",
        expected_fence=1,
        agent_id="worker-1",
        capability="general",
        hint_queue="agent.hints.general",
        task_queue="agent.tasks.general",
        expect_claim_present=True,
        expected_claim_state="claimed_unacknowledged",
        observation_seconds=window_seconds,
    )

    # Confirm we crossed the delivery lease boundary and no production sweeper cleared it
    now_after = datetime.now(UTC)
    assert now_after > delivery_expires_at
    claim_after = h.read_safe_claim(task_id)
    assert claim_after is not None
    assert claim_after["state"] == "claimed_unacknowledged"
    assert h.read_task_status(task_id) == "working"
    print(
        f"\n[Scenario D Evidence] task_id={task_id} "
        f"delivery_expires_at={claim_before['delivery_expires_at']} "
        f"observed_after={now_after.isoformat()} {evidence}"
    )


# ---------------------------------------------------------------------------
# Scenario E1: restore_claimable -> pending
# ---------------------------------------------------------------------------


def test_scenario_e1_restore_claimable_to_pending_no_replacement_hint(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("worker")
    h.wait_for_runtime_ready("worker-1", "general")

    # Hold completion request AFTER real claim + acknowledge
    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path_suffix="/completion",
    )

    task_id = h.submit_task("Exercise restore_claimable to pending.", capability="general")
    held_comp = h.wait_for_proxy_event(
        action="held_before_forward",
        path=f"/api/tasks/{task_id}/completion",
        task_id=task_id,
    )

    assert h.read_task_status(task_id) == "working"
    claim = h.read_safe_claim(task_id)
    assert claim is not None
    assert claim["state"] == "acknowledged"
    assert claim["prior_claimable_status"] == "pending"
    assert claim["fencing_epoch"] == 1
    assert h.redis_llen("agent.hints.general") == 0

    h.kill_services("worker")
    h.proxy_resolve_held(str(held_comp["hold_id"]), "discard")
    h.wait_for_proxy_event(action="discarded", task_id=task_id)

    future_now = _future_iso_after(str(claim["execution_expires_at"]), seconds=120)
    eval_res = h.evaluate_expiry(task_id, now=future_now)
    assert eval_res["action"] == "recovery_required"
    assert eval_res["status"] == "recovery_required"
    assert h.read_task_status(task_id) == "recovery_required"
    assert h.read_safe_claim(task_id) is None
    assert h.read_task_fence(task_id) == 1
    expiry_rec = h.read_claim_expiry(task_id)
    assert expiry_rec is not None
    assert expiry_rec["prior_claimable_status"] == "pending"

    decision_id = f"rec-e1-{h.cluster.token}"
    resolve_res = h.resolve_expired_claim(
        task_id,
        recovery_decision_id=decision_id,
        expired_claim_id=str(claim["claim_id"]),
        expired_assignment_id=str(claim["assignment_id"]),
        expired_fencing_epoch=int(claim["fencing_epoch"]),
        disposition="restore_claimable",
    )
    assert resolve_res["record"]["restored_status"] == "pending"
    # Adjacent finding: RedisGateway.resolve_expired_claim returns (record, is_replay_bool)
    # which api.py currently exposes under the response key "restored_status".
    assert resolve_res["restored_status"] is False

    # Idempotent replay check supported by recovery contract
    replay_res = h.resolve_expired_claim(
        task_id,
        recovery_decision_id=decision_id,
        expired_claim_id=str(claim["claim_id"]),
        expired_assignment_id=str(claim["assignment_id"]),
        expired_fencing_epoch=int(claim["fencing_epoch"]),
        disposition="restore_claimable",
    )
    assert replay_res["record"]["restored_status"] == "pending"
    assert replay_res["record"]["recovery_decision_id"] == decision_id
    assert replay_res["restored_status"] is True

    # Verify restored state and absence of replacement hint
    assert h.read_task_status(task_id) == "pending"
    assert h.read_safe_claim(task_id) is None
    assert h.read_task_fence(task_id) == 1
    assert h.redis_llen("agent.hints.general") == 0
    assert h.redis_llen("agent.tasks.general") == 0

    h.up_services("worker")
    evidence = h.assert_bounded_non_progress(
        task_id=task_id,
        expected_status="pending",
        expected_fence=1,
        agent_id="worker-1",
        capability="general",
        hint_queue="agent.hints.general",
        task_queue="agent.tasks.general",
    )
    print(f"\n[Scenario E1 Evidence] task_id={task_id} {evidence}")


# ---------------------------------------------------------------------------
# Scenario E2: restore_claimable -> resumable
# ---------------------------------------------------------------------------


def test_scenario_e2_restore_claimable_to_resumable_no_replacement_hint(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("research-agent", "analysis-agent")
    h.wait_for_runtime_ready("research-agent-1", "research")
    h.wait_for_runtime_ready("analysis-agent-1", "analysis")

    # Hold resumed_continuation claim first so we capture parent_task_id deterministically
    # before arming completion hold on parent_task_id specifically.
    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="resumed_continuation",
        capability="research",
    )

    parent_task_id = h.submit_task(
        "Research and investigate recovery to resumable.",
        capability="research",
    )
    held_resumed_claim = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        task_id=parent_task_id,
        execution_kind="resumed_continuation",
        capability="research",
    )

    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path=f"/api/tasks/{parent_task_id}/completion",
        task_id=parent_task_id,
    )
    h.proxy_resolve_held(str(held_resumed_claim["hold_id"]), "forward")

    held_comp = h.wait_for_proxy_event(
        action="held_before_forward",
        path=f"/api/tasks/{parent_task_id}/completion",
        task_id=parent_task_id,
    )

    assert h.read_task_status(parent_task_id) == "working"
    claim = h.read_safe_claim(parent_task_id)
    assert claim is not None
    assert claim["state"] == "acknowledged"
    assert claim["execution_kind"] == "resumed_continuation"
    assert claim["prior_claimable_status"] == "resumable"
    assert claim["fencing_epoch"] == 2
    assert h.redis_llen("agent.hints.research") == 0

    h.kill_services("research-agent")
    h.proxy_resolve_held(str(held_comp["hold_id"]), "discard")
    h.wait_for_proxy_event(action="discarded", task_id=parent_task_id)

    future_now = _future_iso_after(str(claim["execution_expires_at"]), seconds=120)
    eval_res = h.evaluate_expiry(parent_task_id, now=future_now)
    assert eval_res["action"] == "recovery_required"
    assert eval_res["status"] == "recovery_required"
    assert h.read_task_status(parent_task_id) == "recovery_required"
    assert h.read_safe_claim(parent_task_id) is None
    assert h.read_task_fence(parent_task_id) == 2
    expiry_rec = h.read_claim_expiry(parent_task_id)
    assert expiry_rec is not None
    assert expiry_rec["prior_claimable_status"] == "resumable"

    decision_id = f"rec-e2-{h.cluster.token}"
    resolve_res = h.resolve_expired_claim(
        parent_task_id,
        recovery_decision_id=decision_id,
        expired_claim_id=str(claim["claim_id"]),
        expired_assignment_id=str(claim["assignment_id"]),
        expired_fencing_epoch=int(claim["fencing_epoch"]),
        disposition="restore_claimable",
    )
    assert resolve_res["record"]["restored_status"] == "resumable"
    assert resolve_res["restored_status"] is False

    assert h.read_task_status(parent_task_id) == "resumable"
    assert h.read_safe_claim(parent_task_id) is None
    assert h.read_task_fence(parent_task_id) == 2
    assert h.redis_get_str(f"task.continuation_latest:{parent_task_id}") == "1"
    assert h.redis_exists(f"task.continuation:{parent_task_id}:1")
    assert h.redis_llen("agent.hints.research") == 0
    assert h.redis_llen("agent.tasks.research") == 0

    h.up_services("research-agent")
    evidence = h.assert_bounded_non_progress(
        task_id=parent_task_id,
        expected_status="resumable",
        expected_fence=2,
        agent_id="research-agent-1",
        capability="research",
        hint_queue="agent.hints.research",
        task_queue="agent.tasks.research",
    )
    print(f"\n[Scenario E2 Evidence] parent={parent_task_id} {evidence}")


# ---------------------------------------------------------------------------
# Scenario F: Service + Redis AOF restart with durable claimable state
# ---------------------------------------------------------------------------


def test_scenario_f_service_and_aof_restart_preserves_undiscoverable_claimable_state(
    isolated_scenario: Issue276LiveHarness,
) -> None:
    h = isolated_scenario
    h.up_services("worker", "research-agent", "analysis-agent")
    h.wait_for_runtime_ready("worker-1", "general")
    h.wait_for_runtime_ready("research-agent-1", "research")
    h.wait_for_runtime_ready("analysis-agent-1", "analysis")

    # 1. Reach durable pending state with empty hint queue via legitimate lost-hint path
    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="initial",
        capability="general",
    )
    pending_task_id = h.submit_task(
        "Persist pending claimable task across restart.",
        capability="general",
    )
    held_pending = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        task_id=pending_task_id,
        execution_kind="initial",
    )
    assert h.redis_llen("agent.hints.general") == 0
    h.kill_services("worker")
    h.proxy_resolve_held(str(held_pending["hold_id"]), "discard")
    h.wait_for_proxy_event(action="discarded", task_id=pending_task_id)

    # 2. Reach durable resumable state with empty hint queue via legitimate resumed lost-hint path
    h.proxy_arm(
        mode="hold_before_forward",
        method="POST",
        path="/api/tasks/claim",
        execution_kind="resumed_continuation",
        capability="research",
    )
    resumable_task_id = h.submit_task(
        "Research and persist resumable claimable task across restart.",
        capability="research",
    )
    held_resumable = h.wait_for_proxy_event(
        action="held_before_forward",
        path="/api/tasks/claim",
        task_id=resumable_task_id,
        execution_kind="resumed_continuation",
    )
    assert h.redis_llen("agent.hints.research") == 0
    h.kill_services("research-agent")
    h.proxy_resolve_held(str(held_resumable["hold_id"]), "discard")
    h.wait_for_proxy_event(action="discarded", task_id=resumable_task_id)

    # Stop all application services and flush AOF before restarting Redis + application stack
    h.stop_services("orchestrator", "fault-proxy", "worker", "research-agent", "analysis-agent")
    h.compose("rm", "-f", "worker", "research-agent", "analysis-agent", check=False)

    waitaof = h.cluster.admin_cli("WAITAOF", "1", "0", "5000")
    assert waitaof.returncode == 0, waitaof.combined
    assert waitaof.stdout.split()[0] == "1", waitaof.combined

    # Restart Redis (AOF replay) and full application stack
    h.cluster.restart_redis()
    h.up_services("orchestrator", "fault-proxy", "worker", "research-agent", "analysis-agent")
    h.resolve_host_urls()
    h.wait_orchestrator_healthy()
    h.wait_proxy_healthy()
    h.proxy_reset(clear_events=True)

    # Confirm durable state survived Redis AOF restart and runtimes are registered/eligible/idle
    assert h.read_task_status(pending_task_id) == "pending"
    assert h.read_safe_claim(pending_task_id) is None
    assert h.read_task_fence(pending_task_id) is None

    assert h.read_task_status(resumable_task_id) == "resumable"
    assert h.read_safe_claim(resumable_task_id) is None
    assert h.read_task_fence(resumable_task_id) == 1
    assert h.redis_get_str(f"task.continuation_latest:{resumable_task_id}") == "1"
    assert h.redis_exists(f"task.continuation:{resumable_task_id}:1")

    assert h.redis_llen("agent.hints.general") == 0
    assert h.redis_llen("agent.hints.research") == 0
    assert h.redis_llen("agent.hints.analysis") == 0

    pending_evidence = h.assert_bounded_non_progress(
        task_id=pending_task_id,
        expected_status="pending",
        expected_fence=None,
        agent_id="worker-1",
        capability="general",
        hint_queue="agent.hints.general",
        task_queue="agent.tasks.general",
    )
    resumable_evidence = h.assert_bounded_non_progress(
        task_id=resumable_task_id,
        expected_status="resumable",
        expected_fence=1,
        agent_id="research-agent-1",
        capability="research",
        hint_queue="agent.hints.research",
        task_queue="agent.tasks.research",
    )
    print(
        f"\n[Scenario F Evidence] pending={pending_task_id} {pending_evidence} "
        f"resumable={resumable_task_id} {resumable_evidence}"
    )
