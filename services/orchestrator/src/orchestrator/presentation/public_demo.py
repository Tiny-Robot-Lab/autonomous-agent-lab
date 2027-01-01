"""Anonymous public demonstration mode (ADR 0018): private reads.

One browser grant covers the tasks that browser created. Grants live only in
this process, so a restart ends all earlier access and more than one
Orchestrator process would need shared state.
"""

import hashlib
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException, Request, Response
from fastapi.responses import PlainTextResponse
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

COOKIE_NAME = "__Host-tal_demo"
TASK_NOT_FOUND = "Task not found"

_AGENT_PROVIDER_KEYS = ("research_executor", "inference_provider", "analysis_engine")
_AGENT_STATES = frozenset({"idle", "working", "error", "unknown"})


@dataclass(frozen=True)
class _Grant:
    token_digest: bytes
    token_issued_at: float
    expires_at: float


def _digest(token: str) -> bytes:
    return hashlib.sha256(token.encode()).digest()


class GrantStore:
    """Task ID to the digest, issue time and expiry of the token that may read it."""

    def __init__(
        self, lifetime_seconds: int, clock: Callable[[], float] = time.monotonic
    ) -> None:
        self._lifetime = lifetime_seconds
        self._clock = clock
        self._entries: dict[str, _Grant] = {}

    def admit(self, task_id: str, presented_token: str | None) -> str:
        """Record a new task and return the token that reads it.

        The presented token is reused only while it is younger than one lifetime,
        so later submissions never extend it. Unknown values are not adopted.
        """
        now = self._clock()
        self._entries = {k: v for k, v in self._entries.items() if v.expires_at > now}
        token, issued_at = presented_token, None
        if token:
            digest = _digest(token)
            issued_at = next(
                (
                    grant.token_issued_at
                    for grant in self._entries.values()
                    if secrets.compare_digest(grant.token_digest, digest)
                ),
                None,
            )
        if issued_at is None or now - issued_at >= self._lifetime:
            token, issued_at = secrets.token_urlsafe(32), now
        self._entries[task_id] = _Grant(_digest(token), issued_at, now + self._lifetime)
        return token

    def allows(self, task_id: str, token: str | None) -> bool:
        grant = self._entries.get(task_id)
        if grant is None or not token or grant.expires_at <= self._clock():
            return False
        return secrets.compare_digest(grant.token_digest, _digest(token))


def grant_task(request: Request, response: Response, task_id: str) -> None:
    """Bind a new task to the caller's browser and set its cookie on ``response``."""
    token = request.app.state.public_demo_grants.admit(
        task_id, request.cookies.get(COOKIE_NAME)
    )
    response.set_cookie(
        COOKIE_NAME, token, path="/", secure=True, httponly=True, samesite="strict"
    )


async def require_task_grant(request: Request) -> None:
    """Refuse a task read, before any storage access, unless the grant covers it.

    The path value is compared exactly as received, before any trimming.
    """
    allowed = request.app.state.public_demo_grants.allows(
        request.path_params["task_id"], request.cookies.get(COOKIE_NAME)
    )
    if not allowed:
        raise HTTPException(status_code=404, detail=TASK_NOT_FOUND)


def visible_events(
    events: list[dict[str, str]], grants: GrantStore, token: str | None
) -> list[dict[str, str]]:
    """Keep only events of tasks the caller may read; an event with no task is dropped."""
    return [event for event in events if grants.allows(event.get("task_id", ""), token)]


def public_agents(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Build each public agent entry from the allowlist.

    Status records are updated in place and can hold another visitor's values,
    so nothing is copied that is not named here.
    """
    entries = []
    for record in records:
        agent_id = record.get("agent_id")
        if not isinstance(agent_id, str) or not agent_id:
            continue
        agent_type = record.get("agent_type")
        capabilities = record.get("capabilities")
        providers = record.get("providers")
        state = record.get("state")
        state = "working" if state == "fallback" else state
        entries.append(
            {
                "agent_id": agent_id,
                "agent_type": agent_type if isinstance(agent_type, str) else "unknown",
                "capabilities": [c for c in capabilities if isinstance(c, str)]
                if isinstance(capabilities, list)
                else [],
                "providers": {
                    key: providers[key]
                    for key in _AGENT_PROVIDER_KEYS
                    if isinstance(providers.get(key), str)
                }
                if isinstance(providers, dict)
                else {},
                "state": state if state in _AGENT_STATES else "unknown",
            }
        )
    return entries


def route_path(scope: Scope) -> str:
    """The path the router matches: ``root_path`` removed only as whole segments.

    Every middleware that selects requests by path must agree with the router.
    """
    path: str = scope["path"]
    root_path: str = scope.get("root_path", "")
    if root_path and (path == root_path or path.startswith(f"{root_path}/")):
        return path[len(root_path) :]
    return path


class NoStoreMiddleware:
    """Mark every ``/api/`` response, including refusals and errors, ``no-store``."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not route_path(scope).startswith("/api/"):
            await self.app(scope, receive, send)
            return

        started = False

        async def send_no_store(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                MutableHeaders(scope=message)["cache-control"] = "no-store"
            await send(message)

        try:
            await self.app(scope, receive, send_no_store)
        except Exception:
            # The default 500 is produced outside this middleware, so answer here
            # and let the error still reach the server's logging.
            if not started:
                response = PlainTextResponse("Internal Server Error", status_code=500)
                await response(scope, receive, send_no_store)
            raise
