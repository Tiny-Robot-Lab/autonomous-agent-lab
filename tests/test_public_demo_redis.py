"""ADR 0018 against real Redis, with the production Orchestrator ACL."""

import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from agent_contracts import AgentCapabilityMetadata, AgentEvent
from orchestrator.config import Settings
from orchestrator.presentation.api import create_app
from orchestrator.presentation.public_admission import TokenBucket
from orchestrator.presentation.public_demo import COOKIE_NAME, GrantStore
from worker.infrastructure.redis_bus import RedisBus

from scripts.redis_test_support import make_test_bus, make_test_gateway

pytestmark = [pytest.mark.anyio, pytest.mark.redis]

READS = ("result", "routing", "telemetry", "children", "collaboration")
AGENT = "worker-1"
PUBLIC_AGENT_KEYS = {"agent_id", "agent_type", "capabilities", "providers", "state"}


class Stack:
    """One Redis, the real application and helpers to act as a worker."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.gateways = []
        self.bus = make_test_bus(RedisBus, url, "worker-1")

    def app(self, *, demo: bool = True, admit: bool = True):
        gateway = make_test_gateway(self.url)
        self.gateways.append(gateway)
        # Synthetic limits. ``admit`` holds admission open for tests about reads.
        settings = (
            Settings(
                public_demo_mode=True,
                public_demo_grant_lifetime_seconds=3600,
                public_demo_refill_seconds=999,
                public_demo_burst=2,
            )
            if demo
            else Settings()
        )
        app = create_app(settings=settings, gateway=gateway)
        if demo and admit:
            now = [0.0]
            app.state.public_demo_bucket = TokenBucket(1, 100, clock=lambda: now[0])
            now[0] = 100.0
        return app

    async def register_worker(self) -> None:
        await self.bus.register(
            AgentCapabilityMetadata(
                agent_id=AGENT,
                agent_type="worker",
                capabilities=["general"],
                providers={"inference_provider": "stub"},
                dispatch_target="agent.tasks.general",
            )
        )
        await self.bus.publish(AgentEvent.create(AGENT, "idle", "Waiting for work"))

    async def age_heartbeat(self, seconds: int) -> None:
        """Backdate the stored status, as if the agent had stopped reporting."""
        admin = make_test_gateway(self.url)
        try:
            client = admin._client
            old = (datetime.now(UTC) - timedelta(seconds=seconds)).isoformat()
            [key] = [k for k in await client.keys("*") if k.endswith(AGENT)
                     and await client.type(k) == "hash"]
            record = await client.hgetall(key)
            await client.hset(
                key,
                mapping={f: old for f in ("updated_at", "occurred_at") if f in record},
            )
        finally:
            await admin.aclose()

    async def snapshot(self) -> dict[str, object]:
        admin = make_test_gateway(self.url)
        try:
            client = admin._client
            state = {}
            for key in sorted(await client.keys("*")):
                kind = await client.type(key)
                read = {
                    "string": lambda k: client.get(k),
                    "hash": lambda k: client.hgetall(k),
                    "list": lambda k: client.lrange(k, 0, -1),
                    "set": lambda k: client.smembers(k),
                    "zset": lambda k: client.zrange(k, 0, -1, withscores=True),
                    "stream": lambda k: client.xrange(k),
                }[kind]
                state[key] = await read(key)
            return state
        finally:
            await admin.aclose()

    async def close(self) -> None:
        await self.bus.client.aclose()
        for gateway in self.gateways:
            await gateway.aclose()


@pytest.fixture
async def stack(clean_gateway, redis_url):
    value = Stack(redis_url)
    try:
        yield value
    finally:
        await value.close()


def _client(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://demo.test")


async def _submit(client: httpx.AsyncClient, prompt: str = "hello there") -> str:
    response = await client.post("/api/tasks", json={"prompt": prompt})
    assert response.status_code == 202, response.text
    return response.json()["task_id"]


async def test_only_the_submitting_browser_reads_its_tasks(stack) -> None:
    await stack.register_worker()
    app = stack.app()
    async with _client(app) as mine, _client(app) as other, _client(app) as anonymous:
        first = await _submit(mine)
        second = await _submit(mine)
        theirs = await _submit(other)
        for task_id in (first, second):
            for name in ("result", "routing", "children", "collaboration"):
                response = await mine.get(f"/api/tasks/{task_id}/{name}")
                assert response.status_code == 200, (name, response.text)
                assert response.headers["cache-control"] == "no-store"
        before = await stack.snapshot()
        for client, task_id in [(other, first), (anonymous, first), (mine, theirs)]:
            for name in READS:
                response = await client.get(f"/api/tasks/{task_id}/{name}")
                assert response.status_code == 404
                assert response.json() == {"detail": "Task not found"}
        assert await stack.snapshot() == before


async def test_owner_reads_empty_telemetry_before_any_inference(stack) -> None:
    """A recorded task with no inference attempt is a 200 with an empty history.

    This is the expected owner-visible response, not a refusal or an error: the
    record says ``no_inference_recorded``. A caller without a grant gets the
    ordinary 404 and learns nothing about the history.
    """
    await stack.register_worker()
    app = stack.app()
    async with _client(app) as mine, _client(app) as other:
        task_id = await _submit(mine)
        response = await mine.get(f"/api/tasks/{task_id}/telemetry")
        assert response.status_code == 200
        assert response.headers["cache-control"] == "no-store"
        assert response.json() == {
            "task_id": task_id,
            "history_status": "no_inference_recorded",
            "final_status": None,
            "inference_telemetry": None,
            "attempts": [],
            "fallback_transitions": [],
            "turns": [],
        }
        refused = await other.get(f"/api/tasks/{task_id}/telemetry")
        assert refused.status_code == 404
        assert refused.json() == {"detail": "Task not found"}


async def test_tasks_from_before_the_mode_or_a_restart_are_unreadable(stack) -> None:
    await stack.register_worker()
    async with _client(stack.app(demo=False)) as client:
        historical = await _submit(client)
        assert (await client.get(f"/api/tasks/{historical}/result")).status_code == 200
    running = stack.app()
    async with _client(running) as client:
        recent = await _submit(client)
        assert (await client.get(f"/api/tasks/{historical}/result")).status_code == 404
        cookie = client.cookies[COOKIE_NAME]
    async with _client(stack.app()) as restarted:
        restarted.cookies.set(COOKIE_NAME, cookie, domain="demo.test", path="/")
        for task_id in (historical, recent):
            assert (await restarted.get(f"/api/tasks/{task_id}/result")).status_code == 404


async def test_expired_grants_lose_reads_and_events(stack) -> None:
    await stack.register_worker()
    app = stack.app()
    now = [0.0]
    app.state.public_demo_grants = GrantStore(100, clock=lambda: now[0])
    async with _client(app) as client:
        task_id = await _submit(client)
        await stack.bus.publish(AgentEvent.create(AGENT, "working", "on it", task_id))
        assert (await client.get("/api/events")).json() != []
        now[0] = 100.0
        assert (await client.get(f"/api/tasks/{task_id}/result")).status_code == 404
        assert (await client.get("/api/events")).json() == []


async def test_a_first_time_visitor_can_read_why_a_task_was_rejected(stack) -> None:
    app = stack.app()
    async with _client(app) as client:
        response = await client.post("/api/tasks", json={"prompt": "hello there"})
        assert response.status_code == 503
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["set-cookie"].startswith(f"{COOKIE_NAME}=")
        task_id = response.json()["detail"]["task_id"]
        routing = await client.get(f"/api/tasks/{task_id}/routing")
        assert routing.status_code == 200
        assert routing.json()["task_id"] == task_id


async def test_event_feed_shows_only_the_callers_tasks(stack) -> None:
    await stack.register_worker()
    app = stack.app()
    async with _client(app) as mine, _client(app) as other, _client(app) as anonymous:
        own = await _submit(mine)
        theirs = await _submit(other, "their private words")
        for task_id in (own, theirs):
            await stack.bus.publish(AgentEvent.create(AGENT, "working", "on it", task_id))
        await stack.bus.publish(AgentEvent.create(AGENT, "idle", "Waiting for work"))
        response = await mine.get("/api/events", params={"limit": 100})
        assert response.headers["cache-control"] == "no-store"
        assert {event["task_id"] for event in response.json()} == {own}
        assert theirs not in response.text and "their private words" not in response.text
        assert (await anonymous.get("/api/events", params={"limit": 100})).json() == []


async def test_stale_agent_record_shows_only_allowlisted_values(stack) -> None:
    await stack.register_worker()
    app = stack.app()
    async with _client(app) as mine, _client(app) as other, _client(app) as anonymous:
        task_id = await _submit(mine)
        await stack.bus.publish(
            AgentEvent.create(
                AGENT,
                "fallback",
                "private fallback detail",
                task_id,
                fallback_transition={
                    "failed_provider": "private-a",
                    "target_provider": "private-b",
                    "reason": "private reason",
                    "attempt_index": 1,
                },
            )
        )
        for client in (mine, other, anonymous):
            [entry] = (await client.get("/api/agents")).json()
            assert entry["state"] == "working"
        await stack.bus.publish(AgentEvent.create(AGENT, "idle", "Waiting for work"))
        for client in (mine, other, anonymous):
            response = await client.get("/api/agents")
            assert response.headers["cache-control"] == "no-store"
            [entry] = response.json()
            assert set(entry) == PUBLIC_AGENT_KEYS
            assert entry["providers"] == {"inference_provider": "stub"}
            assert task_id not in response.text
            assert "private" not in response.text and "failed_provider" not in response.text


# Admission (Increment 2)


def _fill(app, tokens: int = 1) -> None:
    """Replace the bucket with one holding exactly ``tokens`` that never refills."""
    now = [0.0]
    app.state.public_demo_bucket = TokenBucket(1, tokens, clock=lambda: now[0])
    now[0] = float(tokens)


async def test_a_denial_changes_nothing_in_redis(stack) -> None:
    await stack.register_worker()
    app = stack.app(admit=False)
    async with _client(app) as client:
        before = await stack.snapshot()
        response = await client.post("/api/tasks", json={"prompt": "hello there"})
        assert response.status_code == 429
        assert response.headers["cache-control"] == "no-store"
        assert "set-cookie" not in response.headers
        assert await stack.snapshot() == before


async def test_a_restarted_process_admits_nothing_before_the_first_refill(stack) -> None:
    await stack.register_worker()
    running = stack.app()
    async with _client(running) as client:
        await _submit(client)
    before = await stack.snapshot()
    async with _client(stack.app(admit=False)) as client:
        response = await client.post("/api/tasks", json={"prompt": "hello there"})
        assert response.status_code == 429
    assert await stack.snapshot() == before


async def test_concurrent_submissions_create_no_more_tasks_than_tokens(stack) -> None:
    await stack.register_worker()
    app = stack.app(admit=False)
    _fill(app, 2)
    async with _client(app) as client:
        responses = await asyncio.gather(
            *(client.post("/api/tasks", json={"prompt": "hello there"}) for _ in range(12))
        )
    accepted = [r.json()["task_id"] for r in responses if r.status_code == 202]
    assert len(accepted) == 2
    assert [r.status_code for r in responses].count(429) == 10
    recorded = {
        key.removeprefix("task.status:")
        for key in await stack.snapshot()
        if key.startswith("task.status:")
    }
    assert recorded == set(accepted)


@pytest.mark.parametrize("condition", ["busy", "stale"])
async def test_an_ineligible_agent_rejects_and_still_spends_the_token(stack, condition) -> None:
    await stack.register_worker()
    if condition == "busy":
        await stack.bus.publish(AgentEvent.create(AGENT, "working", "busy"))
    else:
        await stack.age_heartbeat(31)
    app = stack.app(admit=False)
    _fill(app)
    async with _client(app) as client:
        rejected = await client.post("/api/tasks", json={"prompt": "hello there"})
        assert rejected.status_code == 503
        assert rejected.json()["detail"]["task_id"]
        await stack.register_worker()
        again = await client.post("/api/tasks", json={"prompt": "hello there"})
        assert again.status_code == 429
