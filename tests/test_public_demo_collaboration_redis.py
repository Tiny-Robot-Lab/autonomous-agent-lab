"""ADR 0018: a delegation wave in demonstration mode, on real Redis.

The real application, the production Orchestrator and agent Redis identities and
the production agent loops. Research uses the stub executor and stub inference,
so no provider is contacted.
"""

import asyncio
from typing import Any
from unittest.mock import patch

import httpx
import pytest
from agent_contracts import AgentCapabilityMetadata, AgentEvent
from agent_infrastructure import OrchestratorClient
from analysis_agent.infrastructure.redis_bus import RedisBus as AnalysisBus
from analysis_agent.main import run_analysis_agent
from research_agent.infrastructure.redis_bus import RedisBus as ResearchBus
from research_agent.main import run_research_agent

from scripts.redis_test_support import make_test_bus
from tests.test_e2e_delegation_orchestration import (
    ANALYSIS_1_TOKEN,
    RESEARCH_1_TOKEN,
    RESEARCH_2_TOKEN,
)
from tests.test_public_demo_redis import CLAIMS, PUBLIC_AGENT_KEYS, READS, Stack, _client, stack

__all__ = ["stack"]  # the fixture is shared with test_public_demo_redis

pytestmark = [pytest.mark.anyio, pytest.mark.redis]

PROMPT = "Research the history of the Raft consensus algorithm and cite sources."


async def _register(stack: Stack, bus_type: type, agent_id: str, capability: str) -> None:
    """Report an idle agent, so the submission finds an eligible one."""
    bus = make_test_bus(bus_type, stack.url, agent_id)
    try:
        await bus.register(
            AgentCapabilityMetadata(
                agent_id=agent_id,
                agent_type=f"{capability}-agent",
                capabilities=[capability],
                providers={},
                dispatch_target=f"agent.tasks.{capability}",
            )
        )
        await bus.publish(AgentEvent.create(agent_id, "idle", "Waiting for work"))
    finally:
        await bus.aclose()


async def _run(
    stack: Stack,
    app,
    monkeypatch: pytest.MonkeyPatch,
    loop,
    bus_type: type,
    module: str,
    agent_id: str,
    token: str,
    capability: str,
    *,
    signals: int,
) -> None:
    """Run a production agent loop on its own Redis identity, over the real application."""
    monkeypatch.setenv("AGENT_ID", agent_id)
    monkeypatch.setenv("RUNTIME_TOKEN", token)
    monkeypatch.setenv("TASK_QUEUE", f"agent.tasks.{capability}")
    monkeypatch.setenv("HINT_QUEUE", f"agent.hints.{capability}")
    bus = make_test_bus(
        bus_type,
        stack.url,
        agent_id,
        queue_name=f"agent.tasks.{capability}",
        hint_queue=f"agent.hints.{capability}",
    )
    transport = httpx.ASGITransport(app=app)
    with (
        patch(f"{module}.RedisBus", return_value=bus),
        patch(
            f"{module}.OrchestratorClient",
            side_effect=lambda url, value, **kwargs: OrchestratorClient(
                url, value, transport=transport, **kwargs
            ),
        ),
    ):
        # A missing hint would otherwise leave the loop waiting for ever.
        await asyncio.wait_for(loop(max_signals=signals), timeout=30)


def _assert_absent(response: httpx.Response, values: list[str]) -> None:
    for value in values:
        assert value not in response.text


async def _assert_refused(
    stack: Stack, clients: tuple[httpx.AsyncClient, ...], task_ids: list[str]
) -> None:
    """Every read is answered like an unknown task and leaves Redis as it was."""
    before = await stack.snapshot()
    for task_id in task_ids:
        # Otherwise the refusals and the unchanged state would prove nothing.
        assert f"task.status:{task_id}" in before
    for client in clients:
        for task_id in task_ids:
            for name in READS:
                response = await client.get(f"/api/tasks/{task_id}/{name}")
                assert response.status_code == 404, (task_id, name)
                assert response.json() == {"detail": "Task not found"}, (task_id, name)
                assert response.headers["cache-control"] == "no-store", (task_id, name)
    assert await stack.snapshot() == before


async def test_only_the_submitter_sees_a_delegation_wave(stack, monkeypatch) -> None:
    monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
    monkeypatch.setenv("RESEARCH_EXECUTOR", "stub")
    monkeypatch.setenv("INFERENCE_PROVIDER", "stub")
    await _register(stack, ResearchBus, "research-agent-1", "research")
    await _register(stack, AnalysisBus, "analysis-agent-1", "analysis")
    app = stack.app(**CLAIMS)

    research: dict[str, Any] = {
        "loop": run_research_agent,
        "bus_type": ResearchBus,
        "module": "research_agent.main",
        "capability": "research",
        "signals": 1,
    }
    async with _client(app) as mine, _client(app) as other, _client(app) as anonymous:
        submitted = await mine.post("/api/tasks", json={"prompt": PROMPT})
        assert submitted.status_code == 202, submitted.text
        parent = submitted.json()["task_id"]

        monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis_wave")
        await _run(
            stack, app, monkeypatch,
            agent_id="research-agent-1", token=RESEARCH_1_TOKEN, **research,
        )

        # While the parent waits, its reads are the submitter's only, and the
        # pending children are nobody's.
        waiting = (await mine.get(f"/api/tasks/{parent}/collaboration")).json()
        assert waiting["parent_status"] == "waiting_for_children"
        pending = [child["task_id"] for child in waiting["children"]]
        assert len(pending) == 3
        await _assert_refused(stack, (other, anonymous), [parent])
        await _assert_refused(stack, (mine, other, anonymous), pending)

        await _run(
            stack, app, monkeypatch, run_analysis_agent, AnalysisBus, "analysis_agent.main",
            "analysis-agent-1", ANALYSIS_1_TOKEN, "analysis", signals=3,
        )
        await _run(
            stack, app, monkeypatch,
            agent_id="research-agent-2", token=RESEARCH_2_TOKEN, **research,
        )

        result = await mine.get(f"/api/tasks/{parent}/result")
        assert result.status_code == 200
        assert result.json()["status"] == "completed"
        collaboration = (await mine.get(f"/api/tasks/{parent}/collaboration")).json()
        children = [child["task_id"] for child in collaboration["children"]]
        assert sorted(children) == sorted(pending)
        assert len(collaboration["contributions"]) == 3

        # The completed parent is still readable, and still only by its submitter.
        for name in READS:
            assert (await mine.get(f"/api/tasks/{parent}/{name}")).status_code == 200, name
        await _assert_refused(stack, (other, anonymous), [parent])
        await _assert_refused(stack, (mine, other, anonymous), children)

        events = await mine.get("/api/events", params={"limit": 100})
        assert {event["task_id"] for event in events.json()} == {parent}
        _assert_absent(events, children)
        for client in (other, anonymous):
            assert (await client.get("/api/events", params={"limit": 100})).json() == []

        for client in (mine, other, anonymous):
            agents = await client.get("/api/agents")
            entries = agents.json()
            assert {"research-agent-1", "analysis-agent-1"} <= {
                entry["agent_id"] for entry in entries
            }
            assert all(set(entry) == PUBLIC_AGENT_KEYS for entry in entries)
            _assert_absent(agents, [parent, *children])
