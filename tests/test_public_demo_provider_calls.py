"""ADR 0018: provider calls per admitted task match the ADR's table.

The production agent loops run against the real application in demonstration
mode. Providers are counting fakes, so nothing is called outside the process.
The in-memory store is enough because the claim is about how often the agents
call providers; it is not evidence about Redis.

Health probes are not counted: they generate nothing. Recovery re-execution and
retries inside provider libraries are outside the ADR's table.
"""

import ast
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import analysis_agent
import httpx
import pytest
from agent_contracts import (
    FallbackEligibleInferenceError,
    TaskRequested,
    ToolDefinition,
)
from agent_infrastructure import OrchestratorClient
from agent_infrastructure.mcp import McpClient, McpTool
from analysis_agent import main as analysis_main
from orchestrator.config import Settings
from orchestrator.presentation.api import create_app
from orchestrator.presentation.public_admission import TokenBucket
from research_agent.infrastructure.cloudflare_inference import (
    CloudflareInferenceProvider as ResearchCloudflare,
)
from research_agent.infrastructure.gemini_inference import (
    GeminiInferenceProvider as ResearchGemini,
)
from research_agent.infrastructure.mcp_tavily_executor import McpTavilyResearchExecutor
from research_agent.infrastructure.stub_executor import StubResearchExecutor
from research_agent.infrastructure.tavily_executor import TavilyResearchExecutor
from research_agent.main import run_research_agent
from worker.infrastructure.cloudflare_inference import (
    CloudflareInferenceProvider as WorkerCloudflare,
)
from worker.infrastructure.gemini_inference import GeminiInferenceProvider as WorkerGemini
from worker.main import run_worker

from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)
from tests.test_e2e_delegation_orchestration import (
    ANALYSIS_1_TOKEN,
    PEPPER,
    PRINCIPALS_CONFIG,
    PROOF_PEPPER,
    RESEARCH_1_TOKEN,
    RESEARCH_2_TOKEN,
    WORKER_1_TOKEN,
    MockEventBus,
)
from tests.test_provider_fallback_traversal import (
    MockRuntimeResearchProvider,
    MockRuntimeWorkerProvider,
)

pytestmark = pytest.mark.anyio

NAMES = ("cloudflare", "gemini")
GENERAL_PROMPT = "hello there"
RESEARCH_PROMPT = "Research the history of the Raft consensus algorithm and cite sources."

# How the configured providers behave, and the generation attempts expected from each.
OUTCOMES = {
    "one_succeeds": ((None,), (1,)),
    "two_first_succeeds": ((None, None), (1, 0)),
    "first_fails": (("rate_limited", None), (1, 1)),
    "first_times_out": (("timeout", None), (1, 1)),
    "one_fails": (("rate_limited",), (1,)),
    "all_fail": (("rate_limited", "timeout"), (1, 1)),
}


class CountingExecutor(StubResearchExecutor):
    def __init__(self) -> None:
        super().__init__()
        self.searches = 0

    async def execute(self, task: TaskRequested):
        self.searches += 1
        return await super().execute(task)


def _failure(reason: str | None) -> Exception | None:
    if reason is None:
        return None
    return FallbackEligibleInferenceError(f"synthetic {reason}", reason=reason)


def _providers(outcome: str, kind: type, behavior: str) -> dict[str, Any]:
    failures, _ = OUTCOMES[outcome]
    return {
        name: kind(name, **({behavior: _failure(reason)} if reason else {}))
        for name, reason in zip(NAMES, failures, strict=False)
    }


class Stack:
    """The real application in demonstration mode, plus production agent loops."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.monkeypatch = monkeypatch
        self.store = InMemoryAuthoritativeTaskStore()
        app = create_app(
            settings=Settings(
                redis_url="redis://fake:6379/15",
                app_env="test",
                task_delivery_mode="authenticated_claim",
                runtime_credential_pepper=PEPPER,
                assignment_proof_pepper=PROOF_PEPPER,
                runtime_principals=PRINCIPALS_CONFIG,
                public_demo_mode=True,
                public_demo_grant_lifetime_seconds=3600,
                public_demo_refill_seconds=1,
                public_demo_burst=1,
            ),
            task_store=self.store,
            dispatcher=MockAtomicDispatcher(self.store),
            result_reader=self.store,
        )
        now = [0.0]
        app.state.public_demo_bucket = TokenBucket(1, 1, clock=lambda: now[0])
        now[0] = 1.0
        self.transport = httpx.ASGITransport(app=app)
        monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
        for variable in ("REDIS_URL", "REDIS_USERNAME", "REDIS_PASSWORD_FILE"):
            monkeypatch.delenv(variable, raising=False)

    async def submit(self, prompt: str, capability: str) -> str:
        async with httpx.AsyncClient(
            transport=self.transport, base_url="https://demo.test"
        ) as client:
            response = await client.post("/api/tasks", json={"prompt": prompt})
        assert response.status_code == 202, response.text
        [hint] = self.store.hints
        assert hint.capability == capability
        return response.json()["task_id"]

    async def run(
        self,
        module: str,
        loop,
        agent_id: str,
        token: str,
        signals: list[Any],
        *,
        factories: dict[str, Any] | None = None,
    ) -> None:
        self.monkeypatch.setenv("AGENT_ID", agent_id)
        self.monkeypatch.setenv("RUNTIME_TOKEN", token)
        patches = {
            "RedisBus": {"return_value": MockEventBus(list(signals))},
            "OrchestratorClient": {
                "side_effect": lambda url, value, **kwargs: OrchestratorClient(
                    url, value, transport=self.transport, **kwargs
                )
            },
            **(factories or {}),
        }
        active = [patch(f"{module}.{name}", **spec) for name, spec in patches.items()]
        for item in active:
            item.start()
        try:
            await loop(max_signals=len(signals))
        finally:
            for item in reversed(active):
                item.stop()

    async def research(
        self, agent_id: str, token: str, hint: Any, providers: dict, executor: CountingExecutor
    ) -> None:
        self.monkeypatch.setenv("INFERENCE_PROVIDER", ",".join(providers))
        await self.run(
            "research_agent.main",
            run_research_agent,
            agent_id,
            token,
            [hint],
            factories={
                "create_research_executor": {"return_value": executor},
                "create_inference_provider": {"side_effect": providers.__getitem__},
            },
        )

    async def analysis(self, hints: list[Any]) -> None:
        await self.run(
            "analysis_agent.main",
            analysis_main.run_analysis_agent,
            "analysis-agent-1",
            ANALYSIS_1_TOKEN,
            hints,
        )


def _calls(providers: dict[str, Any], record: str) -> tuple[int, ...]:
    return tuple(len(getattr(provider, record)) for provider in providers.values())


@pytest.mark.parametrize("outcome", sorted(OUTCOMES))
async def test_a_general_task_tries_each_provider_at_most_once(monkeypatch, outcome) -> None:
    stack = Stack(monkeypatch)
    providers = _providers(outcome, MockRuntimeWorkerProvider, "generate_behavior")
    task_id = await stack.submit(GENERAL_PROMPT, "general")
    monkeypatch.setenv("INFERENCE_PROVIDER", ",".join(providers))
    await stack.run(
        "worker.main",
        run_worker,
        "worker-1",
        WORKER_1_TOKEN,
        list(stack.store.hints),
        factories={"create_inference_provider": {"side_effect": providers.__getitem__}},
    )

    assert _calls(providers, "received_prompts") == OUTCOMES[outcome][1]
    failed = outcome in ("one_fails", "all_fail")
    assert stack.store.statuses[task_id] == ("failed" if failed else "completed")


@pytest.mark.parametrize("outcome", sorted(OUTCOMES))
async def test_local_research_searches_once_and_synthesizes(monkeypatch, outcome) -> None:
    stack = Stack(monkeypatch)
    providers = _providers(outcome, MockRuntimeResearchProvider, "synthesize_behavior")
    executor = CountingExecutor()
    task_id = await stack.submit(RESEARCH_PROMPT, "research")
    monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "complete_locally")
    await stack.research(
        "research-agent-1", RESEARCH_1_TOKEN, stack.store.hints[0], providers, executor
    )

    assert executor.searches == 1
    assert _calls(providers, "received_calls") == OUTCOMES[outcome][1]
    failed = outcome in ("one_fails", "all_fail")
    assert stack.store.statuses[task_id] == ("failed" if failed else "completed")


@pytest.mark.parametrize("outcome", sorted(OUTCOMES))
async def test_one_delegated_child_generates_only_on_resumption(monkeypatch, outcome) -> None:
    stack = Stack(monkeypatch)
    providers = _providers(outcome, MockRuntimeResearchProvider, "synthesize_behavior")
    executor = CountingExecutor()
    task_id = await stack.submit(RESEARCH_PROMPT, "research")
    monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis")

    await stack.research(
        "research-agent-1", RESEARCH_1_TOKEN, stack.store.hints[0], providers, executor
    )
    assert stack.store.statuses[task_id] == "waiting_for_children"
    assert executor.searches == 1
    assert _calls(providers, "received_calls") == (0,) * len(providers)

    children = [hint for hint in stack.store.hints if hint.capability == "analysis"]
    assert len(children) == 1
    await stack.analysis(children)
    [resumed] = [
        hint for hint in stack.store.hints if hint.execution_kind == "resumed_continuation"
    ]
    await stack.research("research-agent-2", RESEARCH_2_TOKEN, resumed, providers, executor)

    assert executor.searches == 1
    assert _calls(providers, "received_calls") == OUTCOMES[outcome][1]
    failed = outcome in ("one_fails", "all_fail")
    assert stack.store.statuses[task_id] == ("failed" if failed else "completed")


@pytest.mark.parametrize("outcome", ["one_succeeds", "two_first_succeeds"])
async def test_a_delegation_wave_searches_once_and_never_generates(monkeypatch, outcome) -> None:
    stack = Stack(monkeypatch)
    providers = _providers(outcome, MockRuntimeResearchProvider, "synthesize_behavior")
    executor = CountingExecutor()
    task_id = await stack.submit(RESEARCH_PROMPT, "research")
    monkeypatch.setenv("RESEARCH_DELEGATION_MODE", "delegate_analysis_wave")

    await stack.research(
        "research-agent-1", RESEARCH_1_TOKEN, stack.store.hints[0], providers, executor
    )
    children = [hint for hint in stack.store.hints if hint.capability == "analysis"]
    assert len(children) == 3
    await stack.analysis(children)
    [resumed] = [
        hint for hint in stack.store.hints if hint.execution_kind == "resumed_continuation"
    ]
    await stack.research("research-agent-2", RESEARCH_2_TOKEN, resumed, providers, executor)

    assert stack.store.statuses[task_id] == "completed"
    assert executor.searches == 1
    assert _calls(providers, "received_calls") == (0,) * len(providers)


# Everything the analysis agent may import from outside its own package. A new
# entry needs a look at whether it can reach a search or inference provider.
ANALYSIS_IMPORTS = {
    "__future__",
    "asyncio",
    "collections",
    "collections.abc",
    "dataclasses",
    "json",
    "logging",
    "os",
    "re",
    "redis.asyncio",
    "sys",
    "typing",
    "unittest.mock",
    "uuid",
    "agent_contracts",
}
# This package also holds provider clients, so only these names are allowed.
ANALYSIS_INFRASTRUCTURE_NAMES = {"CompletionSubmissionError", "OrchestratorClient"}


def test_the_analysis_agent_package_imports_no_provider() -> None:
    package = Path(analysis_agent.__file__).parent
    modules = sorted(package.rglob("*.py"))
    assert package / "main.py" in modules
    unexpected: list[str] = []
    shared: set[str] = set()

    for module in modules:
        for node in ast.walk(ast.parse(module.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Name) and node.id == "__import__":
                unexpected.append(f"{module.name}: __import__")
            if isinstance(node, ast.Import):
                imported = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                imported = [str(node.module)]
            else:
                continue
            for name in imported:
                if name == "agent_infrastructure" and isinstance(node, ast.ImportFrom):
                    shared.update(alias.name for alias in node.names)
                elif name not in ANALYSIS_IMPORTS and name.split(".")[0] != "analysis_agent":
                    unexpected.append(f"{module.name}: {name}")

    assert unexpected == []
    assert shared == ANALYSIS_INFRASTRUCTURE_NAMES


# No retry inside an adapter


def _timeout(request: httpx.Request) -> httpx.Response:
    raise httpx.ReadTimeout("synthetic timeout", request=request)


def _server_error(request: httpx.Request) -> httpx.Response:
    return httpx.Response(500, json={})


ADAPTERS = {
    "worker-cloudflare": (WorkerCloudflare, {"account_id": "a", "api_token": "t"}, ("p",)),
    "worker-gemini": (WorkerGemini, {"api_key": "k"}, ("p",)),
    "research-cloudflare": (ResearchCloudflare, {"account_id": "a", "api_token": "t"}, ("q", "e")),
    "research-gemini": (ResearchGemini, {"api_key": "k"}, ("q", "e")),
}


@pytest.mark.parametrize(
    ("respond", "reason"),
    [(_server_error, "server_error_500"), (_timeout, "timeout")],
    ids=["500", "timeout"],
)
@pytest.mark.parametrize("name", sorted(ADAPTERS))
async def test_a_failing_inference_call_is_fallback_eligible_and_not_retried(
    name, respond, reason
) -> None:
    adapter, configuration, arguments = ADAPTERS[name]
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return respond(request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = adapter(client=client, **configuration)
        call = getattr(provider, "generate" if len(arguments) == 1 else "synthesize")
        with pytest.raises(FallbackEligibleInferenceError) as failure:
            await call(*arguments)

    assert failure.value.reason == reason

    assert [request.method for request in requests] == ["POST"]


async def test_a_failing_direct_search_is_not_retried() -> None:
    client = AsyncMock()
    client.search.side_effect = RuntimeError("synthetic failure")
    executor = TavilyResearchExecutor(api_key="synthetic", client=client)

    with pytest.raises(RuntimeError):
        await executor.execute(TaskRequested.create("query"))

    client.search.assert_awaited_once()


async def test_a_failing_mcp_search_lists_tools_once_and_calls_once() -> None:
    tool = AsyncMock(spec=McpTool)
    tool.definition = ToolDefinition(
        name="tavily_search", description="Search tool", parameters={"type": "object"}
    )
    tool.execute.side_effect = RuntimeError("synthetic failure")
    client = AsyncMock(spec=McpClient)
    client.__aenter__.return_value = client
    client.list_tools.return_value = [tool]
    executor = McpTavilyResearchExecutor(url="https://mock.invalid/mcp/")

    with (
        patch.object(McpClient, "from_streamable_http", return_value=client),
        pytest.raises(RuntimeError),
    ):
        await executor.execute(TaskRequested.create("query"))

    client.list_tools.assert_awaited_once()
    tool.execute.assert_awaited_once()
