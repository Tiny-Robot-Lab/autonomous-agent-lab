import json

import pytest
from agent_contracts import TaskRequested
from fastapi import HTTPException
from orchestrator.config import Settings
from orchestrator.domain.capability import AgentCapability
from orchestrator.presentation.api import (
    TaskInput,
    agents,
    create_app,
    create_task,
    dashboard,
    events,
    health,
    task_children,
    task_collaboration,
    task_result,
    task_telemetry,
)
from pydantic import ValidationError
from starlette.requests import Request

from tests.test_application import (
    FakeResultReader,
    FakeStateReader,
    FakeTaskQueue,
)
from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)


def test_task_input_rejects_empty_prompt() -> None:
    with pytest.raises(ValidationError):
        TaskInput(prompt="")


def test_task_input_accepts_valid_prompt() -> None:
    item = TaskInput(prompt="Hello Agent")
    assert item.prompt == "Hello Agent"


@pytest.mark.anyio
async def test_dashboard_html_binds_prompt_element_explicitly() -> None:
    html = await dashboard()
    assert '<form id="task">' in html
    assert "document.getElementById('task')" in html or 'document.getElementById("task")' in html
    assert "document.getElementById('prompt')" in html or 'document.getElementById("prompt")' in html
    assert "taskForm.onsubmit" in html
    assert "promptInput.value" in html
    # Ensure window.prompt and global element IDs are not accidentally referenced
    assert "JSON.stringify({prompt:prompt.value})" not in html
    assert "JSON.stringify({prompt: prompt.value})" not in html
    assert "task.onsubmit" not in html


@pytest.mark.anyio
async def test_dashboard_displays_authoritative_version() -> None:
    html = await dashboard()
    assert "v0.6.5" in html
    assert '<span class="version-badge">v0.6.5</span>' in html


@pytest.mark.anyio
async def test_dashboard_footer_support_link() -> None:
    html = await dashboard()
    assert "Multi-Agent Research Prototype" not in html
    assert "Support Tiny Robot Lab" in html
    assert 'href="https://buymeacoffee.com/tinyrobotlab"' in html
    assert (
        '<a href="https://buymeacoffee.com/tinyrobotlab" '
        'target="_blank" rel="noopener noreferrer">'
        "Support Tiny Robot Lab"
    ) in html


@pytest.mark.anyio
async def test_dashboard_displays_primary_logo() -> None:
    html = await dashboard()
    assert '<img src="/static/logo.png"' in html
    assert 'class="brand-logo"' in html
    assert 'alt="Tiny Robot Lab robot"' in html
    assert 'class="brand-group"' in html


@pytest.mark.anyio
async def test_static_logo_endpoint_serves_image() -> None:
    import httpx

    store = InMemoryAuthoritativeTaskStore()
    app = create_app(settings=Settings(), task_store=store, dispatcher=MockAtomicDispatcher(store))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        res = await client.get("/static/logo.png")
        assert res.status_code == 200
        assert res.headers["content-type"] == "image/png"
        assert len(res.content) > 0


@pytest.mark.anyio
async def test_dashboard_references_favicon() -> None:
    html = await dashboard()
    assert 'rel="icon" type="image/png" sizes="32x32" href="/static/favicon-32x32.png"' in html
    assert 'rel="icon" type="image/png" sizes="16x16" href="/static/favicon-16x16.png"' in html
    assert 'rel="shortcut icon" href="/static/favicon.ico"' in html
    assert 'rel="apple-touch-icon" sizes="180x180" href="/static/apple-touch-icon.png"' in html


@pytest.mark.anyio
async def test_favicon_endpoints_serve_assets() -> None:
    import httpx

    store = InMemoryAuthoritativeTaskStore()
    app = create_app(settings=Settings(), task_store=store, dispatcher=MockAtomicDispatcher(store))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Static mount serving
        res_png = await client.get("/static/favicon-32x32.png")
        assert res_png.status_code == 200
        assert res_png.headers["content-type"] == "image/png"
        assert len(res_png.content) > 0

        res_ico_static = await client.get("/static/favicon.ico")
        assert res_ico_static.status_code == 200
        assert len(res_ico_static.content) > 0

        # Dedicated root favicon.ico route serving
        res_ico_root = await client.get("/favicon.ico")
        assert res_ico_root.status_code == 200
        assert len(res_ico_root.content) > 0


@pytest.mark.anyio
async def test_health_endpoint() -> None:
    res = await health()
    assert res == {"status": "ok"}


@pytest.mark.anyio
async def test_create_app_with_fakes_and_endpoints() -> None:
    fake_queue = FakeTaskQueue()
    fake_reader = FakeStateReader(
        agents_data=[{"agent_id": "worker-1", "state": "idle"}],
        events_data=[{"event_id": "1", "state": "idle"}],
    )
    custom_settings = Settings(redis_url="redis://fake:6379/9", app_env="test")

    app = create_app(
        settings=custom_settings,
        task_queue=fake_queue,
        state_reader=fake_reader,
    )

    assert app.version == "0.6.5"
    assert app.state.settings.app_env == "test"
    assert app.state.gateway is None

    req = Request({"type": "http", "app": app})

    # Test task submission endpoint
    task_res = await create_task(TaskInput(prompt="build agent"), request=req)
    assert task_res["status"] == "accepted"
    assert len(fake_queue.enqueued) == 1
    enqueued_task, capability = fake_queue.enqueued[0]
    assert enqueued_task.prompt == "build agent"
    assert capability == AgentCapability.GENERAL

    # Test agents query endpoint
    agents_res = await agents(request=req)
    assert agents_res == [{"agent_id": "worker-1", "state": "idle"}]

    # Test events query endpoint
    events_res = await events(request=req, limit=10)
    assert events_res == [{"event_id": "1", "state": "idle"}]
    assert fake_reader.last_events_limit == 10


@pytest.mark.anyio
async def test_events_endpoint_preserves_inference_telemetry() -> None:
    telemetry_payload = {
        "provider_name": "cloudflare",
        "attempt_index": 0,
        "latency_ms": 12.5,
        "status": "succeeded",
    }
    fake_reader = FakeStateReader(
        events_data=[
            {
                "event_id": "1",
                "state": "working",
                "task_id": "task-test-1",
                "inference_telemetry": json.dumps(telemetry_payload),
            }
        ]
    )
    telemetry_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=telemetry_store,
        dispatcher=MockAtomicDispatcher(telemetry_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    events_res = await events(request=req, limit=5)
    assert len(events_res) == 1
    assert events_res[0]["task_id"] == "task-test-1"
    assert "inference_telemetry" in events_res[0]
    parsed_telem = json.loads(events_res[0]["inference_telemetry"])
    assert parsed_telem["provider_name"] == "cloudflare"
    assert parsed_telem["status"] == "succeeded"


@pytest.mark.anyio
async def test_create_task_automatic_research_routing() -> None:
    fake_queue = FakeTaskQueue()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_queue=fake_queue,
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    # Phase B requires external retrieval/freshness/source evidence rather than weak verbs alone
    task_res = await create_task(
        TaskInput(prompt="Research the latest consensus algorithms"),
        request=req,
    )
    assert task_res["status"] == "accepted"
    assert len(fake_queue.enqueued) == 1
    enqueued_task, capability = fake_queue.enqueued[0]
    assert enqueued_task.prompt == "Research the latest consensus algorithms"
    assert capability == AgentCapability.RESEARCH


@pytest.mark.anyio
async def test_create_task_explicit_capability_override() -> None:
    fake_queue = FakeTaskQueue()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_queue=fake_queue,
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    task_res = await create_task(
        TaskInput(
            prompt="Research consensus algorithms",
            capability=AgentCapability.GENERAL,
        ),
        request=req,
    )
    assert task_res["status"] == "accepted"
    assert len(fake_queue.enqueued) == 1
    enqueued_task, capability = fake_queue.enqueued[0]
    assert enqueued_task.prompt == "Research consensus algorithms"
    assert capability == AgentCapability.GENERAL


@pytest.mark.anyio
async def test_get_task_result_endpoint_completed() -> None:
    fake_results = FakeResultReader(
        results={
            "task-done-1": {
                "task_id": "task-done-1",
                "status": "completed",
                "output": "Completed research report",
            }
        }
    )
    result_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=result_store,
        dispatcher=MockAtomicDispatcher(result_store),
        result_reader=fake_results,
    )
    req = Request({"type": "http", "app": app})

    res = await task_result("task-done-1", request=req)
    assert res == {
        "task_id": "task-done-1",
        "status": "completed",
        "output": "Completed research report",
    }


@pytest.mark.anyio
async def test_get_task_result_endpoint_pending() -> None:
    fake_results = FakeResultReader(pending={"task-waiting-1"})
    result_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=result_store,
        dispatcher=MockAtomicDispatcher(result_store),
        result_reader=fake_results,
    )
    req = Request({"type": "http", "app": app})

    res = await task_result("task-waiting-1", request=req)
    assert res == {
        "task_id": "task-waiting-1",
        "status": "pending",
        "output": None,
    }


@pytest.mark.anyio
async def test_get_task_result_endpoint_not_found() -> None:
    fake_results = FakeResultReader()
    result_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=result_store,
        dispatcher=MockAtomicDispatcher(result_store),
        result_reader=fake_results,
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_result("unknown-id", request=req)

    assert exc_info.value.status_code == 404
    assert exc_info.value.detail == "Task 'unknown-id' not found"


@pytest.mark.anyio
async def test_agents_endpoint_returns_capability_metadata() -> None:
    fake_reader = FakeStateReader(
        agents_data=[
            {
                "agent_id": "research-agent-1",
                "agent_type": "research-agent",
                "capabilities": ["research"],
                "providers": {
                    "research_executor": "tavily",
                    "inference_provider": "cloudflare",
                },
                "research_executor": "tavily",
                "inference_provider": "cloudflare",
                "state": "idle",
                "detail": "Waiting for work",
            },
            {
                "agent_id": "worker-1",
                "agent_type": "worker",
                "capabilities": ["general"],
                "providers": {},
                "state": "idle",
                "detail": "Waiting for work",
            },
        ]
    )
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})

    res = await agents(request=req)
    assert len(res) == 2
    assert res[0]["agent_id"] == "research-agent-1"
    assert res[0]["capabilities"] == ["research"]
    assert res[0]["providers"]["research_executor"] == "tavily"
    assert res[0]["providers"]["inference_provider"] == "cloudflare"
    assert res[0]["state"] == "idle"

    assert res[1]["agent_id"] == "worker-1"
    assert res[1]["capabilities"] == ["general"]
    assert res[1]["state"] == "idle"


@pytest.mark.anyio
async def test_dashboard_endpoint_serves_console() -> None:
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_queue=FakeTaskQueue(),
        state_reader=FakeStateReader(),
    )
    assert app is not None
    html_content = await dashboard()
    assert "<!doctype html>" in html_content
    assert "<title>Tiny Agent Lab | Prototype Console</title>" in html_content
    assert '<h1 class="brand-title">Tiny Agent Lab</h1>' in html_content
    assert '<p class="brand-kicker">Tiny Robot Lab</p>' in html_content
    assert "Autonomous Agent Lab" not in html_content


@pytest.mark.anyio
async def test_dashboard_html_contains_required_console_elements() -> None:
    html = await dashboard()

    # Form and inputs
    assert '<form id="task">' in html
    assert '<textarea' in html
    assert 'id="prompt"' in html
    assert 'id="submit-btn"' in html
    assert 'id="clear-prompt-btn"' in html
    assert 'id="submit-error"' in html

    # Tracking and results
    assert 'id="active-task-id"' in html
    assert 'id="task-routing-status"' in html
    assert 'id="task-progress-bar"' in html
    assert 'id="result-box"' in html
    assert 'id="result-content"' in html
    assert 'id="copy-result-btn"' in html
    assert 'id="clear-task-btn"' not in html

    # Observatory panels
    assert 'id="agents"' in html
    assert 'id="events"' in html
    assert 'Available Agents' in html
    assert 'Activity Timeline' in html


@pytest.mark.anyio
async def test_dashboard_html_accessibility_and_security_attributes() -> None:
    html = await dashboard()

    # Accessibility: labels and aria-live regions
    assert '<label for="prompt">' in html
    assert 'aria-live="polite"' in html
    assert 'role="alert"' in html
    assert 'prefers-reduced-motion' in html

    # Security: rel attributes on external links and protocol validation
    assert 'target="_blank"' in html
    assert 'rel="noopener noreferrer"' in html
    # Protocol restriction strictly to http or https in safe link formatting
    assert 'https?:\\/\\/' in html or 'https?://' in html


@pytest.mark.anyio
async def test_dashboard_html_does_not_contain_credential_field_names() -> None:
    html = await dashboard()
    sensitive_keys = [
        "api_key",
        "tavily_api_key",
        "auth_token",
        "account_id",
        "user_password",
        "cf_account_id",
        "cf_api_token",
    ]
    for key in sensitive_keys:
        assert key not in html, f"Found sensitive key '{key}' in dashboard HTML/JS"


# ==============================================================================
# Issue #8: Dynamic Routing Decision Display in Prototype Console Tests
# ==============================================================================


@pytest.mark.anyio
async def test_dashboard_html_contains_routing_progression_elements() -> None:
    html = await dashboard()

    # Core routing pipeline containers
    assert 'id="task-routing-pipeline"' in html
    assert 'class="routing-pipeline"' in html
    assert 'id="pipeline-stepper"' in html
    assert 'class="pipeline-stepper"' in html
    assert 'id="routing-rationale"' in html
    assert 'class="routing-rationale"' in html
    assert 'id="routing-diagnostics"' in html
    assert 'class="routing-diagnostics"' in html
    assert 'id="routing-diag-summary"' in html
    assert 'id="routing-diag-content"' in html

    # Conceptual progression representation in script
    assert "fetchRoutingDecision" in html
    assert "/api/tasks/${encodeURIComponent(taskId)}/routing" in html or "/api/tasks/" in html
    assert "renderRoutingPipeline" in html
    assert "renderRoutingUnavailable" in html

    # Progression steps
    assert "Submitted" in html
    assert "Capability:" in html
    assert "Candidates:" in html
    assert "Selected:" in html
    assert "Result Synthesized" in html

    # Candidate evaluation table structure
    assert "diag-table" in html
    assert "Candidate Agent" in html or "Agent ID" in html


@pytest.mark.anyio
async def test_unavailable_capability_503_response_includes_task_id() -> None:
    fake_queue = FakeTaskQueue()
    app = create_app(
        settings=Settings(),
        task_queue=fake_queue,
        state_reader=FakeStateReader(agents_data=[]),
        enforce_availability=True,
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await create_task(
            TaskInput(
                prompt="perform specialized research",
                capability=AgentCapability.RESEARCH,
            ),
            request=req,
        )

    assert exc_info.value.status_code == 503
    detail = exc_info.value.detail
    assert isinstance(detail, dict)
    assert detail["error"] == "capability_unavailable"
    assert detail["capability"] == "research"
    assert "No eligible agent" in detail["message"]
    assert "task_id" in detail
    assert detail["task_id"] is not None
    assert len(detail["task_id"]) > 0


@pytest.mark.anyio
async def test_presentation_task_routing_endpoint_serves_routing_decision() -> None:
    from orchestrator.presentation.api import task_routing

    decision_payload = {
        "task_id": "task-route-1",
        "prompt_classification": "research",
        "required_capabilities": ["research"],
        "candidates_evaluated": [
            {
                "agent_id": "research-agent-1",
                "agent_type": "research-agent",
                "capabilities": ["research"],
                "execution_state": "idle",
                "availability_state": "ready",
                "dispatch_target": "agent.tasks.research",
                "is_eligible": True,
            }
        ],
        "selected_agent_id": "research-agent-1",
        "dispatch_target": "agent.tasks.research",
        "rationale": "Selected agent 'research-agent-1' for capability 'research'",
        "decision_timestamp": "2026-11-06T05:30:00Z",
    }
    fake_reader = FakeStateReader(
        routing_decisions={"task-route-1": decision_payload}
    )

    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})

    result = await task_routing("task-route-1", request=req)
    assert result["task_id"] == "task-route-1"
    assert result["prompt_classification"] == "research"
    assert result["selected_agent_id"] == "research-agent-1"
    assert result["dispatch_target"] == "agent.tasks.research"
    assert len(result["candidates_evaluated"]) == 1
    assert result["candidates_evaluated"][0]["agent_id"] == "research-agent-1"
    assert result["candidates_evaluated"][0]["is_eligible"] is True
    assert "Selected agent 'research-agent-1'" in result["rationale"]


@pytest.mark.anyio
async def test_presentation_task_routing_endpoint_not_found() -> None:
    from orchestrator.presentation.api import task_routing

    fake_reader = FakeStateReader()
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_routing("task-nonexistent", request=req)

    assert exc_info.value.status_code == 404
    assert "not found" in exc_info.value.detail.lower()


@pytest.mark.anyio
async def test_presentation_task_children_endpoint() -> None:
    fake_queue = FakeTaskQueue()
    root = TaskRequested.create("Root parent task")
    await fake_queue.register_root_task(root)

    child1 = TaskRequested(
        task_id="child-b",
        prompt="Child B",
        created_at=root.created_at,
        root_task_id=root.task_id,
        parent_task_id=root.task_id,
        version=2,
    )
    child2 = TaskRequested(
        task_id="child-a",
        prompt="Child A",
        created_at=root.created_at,
        root_task_id=root.task_id,
        parent_task_id=root.task_id,
        version=2,
    )
    await fake_queue.register_child_task(child1)
    await fake_queue.register_child_task(child2)

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_queue=fake_queue,
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    # 1. 200 with ordered child IDs
    res = await task_children(root.task_id, request=req)
    assert res["parent_task_id"] == root.task_id
    assert res["child_task_ids"] == ["child-a", "child-b"]

    # 2. 200 with empty child_task_ids
    empty_root = TaskRequested.create("Empty root")
    await fake_queue.register_root_task(empty_root)
    res_empty = await task_children(empty_root.task_id, request=req)
    assert res_empty["parent_task_id"] == empty_root.task_id
    assert res_empty["child_task_ids"] == []

    # 3. 404 for unknown authoritative parent
    with pytest.raises(HTTPException) as exc_404:
        await task_children("nonexistent-id", request=req)
    assert exc_404.value.status_code == 404

    # 4. 400 for whitespace-only task ID
    with pytest.raises(HTTPException) as exc_400:
        await task_children("   ", request=req)
    assert exc_400.value.status_code == 400

    # 5. response echoes cleaned parent_task_id
    res_clean = await task_children(f"  {empty_root.task_id}  ", request=req)
    assert res_clean["parent_task_id"] == empty_root.task_id


@pytest.mark.anyio
async def test_presentation_task_children_asgi_route() -> None:
    import httpx

    fake_queue = FakeTaskQueue()
    root = TaskRequested.create("Root parent task")
    await fake_queue.register_root_task(root)

    child1 = TaskRequested(
        task_id="child-b",
        prompt="Child B",
        created_at=root.created_at,
        root_task_id=root.task_id,
        parent_task_id=root.task_id,
        version=2,
    )
    child2 = TaskRequested(
        task_id="child-a",
        prompt="Child A",
        created_at=root.created_at,
        root_task_id=root.task_id,
        parent_task_id=root.task_id,
        version=2,
    )
    await fake_queue.register_child_task(child1)
    await fake_queue.register_child_task(child2)

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_queue=fake_queue,
        state_reader=FakeStateReader(),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # 1. 200 shape and data
        res_200 = await client.get(f"/api/tasks/{root.task_id}/children")
        assert res_200.status_code == 200
        assert res_200.json() == {
            "parent_task_id": root.task_id,
            "child_task_ids": ["child-a", "child-b"],
        }

        # 2. 404 for unknown parent
        res_404 = await client.get("/api/tasks/unknown-parent-id/children")
        assert res_404.status_code == 404
        assert "not found" in res_404.json()["detail"].lower()

        # 3. 400 for whitespace-only parent
        res_400 = await client.get("/api/tasks/%20%20/children")
        assert res_400.status_code == 400
        assert "task_id must not be empty" in res_400.json()["detail"].lower()


@pytest.mark.anyio
async def test_dashboard_html_prompt_clear_button_spec() -> None:
    html = await dashboard()

    # Clear button must exist beside submit button with explicit non-submitting type
    assert 'id="clear-prompt-btn"' in html
    assert '<button type="button" id="clear-prompt-btn" class="btn-secondary">Clear</button>' in html

    # Verify script handles clearing prompt input and resetting counter without submitting
    assert "clearPromptBtn = document.getElementById('clear-prompt-btn')" in html
    assert "clearPromptBtn.addEventListener('click'" in html
    assert "promptInput.value = ''" in html
    assert "promptCount.textContent = '0 / 2000'" in html
    assert "promptInput.focus()" in html


@pytest.mark.anyio
async def test_dashboard_html_clear_button_does_not_clear_task_state_or_observability() -> None:
    html = await dashboard()

    # The prompt clear handler must be scoped only to prompt input, counter, and focus.
    # It must NOT reset or clear activeTaskId, result-content, routing pipeline, agents, or events.
    clear_btn_block = html.split("clearPromptBtn.addEventListener('click'")[1].split("});")[0]

    assert "promptInput.value = ''" in clear_btn_block
    assert "promptCount.textContent = '0 / 2000'" in clear_btn_block
    assert "promptInput.focus()" in clear_btn_block

    # Assert it does NOT touch task results or routing or timeline
    assert "activeTaskId" not in clear_btn_block
    assert "resultContentEl" not in clear_btn_block
    assert "resetRoutingPipeline" not in clear_btn_block
    assert "stopResultPolling" not in clear_btn_block
    assert "agentsContainer" not in clear_btn_block
    assert "eventsContainer" not in clear_btn_block


# ==============================================================================
# Issue #18 Increment 1: Task-Result Inference Provider Presentation Tests
# ==============================================================================


@pytest.mark.anyio
async def test_dashboard_html_contains_inference_metadata_structure() -> None:
    html = await dashboard()

    # Core metadata container in Current Task / Results card
    assert 'id="task-inference-meta"' in html
    assert 'class="inference-meta-bar"' in html
    assert 'style="display: none;"' in html
    assert 'aria-live="polite"' in html

    # Styling and subcomponent classes
    assert "inference-meta-header" in html
    assert "inference-meta-group" in html
    assert "inference-meta-item" in html
    assert "meta-label" in html
    assert "meta-val" in html

    # Script DOM binding
    assert "taskInferenceMetaEl = document.getElementById('task-inference-meta')" in html

    # Function declarations
    assert "clearInferenceMeta" in html
    assert "renderInferenceMeta" in html


@pytest.mark.anyio
async def test_inference_metadata_telemetry_endpoint_called_by_result_polling() -> None:
    html = await dashboard()

    poll_fn = html.split("async function pollTaskResult(")[1].split("// --- Task Submission ---")[0]

    # Directly queries task-scoped telemetry endpoint
    assert "fetch(`/api/tasks/${encodeURIComponent(taskId)}/telemetry`)" in poll_fn
    # Guards execution against stale async responses
    assert "if (telemRes.ok && activeTaskId === taskId)" in poll_fn
    assert "renderInferenceMeta(telem)" in poll_fn


@pytest.mark.anyio
async def test_inference_metadata_result_polling_does_not_call_events_stream() -> None:
    html = await dashboard()

    poll_fn = html.split("async function pollTaskResult(")[1].split("// --- Task Submission ---")[0]

    # Task polling must not query /api/events or stream events
    assert "/api/events" not in poll_fn
    assert "syncEventsForTask" not in html
    assert "findSuccessfulTelemetry" not in html


@pytest.mark.anyio
async def test_inference_metadata_activity_timeline_retains_events_stream() -> None:
    html = await dashboard()

    refresh_fn = html.split("async function refreshSystem() {")[1].split("function timeAgo(")[0]

    # Activity Timeline retains polling /api/events?limit=25
    assert "fetch('/api/events?limit=25')" in refresh_fn


@pytest.mark.anyio
async def test_inference_metadata_provider_from_telemetry_not_configuration() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # Provider comes directly from telem.provider_name
    assert "telem.provider_name" in render_fn
    assert '<span class="meta-label">Provider:</span>' in render_fn
    assert '<strong class="meta-val">${esc(providerName)}</strong>' in render_fn

    # Must not reference configured preferences or agent card providers
    assert "a.providers" not in render_fn
    assert "preferences" not in render_fn


@pytest.mark.anyio
async def test_inference_metadata_model_displayed_when_available() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # Displays model when available
    assert "typeof telem.model_name === 'string' && telem.model_name.trim()" in render_fn
    assert '<span class="meta-label">Model:</span>' in render_fn
    assert '<span class="meta-val">${esc(telem.model_name.trim())}</span>' in render_fn


@pytest.mark.anyio
async def test_inference_metadata_missing_model_omitted_not_default() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # When model is missing, it must not fabricate "default"
    assert '"default"' not in render_fn
    assert "'default'" not in render_fn
    assert "|| 'default'" not in render_fn
    assert '|| "default"' not in render_fn


@pytest.mark.anyio
async def test_inference_metadata_latency_displayed_when_available() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # Validates finite non-negative latency
    assert "typeof telem.latency_ms === 'number' && Number.isFinite(telem.latency_ms) && telem.latency_ms >= 0" in render_fn
    assert '<span class="meta-label">Latency:</span>' in render_fn
    assert '<span class="meta-val">${esc(formattedLatency)} ms</span>' in render_fn


@pytest.mark.anyio
async def test_inference_metadata_attempt_index_displays_one_based() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # Validates integer attempt index and maps zero-based attempt to human-friendly 1-based attempt
    assert "typeof telem.attempt_index === 'number' && Number.isInteger(telem.attempt_index) && telem.attempt_index >= 0" in render_fn
    assert '<span class="meta-label">Attempt:</span>' in render_fn
    assert "${telem.attempt_index + 1}" in render_fn


@pytest.mark.anyio
async def test_inference_metadata_telemetry_from_another_task_isolated() -> None:
    html = await dashboard()

    poll_fn = html.split("async function pollTaskResult(")[1].split("// --- Task Submission ---")[0]

    # Result polling ensures activeTaskId matches before applying telemetry
    assert "if (telemRes.ok && activeTaskId === taskId)" in poll_fn
    assert "renderInferenceMeta(telem)" in poll_fn


@pytest.mark.anyio
async def test_inference_metadata_client_handles_malformed_telemetry_payload_safely() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]
    poll_fn = html.split("async function pollTaskResult(")[1].split("// --- Task Submission ---")[0]

    # Validates structure before rendering
    assert "if (!telem || typeof telem !== 'object' || Array.isArray(telem)) {" in render_fn
    assert "clearInferenceMeta();" in render_fn

    # Polling validates envelope object shape
    assert "envelope && typeof envelope === 'object' && !Array.isArray(envelope)" in poll_fn


@pytest.mark.anyio
async def test_inference_metadata_missing_telemetry_preserves_result_rendering() -> None:
    html = await dashboard()

    poll_fn = html.split("async function pollTaskResult(")[1].split("// --- Task Submission ---")[0]
    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # Output formatting occurs before and independently of telemetry rendering
    output_idx = poll_fn.index("safeFormatResult(data.output)")
    fetch_idx = poll_fn.index("fetch(`/api/tasks/${encodeURIComponent(taskId)}/telemetry`)")
    assert output_idx < fetch_idx

    # If telemetry is null/missing, renderInferenceMeta safely clears/hides the container
    assert "if (!telem || typeof telem !== 'object' || Array.isArray(telem)) {" in render_fn
    assert "clearInferenceMeta();" in render_fn


@pytest.mark.anyio
async def test_inference_metadata_reset_behavior_clears_stale_metadata() -> None:
    html = await dashboard()

    # Verify clearInferenceMeta() resets display and content
    clear_fn = html.split("function clearInferenceMeta(")[1].split("function renderInferenceMeta(")[0]
    assert "taskInferenceMetaEl.style.display = 'none'" in clear_fn
    assert "taskInferenceMetaEl.innerHTML = ''" in clear_fn

    # An accepted submission clears metadata; a failed one leaves the previous task's
    submit_fn = html.split("taskForm.onsubmit = async (ev) => {")[1].split("// Start result polling")[0]
    before_request, after_request = submit_fn.split("const response = await fetch('/api/tasks'")
    assert "clearInferenceMeta();" not in before_request
    assert "clearInferenceMeta();" in after_request.split("activeTaskId = data.task_id;")[1]

    # Routing unavailable clears metadata
    unavail_block = html.split("function renderRoutingUnavailable(")[1].split("pipelineStepperEl.innerHTML")[0]
    assert "clearInferenceMeta();" in unavail_block


@pytest.mark.anyio
async def test_presentation_partial_unknown_outcome_not_labeled_all_providers_failed() -> None:
    html = await dashboard()
    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # When final_status is null/empty and attempts exist, status must display a neutral outcome, not all_providers_failed
    assert "const isAllFailed = finalStatus === 'all_providers_failed';" in render_fn
    assert "finalStatus || 'Inference incomplete'" in render_fn
    assert "finalStatus || 'all_providers_failed'" not in render_fn


@pytest.mark.anyio
async def test_presentation_explicit_all_providers_failed_labeled_correctly() -> None:
    html = await dashboard()
    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]

    # Explicit all_providers_failed is checked explicitly
    assert "const isAllFailed = finalStatus === 'all_providers_failed';" in render_fn
    assert "isAllFailed" in render_fn
    assert "'all_providers_failed'" in render_fn


    # Failed task observation clears metadata
    failed_block = html.split("if (status === 'failed') {")[1].split("routingStatusEl.innerHTML")[0]
    assert "clearInferenceMeta();" in failed_block


@pytest.mark.anyio
async def test_inference_metadata_dynamic_content_safely_escaped() -> None:
    html = await dashboard()

    render_fn = html.split("function renderInferenceMeta(")[1].split("function updateRoutingObservation(")[0]
    pipeline_fn = html.split("function renderRoutingPipeline(")[1].split("routingRationaleEl.className")[0]

    # Dynamic fields are passed through esc()
    assert "${esc(providerName)}" in render_fn
    assert "${esc(telem.model_name.trim())}" in render_fn
    assert "${esc(formattedLatency)}" in render_fn
    assert "${esc(providerName)}" in pipeline_fn


@pytest.mark.anyio
async def test_inference_metadata_narrow_screen_safeguards() -> None:
    html = await dashboard()

    meta_bar_css = html.split(".inference-meta-bar {")[1].split("}")[0]
    meta_group_css = html.split(".inference-meta-group {")[1].split("}")[0]
    meta_val_css = html.split(".inference-meta-item .meta-val {")[1].split("}")[0]

    # Flex wrapping to accommodate narrow screens
    assert "flex-wrap: wrap;" in meta_bar_css
    assert "flex-wrap: wrap;" in meta_group_css

    # Word break to prevent long model names from overflowing
    assert "word-break: break-all;" in meta_val_css
    assert "overflow-wrap: anywhere;" in meta_val_css


@pytest.mark.anyio
async def test_api_tasks_telemetry_success() -> None:
    telem = {
        "provider_name": "cloudflare",
        "attempt_index": 0,
        "latency_ms": 115.2,
        "status": "succeeded",
        "model_name": "@cf/meta/llama-3.1-8b-instruct",
        "finish_reason": "stop",
    }
    fake_reader = FakeStateReader(
        events_data=[
            {
                "task_id": "task-telemetry-endpoint-1",
                "inference_telemetry": telem,
            }
        ]
    )
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    res = await task_telemetry("task-telemetry-endpoint-1", request=req)

    assert res["task_id"] == "task-telemetry-endpoint-1"
    assert res["inference_telemetry"]["provider_name"] == "cloudflare"
    assert res["inference_telemetry"]["model_name"] == "@cf/meta/llama-3.1-8b-instruct"
    assert res["inference_telemetry"]["latency_ms"] == 115.2
    assert res["inference_telemetry"]["attempt_index"] == 0
    assert res["inference_telemetry"]["status"] == "succeeded"


@pytest.mark.anyio
async def test_api_tasks_telemetry_not_found() -> None:
    fake_reader = FakeStateReader(events_data=[])
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    with pytest.raises(HTTPException) as exc_info:
        await task_telemetry("task-not-existing", request=req)
    assert exc_info.value.status_code == 404
    assert "not found" in exc_info.value.detail


@pytest.mark.anyio
async def test_api_tasks_telemetry_empty_task_id_rejected() -> None:
    fake_reader = FakeStateReader(events_data=[])
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    with pytest.raises(HTTPException) as exc_info:
        await task_telemetry("", request=req)
    assert exc_info.value.status_code == 400
    assert "task_id must not be empty" in exc_info.value.detail

    with pytest.raises(HTTPException) as exc_info2:
        await task_telemetry("   ", request=req)
    assert exc_info2.value.status_code == 400


@pytest.mark.anyio
async def test_api_tasks_telemetry_unconfigured_reader_returns_503() -> None:
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        state_reader=None,
        task_queue=FakeTaskQueue(),
        result_reader=FakeResultReader(),
    )
    # Ensure get_task_inference_telemetry is None
    app.state.get_task_inference_telemetry = None
    req = Request({"type": "http", "app": app})
    with pytest.raises(HTTPException) as exc_info:
        await task_telemetry("task-any", request=req)
    assert exc_info.value.status_code == 503
    assert "not configured" in exc_info.value.detail


@pytest.mark.anyio
async def test_api_events_serves_task_correlated_inference_telemetry() -> None:
    from agent_contracts import AgentEvent, InferenceExecutionTelemetry

    telem = InferenceExecutionTelemetry(
        provider_name="cloudflare",
        attempt_index=0,
        latency_ms=115.2,
        status="succeeded",
        model_name="@cf/meta/llama-3.1-8b-instruct",
        finish_reason="stop",
    )
    event = AgentEvent.create(
        agent_id="worker-1",
        state="working",
        detail="Inference attempt 0 succeeded (cloudflare)",
        task_id="task-increment-1-test",
        inference_telemetry=telem,
    )
    fake_reader = FakeStateReader(events_data=[event.to_dict()])
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    res = await events(request=req, limit=5)

    assert len(res) == 1
    ev = res[0]
    assert ev["task_id"] == "task-increment-1-test"
    telem_dict = (
        json.loads(ev["inference_telemetry"])
        if isinstance(ev["inference_telemetry"], str)
        else ev["inference_telemetry"]
    )
    assert telem_dict["provider_name"] == "cloudflare"
    assert telem_dict["model_name"] == "@cf/meta/llama-3.1-8b-instruct"
    assert telem_dict["latency_ms"] == 115.2
    assert telem_dict["attempt_index"] == 0
    assert telem_dict["status"] == "succeeded"


# ==============================================================================
# Issue #18 Increment 2: Activity Timeline Fallback Transition Tests
# ==============================================================================


@pytest.mark.anyio
async def test_timeline_fallback_css_style_hooks_exist() -> None:
    html = await dashboard()

    # CSS variables in :root
    assert "--state-fallback:" in html
    assert "--state-fallback-bg:" in html
    assert "--state-fallback-border:" in html

    # State pill fallback class
    assert ".state-pill.fallback" in html

    # Timeline entry fallback highlight
    assert ".timeline-entry.fallback" in html
    assert "border-left: 3px solid var(--state-fallback);" in html
    assert "background: var(--state-fallback-bg);" in html

    # Structured fallback callout and subcomponent classes
    assert ".timeline-fallback-callout" in html
    assert ".timeline-fallback-transition" in html
    assert ".timeline-fallback-meta" in html
    assert ".fallback-failed-provider" in html
    assert ".fallback-arrow" in html
    assert ".fallback-target-provider" in html


@pytest.mark.anyio
async def test_timeline_fallback_state_maps_to_fallback_styling() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Identifies fallback state or presence of transition
    assert "const isFallback = rawState === 'fallback' || transition !== null;" in render_events_fn
    assert "stateClass = 'fallback';" in render_events_fn
    assert "displayState = 'fallback';" in render_events_fn

    # Applies .fallback class to the timeline entry
    assert '<div class="timeline-entry ${isFallback ? \'fallback\' : \'\'}">' in render_events_fn
    # Renders state-pill with stateClass
    assert '<span class="state-pill ${stateClass}"' in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_valid_object_payload_accepted() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]

    # Accepts plain object without requiring string parsing
    assert "if (typeof payload !== 'object' || payload === null || Array.isArray(payload))" in parse_fn
    assert "typeof payload.failed_provider === 'string'" in parse_fn
    assert "typeof payload.target_provider === 'string'" in parse_fn


@pytest.mark.anyio
async def test_timeline_fallback_valid_json_string_payload_parsed() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]

    # Parses JSON string originating from Redis stream
    assert "if (typeof payload === 'string')" in parse_fn
    assert "JSON.parse(trimmed)" in parse_fn


@pytest.mark.anyio
async def test_timeline_fallback_malformed_json_does_not_break_rendering() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]
    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Catches parse error and returns null
    assert "catch {" in parse_fn
    assert "return null;" in parse_fn

    # Renders safely even when transition is null
    assert "let fallbackCalloutHtml = '';" in render_events_fn
    assert "if (transition) {" in render_events_fn
    assert '<div class="timeline-detail">${esc(e.detail || \'\')}</div>' in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_primitive_and_array_payloads_ignored() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]

    # Rejects null, arrays, and non-objects
    assert "Array.isArray(payload)" in parse_fn
    assert "payload === null" in parse_fn


@pytest.mark.anyio
async def test_timeline_fallback_failed_and_target_provider_direction() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Verifies order: failed provider -> arrow -> target provider
    failed_idx = render_events_fn.index("fallback-failed-provider")
    arrow_idx = render_events_fn.index("fallback-arrow")
    target_idx = render_events_fn.index("fallback-target-provider")
    assert failed_idx < arrow_idx < target_idx

    assert "${esc(transition.failed_provider)}" in render_events_fn
    assert "${esc(transition.target_provider)}" in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_reason_displayed_when_valid() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Displays reason in meta section
    assert "if (transition.reason) {" in render_events_fn
    assert '<span class="meta-label">Reason:</span>' in render_events_fn
    assert '<span class="meta-val">${esc(transition.reason)}</span>' in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_missing_reason_omitted_not_fabricated() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]
    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Does not fabricate fallback reasons
    assert '"unknown"' not in parse_fn
    assert '"default"' not in parse_fn
    assert "|| 'unknown'" not in render_events_fn
    assert '|| "unknown"' not in render_events_fn
    assert "|| 'default'" not in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_attempt_index_zero_displays_as_attempt_one() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Maps attempt_index to human-friendly 1-based attempt (0 -> 1)
    assert '<span class="meta-label">Attempt:</span>' in render_events_fn
    assert "${transition.attempt_index + 1}" in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_attempt_index_one_displays_as_attempt_two() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Preserves addition (+ 1) without modifying original object
    assert "transition.attempt_index + 1" in render_events_fn
    # Does not mutate transition.attempt_index
    assert "transition.attempt_index++" not in render_events_fn
    assert "transition.attempt_index +=" not in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_missing_or_invalid_attempt_index_omitted() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]
    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Requires finite non-negative integer
    assert "typeof payload.attempt_index === 'number'" in parse_fn
    assert "Number.isInteger(payload.attempt_index)" in parse_fn
    assert "payload.attempt_index >= 0" in parse_fn

    # Only rendered if attempt_index is a number
    assert "if (typeof transition.attempt_index === 'number') {" in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_state_without_structured_payload_retains_visual_treatment_and_detail() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # When transition is null, isFallback is true if rawState === 'fallback'
    assert "const isFallback = rawState === 'fallback' || transition !== null;" in render_events_fn
    assert '<div class="timeline-entry ${isFallback ? \'fallback\' : \'\'}">' in render_events_fn
    assert '<div class="timeline-detail">${esc(e.detail || \'\')}</div>' in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_dynamic_values_safely_escaped() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Dynamic fields are passed through esc()
    assert "${esc(transition.failed_provider)}" in render_events_fn
    assert "${esc(transition.target_provider)}" in render_events_fn
    assert "${esc(transition.reason)}" in render_events_fn
    assert "${esc(e.detail || '')}" in render_events_fn
    assert "${esc(displayState)}" in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_not_styled_as_error() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Sets stateClass to fallback, never error
    assert "stateClass = 'fallback';" in render_events_fn
    assert "stateClass = 'error'" not in render_events_fn.split("if (isFallback) {")[1].split("} else if")[0]


@pytest.mark.anyio
async def test_timeline_ordinary_events_retain_existing_behavior() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Non-fallback events map to working, idle, or error
    assert "else if (rawState === 'working' || rawState === 'idle' || rawState === 'error') {" in render_events_fn
    assert "stateClass = rawState;" in render_events_fn


@pytest.mark.anyio
async def test_timeline_fallback_preserves_increment_1_task_result_metadata() -> None:
    html = await dashboard()

    # Increment 1 result metadata elements remain intact
    assert 'id="task-inference-meta"' in html
    assert 'class="inference-meta-bar"' in html
    assert "renderInferenceMeta" in html
    assert "clearInferenceMeta" in html
    assert "fetch(`/api/tasks/${encodeURIComponent(taskId)}/telemetry`)" in html


@pytest.mark.anyio
async def test_timeline_fallback_no_additional_polling_operation() -> None:
    html = await dashboard()

    # Only single refreshSystem polling loop exists for the timeline
    assert "setInterval(refreshSystem, 2500);" in html
    assert "setInterval(" not in html.split("setInterval(refreshSystem, 2500);")[1]


@pytest.mark.anyio
async def test_timeline_fallback_no_hardcoded_correctness_boundary() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseFallbackTransition(")[1].split("function renderEvents(")[0]
    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # No hardcoded slice/truncation limits on provider names, reason, or attempts
    assert "slice(" not in parse_fn
    assert "substring(" not in parse_fn
    assert "slice(" not in render_events_fn.split("timeline-fallback-callout")[1].split("${taskTag}")[0]


@pytest.mark.anyio
async def test_api_events_serves_fallback_transition() -> None:
    from agent_contracts import AgentEvent, FallbackTransition

    transition = FallbackTransition(
        failed_provider="cloudflare",
        target_provider="gemini",
        reason="rate_limited",
        attempt_index=0,
    )
    event = AgentEvent.create(
        agent_id="worker-1",
        state="fallback",
        detail="Inference fallback: cloudflare -> gemini (rate_limited)",
        task_id="task-fallback-e2e-1",
        fallback_transition=transition,
    )
    fake_reader = FakeStateReader(events_data=[event.to_dict()])
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    res = await events(request=req, limit=5)

    assert len(res) == 1
    ev = res[0]
    assert ev["task_id"] == "task-fallback-e2e-1"
    assert ev["state"] == "fallback"
    trans_dict = (
        json.loads(ev["fallback_transition"])
        if isinstance(ev["fallback_transition"], str)
        else ev["fallback_transition"]
    )
    assert trans_dict["failed_provider"] == "cloudflare"
    assert trans_dict["target_provider"] == "gemini"
    assert trans_dict["reason"] == "rate_limited"
    assert trans_dict["attempt_index"] == 0


# ==============================================================================
# Issue #18 Increment 3: Agent Card Configured Inference Provider Priority Tests
# ==============================================================================


@pytest.mark.anyio
async def test_agent_card_contains_inference_priority_presentation_hooks() -> None:
    html = await dashboard()

    # CSS hooks
    assert ".agent-inference-priority" in html
    assert ".inference-priority-header" in html
    assert ".inference-priority-label" in html
    assert ".inference-priority-note" in html
    assert ".inference-priority-chain" in html
    assert ".priority-item" in html
    assert ".priority-rank" in html
    assert ".priority-name" in html
    assert ".priority-arrow" in html

    # JS helper
    assert "parseInferenceProviders" in html


@pytest.mark.anyio
async def test_agent_card_single_configured_provider_renders_correctly() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Builds chain HTML without requiring multiple items
    assert "inferenceProviders.length > 0" in render_agents_fn
    assert "chainItems.join('<span class=\"priority-arrow\">→</span>')" in render_agents_fn
    # Provider name rendered with esc
    assert "${esc(providerName)}" in render_agents_fn


@pytest.mark.anyio
async def test_agent_card_multiple_configured_providers_preserve_registration_order() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseInferenceProviders(")[1].split("function renderAgents(")[0]
    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Iterates sequentially over split parts
    assert "for (const part of parts)" in parse_fn
    assert "providers.push(trimmed);" in parse_fn

    # Preserves index order for ranks
    assert "for (let i = 0; i < inferenceProviders.length; i++)" in render_agents_fn
    assert "const rank = i + 1;" in render_agents_fn


@pytest.mark.anyio
async def test_agent_card_human_friendly_numbering_begins_at_one() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # 1-based ranking
    assert "const rank = i + 1;" in render_agents_fn
    assert '<span class="priority-rank">${rank}.</span>' in render_agents_fn


@pytest.mark.anyio
async def test_agent_card_provider_list_not_alphabetically_sorted() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseInferenceProviders(")[1].split("function renderAgents(")[0]
    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Neither helper nor render sorts the provider array
    assert ".sort(" not in parse_fn
    assert ".sort(" not in render_agents_fn.split("const rawInference")[1].split("agent-detail-text")[0]


@pytest.mark.anyio
async def test_agent_card_empty_segments_do_not_create_blank_badges() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseInferenceProviders(")[1].split("function renderAgents(")[0]

    # Empty segments are filtered out after trimming
    assert "const trimmed = part.trim();" in parse_fn
    assert "if (trimmed) {" in parse_fn
    assert "providers.push(trimmed);" in parse_fn


@pytest.mark.anyio
async def test_agent_card_missing_inference_provider_does_not_fabricate_provider() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseInferenceProviders(")[1].split("function renderAgents(")[0]
    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # When raw is missing or falsy, returns empty array
    assert "if (!raw || typeof raw !== 'string') return [];" in parse_fn

    # When array is empty, inferencePriorityHtml remains empty string
    assert "let inferencePriorityHtml = '';" in render_agents_fn
    assert "if (inferenceProviders.length > 0) {" in render_agents_fn
    assert '"default"' not in parse_fn
    assert "'default'" not in parse_fn


@pytest.mark.anyio
async def test_agent_card_no_static_healthy_or_active_badge_derived() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]
    priority_section = render_agents_fn.split("agent-inference-priority")[1].split("agent-detail-text")[0]

    # Does not display deceptive status badges
    assert "HEALTHY" not in priority_section
    assert "ACTIVE" not in priority_section
    assert "AVAILABLE" not in priority_section
    assert "UP" not in priority_section
    assert "current provider" not in priority_section
    assert "selected provider" not in priority_section


@pytest.mark.anyio
async def test_agent_card_visible_text_clarifies_health_evaluated_per_task() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Truthful explanatory label
    assert '<span class="inference-priority-label">Inference priority</span>' in render_agents_fn
    assert '<span class="inference-priority-note">(health evaluated per task)</span>' in render_agents_fn


@pytest.mark.anyio
async def test_agent_card_provider_names_escaped() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Provider name is escaped with esc()
    assert '<span class="priority-name">${esc(providerName)}</span>' in render_agents_fn


@pytest.mark.anyio
async def test_agent_card_retrieval_provider_remains_separate_concept() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Retrieval tag remains distinct
    assert '<span class="provider-tag">Retrieval: ${esc(retrievalProvider)}</span>' in render_agents_fn
    # Not conflated with inference priority
    retrieval_block = render_agents_fn.split("const retrievalHtml")[1].split("const rawInference")[0]
    assert "Inference priority" not in retrieval_block


@pytest.mark.anyio
async def test_agent_card_arbitrarily_many_providers_supported_without_slice_or_count_limit() -> None:
    html = await dashboard()

    parse_fn = html.split("function parseInferenceProviders(")[1].split("function renderAgents(")[0]
    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # No slice(0, N) or hardcoded count limit
    assert "slice(" not in parse_fn
    assert "slice(" not in render_agents_fn.split("const rawInference")[1].split("agent-detail-text")[0]


@pytest.mark.anyio
async def test_agent_card_long_provider_names_wrap_without_truncation() -> None:
    html = await dashboard()

    priority_css = html.split(".agent-inference-priority {")[1].split(".timeline-list")[0]

    # Flex wrap and overflow wrap for responsive wrapping without truncation
    assert "flex-wrap: wrap;" in priority_css
    assert "overflow-wrap: anywhere;" in priority_css
    assert "text-overflow: ellipsis" not in priority_css


@pytest.mark.anyio
async def test_agent_card_increment_1_and_2_hooks_preserved() -> None:
    html = await dashboard()

    # Increment 1: Task-result metadata hooks
    assert 'id="task-inference-meta"' in html
    assert 'class="inference-meta-bar"' in html
    assert "renderInferenceMeta" in html
    assert "fetch(`/api/tasks/${encodeURIComponent(taskId)}/telemetry`)" in html

    # Increment 2: Fallback timeline hooks
    assert ".state-pill.fallback" in html
    assert ".timeline-entry.fallback" in html
    assert ".timeline-fallback-callout" in html
    assert "parseFallbackTransition" in html


@pytest.mark.anyio
async def test_agent_card_no_new_api_endpoint_or_polling_path() -> None:
    html = await dashboard()

    # Only existing polling mechanisms
    assert "setInterval(refreshSystem, 2500);" in html
    assert "fetch('/api/agents')" in html
    assert "fetch('/api/events?limit=25')" in html


@pytest.mark.anyio
async def test_agent_card_inference_provider_source_presence_semantics() -> None:
    html = await dashboard()

    render_agents_fn = html.split("function renderAgents(")[1].split("function parseFallbackTransition(")[0]

    # Validates property-presence check on a.providers
    assert "'inference_provider' in a.providers" in render_agents_fn
    assert "hasStructuredInference" in render_agents_fn
    assert "? a.providers.inference_provider" in render_agents_fn
    assert ": a.inference_provider;" in render_agents_fn

    # Verifies naive truthiness fallback is not used
    assert "provs.inference_provider || a.inference_provider" not in render_agents_fn


def test_agent_card_inference_provider_source_authority_resolution() -> None:
    from typing import Any

    # Deterministic simulation matching the exact property-presence authority semantics in renderAgents
    def resolve_raw_inference(agent: dict[str, Any]) -> Any:
        providers = agent.get("providers")
        has_structured_inference = (
            isinstance(providers, dict)
            and "inference_provider" in providers
        )
        return (
            providers["inference_provider"]
            if has_structured_inference
            else agent.get("inference_provider")
        )

    def parse_inference_providers(raw: Any) -> list[str]:
        if not raw or not isinstance(raw, str):
            return []
        parts = raw.split(",")
        return [trimmed for part in parts if (trimmed := part.strip())]

    # 1. Structured non-empty inference_provider wins over legacy
    agent_with_both = {
        "providers": {"inference_provider": "cloudflare,gemini"},
        "inference_provider": "stub",
    }
    raw = resolve_raw_inference(agent_with_both)
    assert raw == "cloudflare,gemini"
    assert parse_inference_providers(raw) == ["cloudflare", "gemini"]

    # 2. Explicitly empty structured inference_provider does NOT fall back to legacy
    agent_empty_structured = {
        "providers": {"inference_provider": ""},
        "inference_provider": "stub",
    }
    raw_empty = resolve_raw_inference(agent_empty_structured)
    assert raw_empty == ""
    assert parse_inference_providers(raw_empty) == []

    # 3. Whitespace-only structured inference_provider does NOT fall back to legacy
    agent_whitespace_structured = {
        "providers": {"inference_provider": "   "},
        "inference_provider": "stub",
    }
    raw_ws = resolve_raw_inference(agent_whitespace_structured)
    assert raw_ws == "   "
    assert parse_inference_providers(raw_ws) == []

    # 4. Null structured inference_provider does NOT fall back to legacy
    agent_null_structured = {
        "providers": {"inference_provider": None},
        "inference_provider": "stub",
    }
    raw_null = resolve_raw_inference(agent_null_structured)
    assert raw_null is None
    assert parse_inference_providers(raw_null) == []

    # 5. Malformed structured inference_provider does NOT fall back to legacy
    agent_malformed_structured = {
        "providers": {"inference_provider": 12345},
        "inference_provider": "stub",
    }
    raw_malformed = resolve_raw_inference(agent_malformed_structured)
    assert raw_malformed == 12345
    assert parse_inference_providers(raw_malformed) == []

    # 6. Legacy inference_provider is used only when structured inference_provider is absent
    agent_absent_in_providers = {
        "providers": {"research_executor": "tavily"},
        "inference_provider": "stub",
    }
    raw_legacy = resolve_raw_inference(agent_absent_in_providers)
    assert raw_legacy == "stub"
    assert parse_inference_providers(raw_legacy) == ["stub"]

    agent_no_providers_obj = {
        "inference_provider": "stub",
    }
    raw_legacy_no_provs = resolve_raw_inference(agent_no_providers_obj)
    assert raw_legacy_no_provs == "stub"
    assert parse_inference_providers(raw_legacy_no_provs) == ["stub"]


# ==============================================================================
# Issue #29: Display Agent Tool Usage in Prototype Console Tests
# ==============================================================================


@pytest.mark.anyio
async def test_timeline_tool_css_and_presentation_hooks_exist() -> None:
    html = await dashboard()

    # CSS hooks for tool timeline entries, callouts, and state pills
    assert ".timeline-entry.tool" in html
    assert ".timeline-entry:has(.timeline-tool-callout)" in html
    assert ".state-pill.tool" in html
    assert ".state-pill.tool-failed" in html
    assert ".timeline-tool-callout" in html
    assert ".timeline-tool-callout.tool-failed" in html
    assert ".timeline-tool-header" in html
    assert ".timeline-tool-identity" in html
    assert ".timeline-tool-name" in html
    assert ".timeline-tool-call-id" in html
    assert ".timeline-tool-badge" in html
    assert ".timeline-tool-badge.succeeded" in html
    assert ".timeline-tool-badge.failed" in html
    assert ".timeline-tool-meta" in html
    assert ".timeline-tool-meta .meta-val.error-code" in html


@pytest.mark.anyio
async def test_timeline_parse_tool_telemetry_structure_and_safety() -> None:
    html = await dashboard()

    assert "function parseToolTelemetry(" in html
    parse_tool_fn = html.split("function parseToolTelemetry(")[1].split("function parseFallbackTransition(")[0]

    # Catches parse error and returns null safely
    assert "catch {" in parse_tool_fn
    assert "return null;" in parse_tool_fn

    # Validates string JSON and object forms safely
    assert "JSON.parse(trimmed)" in parse_tool_fn
    assert "Array.isArray(payload)" in parse_tool_fn
    assert "payload === null" in parse_tool_fn

    # Validates required tool telemetry attributes
    assert "typeof payload.tool_name === 'string'" in parse_tool_fn
    assert "payload.tool_name.trim()" in parse_tool_fn
    assert "outcome !== 'succeeded' && outcome !== 'failed'" in parse_tool_fn
    assert "typeof payload.duration_ms === 'number'" in parse_tool_fn
    assert "Number.isFinite(payload.duration_ms)" in parse_tool_fn

    # Safely parses optional argument and result byte counts
    assert "typeof payload.argument_size_bytes === 'number'" in parse_tool_fn
    assert "Number.isInteger(payload.argument_size_bytes)" in parse_tool_fn
    assert "payload.argument_size_bytes >= 0" in parse_tool_fn
    assert "typeof payload.result_size_bytes === 'number'" in parse_tool_fn
    assert "Number.isInteger(payload.result_size_bytes)" in parse_tool_fn
    assert "payload.result_size_bytes >= 0" in parse_tool_fn

    # Safely parses error_code without arbitrary message
    assert "typeof payload.error_code === 'string'" in parse_tool_fn


@pytest.mark.anyio
async def test_timeline_tool_render_events_state_pill_not_idle() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Tool events with state=None are distinctly mapped to tool/tool:failed rather than idle
    assert "const toolTelem = parseToolTelemetry(e.tool_execution_telemetry);" in render_events_fn
    assert "const isTool = toolTelem !== null;" in render_events_fn
    assert "if (isTool) {" in render_events_fn
    assert "stateClass = isFailed ? 'tool-failed' : 'tool';" in render_events_fn
    assert "displayState = isFailed ? 'tool:failed' : 'tool';" in render_events_fn


@pytest.mark.anyio
async def test_timeline_tool_render_events_success_and_metadata_presentation() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Tool callout rendering hooks
    assert '<div class="timeline-tool-callout' in render_events_fn
    assert '<span class="timeline-tool-name">${esc(toolTelem.tool_name)}</span>' in render_events_fn
    assert '<span class="timeline-tool-badge ${isFailed ? \'failed\' : \'succeeded\'}">${esc(toolTelem.outcome)}</span>' in render_events_fn
    assert '<span class="meta-label">Duration:</span>' in render_events_fn
    assert '<span class="meta-val">${esc(formatDuration(toolTelem.duration_ms))}</span>' in render_events_fn

    # Byte counts rendered when present
    assert "if (toolTelem.argument_size_bytes !== null) {" in render_events_fn
    assert '<span class="meta-label">Args:</span>' in render_events_fn
    assert '<span class="meta-val">${toolTelem.argument_size_bytes} B</span>' in render_events_fn
    assert "if (toolTelem.result_size_bytes !== null) {" in render_events_fn
    assert '<span class="meta-label">Result:</span>' in render_events_fn
    assert '<span class="meta-val">${toolTelem.result_size_bytes} B</span>' in render_events_fn


@pytest.mark.anyio
async def test_timeline_tool_render_events_failure_and_error_code() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Failed outcome includes error code when present
    assert "if (isFailed && toolTelem.error_code) {" in render_events_fn
    assert '<span class="meta-label">Error:</span>' in render_events_fn
    assert '<span class="meta-val error-code">${esc(toolTelem.error_code)}</span>' in render_events_fn


@pytest.mark.anyio
async def test_timeline_tool_task_correlation_and_absence_handling() -> None:
    html = await dashboard()

    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Uses effective task ID and omits tag when absent without rendering undefined/null
    assert "const effectiveTaskId = (typeof e.task_id === 'string' && e.task_id.trim())" in render_events_fn
    assert "Task: undefined" not in render_events_fn
    assert "Task: null" not in render_events_fn


@pytest.mark.anyio
async def test_timeline_tool_security_sentinels_never_expected_or_rendered() -> None:
    html = await dashboard()

    parse_tool_fn = html.split("function parseToolTelemetry(")[1].split("function parseFallbackTransition(")[0]
    render_events_fn = html.split("function renderEvents(")[1].split("// --- Lifecycle Cleanups ---")[0]

    # Verifies raw argument/result/exception fields are not extracted
    assert "payload.arguments" not in parse_tool_fn
    assert "payload.output" not in parse_tool_fn
    assert "payload.results" not in parse_tool_fn
    assert "payload.result_value" not in parse_tool_fn
    assert "payload.exception" not in parse_tool_fn
    assert "payload.stack" not in parse_tool_fn
    assert "payload.traceback" not in parse_tool_fn
    assert "payload.prompt" not in parse_tool_fn

    # Verifies callout HTML does not display raw payload or detail as tool data
    assert "toolTelem.arguments" not in render_events_fn
    assert "toolTelem.results" not in render_events_fn
    assert "toolTelem.output" not in render_events_fn
    assert "toolTelem.exception" not in render_events_fn
    assert "toolTelem.stack" not in render_events_fn


@pytest.mark.anyio
async def test_api_events_serves_tool_execution_telemetry_success() -> None:
    from agent_contracts import AgentEvent, ToolExecutionTelemetry

    telemetry = ToolExecutionTelemetry(
        tool_name="web_search",
        agent_id="research-agent-1",
        call_id="call-telemetry-success-1",
        duration_ms=14.5,
        outcome="succeeded",
        argument_size_bytes=42,
        result_size_bytes=256,
        task_id="task-tool-success-1",
    )
    event = AgentEvent.create(
        agent_id="research-agent-1",
        state=None,
        detail="Tool execution telemetry",
        task_id=telemetry.task_id,
        tool_execution_telemetry=telemetry,
    )
    fake_reader = FakeStateReader(events_data=[event.to_dict()])
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    res = await events(request=req, limit=5)

    assert len(res) == 1
    ev = res[0]
    assert ev["task_id"] == "task-tool-success-1"
    assert ev.get("state") is None
    telem_dict = (
        json.loads(ev["tool_execution_telemetry"])
        if isinstance(ev["tool_execution_telemetry"], str)
        else ev["tool_execution_telemetry"]
    )
    assert telem_dict["tool_name"] == "web_search"
    assert telem_dict["agent_id"] == "research-agent-1"
    assert telem_dict["call_id"] == "call-telemetry-success-1"
    assert telem_dict["outcome"] == "succeeded"
    assert telem_dict["duration_ms"] == 14.5
    assert telem_dict["argument_size_bytes"] == 42
    assert telem_dict["result_size_bytes"] == 256
    assert "error_code" not in telem_dict


@pytest.mark.anyio
async def test_api_events_serves_tool_execution_telemetry_failure_with_error_code() -> None:
    from agent_contracts import AgentEvent, ToolErrorCode, ToolExecutionTelemetry

    telemetry = ToolExecutionTelemetry(
        tool_name="database_query",
        agent_id="worker-1",
        call_id="call-telemetry-fail-2",
        duration_ms=500.0,
        outcome="failed",
        argument_size_bytes=100,
        result_size_bytes=None,
        task_id="task-tool-fail-2",
        error_code=ToolErrorCode.TIMEOUT,
    )
    event = AgentEvent.create(
        agent_id="worker-1",
        state=None,
        detail="Tool execution telemetry",
        task_id=telemetry.task_id,
        tool_execution_telemetry=telemetry,
    )
    fake_reader = FakeStateReader(events_data=[event.to_dict()])
    injected_store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=injected_store,
        dispatcher=MockAtomicDispatcher(injected_store),
        state_reader=fake_reader,
    )
    req = Request({"type": "http", "app": app})
    res = await events(request=req, limit=5)

    assert len(res) == 1
    ev = res[0]
    assert ev["task_id"] == "task-tool-fail-2"
    assert ev.get("state") is None
    telem_dict = (
        json.loads(ev["tool_execution_telemetry"])
        if isinstance(ev["tool_execution_telemetry"], str)
        else ev["tool_execution_telemetry"]
    )
    assert telem_dict["tool_name"] == "database_query"
    assert telem_dict["agent_id"] == "worker-1"
    assert telem_dict["outcome"] == "failed"
    assert telem_dict["duration_ms"] == 500.0
    assert telem_dict["argument_size_bytes"] == 100
    assert telem_dict["result_size_bytes"] is None
    assert telem_dict["error_code"] == "timeout"


def _make_terminal_outcome(
    task_id: str,
    terminal_status: str = "completed",
    completed_at: str = "2026-11-28T12:00:00.000000Z",
    bound_agent_id: str = "analysis-agent-1",
    runtime_principal_id: str = "principal-analysis-1",
    safe_summary: str = "Analysis task completed.",
    failure_code: str | None = None,
):
    import hashlib

    from agent_contracts import TerminalOutcome, derive_terminal_outcome_id

    fp = hashlib.sha256(task_id.encode("utf-8")).hexdigest()
    return TerminalOutcome(
        outcome_id=derive_terminal_outcome_id(fp),
        task_id=task_id,
        assignment_id=f"asgn-{task_id}",
        completion_command_id=f"cmd-{task_id}",
        semantic_fingerprint=fp,
        runtime_principal_id=runtime_principal_id,
        bound_agent_id=bound_agent_id,
        execution_kind="delegated_child",
        terminal_status=terminal_status,
        safe_summary=safe_summary,
        completed_at=completed_at,
        failure_code=failure_code,
    )


def _make_deadline_derivation(count: int, accepted_at: str):
    from agent_contracts import derive_wave_deadline

    return derive_wave_deadline(
        work_complexity="medium",
        uncertainty_level="low",
        required_child_count=count,
        planned_parallelism=count,
        min_duration_seconds=60,
        max_duration_seconds=600,
        accepted_at=accepted_at,
    )


@pytest.mark.anyio
async def test_presentation_task_collaboration_endpoint_non_collaborative() -> None:
    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root non-collaborative task")
    await store.register_root_task(root)

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    res = await task_collaboration(root.task_id, request=req)
    assert res == {
        "parent_task_id": root.task_id,
        "parent_status": "pending_dispatch",
        "has_collaboration": False,
        "continuation_version": None,
        "continuation_state": None,
        "wave_id": None,
        "barrier_policy": None,
        "wave_resolution": None,
        "children": [],
        "contributions": [],
        "required_success": None,
    }


@pytest.mark.anyio
async def test_presentation_task_collaboration_endpoint_unresolved_wave() -> None:
    from agent_contracts import (
        AcceptedDelegationWave,
        TaskContinuationV2,
    )
    from agent_contracts import (
        TaskInput as ContractTaskInput,
    )

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root collaborative parent task")
    await store.register_root_task(root)
    store.statuses[root.task_id] = "waiting_for_children"

    wave_id = "wave-test-123"
    child1_id = "child-1-sec"
    child2_id = "child-2-rel"
    child3_id = "child-3-ops"
    children_tuple = (child1_id, child2_id, child3_id)

    # Store inputs with intents
    store.inputs[(child1_id, 1)] = ContractTaskInput(
        task_id=child1_id, prompt="Security analysis", created_at=root.created_at
    )
    store.inputs[(child2_id, 1)] = ContractTaskInput(
        task_id=child2_id, prompt="Reliability analysis", created_at=root.created_at
    )
    store.inputs[(child3_id, 1)] = ContractTaskInput(
        task_id=child3_id, prompt="Operations and capacity analysis", created_at=root.created_at
    )

    # Child statuses
    store.statuses[child1_id] = "completed"
    store.terminal_outcomes[child1_id] = _make_terminal_outcome(
        child1_id, terminal_status="completed", completed_at=root.created_at
    )
    store.statuses[child2_id] = "working"
    store.statuses[child3_id] = "pending"

    # Continuation v2
    continuation = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="active",
        wave_resolution=None,
    )
    store.continuations[(root.task_id, 2)] = continuation
    store.latest_continuation[root.task_id] = 2

    # Accepted delegation wave
    deadline_deriv = _make_deadline_derivation(3, root.created_at)
    accepted_wave = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline_deriv,
        accepted_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
    )
    store.accepted_waves[(root.task_id, wave_id)] = accepted_wave

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    res = await task_collaboration(root.task_id, request=req)
    assert res["parent_task_id"] == root.task_id
    assert res["parent_status"] == "waiting_for_children"
    assert res["has_collaboration"] is True
    assert res["continuation_version"] == 2
    assert res["continuation_state"] == "active"
    assert res["wave_id"] == wave_id
    assert res["barrier_policy"] == "WAIT_ALL"
    assert res["wave_resolution"] is None
    assert len(res["children"]) == 3
    assert res["children"][0] == {
        "task_id": child1_id,
        "intent": "Security analysis",
        "status": "completed",
        "terminal_status": "completed",
    }
    assert res["children"][1] == {
        "task_id": child2_id,
        "intent": "Reliability analysis",
        "status": "working",
        "terminal_status": None,
    }
    assert res["children"][2] == {
        "task_id": child3_id,
        "intent": "Operations and capacity analysis",
        "status": "pending",
        "terminal_status": None,
    }
    # Unresolved waves stay lifecycle-only: no contribution section
    assert res["contributions"] == []
    assert res["required_success"] is None


@pytest.mark.anyio
async def test_presentation_task_collaboration_endpoint_resolved_satisfied_and_resumable() -> None:
    from agent_contracts import (
        RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        AcceptedDelegationWave,
        RequiredCapabilityRecord,
        ResolvedDelegationWave,
        TaskContinuationV2,
        TaskResult,
    )
    from agent_contracts import (
        TaskInput as ContractTaskInput,
    )
    from orchestrator.domain.task import TaskLineage

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)
    store.statuses[root.task_id] = "resumable"

    wave_id = "wave-res-456"
    child1_id = "child-1"
    child2_id = "child-2"
    child3_id = "child-3"
    children_tuple = (child1_id, child2_id, child3_id)

    child_outcomes: dict[str, dict[str, str | None]] = {}
    for cid in children_tuple:
        store.inputs[(cid, 1)] = ContractTaskInput(
            task_id=cid, prompt=f"Intent for {cid}", created_at=root.created_at
        )
        store.statuses[cid] = "completed"
        outcome = _make_terminal_outcome(
            cid, terminal_status="completed", completed_at=root.created_at
        )
        store.terminal_outcomes[cid] = outcome
        store.canonical_results[cid] = TaskResult(
            task_id=cid,
            output=f"Output for {cid}.",
            status="completed",
            acknowledged=True,
        )
        store.required_capabilities[cid] = RequiredCapabilityRecord(
            task_id=cid,
            required_capability="analysis",
            created_at=root.created_at,
            version=1,
        )
        store.lineages[cid] = TaskLineage(
            task_id=cid,
            root_task_id=root.task_id,
            parent_task_id=root.task_id,
        )
        child_outcomes[cid] = {"status": "completed", "outcome_id": outcome.outcome_id}

    continuation = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="released",
        wave_resolution="SATISFIED",
    )
    store.continuations[(root.task_id, 2)] = continuation
    store.latest_continuation[root.task_id] = 2

    deadline_deriv = _make_deadline_derivation(3, root.created_at)
    accepted_wave = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline_deriv,
        accepted_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
    )
    store.accepted_waves[(root.task_id, wave_id)] = accepted_wave

    resolved_wave = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        accepted_at=root.created_at,
        accepted_wave_fingerprint="a" * 64,
        barrier_policy="WAIT_ALL",
        resolution="SATISFIED",
        resolved_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
        deadline_policy_id="deterministic_bounded_baseline_v1",
        deadline_policy_version=1,
        completed_count=3,
        terminal_count=3,
        unresolved_count=0,
        child_outcomes=child_outcomes,
        residual_child_task_ids=(),
        triggering_child_task_id=child1_id,
        triggering_assignment_id=f"asgn-{child1_id}",
        triggering_fencing_epoch=1,
    )
    store.resolved_waves[(root.task_id, wave_id)] = resolved_wave

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    res = await task_collaboration(root.task_id, request=req)
    assert res["parent_task_id"] == root.task_id
    assert res["parent_status"] == "resumable"
    assert res["has_collaboration"] is True
    assert res["continuation_version"] == 2
    assert res["continuation_state"] == "released"
    assert res["wave_id"] == wave_id
    assert res["barrier_policy"] == "WAIT_ALL"
    assert res["wave_resolution"] == "SATISFIED"
    assert len(res["children"]) == 3
    for c in res["children"]:
        assert c["status"] == "completed"
        assert c["terminal_status"] == "completed"
    # Structured contributions mirror required membership order
    assert res["required_success"] is None
    assert [c["child_task_id"] for c in res["contributions"]] == list(children_tuple)
    for contrib in res["contributions"]:
        assert contrib["required_capability"] == "analysis"
        assert contrib["status"] == "completed"
        assert contrib["result_output"] == f"Output for {contrib['child_task_id']}."
        assert "failure_summary" not in contrib


@pytest.mark.anyio
async def test_presentation_task_collaboration_endpoint_residual_closed_child() -> None:
    from agent_contracts import (
        RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        AcceptedDelegationWave,
        RequiredCapabilityRecord,
        ResolvedDelegationWave,
        TaskContinuationV2,
        TaskResult,
    )
    from agent_contracts import (
        TaskInput as ContractTaskInput,
    )
    from orchestrator.domain.task import TaskLineage

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)
    store.statuses[root.task_id] = "resumable"

    wave_id = "wave-partial-789"
    child1_id = "child-c1"
    child2_id = "child-c2"
    child3_id = "child-c3"
    children_tuple = (child1_id, child2_id, child3_id)

    child_outcomes: dict[str, dict[str, str | None]] = {}

    # child 1 completed
    store.inputs[(child1_id, 1)] = ContractTaskInput(
        task_id=child1_id, prompt="Intent 1", created_at=root.created_at
    )
    store.statuses[child1_id] = "completed"
    outcome1 = _make_terminal_outcome(
        child1_id, terminal_status="completed", completed_at=root.created_at
    )
    store.terminal_outcomes[child1_id] = outcome1
    store.canonical_results[child1_id] = TaskResult(
        task_id=child1_id,
        output="Output for child-c1.",
        status="completed",
        acknowledged=True,
    )
    child_outcomes[child1_id] = {"status": "completed", "outcome_id": outcome1.outcome_id}

    # child 2 completed
    store.inputs[(child2_id, 1)] = ContractTaskInput(
        task_id=child2_id, prompt="Intent 2", created_at=root.created_at
    )
    store.statuses[child2_id] = "completed"
    outcome2 = _make_terminal_outcome(
        child2_id, terminal_status="completed", completed_at=root.created_at
    )
    store.terminal_outcomes[child2_id] = outcome2
    store.canonical_results[child2_id] = TaskResult(
        task_id=child2_id,
        output="Output for child-c2.",
        status="completed",
        acknowledged=True,
    )
    child_outcomes[child2_id] = {"status": "completed", "outcome_id": outcome2.outcome_id}

    # child 3 residual closed
    store.inputs[(child3_id, 1)] = ContractTaskInput(
        task_id=child3_id, prompt="Intent 3", created_at=root.created_at
    )
    store.statuses[child3_id] = "ended / barrier_resolved"
    child_outcomes[child3_id] = {"status": "ended / barrier_resolved", "outcome_id": None}

    for cid in children_tuple:
        store.required_capabilities[cid] = RequiredCapabilityRecord(
            task_id=cid,
            required_capability="analysis",
            created_at=root.created_at,
            version=1,
        )
        store.lineages[cid] = TaskLineage(
            task_id=cid,
            root_task_id=root.task_id,
            parent_task_id=root.task_id,
        )

    continuation = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="released",
        wave_resolution="SATISFIED",
    )
    store.continuations[(root.task_id, 2)] = continuation
    store.latest_continuation[root.task_id] = 2

    deadline_deriv = _make_deadline_derivation(3, root.created_at)
    accepted_wave = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 3},
        deadline_derivation=deadline_deriv,
        accepted_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
    )
    store.accepted_waves[(root.task_id, wave_id)] = accepted_wave

    resolved_wave = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        accepted_at=root.created_at,
        accepted_wave_fingerprint="a" * 64,
        barrier_policy="PARTIAL",
        required_success_fraction={"numerator": 2, "denominator": 3},
        resolution="SATISFIED",
        resolved_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
        deadline_policy_id="deterministic_bounded_baseline_v1",
        deadline_policy_version=1,
        completed_count=2,
        terminal_count=2,
        unresolved_count=1,
        child_outcomes=child_outcomes,
        residual_child_task_ids=(child3_id,),
        residual_disposition="ended / barrier_resolved",
        triggering_child_task_id=child1_id,
        triggering_assignment_id=f"asgn-{child1_id}",
        triggering_fencing_epoch=1,
    )
    store.resolved_waves[(root.task_id, wave_id)] = resolved_wave

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    res = await task_collaboration(root.task_id, request=req)
    assert res["children"][2] == {
        "task_id": child3_id,
        "intent": "Intent 3",
        "status": "ended / barrier_resolved",
        "terminal_status": None,
    }
    assert res["required_success"] == "2/3"
    contribs = {c["child_task_id"]: c for c in res["contributions"]}
    assert contribs[child3_id]["status"] == "ended / barrier_resolved"
    assert "outcome_id" not in contribs[child3_id]
    assert "result_output" not in contribs[child3_id]


@pytest.mark.anyio
async def test_presentation_task_collaboration_endpoint_not_found_and_validation() -> None:
    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    # Unknown task -> 404
    with pytest.raises(HTTPException) as exc_404:
        await task_collaboration("unknown-id-xyz", request=req)
    assert exc_404.value.status_code == 404
    assert "not found" in exc_404.value.detail.lower()

    # Whitespace task -> 400
    with pytest.raises(HTTPException) as exc_400:
        await task_collaboration("   ", request=req)
    assert exc_400.value.status_code == 400


@pytest.mark.anyio
async def test_presentation_task_collaboration_endpoint_data_minimization() -> None:
    from agent_contracts import (
        RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        AcceptedDelegationWave,
        RequiredCapabilityRecord,
        ResolvedDelegationWave,
        TaskContinuationV2,
        TaskResult,
    )
    from agent_contracts import (
        TaskInput as ContractTaskInput,
    )
    from orchestrator.domain.task import TaskLineage

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root task for minimization check")
    await store.register_root_task(root)
    store.statuses[root.task_id] = "resumable"

    wave_id = "wave-minimization"
    child_id = "child-min-1"
    child2_id = "child-min-2"
    children_tuple = (child_id, child2_id)

    child_outcomes: dict[str, dict[str, str | None]] = {}
    for cid, prompt in (
        (child_id, "Minimization intent"),
        (child2_id, "Second minimization intent"),
    ):
        store.inputs[(cid, 1)] = ContractTaskInput(
            task_id=cid, prompt=prompt, created_at=root.created_at
        )
        store.statuses[cid] = "completed"
        outcome = _make_terminal_outcome(
            cid,
            terminal_status="completed",
            completed_at=root.created_at,
            safe_summary="A safe summary that must be omitted",
            runtime_principal_id="principal-analysis-1",
        )
        store.terminal_outcomes[cid] = outcome
        store.canonical_results[cid] = TaskResult(
            task_id=cid,
            output=f"Output for {cid}.",
            status="completed",
            acknowledged=True,
            sources=[{"url": "https://example.com/evidence"}],
        )
        store.required_capabilities[cid] = RequiredCapabilityRecord(
            task_id=cid,
            required_capability="analysis",
            created_at=root.created_at,
            version=1,
        )
        store.lineages[cid] = TaskLineage(
            task_id=cid,
            root_task_id=root.task_id,
            parent_task_id=root.task_id,
        )
        child_outcomes[cid] = {"status": "completed", "outcome_id": outcome.outcome_id}

    continuation = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="released",
        wave_resolution="SATISFIED",
    )
    store.continuations[(root.task_id, 2)] = continuation
    store.latest_continuation[root.task_id] = 2

    deadline_deriv = _make_deadline_derivation(2, root.created_at)
    accepted_wave = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline_deriv,
        accepted_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
    )
    store.accepted_waves[(root.task_id, wave_id)] = accepted_wave

    resolved_wave = ResolvedDelegationWave(
        version=RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        accepted_at=root.created_at,
        accepted_wave_fingerprint="a" * 64,
        barrier_policy="WAIT_ALL",
        resolution="SATISFIED",
        resolved_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
        deadline_policy_id="deterministic_bounded_baseline_v1",
        deadline_policy_version=1,
        completed_count=2,
        terminal_count=2,
        unresolved_count=0,
        child_outcomes=child_outcomes,
        residual_child_task_ids=(),
        triggering_child_task_id=child_id,
        triggering_assignment_id=f"asgn-{child_id}",
        triggering_fencing_epoch=1,
    )
    store.resolved_waves[(root.task_id, wave_id)] = resolved_wave

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    res = await task_collaboration(root.task_id, request=req)
    res_str = json.dumps(res)

    # Excluded fields must not be present
    forbidden_terms = [
        "principal-analysis-1",
        "analysis-agent-1",
        "assignment_proof",
        "proof_digest",
        "fencing_epoch",
        "semantic_fingerprint",
        "proposal_fingerprint",
        "safe_summary",
        "task.fence",
        "task.claim",
        "delegation_grant",
        "deadline_derivation",
        "effective_timeout_seconds",
    ]
    for term in forbidden_terms:
        assert term not in res_str, f"Forbidden term '{term}' leaked in collaboration response"

    # Only approved top-level keys
    approved_keys = {
        "parent_task_id",
        "parent_status",
        "has_collaboration",
        "continuation_version",
        "continuation_state",
        "wave_id",
        "barrier_policy",
        "wave_resolution",
        "children",
        "contributions",
        "required_success",
    }
    assert set(res.keys()) == approved_keys
    child_approved_keys = {"task_id", "intent", "status", "terminal_status"}
    for child in res["children"]:
        assert set(child.keys()) == child_approved_keys
    contribution_approved_keys = {
        "child_task_id",
        "required_capability",
        "status",
        "outcome_id",
        "result_output",
        "sources",
    }
    for contrib in res["contributions"]:
        assert set(contrib.keys()) == contribution_approved_keys


@pytest.mark.anyio
async def test_presentation_task_collaboration_asgi_route() -> None:
    import httpx

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root task for ASGI route test")
    await store.register_root_task(root)

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # 1. 200 for existing task
        res_200 = await client.get(f"/api/tasks/{root.task_id}/collaboration")
        assert res_200.status_code == 200
        data = res_200.json()
        assert data["parent_task_id"] == root.task_id
        assert data["has_collaboration"] is False

        # 2. 404 for unknown task
        res_404 = await client.get("/api/tasks/unknown-task-id-abc/collaboration")
        assert res_404.status_code == 404
        assert "not found" in res_404.json()["detail"].lower()


def test_dashboard_html_contains_collaboration_elements() -> None:
    from pathlib import Path

    index_path = Path("services/orchestrator/src/orchestrator/presentation/index.html")
    content = index_path.read_text(encoding="utf-8")

    # Card and container exist
    assert 'id="collaboration-card"' in content
    assert 'id="collab-content"' in content
    assert 'class="card collab-card"' in content

    # Copy describes lifecycle plus specialist contributions (#37)
    assert "Authoritative delegation lifecycle and specialist contributions." in content
    assert "remain deferred to Issue #35" not in content

    # Structured contribution rendering exists and stays read-only
    assert "capability=" in content
    assert "<details" in content
    assert "renderContributionDetail" in content
    assert "No child result was produced (dispatch_failed)." in content
    assert "Closed at barrier resolution without contribution." in content
    assert "Required success:" in content
    # The browser only uses the public projection, never runtime endpoints
    assert "continuation-context" not in content
    assert "X-Assignment-Proof" not in content
    assert "Bearer " not in content

    # Polling integration with task result polling
    assert "fetchTaskCollaboration(taskId)" in content
    assert "/api/tasks/${encodeURIComponent(taskId)}/collaboration" in content

    # CSS classes exist
    assert ".collab-child-item" in content
    assert ".collab-tree-connector" in content
    assert ".badge-waiting" in content
    assert ".badge-resumable" in content


def test_dashboard_html_collaboration_labels_and_distinctions() -> None:
    from pathlib import Path

    index_path = Path("services/orchestrator/src/orchestrator/presentation/index.html")
    content = index_path.read_text(encoding="utf-8")

    # Distinguishes Parent Resumable from Research Resumed (Executing)
    assert "'Parent Resumable'" in content
    assert "'Research Resumed (Executing)'" in content

    # Shows Parent Resumable only when parent_status is strictly resumable
    assert "s === 'resumable'" in content
    # Does not allow cState === 'released' to grant Parent Resumable
    assert "cState === 'released' && s !== 'working'" not in content

    # Only calls Research Resumed when working under continuation v2
    assert "s === 'working'" in content
    assert "cVer >= 2" in content

    # Residual status matches exact authoritative string
    assert "s === 'ended / barrier_resolved'" in content
    assert "s.includes('barrier_resolved')" not in content

    # Dispatch failure has an exact badge without inventing vocabulary
    assert "s === 'dispatch_failed'" in content
    assert "'Dispatch Failed'" in content

    # Unknown intent fallback
    assert "'Unknown intent'" in content
    assert "'Analysis sibling'" not in content

    # No forbidden/invented vocabulary in collaboration mapping logic
    # In mapParentStatusBadge, mapChildStatusBadge, mapWaveResolutionBadge
    assert "text: 'Claimed'" not in content
    assert "r === 'FAILED'" not in content
    assert "r === 'EXPIRED'" not in content
    assert "t === 'succeeded'" not in content
    assert "t === 'rejected'" not in content

    # Does not infer state from AgentEvent strings in collaboration lifecycle
    assert "function renderCollaborationLifecycle(data)" in content
    assert "function mapChildStatusBadge(status, terminalStatus)" in content


@pytest.mark.anyio
async def test_presentation_task_collaboration_corrupt_version_2_missing_continuation() -> None:
    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)
    store.latest_continuation[root.task_id] = 2

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=req)
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_presentation_task_collaboration_corrupt_version_2_wrong_continuation_type() -> None:
    from agent_contracts import TaskContinuation

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)
    store.latest_continuation[root.task_id] = 2
    store.continuations[(root.task_id, 2)] = TaskContinuation(
        parent_task_id=root.task_id,
        child_task_id="child-dummy",
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
    )

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=req)
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_presentation_task_collaboration_corrupt_v2_missing_accepted_wave() -> None:
    from agent_contracts import TaskContinuationV2

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)
    store.latest_continuation[root.task_id] = 2
    store.continuations[(root.task_id, 2)] = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id="wave-missing-accepted",
        required_child_task_ids=("child-1",),
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="active",
        wave_resolution=None,
    )

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=req)
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_presentation_task_collaboration_corrupt_existing_parent_missing_status() -> None:
    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)
    # Delete parent status while lineage and input remain
    del store.statuses[root.task_id]

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=req)
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_presentation_task_collaboration_corrupt_missing_child_status() -> None:
    from agent_contracts import (
        AcceptedDelegationWave,
        TaskContinuationV2,
    )
    from agent_contracts import (
        TaskInput as ContractTaskInput,
    )

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)

    wave_id = "wave-missing-child-status"
    child_id = "child-1"
    children_tuple = (child_id,)

    # Task input exists for child, but status is missing
    store.inputs[(child_id, 1)] = ContractTaskInput(
        task_id=child_id, prompt="Some intent", created_at=root.created_at
    )
    # store.statuses[child_id] is deliberately absent

    store.continuations[(root.task_id, 2)] = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="active",
        wave_resolution=None,
    )
    store.latest_continuation[root.task_id] = 2

    deadline_deriv = _make_deadline_derivation(1, root.created_at)
    store.accepted_waves[(root.task_id, wave_id)] = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline_deriv,
        accepted_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
    )

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=req)
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
async def test_presentation_task_collaboration_corrupt_missing_child_task_input() -> None:
    from agent_contracts import (
        AcceptedDelegationWave,
        TaskContinuationV2,
    )

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create("Root parent task")
    await store.register_root_task(root)

    wave_id = "wave-missing-child-input"
    child_id = "child-1"
    children_tuple = (child_id,)

    # Status exists for child, but TaskInput v1 is missing
    store.statuses[child_id] = "pending"
    # store.inputs[(child_id, 1)] is deliberately absent

    store.continuations[(root.task_id, 2)] = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state="active",
        wave_resolution=None,
    )
    store.latest_continuation[root.task_id] = 2

    deadline_deriv = _make_deadline_derivation(1, root.created_at)
    store.accepted_waves[(root.task_id, wave_id)] = AcceptedDelegationWave(
        wave_id=wave_id,
        parent_task_id=root.task_id,
        required_child_task_ids=children_tuple,
        barrier_policy="WAIT_ALL",
        deadline_derivation=deadline_deriv,
        accepted_at=root.created_at,
        wave_deadline=deadline_deriv.wave_deadline,
    )

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    with pytest.raises(HTTPException) as exc_info:
        await task_collaboration(root.task_id, request=req)
    assert exc_info.value.status_code == 500
    assert exc_info.value.detail == "Authoritative record corruption detected"


@pytest.mark.anyio
@pytest.mark.parametrize("resolution", ["UNSATISFIABLE", "TIMED_OUT", "CANCELLED", "SATISFIED"])
async def test_presentation_task_collaboration_wave_resolutions_pass_through_exact(resolution: str) -> None:
    from agent_contracts import (
        RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        AcceptedDelegationWave,
        RequiredCapabilityRecord,
        ResolvedDelegationWave,
        TaskContinuationV2,
        TaskResult,
    )
    from agent_contracts import (
        TaskInput as ContractTaskInput,
    )
    from orchestrator.domain.task import TaskLineage

    store = InMemoryAuthoritativeTaskStore()
    root = TaskRequested.create(f"Root parent task for resolution {resolution}")
    await store.register_root_task(root)

    # Production-valid per-resolution fixtures (v2 snapshot, membership ≥ 2):
    # SATISFIED/WAIT_ALL all terminal; TIMED_OUT/CANCELLED carry residuals;
    # UNSATISFIABLE requires PARTIAL with an unreachable threshold.
    if resolution == "UNSATISFIABLE":
        barrier_policy = "PARTIAL"
        fraction: dict[str, int] | None = {"numerator": 2, "denominator": 3}
        child_specs = [
            ("child-1", "failed"),
            ("child-2", "claim_timed_out"),
            ("child-3", "ended / barrier_resolved"),
        ]
        state = "released"
    elif resolution in ("TIMED_OUT", "CANCELLED"):
        barrier_policy = "WAIT_ALL"
        fraction = None
        child_specs = [
            ("child-1", "completed"),
            ("child-2", "ended / barrier_resolved"),
        ]
        state = "released" if resolution == "TIMED_OUT" else "closed"
    else:
        barrier_policy = "WAIT_ALL"
        fraction = None
        child_specs = [
            ("child-1", "completed"),
            ("child-2", "completed"),
        ]
        state = "released"

    wave_id = f"wave-res-{resolution.lower()}"
    children_tuple = tuple(cid for cid, _ in child_specs)

    child_outcomes: dict[str, dict[str, str | None]] = {}
    for cid, status in child_specs:
        store.inputs[(cid, 1)] = ContractTaskInput(
            task_id=cid, prompt=f"Intent for {cid}", created_at=root.created_at
        )
        store.statuses[cid] = status
        if status != "ended / barrier_resolved":
            from agent_contracts import (
                CLAIM_TIMED_OUT_SAFE_SUMMARY,
                SAFE_COMPLETION_SUMMARIES,
            )

            if status == "claim_timed_out":
                outcome_kwargs: dict = {
                    "safe_summary": CLAIM_TIMED_OUT_SAFE_SUMMARY,
                }
            elif status == "failed":
                outcome_kwargs = {
                    "safe_summary": SAFE_COMPLETION_SUMMARIES["EXECUTION_FAILED"],
                    "failure_code": "EXECUTION_FAILED",
                }
            else:
                outcome_kwargs = {}
            outcome = _make_terminal_outcome(
                cid,
                terminal_status=status,
                completed_at=root.created_at,
                **outcome_kwargs,
            )
            store.terminal_outcomes[cid] = outcome
            if status == "completed":
                store.canonical_results[cid] = TaskResult(
                    task_id=cid,
                    output=f"Output for {cid}.",
                    status="completed",
                    acknowledged=True,
                )
            child_outcomes[cid] = {"status": status, "outcome_id": outcome.outcome_id}
        else:
            child_outcomes[cid] = {"status": status, "outcome_id": None}
        store.required_capabilities[cid] = RequiredCapabilityRecord(
            task_id=cid,
            required_capability="analysis",
            created_at=root.created_at,
            version=1,
        )
        store.lineages[cid] = TaskLineage(
            task_id=cid,
            root_task_id=root.task_id,
            parent_task_id=root.task_id,
        )

    continuation = TaskContinuationV2(
        parent_task_id=root.task_id,
        wave_id=wave_id,
        required_child_task_ids=children_tuple,
        created_at=root.created_at,
        updated_at=root.created_at,
        continuation_version=2,
        state=state,
        wave_resolution=resolution if resolution != "CANCELLED" else None,
    )
    store.continuations[(root.task_id, 2)] = continuation
    store.latest_continuation[root.task_id] = 2

    deadline_deriv = _make_deadline_derivation(len(children_tuple), root.created_at)
    accepted_kwargs: dict = {
        "wave_id": wave_id,
        "parent_task_id": root.task_id,
        "required_child_task_ids": children_tuple,
        "barrier_policy": barrier_policy,
        "deadline_derivation": deadline_deriv,
        "accepted_at": root.created_at,
        "wave_deadline": deadline_deriv.wave_deadline,
    }
    if fraction is not None:
        accepted_kwargs["required_success_fraction"] = fraction
    store.accepted_waves[(root.task_id, wave_id)] = AcceptedDelegationWave(
        **accepted_kwargs
    )
    completed_count = sum(1 for _, s in child_specs if s == "completed")
    terminal_count = sum(1 for _, s in child_specs if s != "ended / barrier_resolved")
    residual_ids = tuple(cid for cid, s in child_specs if s == "ended / barrier_resolved")
    resolved_kwargs: dict = {
        "version": RESOLVED_DELEGATION_WAVE_V2_CONTRACT_VERSION,
        "wave_id": wave_id,
        "parent_task_id": root.task_id,
        "required_child_task_ids": children_tuple,
        "accepted_at": root.created_at,
        "accepted_wave_fingerprint": "a" * 64,
        "barrier_policy": barrier_policy,
        "resolution": resolution,
        "resolved_at": root.created_at,
        "wave_deadline": deadline_deriv.wave_deadline,
        "deadline_policy_id": "deterministic_bounded_baseline_v1",
        "deadline_policy_version": 1,
        "completed_count": completed_count,
        "terminal_count": terminal_count,
        "unresolved_count": len(residual_ids),
        "child_outcomes": child_outcomes,
        "residual_child_task_ids": residual_ids,
    }
    if fraction is not None:
        resolved_kwargs["required_success_fraction"] = fraction
    if resolution in ("SATISFIED", "UNSATISFIABLE"):
        first_terminal = next(
            cid for cid, s in child_specs if s != "ended / barrier_resolved"
        )
        resolved_kwargs["triggering_child_task_id"] = first_terminal
        resolved_kwargs["triggering_assignment_id"] = f"asgn-{first_terminal}"
        resolved_kwargs["triggering_fencing_epoch"] = 1
    store.resolved_waves[(root.task_id, wave_id)] = ResolvedDelegationWave(
        **resolved_kwargs
    )

    app = create_app(
        settings=Settings(redis_url="redis://fake:6379/9", app_env="test"),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
    )
    req = Request({"type": "http", "app": app})

    res = await task_collaboration(root.task_id, request=req)
    assert res["wave_resolution"] == resolution
    if resolution == "CANCELLED":
        # ADR-0012: CANCELLED is terminal with no synthesis path, so the
        # public projection stays lifecycle-only with no contributions.
        assert res["contributions"] == []
        assert res["required_success"] is None
        assert [c["task_id"] for c in res["children"]] == list(children_tuple)
    else:
        assert [c["child_task_id"] for c in res["contributions"]] == list(children_tuple)
    if resolution == "UNSATISFIABLE":
        assert res["required_success"] == "2/3"
    elif resolution != "CANCELLED":
        assert res["required_success"] is None


# --- Issue #270: Authoritative Result Polling & Terminal Failure UI ---


def _extract_poll_task_result(html: str) -> str:
    return html.split("async function pollTaskResult(")[1].split("// --- Task Submission ---")[0]


def _extract_update_routing_observation(html: str) -> str:
    return html.split("function updateRoutingObservation(")[1].split(
        "// --- Collaboration Lifecycle Presentation"
    )[0]


def _extract_stop_result_polling(html: str) -> str:
    return html.split("function stopResultPolling(")[1].split("async function pollTaskResult(")[0]


def _extract_refresh_system(html: str) -> str:
    return html.split("async function refreshSystem(")[1].split("function parseInferenceProviders(")[0]


@pytest.mark.anyio
async def test_poll_completed_behavior_unchanged() -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)
    completed_block = poll_fn.split("if (data.status === 'completed') {")[1].split(
        "data.status === 'pending' ||"
    )[0]

    assert "lastRawResultOutput = data.output || '';" in completed_block
    assert "resultContentEl.innerHTML = safeFormatResult(data.output);" in completed_block
    assert "copyResultBtn.disabled = !lastRawResultOutput;" in completed_block
    assert "stopResultPolling();" in completed_block
    assert "fetchTaskCollaboration(taskId);" in completed_block
    assert "fetch(`/api/tasks/${encodeURIComponent(taskId)}/telemetry`)" in completed_block
    assert "updateRoutingObservation('completed'" in completed_block
    assert "return;" in completed_block


@pytest.mark.anyio
@pytest.mark.parametrize(
    "status",
    ["pending", "working", "resumable", "waiting_for_children"],
)
async def test_poll_nonterminal_statuses_continue_polling(status: str) -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)

    # Extract the nonterminal branch from pollTaskResult
    nonterminal_section = poll_fn.split("data.status === 'pending' ||")[1].split(
        "data.status === 'failed'"
    )[0]
    if status != "pending":
        assert f"data.status === '{status}'" in nonterminal_section

    nonterminal_body = nonterminal_section.split(") {", 1)[1]
    assert "stopResultPolling()" not in nonterminal_body
    assert "return;" not in nonterminal_body
    assert "updateRoutingObservation('pending');" in nonterminal_body
    assert "pollTimer = setTimeout(() => pollTaskResult(taskId), 1500);" in poll_fn


@pytest.mark.anyio
async def test_poll_404_continues_polling_and_timeout_preserved() -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)

    not_found_block = poll_fn.split("} else if (res.status === 404) {")[1].split(
        "} else if (res.status >= 500) {"
    )[0]
    assert "updateRoutingObservation('pending');" in not_found_block
    assert "stopResultPolling()" not in not_found_block
    assert "return;" not in not_found_block

    timeout_block = poll_fn.split("if (pollAttempts > MAX_POLL_ATTEMPTS) {")[1].split(
        "try {"
    )[0]
    assert "Task polling timed out. It may still be finishing in the background." in timeout_block
    assert "stopResultPolling();" in timeout_block
    assert "return;" in timeout_block


@pytest.mark.anyio
@pytest.mark.parametrize(
    "status",
    ["failed", "error", "claim_timed_out", "dispatch_failed"],
)
async def test_poll_failed_statuses_stop_polling_and_render_fixed_message(status: str) -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)
    routing_fn = _extract_update_routing_observation(html)

    failed_section = poll_fn.split("data.status === 'failed'")[1].split(
        "} else if (data.status === 'cancelled') {"
    )[0]
    condition_part, body_part = failed_section.split(") {", 1)
    if status != "failed":
        assert f"data.status === '{status}'" in condition_part

    assert "stopResultPolling();" in body_part
    assert "lastRawResultOutput = '';" in body_part
    assert "copyResultBtn.disabled = true;" in body_part
    assert "Task failed. No result was produced." in body_part
    assert "updateRoutingObservation('failed');" in body_part
    assert "return;" in body_part

    # updateRoutingObservation('failed') hides progress and uses a fixed literal message
    failed_routing_block = routing_fn.split("if (status === 'failed') {")[1].split("}")[0]
    assert "progressBarEl.style.display = 'none';" in failed_routing_block
    assert "Task failed. No result was produced." in failed_routing_block


@pytest.mark.anyio
async def test_poll_cancelled_stops_polling_and_renders_fixed_message() -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)
    routing_fn = _extract_update_routing_observation(html)

    cancelled_block = poll_fn.split("} else if (data.status === 'cancelled') {")[1].split(
        "} else if (data.status === 'recovery_required') {"
    )[0]
    assert "stopResultPolling();" in cancelled_block
    assert "lastRawResultOutput = '';" in cancelled_block
    assert "copyResultBtn.disabled = true;" in cancelled_block
    assert "Task cancelled. No result was produced." in cancelled_block
    assert "updateRoutingObservation('cancelled');" in cancelled_block
    assert "return;" in cancelled_block

    cancelled_routing_block = routing_fn.split("if (status === 'cancelled') {")[1].split("}")[0]
    assert "progressBarEl.style.display = 'none';" in cancelled_routing_block
    assert "Task cancelled. No result was produced." in cancelled_routing_block


@pytest.mark.anyio
async def test_poll_recovery_required_stops_polling_and_renders_fixed_message() -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)
    routing_fn = _extract_update_routing_observation(html)

    recovery_block = poll_fn.split("} else if (data.status === 'recovery_required') {")[1].split(
        "} else if (res.status === 404) {"
    )[0]
    assert "stopResultPolling();" in recovery_block
    assert "lastRawResultOutput = '';" in recovery_block
    assert "copyResultBtn.disabled = true;" in recovery_block
    assert "Task requires recovery. No result is currently available." in recovery_block
    assert "updateRoutingObservation('recovery_required');" in recovery_block
    assert "return;" in recovery_block
    assert "completed" not in recovery_block
    assert "Task failed" not in recovery_block

    recovery_routing_block = routing_fn.split("if (status === 'recovery_required') {")[1].split(
        "}"
    )[0]
    assert "progressBarEl.style.display = 'none';" in recovery_routing_block
    assert "Task requires recovery. No result is currently available." in recovery_routing_block
    assert "completed" not in recovery_routing_block
    assert "Task failed" not in recovery_routing_block


@pytest.mark.anyio
async def test_poll_http_500_stops_polling_and_renders_retrieval_error() -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)
    routing_fn = _extract_update_routing_observation(html)

    err_500_block = poll_fn.split("} else if (res.status >= 500) {")[1].split("} else {")[0]
    assert "stopResultPolling();" in err_500_block
    assert "lastRawResultOutput = '';" in err_500_block
    assert "copyResultBtn.disabled = true;" in err_500_block
    assert "Task status could not be retrieved." in err_500_block
    assert "updateRoutingObservation('retrieval_error');" in err_500_block
    assert "return;" in err_500_block
    assert "res.json()" not in err_500_block
    assert "res.text()" not in err_500_block
    assert "Task polling timed out" not in err_500_block
    assert "Task failed" not in err_500_block

    retrieval_routing_block = routing_fn.split("if (status === 'retrieval_error') {")[1].split(
        "}"
    )[0]
    assert "progressBarEl.style.display = 'none';" in retrieval_routing_block
    assert "Task status could not be retrieved." in retrieval_routing_block


@pytest.mark.anyio
async def test_poll_terminal_paths_do_not_leak_sensitive_or_detail_fields() -> None:
    html = await dashboard()
    poll_fn = _extract_poll_task_result(html)
    routing_fn = _extract_update_routing_observation(html)

    # Terminal/halted/retrieval-error paths must never read data.detail, AgentEvent.detail,
    # failure_code, or raw exception/provider/credential/proof/principal/Redis markers.
    forbidden_markers = [
        "data.detail",
        "AgentEvent",
        "failure_code",
        "traceback",
        "provider_response",
        "assignment_proof",
        "proof_digest",
        "redis_url",
        "principal_id",
        "token_digest",
    ]
    for marker in forbidden_markers:
        assert marker not in poll_fn
        assert marker not in routing_fn

    # Non-completed routing observation branches must not interpolate extraNote
    non_completed_routing = routing_fn.split("if (status === 'failed') {")[1]
    assert "extraNote" not in non_completed_routing


@pytest.mark.anyio
async def test_stop_result_polling_clears_timer_so_refresh_system_does_not_reset_to_pending() -> None:
    html = await dashboard()
    stop_fn = _extract_stop_result_polling(html)
    refresh_fn = _extract_refresh_system(html)

    assert "clearTimeout(pollTimer);" in stop_fn
    assert "pollTimer = null;" in stop_fn
    assert "if (activeTaskId && pollTimer) {" in refresh_fn
    assert "updateRoutingObservation('pending');" in refresh_fn
