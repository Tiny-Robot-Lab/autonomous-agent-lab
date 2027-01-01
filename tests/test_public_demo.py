"""ADR 0018 Increment 1: settings, browser grants and the route surface.

These need no Redis: the protected use cases are replaced with ones that fail if
they are reached. Behavior against real Redis is in
``test_public_demo_redis.py``.
"""

from pathlib import Path

import httpx
import pytest
import yaml
from fastapi import HTTPException
from fastapi.routing import APIRoute
from orchestrator.config import Settings
from orchestrator.presentation import api
from orchestrator.presentation.api import create_app, get_current_runtime_principal
from orchestrator.presentation.public_admission import TokenBucket
from orchestrator.presentation.public_demo import (
    COOKIE_NAME,
    GrantStore,
    NoStoreMiddleware,
    public_agents,
    require_task_grant,
    visible_events,
)

from tests.test_application import FakeResultReader, FakeStateReader, FakeTaskQueue
from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

pytestmark = pytest.mark.anyio

LIFETIME = 100
# Synthetic admission limits: these tests are about reads, so admission is held open.
LIMITS = {"public_demo_refill_seconds": 1, "public_demo_burst": 100}
DEMO = {"public_demo_mode": True, "public_demo_grant_lifetime_seconds": LIFETIME, **LIMITS}
MODE = "PUBLIC_DEMO_MODE"
TTL = "PUBLIC_DEMO_GRANT_LIFETIME_SECONDS"


@pytest.fixture(autouse=True)
def local_redis_configuration(monkeypatch) -> None:
    """``Settings.from_env`` needs a Redis configuration; nothing connects to it."""
    monkeypatch.setenv("REDIS_AUTH_MODE", "unauthenticated_local_test")
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:1/0")


class Clock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now


class Unreachable:
    """Stands in for a use case that a refused request must never call."""

    async def execute(self, *args: object, **kwargs: object) -> None:
        raise AssertionError("storage was reached before authorization")


def _open_admission(app) -> None:
    clock = Clock()
    app.state.public_demo_bucket = TokenBucket(1, 100, clock=clock)
    clock.now += 100


def _app(**settings: object):
    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(**settings),
        task_store=store,
        task_queue=FakeTaskQueue(),
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
        result_reader=FakeResultReader(),
        enforce_availability=False,
    )
    if app.state.settings.public_demo_mode:
        _open_admission(app)
    return app


def _client(app, **kwargs: object) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, **kwargs), base_url="https://demo.test"
    )


# Settings


@pytest.mark.parametrize("raw", [None, "", "false"])
def test_demo_mode_is_off_unless_enabled(monkeypatch, raw) -> None:
    monkeypatch.delenv(TTL, raising=False)
    monkeypatch.delenv(MODE, raising=False)
    if raw is not None:
        monkeypatch.setenv(MODE, raw)
    assert Settings.from_env().public_demo_mode is False


def test_demo_mode_on_reads_the_lifetime(monkeypatch) -> None:
    monkeypatch.setenv(MODE, "true")
    monkeypatch.setenv(TTL, "900")
    monkeypatch.setenv("PUBLIC_DEMO_REFILL_SECONDS", "7")
    monkeypatch.setenv("PUBLIC_DEMO_BURST", "3")
    settings = Settings.from_env()
    assert settings.public_demo_mode is True
    assert settings.public_demo_grant_lifetime_seconds == 900


@pytest.mark.parametrize("raw", [" ", "TRUE", " true", "true\n", "1", "yes", "off"])
def test_malformed_demo_mode_fails_startup(monkeypatch, raw) -> None:
    monkeypatch.setenv(MODE, raw)
    monkeypatch.setenv(TTL, "900")
    with pytest.raises(ValueError, match=MODE):
        Settings.from_env()


@pytest.mark.parametrize("raw", [None, "", " ", "0", "-1", "1.5", " 900", "900 ", "1e3", "x"])
def test_demo_mode_without_a_valid_lifetime_fails_startup(monkeypatch, raw) -> None:
    monkeypatch.setenv(MODE, "true")
    monkeypatch.delenv(TTL, raising=False)
    if raw is not None:
        monkeypatch.setenv(TTL, raw)
    with pytest.raises(ValueError, match=TTL):
        Settings.from_env()


@pytest.mark.parametrize("lifetime", [None, 0, -5, 1.5, True])
def test_settings_reject_demo_mode_without_a_positive_lifetime(lifetime) -> None:
    with pytest.raises(ValueError):
        Settings(public_demo_mode=True, public_demo_grant_lifetime_seconds=lifetime, **LIMITS)


# Grant store


def test_one_token_covers_several_tasks_and_unknown_values_are_not_adopted() -> None:
    grants = GrantStore(LIFETIME, clock=Clock())
    token = grants.admit("a", "chosen-by-the-client")
    assert token != "chosen-by-the-client"
    assert grants.admit("b", token) == token
    assert grants.allows("a", token) and grants.allows("b", token)
    assert not grants.allows("a", None)
    assert not grants.allows("a", "")
    assert not grants.allows("a", "chosen-by-the-client")
    assert not grants.allows("unknown", token)
    assert not grants.allows(" a ", token)


def test_token_is_replaced_by_age_even_while_a_later_task_is_readable() -> None:
    clock = Clock()
    grants = GrantStore(LIFETIME, clock=clock)
    first = grants.admit("a", None)
    clock.now += LIFETIME - 10
    assert grants.admit("b", first) == first
    clock.now += 10
    assert grants.allows("b", first)
    second = grants.admit("c", first)
    assert second != first
    assert grants.allows("c", second) and not grants.allows("c", first)
    assert grants.allows("b", first) and not grants.allows("b", second)


def test_each_task_expires_one_lifetime_after_admission_and_reads_extend_nothing() -> None:
    clock = Clock()
    grants = GrantStore(LIFETIME, clock=clock)
    token = grants.admit("a", None)
    clock.now += LIFETIME - 1
    assert grants.allows("a", token)
    clock.now += 1
    assert not grants.allows("a", token)


def test_admission_removes_expired_entries() -> None:
    clock = Clock()
    grants = GrantStore(LIFETIME, clock=clock)
    grants.admit("a", None)
    clock.now += LIFETIME
    grants.admit("b", None)
    assert list(grants._entries) == ["b"]


# Projections


def test_events_without_a_covering_grant_are_dropped() -> None:
    grants = GrantStore(LIFETIME, clock=Clock())
    token = grants.admit("mine", None)
    rows = [{"task_id": "mine"}, {"task_id": "theirs"}, {"task_id": ""}, {"agent_id": "w"}]
    assert visible_events(rows, grants, token) == [{"task_id": "mine"}]
    assert visible_events(rows, grants, None) == []


def test_agent_entries_are_built_from_the_allowlist() -> None:
    stale = {
        "agent_id": "w1",
        "agent_type": "worker",
        "capabilities": ["general"],
        "providers": {"inference_provider": "stub", "secret_detail": "x"},
        "inference_provider": "stub",
        "dispatch_target": "queue",
        "state": "fallback",
        "task_id": "someone-else",
        "detail": "their prompt",
        "fallback_transition": "{}",
        "tool_execution_telemetry": "{}",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    assert public_agents([stale]) == [
        {
            "agent_id": "w1",
            "agent_type": "worker",
            "capabilities": ["general"],
            "providers": {"inference_provider": "stub"},
            "state": "working",
        }
    ]


@pytest.mark.parametrize(
    ("raw", "shown"),
    [("idle", "idle"), ("working", "working"), ("error", "error"), ("unknown", "unknown"),
     ("fallback", "working"), ("busy with x", "unknown"), ("", "unknown"), (None, "unknown")],
)
def test_agent_state_is_coarse(raw, shown) -> None:
    record = {"agent_id": "w1"} if raw is None else {"agent_id": "w1", "state": raw}
    [entry] = public_agents([record])
    assert entry["state"] == shown
    assert entry["providers"] == {} and entry["capabilities"] == []


def test_agent_records_with_unusable_values_expose_nothing_extra() -> None:
    record = {"agent_id": "w1", "providers": "not-a-map", "capabilities": "raw", "agent_type": 7}
    assert public_agents([record, {"state": "idle"}]) == [
        {"agent_id": "w1", "agent_type": "unknown", "capabilities": [], "providers": {},
         "state": "unknown"}
    ]


# Route surface

PROTECTED = {
    ("GET", f"/api/tasks/{{task_id}}/{name}")
    for name in ("result", "routing", "telemetry", "children", "collaboration")
}
FILTERED = {("GET", "/api/events")}
PROJECTED = {("GET", "/api/agents")}
DISABLED = {("GET", "/api/candidates")}
ADMISSION = {("POST", "/api/tasks")}
PUBLIC_STATIC = {
    ("GET", "/health"),
    ("GET", "/"),
    ("GET", "/favicon.ico"),
    ("MOUNT", "/static"),
    *((method, path) for method in ("GET", "HEAD")
      for path in ("/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc")),
}
RUNTIME = {
    *(("GET", f"/api/tasks/{{root_task_id}}/{name}")
      for name in ("trace", "trace/v2", "execution-story/v1")),
    *(("GET", f"/api/tasks/{{task_id}}/{name}") for name in ("continuation-context", "input")),
    ("POST", "/api/tasks/claim"),
    ("POST", "/api/assignments/{assignment_id}/acknowledge"),
    *(("POST", f"/api/tasks/{{task_id}}/{name}")
      for name in ("artifacts", "delegations", "delegation-waves", "completion",
                   "evaluate-expiry", "resolve-expired-claim",
                   "waves/{wave_id}/evaluate-timeout", "waves/{wave_id}/cancel")),
}
CLASSES = [PROTECTED, FILTERED, PROJECTED, DISABLED, ADMISSION, PUBLIC_STATIC, RUNTIME]


def _surface(app) -> dict[tuple[str, str], object]:
    surface: dict[tuple[str, str], object] = {}
    for route in app.routes:
        for method in getattr(route, "methods", None) or {"MOUNT"}:
            surface[(method, route.path)] = route
    return surface


def _dependencies(route: APIRoute) -> list[object]:
    return [dependency.call for dependency in route.dependant.dependencies]


def test_every_registered_route_has_exactly_one_classification() -> None:
    surface = _surface(_app(**DEMO))
    classified = [key for group in CLASSES for key in group]
    assert len(classified) == len(set(classified)), "a route is in two classes"
    assert set(surface) - set(classified) == set(), "unclassified route"
    assert set(classified) - set(surface) == set(), "classified route is not registered"
    for key, route in surface.items():
        if not isinstance(route, APIRoute):
            continue
        assert (require_task_grant in _dependencies(route)) is (key in PROTECTED), key
        assert (get_current_runtime_principal in _dependencies(route)) is (key in RUNTIME), key


def test_mode_off_registers_the_same_routes_without_the_demonstration() -> None:
    app = _app()
    assert set(_surface(app)) == set(_surface(_app(**DEMO)))
    assert all(
        require_task_grant not in _dependencies(route)
        for route in app.routes
        if isinstance(route, APIRoute)
    )
    assert all(item.cls is not NoStoreMiddleware for item in app.user_middleware)


# Refusals and caching


async def test_refused_reads_are_identical_uncached_and_never_reach_storage() -> None:
    app = _app(**DEMO)
    for name in (
        "get_task_result",
        "get_routing_decision",
        "get_task_inference_telemetry",
        "get_task_children",
        "get_task_collaboration",
    ):
        setattr(app.state, name, Unreachable())
    token = app.state.public_demo_grants.admit("mine", None)
    other = app.state.public_demo_grants.admit("theirs", None)
    async with _client(app) as client:
        for cookie, task_id in [
            (None, "mine"),
            (other, "mine"),
            ("unknown-token", "mine"),
            (token, "theirs"),
            (token, "%20mine%20"),
            (token, "no-such-task"),
        ]:
            for _, path in sorted(PROTECTED):
                headers = {"cookie": f"{COOKIE_NAME}={cookie}"} if cookie else {}
                response = await client.get(path.format(task_id=task_id), headers=headers)
                assert response.status_code == 404
                assert response.json() == {"detail": "Task not found"}
                assert response.headers["cache-control"] == "no-store"
                assert "set-cookie" not in response.headers


READ_USE_CASES = {
    "result": "get_task_result",
    "routing": "get_routing_decision",
    "telemetry": "get_task_inference_telemetry",
    "children": "get_task_children",
    "collaboration": "get_task_collaboration",
}


class Recording:
    """Stands in for a use case, recording the task IDs that got past the guard."""

    def __init__(self) -> None:
        self.calls: list[object] = []

    async def execute(self, task_id: object, *args: object, **kwargs: object) -> None:
        self.calls.append(task_id)


@pytest.mark.parametrize("name", sorted(READ_USE_CASES))
async def test_percent_encoded_paths_reach_the_grant_check(name) -> None:
    app = _app(**DEMO)
    use_case = Recording()
    setattr(app.state, READ_USE_CASES[name], use_case)
    token = app.state.public_demo_grants.admit("mine", None)
    # One letter of the prefix, of the task ID and of the read name is encoded.
    path = f"/api/%74asks/%6Dine/%{ord(name[0]):02X}{name[1:]}"
    async with _client(app) as client:
        refused = await client.get(path)
        assert use_case.calls == []
        allowed = await client.get(path, headers={"cookie": f"{COOKIE_NAME}={token}"})
    assert refused.status_code == 404
    assert refused.json() == {"detail": "Task not found"}
    assert refused.headers["cache-control"] == "no-store"
    # The same path with the owner's cookie reaches the handler with the decoded ID.
    assert use_case.calls == ["mine"]
    assert allowed.json() != {"detail": "Task not found"}


@pytest.mark.parametrize("credential", ["cookie", "cookie_as_bearer"])
@pytest.mark.parametrize(("method", "path"), sorted(RUNTIME))
async def test_a_visitor_cookie_is_not_a_runtime_credential(method, path, credential) -> None:
    app = _app(**DEMO)
    for key, value in list(app.state._state.items()):
        if hasattr(value, "execute"):
            setattr(app.state, key, Unreachable())
    token = app.state.public_demo_grants.admit("mine", None)
    headers = {"cookie": f"{COOKIE_NAME}={token}"}
    if credential == "cookie_as_bearer":
        headers["authorization"] = f"Bearer {token}"
    url = path.format(
        task_id="mine", root_task_id="mine", assignment_id="assignment", wave_id="wave"
    )
    async with _client(app) as client:
        response = await client.request(
            method, url, headers=headers, json={} if method == "POST" else None
        )
    assert response.status_code == 401, response.text


def test_compose_passes_every_demo_setting_to_the_orchestrator_only() -> None:
    compose = yaml.safe_load((Path(__file__).parents[1] / "compose.yaml").read_text())
    names = {MODE, TTL, "PUBLIC_DEMO_REFILL_SECONDS", "PUBLIC_DEMO_BURST"}
    for service, definition in compose["services"].items():
        environment = definition.get("environment", {})
        passed = {key: environment[key] for key in environment if key.startswith("PUBLIC_DEMO_")}
        # A key with no value is a pure passthrough: Compose supplies no default.
        expected = dict.fromkeys(names) if service == "orchestrator" else {}
        assert passed == expected, service


async def test_submission_sets_a_hardened_session_cookie() -> None:
    app = _app(**DEMO)
    async with _client(app) as client:
        response = await client.post("/api/tasks", json={"prompt": "hello"})
    assert response.status_code == 202
    assert response.headers["cache-control"] == "no-store"
    cookie = response.headers["set-cookie"]
    name, _, attributes = cookie.partition(";")
    assert name.startswith(f"{COOKIE_NAME}=") and len(name.split("=", 1)[1]) >= 43
    parts = {part.strip().lower() for part in attributes.split(";")}
    assert parts == {"secure", "httponly", "samesite=strict", "path=/"}


async def test_rejection_cookie_is_added_to_existing_exception_headers(monkeypatch) -> None:
    async def rejected(value: object, request: object) -> None:
        raise HTTPException(
            status_code=503, detail={"task_id": "rejected"}, headers={"retry-after": "5"}
        )

    app = _app(**DEMO)
    monkeypatch.setattr(api, "create_task", rejected)
    async with _client(app) as client:
        response = await client.post("/api/tasks", json={"prompt": "hello"})
    assert response.status_code == 503
    assert response.headers["retry-after"] == "5"
    assert response.headers["set-cookie"].startswith(f"{COOKIE_NAME}=")


async def test_validation_errors_and_candidates_are_uncached() -> None:
    app = _app(**DEMO)
    async with _client(app) as client:
        invalid = await client.post("/api/tasks", json={"prompt": ""})
        missing = await client.get("/api/candidates")
        queried = await client.get("/api/candidates", params={"capability": "general"})
    assert invalid.status_code == 422 and "set-cookie" not in invalid.headers
    assert missing.status_code == queried.status_code == 404
    assert {r.headers["cache-control"] for r in (invalid, missing, queried)} == {"no-store"}


async def test_unhandled_errors_are_uncached() -> None:
    class Broken:
        async def execute(self) -> None:
            raise RuntimeError("boom")

    app = _app(**DEMO)
    app.state.get_agent_states = Broken()
    async with _client(app, raise_app_exceptions=False) as client:
        response = await client.get("/api/agents")
    assert response.status_code == 500
    assert response.headers["cache-control"] == "no-store"
    assert "boom" not in response.text


async def test_mode_off_sets_no_cookie_or_cache_header() -> None:
    app = _app()
    async with _client(app) as client:
        created = await client.post("/api/tasks", json={"prompt": "hello"})
        read = await client.get(f"/api/tasks/{created.json()['task_id']}/result")
        candidates = await client.get("/api/candidates", params={"capability": "general"})
    assert created.status_code == 202
    assert candidates.status_code == 200
    for response in (created, read, candidates):
        assert "set-cookie" not in response.headers
        assert "cache-control" not in response.headers
