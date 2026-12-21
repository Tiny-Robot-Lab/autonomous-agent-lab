"""ES-3: authenticated trace-v2 and Execution Story routes (Issue #321, ADR-0017 addendum).

Evidence class: the production ``create_app`` composition, the real FastAPI
routes (``httpx.ASGITransport``, no network listener) and the in-memory
authoritative store through the production assemblers. This is not Redis
evidence and not a production entry-point run. No credential here is real.

Pins, in this file:

- authentication and capability: 401 and 403 with zero reads before the
  seam admits the request;
- router 404 for every other version-shaped path, before authentication;
- D6: 409 only for a detected final-reread change, one generic fixed 500 for
  every other authoritative validation failure, and unchanged v1 bytes and
  v1 error behavior (the subclass is invisible to the v1 route);
- one authoritative v2 assembly per request, in the pinned v1 read order,
  readers only (no mutation), no telemetry read (T1);
- the server-generated story equals ``build_execution_story`` of the same
  projection, deterministically; the T1 template wording.
"""

from __future__ import annotations

import logging
from typing import Any

import httpx
import pytest
from agent_contracts import (
    EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION,
    EXECUTION_STORY_TEMPLATES,
    TraceRootProjectionV2,
    build_execution_story,
    check_no_credential_bearing_keys,
    reject_forbidden_trace_v2_fields,
)
from orchestrator.application.trace_assembly import (
    AssembleAuthoritativeTrace,
    AuthoritativeStateChangedError,
)
from orchestrator.application.trace_assembly_v2 import AssembleAuthoritativeTraceV2
from orchestrator.application.trace_query import GetTaskTrace
from orchestrator.application.trace_query_v2 import GetExecutionStory, GetTaskTraceV2
from orchestrator.application.trace_with_telemetry import AssembleTraceWithTelemetry
from orchestrator.config import Settings
from orchestrator.domain.task import CorruptAuthoritativeRecordError, TaskLineage
from orchestrator.presentation.api import create_app

from tests.test_authoritative_task_store import MockAtomicDispatcher
from tests.test_issue_36_increment_4_trace_endpoint import (
    BLANK_400,
    CAPABILITY_403,
    CHILD_400,
    CORRUPTION_500,
    GENERAL_TOKEN,
    INACTIVE_TOKEN,
    PEPPER,
    PRINCIPALS_CONFIG,
    RECOVERY_TOKEN,
    RESEARCH_TOKEN,
    TRACE_PLUS_TOKEN,
    TRACE_TOKEN,
    WAVE_TOKEN,
    _bearer,
    _settings,
)
from tests.test_issue_321_es2_trace_v2_assembler import (
    RecordingStore,
    _adverse_policy_mismatch,
    _adverse_satisfied_parent_waiting,
    _pinned,
    _store_for,
)
from tests.test_issue_321_trace_v1_golden_bytes import (
    HISTORIES,
    GoldenStore,
    _seeded_store,
    load_golden,
)

pytestmark = pytest.mark.anyio

V2 = "trace/v2"
STORY = "execution-story/v1"
ROUTES = [V2, STORY]
STATE_CHANGED_409 = "Task records changed while being read. Retry."
INVALID_500 = "Task records could not be validated."
TRACE_NOT_ENABLED_503 = "Task trace service is not enabled"
STORY_NOT_ENABLED_503 = "Execution story service is not enabled"
T1_MESSAGE = (
    "Operational telemetry is not included in this projection. "
    "This does not show that none occurred."
)
NO_RAISE = {"raise_app_exceptions": False}


def _client(app: Any, **kw: Any) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app, **kw), base_url="http://test"
    )


def _app(
    reads: Any,
    base: GoldenStore,
    *,
    settings: Settings | None = None,
) -> Any:
    """Compose the app with explicit seams over ``reads`` (possibly wrapped)."""
    v1 = AssembleAuthoritativeTrace(reads, reads)
    v2 = AssembleAuthoritativeTraceV2(v1)
    return create_app(
        settings=settings or _settings(),
        task_store=base,
        dispatcher=MockAtomicDispatcher(base),
        get_task_trace=GetTaskTrace(AssembleTraceWithTelemetry(v1, base)),
        get_task_trace_v2=GetTaskTraceV2(v2),
        get_execution_story=GetExecutionStory(v2),
    )


def _auto_app(store: GoldenStore, settings: Settings | None = None) -> Any:
    """Production auto-composition: no seam injected."""
    return create_app(
        settings=settings or _settings(),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
    )


async def _get(app: Any, route: str, root: str, token: str | None, **kw: Any) -> httpx.Response:
    headers = _bearer(token) if token else {}
    async with _client(app, **kw) as client:
        return await client.get(f"/api/tasks/{root}/{route}", headers=headers)


def _wave_store() -> GoldenStore:
    return _seeded_store(HISTORIES["wave_wait_all_satisfied_three_children"])


class Flip(RecordingStore):
    """Return an alternative for the nth read of one reader method on one task."""

    def __init__(self, inner: Any, method: str, task_id: str, nth: int, alt: Any) -> None:
        super().__init__(inner)
        self._method, self._task, self._nth, self._alt, self._seen = (
            method, task_id, nth, alt, 0,
        )

    def __getattr__(self, name: str) -> Any:
        if name != self._method:
            return super().__getattr__(name)

        async def wrapper(task_id: str, *args: Any) -> Any:
            self.calls.append([name, repr(task_id), *[repr(a) for a in args]])
            if task_id == self._task:
                self._seen += 1
                if self._seen == self._nth:
                    return self._alt
            return await getattr(self._inner, name)(task_id, *args)

        return wrapper


# --- Authentication and capability -------------------------------------------


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize(
    ("headers", "detail"),
    [
        ({}, "Missing or invalid Authorization header"),
        ({"Authorization": "Basic abc"}, "Missing or invalid Authorization header"),
        ({"Authorization": "bearer " + TRACE_TOKEN}, "Missing or invalid Authorization header"),
        ({"Authorization": "Bearer "}, "Missing or invalid Authorization header"),
        ({"Authorization": "Bearer not-a-real-token"}, "Invalid runtime credentials"),
    ],
)
async def test_authentication_failures_are_401_with_zero_reads(
    route: str, headers: dict[str, str], detail: str
) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    async with _client(_app(reads, store)) as client:
        res = await client.get(f"/api/tasks/root-1/{route}", headers=headers)
    assert res.status_code == 401
    assert res.json() == {"detail": detail}
    assert reads.calls == []


@pytest.mark.parametrize("route", ROUTES)
async def test_inactive_principal_is_403_at_the_dependency_with_zero_reads(route: str) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    res = await _get(_app(reads, store), route, "root-1", INACTIVE_TOKEN)
    assert res.status_code == 403
    assert res.json() == {"detail": "Principal is inactive"}
    assert reads.calls == []


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize(
    "token", [GENERAL_TOKEN, RESEARCH_TOKEN, RECOVERY_TOKEN, WAVE_TOKEN]
)
async def test_principals_without_trace_reader_are_403_with_zero_reads(
    route: str, token: str
) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    res = await _get(_app(reads, store), route, "root-1", token)
    assert res.status_code == 403
    assert res.json() == {"detail": CAPABILITY_403}
    assert reads.calls == []


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("token", [TRACE_TOKEN, TRACE_PLUS_TOKEN])
async def test_trace_reader_alone_or_with_other_capabilities_is_admitted(
    route: str, token: str
) -> None:
    store = _wave_store()
    res = await _get(_app(RecordingStore(store), store), route, "root-1", token)
    assert res.status_code == 200


@pytest.mark.parametrize("route", ROUTES)
async def test_no_assignment_proof_is_needed_or_honored(route: str) -> None:
    store = _wave_store()
    async with _client(_app(RecordingStore(store), store)) as client:
        ok = await client.get(
            f"/api/tasks/root-1/{route}",
            headers={**_bearer(TRACE_TOKEN), "X-Assignment-Proof": "x"},
        )
        denied = await client.get(
            f"/api/tasks/root-1/{route}",
            headers={**_bearer(GENERAL_TOKEN), "X-Assignment-Proof": "x"},
        )
    assert ok.status_code == 200
    assert denied.status_code == 403


@pytest.mark.parametrize("route", ROUTES)
async def test_legacy_push_without_principals_is_401_before_any_read(route: str) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    legacy = Settings(redis_url="redis://fake:6379/9", app_env="test")
    res = await _get(_app(reads, store, settings=legacy), route, "root-1", TRACE_TOKEN)
    assert res.status_code == 401
    assert reads.calls == []


@pytest.mark.parametrize(
    ("route", "detail"), [(V2, TRACE_NOT_ENABLED_503), (STORY, STORY_NOT_ENABLED_503)]
)
async def test_unavailable_service_is_503_only_after_authentication(
    route: str, detail: str
) -> None:
    store = _wave_store()
    app = _app(RecordingStore(store), store)
    app.state.get_task_trace_v2 = None
    app.state.get_execution_story = None
    assert (await _get(app, route, "root-1", None)).status_code == 401
    assert (await _get(app, route, "root-1", GENERAL_TOKEN)).status_code == 503
    res = await _get(app, route, "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (503, {"detail": detail})


# --- Router 404 and method surface ---------------------------------------------


@pytest.mark.parametrize(
    "path",
    [
        "trace/v1",
        "trace/v3",
        "trace/V2",
        "trace/2",
        "trace/v2/extra",
        "trace/v02",
        "execution-story",
        "execution-story/v2",
        "execution-story/V1",
        "execution-story/1",
        "execution-story/v1/extra",
    ],
)
@pytest.mark.parametrize("token", [None, TRACE_TOKEN])
async def test_other_version_shaped_paths_are_router_404_with_zero_reads(
    path: str, token: str | None
) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    res = await _get(_app(reads, store), path, "root-1", token)
    assert res.status_code == 404
    assert res.json() == {"detail": "Not Found"}
    assert reads.calls == []


@pytest.mark.parametrize("route", ROUTES)
async def test_trailing_slash_is_a_router_redirect_that_reads_nothing(route: str) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    async with _client(_app(reads, store)) as client:
        res = await client.get(f"/api/tasks/root-1/{route}/", follow_redirects=False)
    assert res.status_code == 307
    assert res.headers["location"].endswith(f"/api/tasks/root-1/{route}")
    assert reads.calls == []


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("method", ["POST", "PUT", "PATCH", "DELETE"])
async def test_routes_are_get_only(route: str, method: str) -> None:
    store = _wave_store()
    reads = RecordingStore(store)
    async with _client(_app(reads, store)) as client:
        res = await client.request(method, f"/api/tasks/root-1/{route}", headers=_bearer(TRACE_TOKEN))
    assert res.status_code == 405
    assert reads.calls == []


# --- Root semantics ------------------------------------------------------------


@pytest.mark.parametrize("route", ROUTES)
async def test_unknown_root_is_404_with_the_cleaned_id_only(route: str) -> None:
    store = _wave_store()
    res = await _get(_app(RecordingStore(store), store), route, "%20nope%20", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (404, {"detail": "Task 'nope' not found"})


@pytest.mark.parametrize("route", ROUTES)
async def test_blank_root_is_the_fixed_400(route: str) -> None:
    store = _wave_store()
    res = await _get(_app(RecordingStore(store), store), route, "%20", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (400, {"detail": BLANK_400})


@pytest.mark.parametrize("route", ROUTES)
async def test_existing_child_is_the_fixed_400_and_is_not_redirected(route: str) -> None:
    store = _wave_store()
    res = await _get(_app(RecordingStore(store), store), route, "child-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (400, {"detail": CHILD_400})


# --- Success: one assembly, readers only, structural only ------------------------


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("name", sorted(_pinned()))
async def test_one_assembly_in_the_pinned_v1_read_order_and_readers_only(
    route: str, name: str
) -> None:
    history = HISTORIES[name]
    store = _seeded_store(history)
    reads = RecordingStore(store)
    res = await _get(_app(reads, store), route, history.root_task_id, TRACE_TOKEN)
    assert res.status_code == 200
    assert reads.calls == _pinned()[name]
    names = {call[0] for call in reads.calls}
    assert all(n.startswith("get_") for n in names), names
    # get_status is the public read that can materialize due expiry (#326 N-01);
    # the trace reads use get_stored_status only.
    assert "get_status" not in names
    assert "get_stored_status" in names
    assert "read_trace_telemetry" not in names


@pytest.mark.parametrize("name", sorted(HISTORIES))
async def test_v2_body_is_the_validated_projection_and_story_is_its_engine_output(
    name: str,
) -> None:
    history = HISTORIES[name]
    store = _seeded_store(history)
    app = _auto_app(store)
    v2 = await _get(app, V2, history.root_task_id, TRACE_TOKEN)
    story = await _get(app, STORY, history.root_task_id, TRACE_TOKEN)
    assert v2.status_code == story.status_code == 200
    assert v2.headers["content-type"] == story.headers["content-type"] == "application/json"
    projection = TraceRootProjectionV2.from_dict(v2.json())
    assert projection.to_dict() == v2.json()
    assert v2.json()["version"] == 2
    assert v2.json()["telemetry_status"] == "not_recorded"
    assert story.json() == build_execution_story(projection).to_dict()
    body = story.json()
    assert (body["story_version"], body["template_registry_version"], body["trace_version"]) == (1, 1, 2)
    assert body["root_task_id"] == history.root_task_id
    messages = [s["message"] for s in body["statements"]]
    assert T1_MESSAGE in messages
    assert not any("No operational telemetry is recorded" in m for m in messages)


@pytest.mark.parametrize("route", ROUTES)
async def test_output_is_deterministic_across_fresh_stores_and_repeat_requests(route: str) -> None:
    first = await _get(_auto_app(_wave_store()), route, "root-1", TRACE_TOKEN)
    app = _auto_app(_wave_store())
    second = await _get(app, route, "root-1", TRACE_TOKEN)
    third = await _get(app, route, "root-1", TRACE_TOKEN)
    assert first.content == second.content == third.content


async def test_telemetry_in_the_store_never_reaches_v2_or_the_story() -> None:
    quiet = _seeded_store(HISTORIES["root_completed_telemetry_complete"])
    plain = GoldenStore()
    HISTORIES["root_completed_telemetry_complete"].build(plain)
    bodies = []
    for store in (quiet, plain):
        app = _auto_app(store)
        bodies.append(
            [
                (await _get(app, route, "root-1", TRACE_TOKEN)).content
                for route in ROUTES
            ]
        )
    assert bodies[0] == bodies[1]


# --- D6: 409 for a final-reread change, one generic 500 otherwise ----------------


@pytest.mark.parametrize("route", ROUTES)
async def test_root_final_reread_change_is_the_fixed_409(route: str) -> None:
    store = _wave_store()
    flip = Flip(store, "get_stored_status", "root-1", 2, "waiting_for_children")
    res = await _get(_app(flip, store), route, "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (409, {"detail": STATE_CHANGED_409})


@pytest.mark.parametrize("route", ROUTES)
async def test_child_final_reread_change_is_the_fixed_409(route: str) -> None:
    store = _wave_store()
    flip = Flip(store, "get_stored_status", "child-1", 2, "failed")
    res = await _get(_app(flip, store), route, "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (409, {"detail": STATE_CHANGED_409})


async def test_the_subclass_is_raised_only_for_the_final_reread() -> None:
    store = _wave_store()
    v1 = AssembleAuthoritativeTrace(
        Flip(store, "get_stored_status", "root-1", 2, "waiting_for_children"), store
    )
    with pytest.raises(AuthoritativeStateChangedError):
        await v1.execute("root-1")
    assert issubclass(AuthoritativeStateChangedError, CorruptAuthoritativeRecordError)


@pytest.mark.parametrize("route", ROUTES)
async def test_early_lineage_difference_is_the_generic_500_not_409(route: str) -> None:
    store = _wave_store()
    other = TaskLineage(task_id="root-1", root_task_id="other", parent_task_id="other")
    flip = Flip(store, "get_lineage", "root-1", 2, other)
    v1 = AssembleAuthoritativeTrace(flip, store)
    with pytest.raises(CorruptAuthoritativeRecordError) as caught:
        await v1.execute("root-1")
    assert type(caught.value) is CorruptAuthoritativeRecordError
    res = await _get(_app(Flip(store, "get_lineage", "root-1", 2, other), store), route, "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (500, {"detail": INVALID_500})


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("builder", [_adverse_policy_mismatch, _adverse_satisfied_parent_waiting])
async def test_v2_only_authoritative_inconsistencies_are_the_generic_500(
    route: str, builder: Any
) -> None:
    store = _store_for(builder)
    res = await _get(_app(RecordingStore(store), store), route, "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (500, {"detail": INVALID_500})
    assert "corrupt" not in res.text.lower()


@pytest.mark.parametrize("builder", [_adverse_policy_mismatch, _adverse_satisfied_parent_waiting])
async def test_the_same_records_leave_v1_unchanged_while_v2_fails_closed(builder: Any) -> None:
    store = _store_for(builder)
    app = _app(RecordingStore(store), store)
    v1 = await _get(app, "trace", "root-1", TRACE_TOKEN)
    assert v1.status_code == 200
    assert v1.json()["version"] == 1
    assert (await _get(app, V2, "root-1", TRACE_TOKEN)).status_code == 500


async def test_v1_route_keeps_its_own_corruption_500_for_a_final_reread_change() -> None:
    store = _wave_store()
    flip = Flip(store, "get_stored_status", "root-1", 2, "waiting_for_children")
    res = await _get(_app(flip, store), "trace", "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (500, {"detail": CORRUPTION_500})


@pytest.mark.parametrize("route", ROUTES)
async def test_serialization_failure_is_the_generic_500_never_a_client_error(
    route: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def boom(self: Any) -> Any:
        raise ValueError("secret-detail-should-not-leak")

    monkeypatch.setattr(TraceRootProjectionV2, "to_dict", boom)
    store = _wave_store()
    res = await _get(_auto_app(store), route, "root-1", TRACE_TOKEN)
    if route == V2:
        assert (res.status_code, res.json()) == (500, {"detail": INVALID_500})
    else:
        # The story route builds from the projection object, not its to_dict;
        # it is unaffected, and still must not leak.
        assert res.status_code == 200
    assert "secret-detail-should-not-leak" not in res.text


async def test_engine_failure_on_a_validated_projection_is_the_generic_500(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def boom(projection: Any) -> Any:
        raise ValueError("engine-detail-should-not-leak")

    monkeypatch.setattr("orchestrator.application.trace_query_v2.build_execution_story", boom)
    store = _wave_store()
    res = await _get(_auto_app(store), STORY, "root-1", TRACE_TOKEN)
    assert (res.status_code, res.json()) == (500, {"detail": INVALID_500})
    assert "engine-detail-should-not-leak" not in res.text


@pytest.mark.parametrize("route", ROUTES)
async def test_unexpected_exception_is_not_returned_and_is_not_a_client_error(route: str) -> None:
    store = _wave_store()

    class Exploding(RecordingStore):
        async def get_lineage(self, task_id: str) -> Any:
            raise RuntimeError("redis-password-hunter2")

    res = await _get(_app(Exploding(store), store), route, "root-1", TRACE_TOKEN, **NO_RAISE)
    assert res.status_code == 500
    assert "hunter2" not in res.text


# --- Privacy ------------------------------------------------------------------


@pytest.mark.parametrize("route", ROUTES)
@pytest.mark.parametrize("name", sorted(HISTORIES))
async def test_success_bodies_pass_the_contract_privacy_scans(route: str, name: str) -> None:
    history = HISTORIES[name]
    res = await _get(_auto_app(_seeded_store(history)), route, history.root_task_id, TRACE_TOKEN)
    body = res.json()
    check_no_credential_bearing_keys(body, f"es3 {route}", max_depth=16)
    reject_forbidden_trace_v2_fields(body, f"es3 {route}")
    for secret in (TRACE_TOKEN, PEPPER, PRINCIPALS_CONFIG["principal-trace-1"]["token_digest"]):
        assert secret not in res.text
    # bound_agent_id is a legitimate projected turn field (the executing agent,
    # present in the v1 goldens); the requesting principal's identifiers are not.
    for alias in ("principal-trace-1", "trace-agent-1", "principal_id"):
        assert alias not in res.text


@pytest.mark.parametrize("route", ROUTES)
async def test_error_bodies_and_logs_never_carry_a_token_or_exception_text(
    route: str, caplog: pytest.LogCaptureFixture
) -> None:
    store = _store_for(_adverse_policy_mismatch)
    caplog.set_level(logging.DEBUG)
    responses = [
        await _get(_app(RecordingStore(store), store), route, "root-1", TRACE_TOKEN),
        await _get(_app(RecordingStore(store), store), route, "root-1", "wrong-token-xyz"),
        await _get(_app(RecordingStore(store), store), route, "root-1", GENERAL_TOKEN),
    ]
    blob = " ".join(r.text for r in responses) + caplog.text
    for secret in (TRACE_TOKEN, GENERAL_TOKEN, "wrong-token-xyz", PEPPER):
        assert secret not in blob
    assert "disagree on barrier policy" not in blob
    assert all(set(r.json()) == {"detail"} for r in responses)


# --- Composition ----------------------------------------------------------------


async def test_auto_composition_serves_both_routes_without_a_telemetry_reader() -> None:
    from orchestrator.application.ports import TraceTelemetryReader

    class NoTelemetry(GoldenStore):
        read_trace_telemetry = None  # type: ignore[assignment]

    store = NoTelemetry()
    HISTORIES["wave_wait_all_satisfied_three_children"].build(store)
    assert not isinstance(store, TraceTelemetryReader)
    app = _auto_app(store)
    assert app.state.get_task_trace is None  # v1 needs the telemetry seam
    assert app.state.get_task_trace_v2 is not None
    assert app.state.get_execution_story is not None
    for route in ROUTES:
        assert (await _get(app, route, "root-1", TRACE_TOKEN)).status_code == 200


async def test_explicit_injection_wins_over_auto_composition() -> None:
    calls: list[str] = []

    class Double:
        async def execute(self, principal: Any, root_task_id: str) -> Any:
            calls.append(root_task_id)
            return None

    store = _wave_store()
    app = create_app(
        settings=_settings(),
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
        get_task_trace_v2=Double(),  # type: ignore[arg-type]
        get_execution_story=Double(),  # type: ignore[arg-type]
    )
    for route in ROUTES:
        assert (await _get(app, route, "root-1", TRACE_TOKEN)).status_code == 404
    assert calls == ["root-1", "root-1"]


async def test_an_incomplete_backend_leaves_the_slots_empty_but_the_app_starts() -> None:
    from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore

    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=_settings(), task_store=store, dispatcher=MockAtomicDispatcher(store)
    )
    # The plain in-memory store lacks the telemetry seam only; v2 composes.
    assert app.state.get_task_trace is None
    assert app.state.get_task_trace_v2 is not None


async def test_seams_reject_a_missing_assembler() -> None:
    with pytest.raises(ValueError):
        GetTaskTraceV2(None)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        GetExecutionStory(None)  # type: ignore[arg-type]


async def test_seams_authorize_before_any_read() -> None:
    from orchestrator.application.ports import CapabilityMismatchError
    from orchestrator.application.use_cases import UnauthorizedPrincipalError
    from orchestrator.domain.principal import RuntimePrincipal

    store = _wave_store()
    reads = RecordingStore(store)
    v2 = AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(reads, reads))
    for seam in (GetTaskTraceV2(v2), GetExecutionStory(v2)):
        with pytest.raises(UnauthorizedPrincipalError):
            await seam.execute(None, "root-1")
        inactive = RuntimePrincipal("p", "a", ("trace_reader",), active=False)
        with pytest.raises(UnauthorizedPrincipalError):
            await seam.execute(inactive, "root-1")
        wrong = RuntimePrincipal("p", "a", ("recovery_operator",))
        with pytest.raises(CapabilityMismatchError):
            await seam.execute(wrong, "root-1")
    assert reads.calls == []


# --- v1 invariance with both new routes registered --------------------------------


@pytest.mark.parametrize("name", ["wave_partial_two_of_three_satisfied_with_residual", "root_pending"])
async def test_v1_http_bytes_still_match_the_golden_with_v2_routes_registered(name: str) -> None:
    history = HISTORIES[name]
    app = _auto_app(_seeded_store(history))
    assert app.state.get_task_trace_v2 is not None
    res = await _get(app, "trace", history.root_task_id, TRACE_TOKEN)
    assert res.content == load_golden(name, "http")


# --- T1 template -----------------------------------------------------------------


def test_not_recorded_template_says_not_included_and_keeps_registry_version_1() -> None:
    template = EXECUTION_STORY_TEMPLATES["es.telemetry.root.not_recorded"]
    assert template.message == T1_MESSAGE
    assert template.category == "unknown"
    assert EXECUTION_STORY_TEMPLATE_REGISTRY_VERSION == 1
    assert "recorded" not in template.message.split(".")[0]


async def test_story_json_is_the_existing_canonical_contract() -> None:
    store = _wave_store()
    v2 = AssembleAuthoritativeTraceV2(AssembleAuthoritativeTrace(store, store))
    projection = await v2.execute("root-1")
    assert projection is not None
    story = build_execution_story(TraceRootProjectionV2.from_dict(projection.to_dict()))
    assert set(story.to_dict()) == {
        "story_version", "template_registry_version", "trace_version",
        "root_task_id", "ordering", "statements",
    }


@pytest.mark.parametrize("route", ROUTES)
async def test_diagnostics_name_the_outcome_and_exception_class_only(
    route: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    store = _wave_store()
    flip = Flip(store, "get_stored_status", "root-1", 2, "waiting_for_children")
    await _get(_app(flip, store), route, "root-1", TRACE_TOKEN)
    mismatch = _store_for(_adverse_policy_mismatch)
    await _get(_app(RecordingStore(mismatch), mismatch), route, "log%0Aforged-1", TRACE_TOKEN)
    await _get(_app(RecordingStore(mismatch), mismatch), route, "root-1", TRACE_TOKEN)
    ours = [r.getMessage() for r in caplog.records if r.name.endswith("presentation.api")]
    assert any("outcome=state_changed exception=AuthoritativeStateChangedError" in m for m in ours)
    assert any("outcome=records_invalid exception=CorruptAuthoritativeRecordError" in m for m in ours)
    blob = " ".join(ours)
    for forbidden in ("root-1", "forged", "disagree", "changed during assembly", TRACE_TOKEN):
        assert forbidden not in blob
