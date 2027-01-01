"""ADR 0018 Increment 2: bounded admission.

No Redis is needed here: admission is decided before storage. Behavior against
real Redis is in ``test_public_demo_redis.py``. Every limit value in this file is
synthetic and says nothing about a deployment's values.
"""

import asyncio

import httpx
import pytest
from orchestrator.config import Settings
from orchestrator.presentation import api
from orchestrator.presentation.api import create_app
from orchestrator.presentation.public_admission import (
    MAX_BODY_BYTES,
    TokenBucket,
)

from tests.test_application import FakeResultReader, FakeStateReader, FakeTaskQueue
from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)

pytestmark = pytest.mark.anyio

REFILL = 7
BURST = 3
DEMO = {
    "public_demo_mode": True,
    "public_demo_grant_lifetime_seconds": 100,
    "public_demo_refill_seconds": REFILL,
    "public_demo_burst": BURST,
}
MODE = "PUBLIC_DEMO_MODE"
TTL = "PUBLIC_DEMO_GRANT_LIFETIME_SECONDS"
REFILL_ENV = "PUBLIC_DEMO_REFILL_SECONDS"
BURST_ENV = "PUBLIC_DEMO_BURST"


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


@pytest.fixture
def clock(monkeypatch) -> Clock:
    """Drive the bucket that ``create_app`` builds, without replacing its limits."""
    value = Clock()
    monkeypatch.setattr(api, "TokenBucket", lambda *args: TokenBucket(*args, clock=value))
    return value


def _app(**kwargs: object):
    settings = kwargs.pop("settings", DEMO)
    store = InMemoryAuthoritativeTaskStore()
    app = create_app(
        settings=Settings(**settings),
        task_store=store,
        task_queue=FakeTaskQueue(),
        dispatcher=MockAtomicDispatcher(store),
        state_reader=FakeStateReader(),
        result_reader=FakeResultReader(),
        enforce_availability=False,
        **kwargs,
    )
    app.state.test_store = store
    return app


def _client(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="https://demo.test")


async def _post(app, content: bytes | str, content_type: str | None = "application/json"):
    headers = {} if content_type is None else {"content-type": content_type}
    async with _client(app) as client:
        return await client.post("/api/tasks", content=content, headers=headers)


def _body_of_size(size: int) -> bytes:
    """A valid submission padded with JSON whitespace to exactly ``size`` bytes."""
    body = b'{"prompt":"hello"}'
    return body + b" " * (size - len(body))


def _refused(response: httpx.Response, status: int) -> None:
    assert response.status_code == status, response.text
    assert response.headers["cache-control"] == "no-store"
    assert "set-cookie" not in response.headers


async def _one_admission_left(app) -> None:
    """Show that nothing before this spent the single token that has refilled."""
    assert (await _post(app, b'{"prompt":"hello"}')).status_code == 202
    assert (await _post(app, b'{"prompt":"hello"}')).status_code == 429


# Settings


def test_demo_mode_reads_the_bucket_settings(monkeypatch) -> None:
    for name, value in [(MODE, "true"), (TTL, "900"), (REFILL_ENV, "7"), (BURST_ENV, "3")]:
        monkeypatch.setenv(name, value)
    settings = Settings.from_env()
    assert settings.public_demo_refill_seconds == 7
    assert settings.public_demo_burst == 3


@pytest.mark.parametrize("name", [REFILL_ENV, BURST_ENV])
@pytest.mark.parametrize("raw", [None, "", " ", "0", "-1", "1.5", " 7", "7 ", "1e3", "x"])
def test_demo_mode_without_valid_bucket_settings_fails_startup(monkeypatch, name, raw) -> None:
    for key, value in [(MODE, "true"), (TTL, "900"), (REFILL_ENV, "7"), (BURST_ENV, "3")]:
        monkeypatch.setenv(key, value)
    monkeypatch.delenv(name)
    if raw is not None:
        monkeypatch.setenv(name, raw)
    with pytest.raises(ValueError, match=name):
        Settings.from_env()


@pytest.mark.parametrize("field", ["public_demo_refill_seconds", "public_demo_burst"])
@pytest.mark.parametrize("value", [None, 0, -5, 1.5, True])
def test_settings_reject_demo_mode_without_positive_bucket_values(field, value) -> None:
    with pytest.raises(ValueError, match=field):
        Settings(**{**DEMO, field: value})


def test_mode_off_ignores_bucket_settings(monkeypatch) -> None:
    monkeypatch.delenv(MODE, raising=False)
    monkeypatch.setenv(REFILL_ENV, "nonsense")
    monkeypatch.setenv(BURST_ENV, "")
    settings = Settings.from_env()
    assert settings.public_demo_refill_seconds is None
    assert settings.public_demo_burst is None


# Token bucket


def test_bucket_starts_empty_and_refills_one_token_per_interval() -> None:
    clock = Clock()
    bucket = TokenBucket(REFILL, BURST, clock=clock)
    assert not bucket.try_take()
    clock.now += REFILL - 1
    assert not bucket.try_take()
    clock.now += 1
    assert bucket.try_take()
    assert not bucket.try_take()


def test_bucket_never_holds_more_than_the_burst() -> None:
    clock = Clock()
    bucket = TokenBucket(REFILL, BURST, clock=clock)
    clock.now += REFILL * BURST * 100
    assert [bucket.try_take() for _ in range(BURST + 1)] == [True] * BURST + [False]


def test_denials_do_not_delay_the_next_refill() -> None:
    clock = Clock()
    bucket = TokenBucket(REFILL, 1, clock=clock)
    for _ in range(REFILL):
        assert not bucket.try_take()
        clock.now += 1
    assert bucket.try_take()


# Content type


@pytest.mark.parametrize(
    "content_type",
    [
        "application/json",
        "application/json; charset=utf-8",
        "Application/JSON;charset=UTF-8",
        "application/json ; charset=utf-8",
    ],
)
async def test_json_media_type_is_accepted_with_parameters(clock, content_type) -> None:
    app = _app()
    clock.now += REFILL
    assert (await _post(app, b'{"prompt":"hello"}', content_type)).status_code == 202


@pytest.mark.parametrize(
    "content_type",
    [
        None,
        "",
        "text/plain",
        "application/x-www-form-urlencoded",
        "multipart/form-data; boundary=x",
        "application/problem+json",
        "application/jsonp",
        "application/json, text/plain",
    ],
)
async def test_other_media_types_are_refused_without_a_debit(clock, content_type) -> None:
    app = _app()
    clock.now += REFILL
    response = await _post(app, b'{"prompt":"hello"}', content_type)
    _refused(response, 415)
    await _one_admission_left(app)


async def test_repeated_content_type_headers_are_refused(clock) -> None:
    app = _app()
    async with _client(app) as client:
        response = await client.post(
            "/api/tasks",
            content=b'{"prompt":"hello"}',
            headers=[("content-type", "application/json"), ("content-type", "text/plain")],
        )
    _refused(response, 415)
    assert response.headers["cache-control"] == "no-store"


# Body size


async def test_a_body_of_exactly_the_limit_is_accepted(clock) -> None:
    app = _app()
    clock.now += REFILL
    assert MAX_BODY_BYTES == 32 * 1024
    assert (await _post(app, _body_of_size(MAX_BODY_BYTES))).status_code == 202


async def test_one_byte_over_the_limit_is_refused_without_a_debit(clock) -> None:
    app = _app()
    clock.now += REFILL
    _refused(await _post(app, _body_of_size(MAX_BODY_BYTES + 1)), 413)
    await _one_admission_left(app)


async def _call(
    app,
    chunks: list[dict],
    headers=(),
    root_path: str = "",
    path: str | None = None,
    content_type: bytes = b"application/json",
):
    """Drive the ASGI application directly, counting how much of the body it reads."""
    pending = list(chunks)
    sent: list[dict] = []

    async def receive() -> dict:
        return pending.pop(0) if pending else {"type": "http.disconnect"}

    async def send(message: dict) -> None:
        sent.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "POST",
        "scheme": "https",
        "path": path or f"{root_path}/api/tasks",
        "raw_path": (path or f"{root_path}/api/tasks").encode(),
        "root_path": root_path,
        "query_string": b"",
        "headers": [(b"content-type", content_type), *headers],
        "client": ("test", 1),
        "server": ("demo.test", 443),
    }
    await app(scope, receive, send)
    return sent, len(chunks) - len(pending)


def _chunk(body: bytes, more: bool = True) -> dict:
    return {"type": "http.request", "body": body, "more_body": more}


def _status_and_headers(sent: list[dict]) -> tuple[int, dict[bytes, bytes]]:
    return sent[0]["status"], dict(sent[0]["headers"])


async def test_a_chunked_body_is_refused_as_soon_as_it_passes_the_limit(clock) -> None:
    app = _app()
    clock.now += REFILL
    sent, read = await _call(app, [_chunk(b" " * 1024) for _ in range(100)])
    status, headers = _status_and_headers(sent)
    assert status == 413
    assert headers[b"cache-control"] == b"no-store"
    assert read == 33
    await _one_admission_left(app)


async def test_an_oversize_declared_length_is_refused_before_reading(clock) -> None:
    sent, read = await _call(
        _app(), [_chunk(b"{}", more=False)], headers=[(b"content-length", b"32769")]
    )
    status, headers = _status_and_headers(sent)
    assert status == 413
    assert headers[b"cache-control"] == b"no-store"
    assert read == 0


async def test_an_understated_length_does_not_lift_the_limit(clock) -> None:
    sent, _ = await _call(
        _app(),
        [_chunk(_body_of_size(MAX_BODY_BYTES + 1), more=False)],
        headers=[(b"content-length", b"10")],
    )
    assert _status_and_headers(sent)[0] == 413


async def test_a_chunked_body_under_the_limit_reaches_the_route_whole(clock) -> None:
    app = _app()
    clock.now += REFILL
    sent, _ = await _call(
        app, [_chunk(b'{"prompt":'), _chunk(b""), _chunk(b'"hello"}', more=False)]
    )
    assert _status_and_headers(sent)[0] == 202


async def test_a_disconnect_before_the_body_ends_spends_and_records_nothing(clock) -> None:
    app = _app()
    clock.now += REFILL
    sent, _ = await _call(app, [_chunk(b'{"prompt":"hello"}'), {"type": "http.disconnect"}])
    assert sent == []
    await _one_admission_left(app)


@pytest.mark.parametrize(
    ("root_path", "path"),
    [
        ("/demo", "/demo/api/tasks"),
        ("/demo", "/api/tasks"),  # a proxy that strips the prefix itself
        ("/a", "/api/tasks"),  # a textual prefix that is not a path segment
    ],
    ids=["prefixed", "stripped", "partial-segment"],
)
async def test_refusals_under_a_root_path_are_guarded_and_uncached(
    clock, root_path, path
) -> None:
    sent, _ = await _call(
        _app(),
        [_chunk(_body_of_size(MAX_BODY_BYTES + 1), more=False)],
        root_path=root_path,
        path=path,
    )
    status, headers = _status_and_headers(sent)
    assert status == 413
    assert headers[b"cache-control"] == b"no-store"


@pytest.mark.parametrize(
    ("root_path", "path"),
    [("/demo", "/demo/api/tasks"), ("/demo", "/api/tasks"), ("/a", "/api/tasks")],
    ids=["prefixed", "stripped", "partial-segment"],
)
async def test_a_wrong_media_type_under_a_root_path_is_refused(clock, root_path, path) -> None:
    app = _app()
    clock.now += REFILL
    sent, read = await _call(
        app,
        [_chunk(b'{"prompt":"hello"}', more=False)],
        root_path=root_path,
        path=path,
        content_type=b"text/plain",
    )
    status, headers = _status_and_headers(sent)
    assert status == 415
    assert headers[b"cache-control"] == b"no-store"
    assert read == 0
    assert app.state.test_store.registrations == {}
    await _one_admission_left(app)


@pytest.mark.parametrize(
    ("content_type", "body", "status"),
    [
        ("text/plain", b'{"prompt":"hello"}', 415),
        ("application/json", _body_of_size(MAX_BODY_BYTES + 1), 413),
        ("application/json", b'{"prompt":"hello","extra":1}', 422),
        ("application/json", b'{"prompt":"hello"}', 429),
    ],
    ids=["media-type", "oversize", "extra-field", "empty-bucket"],
)
async def test_a_trailing_slash_redirects_to_the_same_admission_controls(
    clock, content_type, body, status
) -> None:
    """``/api/tasks/`` is not a submission route: the router redirects it to the guarded one."""
    app = _app()
    async with _client(app) as client:
        response = await client.post(
            "/api/tasks/",
            content=body,
            headers={"content-type": content_type},
            follow_redirects=True,
        )
    [redirect] = response.history
    assert redirect.status_code == 307
    assert redirect.headers["location"] == "https://demo.test/api/tasks"
    assert redirect.headers["cache-control"] == "no-store"
    assert "set-cookie" not in redirect.headers
    _refused(response, status)
    assert app.state.test_store.registrations == {}


async def test_a_redirected_submission_spends_one_token(clock) -> None:
    app = _app()
    clock.now += REFILL
    async with _client(app) as client:
        response = await client.post(
            "/api/tasks/", json={"prompt": "hello"}, follow_redirects=True
        )
        again = await client.post("/api/tasks", json={"prompt": "hello"})
    assert [hop.status_code for hop in response.history] == [307]
    assert response.status_code == 202
    assert again.status_code == 429
    assert len(app.state.test_store.registrations) == 1


async def test_a_refused_read_under_a_root_path_is_uncached() -> None:
    transport = httpx.ASGITransport(app=_app(), root_path="/demo")
    async with httpx.AsyncClient(transport=transport, base_url="https://demo.test") as client:
        response = await client.get("/demo/api/tasks/unknown/result")
    assert response.status_code == 404
    assert response.json() == {"detail": "Task not found"}
    assert response.headers["cache-control"] == "no-store"


# Body content


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b"[]",
        b'"hello"',
        b"{}",
        b'{"prompt":""}',
        b'{"prompt":"   "}',
        b'{"prompt":"\\n\\t "}',
        b'{"prompt":null}',
        b'{"prompt":5}',
        b'{"prompt":["hello"]}',
        b'{"prompt":"' + b"a" * 2001 + b'"}',
        b'{"prompt":"hello","capability":"general"}',
        b'{"prompt":"hello","capability":"research"}',
        b'{"prompt":"hello","capability":""}',
        b'{"prompt":"hello","extra":1}',
    ],
)
async def test_invalid_submissions_are_422_without_a_debit_or_a_task(clock, body) -> None:
    app = _app()
    clock.now += REFILL
    _refused(await _post(app, body), 422)
    assert app.state.test_store.registrations == {}
    await _one_admission_left(app)


@pytest.mark.parametrize(
    "body",
    [
        b'{"prompt":"hello"}',
        b'{"prompt":"hello","capability":null}',
        b'{"prompt":"' + b"a" * 2000 + b'"}',
        ('{"prompt":"' + "\U0001f600" * 2000 + '"}').encode(),
    ],
    ids=["prompt-only", "null-capability", "2000-characters", "2000-astral-characters"],
)
async def test_valid_submissions_are_admitted(clock, body) -> None:
    app = _app()
    clock.now += REFILL
    assert (await _post(app, body)).status_code == 202


# Denial and concurrency


async def test_a_denial_is_readable_and_creates_nothing(clock) -> None:
    app = _app()
    response = await _post(app, b'{"prompt":"hello"}')
    _refused(response, 429)
    detail = response.json()["detail"]
    assert detail["error"] == "rate_limited"
    assert detail["message"].strip()
    assert "task_id" not in detail
    assert app.state.test_store.registrations == {}


async def test_concurrent_submissions_never_exceed_the_bucket(clock) -> None:
    app = _app()
    clock.now += REFILL * BURST
    async with _client(app) as client:
        responses = await asyncio.gather(
            *(client.post("/api/tasks", json={"prompt": "hello"}) for _ in range(20))
        )
    statuses = sorted(response.status_code for response in responses)
    assert statuses == [202] * BURST + [429] * (20 - BURST)
    assert len(app.state.test_store.registrations) == BURST


# Routing advisor


class Advisor:
    async def advise(self, prompt: str, assessment: object) -> None:
        raise AssertionError("not called here")


def test_demo_mode_refuses_to_start_with_a_routing_advisor() -> None:
    with pytest.raises(ValueError, match="routing advisor"):
        _app(advisor=Advisor())


def test_mode_off_accepts_a_routing_advisor() -> None:
    app = _app(settings={}, advisor=Advisor())
    assert app.state.submit_task._advisor is not None


# Preflight and mode off


async def test_a_cross_origin_preflight_gets_no_cors_permission() -> None:
    async with _client(_app()) as client:
        response = await client.options(
            "/api/tasks",
            headers={
                "origin": "https://elsewhere.test",
                "access-control-request-method": "POST",
                "access-control-request-headers": "content-type",
            },
        )
    assert response.status_code == 405
    assert not [name for name in response.headers if name.startswith("access-control-")]


@pytest.mark.parametrize(
    ("content_type", "body", "status"),
    [
        ("application/json", b'{"prompt":"hello","capability":"general","extra":1}', 202),
        ("application/json", _body_of_size(MAX_BODY_BYTES + 1), 202),
        ("application/vnd.api+json", b'{"prompt":"hello"}', 202),
        ("text/plain", b'{"prompt":"hello"}', 422),
    ],
    ids=["extra-fields", "oversize", "json-suffix", "text-plain"],
)
async def test_mode_off_admits_and_refuses_as_before(content_type, body, status) -> None:
    app = _app(settings={})
    response = await _post(app, body, content_type)
    assert response.status_code == status, response.text
    assert "cache-control" not in response.headers


# Console


PAGE_NOTICE = "Prompts are sent to third-party providers. Do not enter personal or sensitive data."


async def _page(app) -> str:
    async with _client(app) as client:
        response = await client.get("/")
    assert response.status_code == 200
    return response.text


async def test_the_notice_and_marker_are_shown_only_in_demo_mode() -> None:
    demo, off = await _page(_app()), await _page(_app(settings={}))
    assert f'<p id="privacy-notice" class="card-desc">{PAGE_NOTICE}</p>' in demo
    assert f'<p id="privacy-notice" class="card-desc" hidden>{PAGE_NOTICE}</p>' in off
    assert 'data-public-demo="true"' in demo
    assert 'data-public-demo="true"' not in off
