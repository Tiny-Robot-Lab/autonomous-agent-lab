"""Issue #326 B2 increment 4: acceptance tests L1 to L6 against a real Redis 7.4.12.

Opt-in (``live_redis_acl``, needs Docker) and never part of a plain ``pytest``
run. Without Docker they fail rather than skip: a skipped acceptance test must
not look like a passed one.

Redis comes from the repository harness: a disposable container with its own
network and volume, published on an ephemeral loopback port, running the real
``users.acl.template`` with synthetic secrets. The real application runs in
process and reaches Redis as the ``orchestrator`` identity over real
connections. ``fixture-admin`` exists only in that container; it prepares and
inspects records and never serves a request.

``SEPARATE_READS`` rebuilds the read path from before Issue #326. In the
concurrency tests it is the control: the same run must show the defect on it.
"""

from __future__ import annotations

import asyncio
import json
import random
import re
import secrets
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
import redis.asyncio as aioredis
from agent_contracts import (
    CompletionCommand,
    DelegationWaveProposalRequest,
    TaskResult,
    WaveCancellationCommand,
)
from orchestrator.application.ports import (
    ClaimNotFoundError,
    CompletionReplayAuthorizationError,
    TaskNotClaimableError,
)
from orchestrator.application.queries import GetTaskCollaboration, GetTaskResult
from orchestrator.application.use_cases import (
    AcceptDelegationWave,
    CancelDelegationWave,
    CompleteTurn,
)
from orchestrator.config import Settings
from orchestrator.infrastructure.redis_adapter import RedisGateway
from orchestrator.presentation.api import create_app

from scripts.redis_acl_live_harness import (
    ACL_TEMPLATE_PATH,
    REPO_ROOT,
    TEST_ADMIN_IDENTITY,
    LiveRedisAclCluster,
    _run_docker,
)
from tests.test_issue_34_increment_4_timeout_cancellation_recovery import (
    PEPPER,
    _accept_wave,
    _claim_and_ack_child,
    _principal,
    _setup_acknowledged_wave_parent,
    _wave_items,
)

pytestmark = [pytest.mark.live_redis_acl, pytest.mark.anyio]

ROOT = "root-326"
COLLABORATION = f"/api/tasks/{ROOT}/collaboration"
RESULT = f"/api/tasks/{ROOT}/result"
SEPARATE_READS = "separate_reads"
PRODUCTION = "production"
GENERIC_500 = (500, "Internal Server Error")
CORRUPT = (500, '{"detail":"Authoritative record corruption detected"}')

TRIALS = 40
# The control runs until it shows the defect; reaching the cap is a failure.
CONTROL_CAP = 300
# Longer than two rounds of appendfsync everysec.
FSYNC_WAIT_SECONDS = 2.5

Event = Callable[[], Awaitable[Any]]


# --- Disposable Redis ---------------------------------------------------------


def _leftovers(token: str) -> list[str]:
    """Name every Docker object that still carries this cluster's token."""
    found = []
    for listing in (["ps", "--all"], ["volume", "ls"], ["network", "ls"]):
        column = "{{.Names}}" if listing[0] == "ps" else "{{.Name}}"
        names = _run_docker(["docker", *listing, "--format", column]).stdout.split()
        found += [name for name in names if token in name]
    return found


@contextmanager
def disposable_cluster() -> Generator[LiveRedisAclCluster]:
    """Start one cluster, remove it whatever happens, and prove it is gone."""
    cluster = LiveRedisAclCluster.start(
        build_service_images=False,
        publish_host_port=True,
        appendonly=True,
        persistent_data=True,
    )
    try:
        yield cluster
    finally:
        cluster.cleanup()
        assert _leftovers(cluster.token) == []
        assert not cluster.temp_dir.exists()


@pytest.fixture(scope="module")
def cluster() -> Generator[LiveRedisAclCluster]:
    with disposable_cluster() as started:
        yield started


class Live:
    """Connections to one disposable Redis for one test."""

    def __init__(self, cluster: LiveRedisAclCluster) -> None:
        self.cluster = cluster
        self._opened: list[Any] = []
        self.connect()

    def connect(self) -> None:
        """Open fixture-admin and orchestrator connections on the current port."""
        self.admin = self._admin(decode=True)
        self.raw = self._admin(decode=False)
        self.gateway = self.gateway_as("orchestrator", self.cluster.secrets_map["orchestrator"])

    def _admin(self, *, decode: bool) -> Any:
        client = aioredis.from_url(
            self.cluster.redis_url,
            username=TEST_ADMIN_IDENTITY,
            password=self.cluster.admin_secret,
            decode_responses=decode,
            protocol=2,
        )
        self._opened.append(client)
        return client

    def gateway_as(self, username: str, password: str) -> RedisGateway:
        gateway = RedisGateway(self.cluster.redis_url, username=username, password=password)
        self._opened.append(gateway)
        return gateway

    async def aclose(self) -> None:
        while self._opened:
            await self._opened.pop().aclose()

    async def denials(self) -> list[dict[str, Any]]:
        """Return the ACL log. Each entry names the user and the refused object."""
        entries = await self.admin.execute_command("ACL", "LOG")
        return [e if isinstance(e, dict) else dict(zip(e[::2], e[1::2], strict=True)) for e in entries]

    async def forget_denials(self) -> None:
        await self.admin.execute_command("ACL", "LOG", "RESET")

    async def writes(self) -> int:
        """Redis's own count of changes to the data set."""
        return int((await self.admin.info("persistence"))["rdb_changes_since_last_save"])

    async def state(self) -> dict[str, Any]:
        """Every key with its type, logical value and whether it expires."""
        read = {
            b"string": self.raw.get,
            b"set": self.raw.smembers,
            b"hash": self.raw.hgetall,
            b"list": lambda key: self.raw.lrange(key, 0, -1),
            b"zset": lambda key: self.raw.zrange(key, 0, -1, withscores=True),
            b"stream": self.raw.xrange,
        }
        state = {}
        for key in sorted(await self.raw.keys("*")):
            kind = await self.raw.type(key)
            state[key.decode()] = (kind, await read[kind](key), await self.raw.pttl(key) >= 0)
        return state


@pytest.fixture
async def live(cluster: LiveRedisAclCluster) -> AsyncGenerator[Live]:
    session = Live(cluster)
    try:
        await session.admin.flushdb()
        await session.forget_denials()
        yield session
        # L2 applies to every test: a test that expects denials clears them.
        refused = await session.denials()
        assert refused == [], "unexpected ACL denial"
    finally:
        await session.aclose()


# --- Application and records --------------------------------------------------


def _client(gateway: RedisGateway, path: str = PRODUCTION) -> httpx.AsyncClient:
    app = create_app(settings=Settings(redis_url="redis://127.0.0.1:1/0"), gateway=gateway)
    if path == SEPARATE_READS:
        app.state.get_task_result = GetTaskResult(gateway)
        app.state.get_task_collaboration = GetTaskCollaboration(gateway, gateway)
    else:
        assert app.state.get_task_result._snapshots is gateway
        assert app.state.get_task_collaboration._snapshots is gateway
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    return httpx.AsyncClient(transport=transport, base_url="http://test")


async def _read(gateway: RedisGateway, url: str, path: str = PRODUCTION) -> tuple[int, str]:
    async with _client(gateway, path) as client:
        response = await client.get(url)
    return response.status_code, response.text


async def _read_ok(gateway: RedisGateway, url: str, path: str = PRODUCTION) -> dict[str, Any]:
    status, text = await _read(gateway, url, path)
    assert status == 200, (url, status, text)
    return json.loads(text)


def _ago(seconds: float) -> datetime:
    return datetime.now(UTC) - timedelta(seconds=seconds)


async def _parent(live: Live, age: float, parent_id: str = ROOT) -> tuple[Any, ...]:
    """An acknowledged parent whose 900 s execution claim started ``age`` s ago."""

    async def authority(task_id: str, record: Any) -> None:
        await live.admin.set(f"task.authority:{task_id}", record.to_json())

    return await _setup_acknowledged_wave_parent(
        live.gateway, parent_id=parent_id, now_dt=_ago(age), set_authority_fn=authority
    )


async def _wave(live: Live, age: float, parent_id: str = ROOT) -> dict[str, Any]:
    """An accepted wave of two children with 300 s to claim, accepted ``age`` s ago."""

    async def authority(task_id: str, record: Any) -> None:
        await live.admin.set(f"task.authority:{task_id}", record.to_json())

    return await _accept_wave(
        live.gateway,
        parent_id=parent_id,
        max_children=2,
        now_dt=_ago(age),
        child_claim_deadline_seconds=300,
        set_authority_fn=authority,
    )


async def _complete(
    live: Live, principal: Any, task_id: str, assignment_id: str, proof: str, kind: str
) -> None:
    command = CompletionCommand(
        completion_command_id=f"cmd-{task_id}",
        assignment_id=assignment_id,
        execution_kind=kind,
        completed_result=TaskResult(task_id=task_id, output="answer"),
    )
    await CompleteTurn(live.gateway, live.gateway, PEPPER, clock=lambda: datetime.now(UTC)).execute(
        principal, task_id, command.to_dict(), proof
    )


async def _claimed(live: Live, child: str, suffix: str, age: float) -> Event:
    """Claim a child ``age`` s ago; the returned event completes it."""
    principal, claim = await _claim_and_ack_child(
        live.gateway,
        child,
        _ago(age),
        principal_suffix=suffix,
        execution_claim_timeout_seconds=900,
    )
    return lambda: _complete(
        live,
        principal,
        child,
        claim.assignment.assignment_id,
        claim.assignment_proof,
        "delegated_child",
    )


async def _resolved(live: Live) -> dict[str, Any]:
    wave = await _wave(live, 100)
    for index, child in enumerate(wave["children"]):
        await (await _claimed(live, child, str(index), 90))()
    return wave


# --- L1: consistent answers under real concurrency ----------------------------

TERMINAL = {"completed", "failed", "claim_timed_out"}
RESIDUAL = "ended / barrier_resolved"


def violated(answer: dict[str, Any]) -> list[str]:
    """List the design's invariants I3 to I6 that a collaboration answer breaks."""
    parent, state = answer["parent_status"], answer["continuation_state"]
    resolution = answer["wave_resolution"]
    if not answer["has_collaboration"]:
        return ["I3"] if parent == "waiting_for_children" else []
    children = answer["children"]
    statuses = [child["status"] for child in children]
    broken = []
    if not (resolution is None) == (parent == "waiting_for_children") == (state == "active"):
        broken.append("I3")
    if resolution == "CANCELLED" and (parent, state) != ("cancelled", "closed"):
        broken.append("I4")
    if resolution is None and (RESIDUAL in statuses or set(statuses) <= TERMINAL):
        broken.append("I5")
    if any((c["terminal_status"] is None) == (c["status"] in TERMINAL) for c in children):
        broken.append("I6")
    if resolution not in (None, "CANCELLED") and [
        (c["child_task_id"], c["status"]) for c in answer["contributions"]
    ] != [(c["task_id"], c["status"]) for c in children]:
        broken.append("contributions")
    return broken


async def _accepting(live: Live) -> Event:
    principal, parent, assignment, proof, artifact = await _parent(live, 60)
    request = DelegationWaveProposalRequest(
        proposal_id="proposal-326",
        items=_wave_items(parent, count=2, art_id=artifact.artifact_id),
        barrier_policy="WAIT_ALL",
    )
    use_case = AcceptDelegationWave(live.gateway, PEPPER, child_claim_deadline_seconds=300)
    return lambda: use_case.execute(principal, parent, assignment, proof, request)


async def _completing(live: Live) -> Event:
    wave = await _wave(live, 100)
    events = [await _claimed(live, c, str(i), 90) for i, c in enumerate(wave["children"])]

    async def both() -> None:
        for event in events:
            await event()

    return both


async def _completing_beside_a_due_child(live: Live) -> Event:
    wave = await _wave(live, 400)
    return await _claimed(live, wave["children"][1], "1", 120)


async def _cancelling_beside_a_due_child(live: Live) -> Event:
    wave = await _wave(live, 400)
    await _claimed(live, wave["children"][1], "1", 120)
    command = WaveCancellationCommand(
        cancellation_decision_id="cancel-326", parent_task_id=ROOT, wave_id=wave["wave_id"]
    )
    operator = _principal("cancel", "cancel-agent", ("wave_cancel_operator",))
    return lambda: CancelDelegationWave(live.gateway).execute(operator, command)


RACES = {
    "acceptance": (_accepting, "waiting_for_children", None),
    "completions": (_completing, "resumable", "SATISFIED"),
    "completion_beside_a_due_child": (_completing_beside_a_due_child, "resumable", "SATISFIED"),
    "cancellation_beside_a_due_child": (_cancelling_beside_a_due_child, "cancelled", "CANCELLED"),
}


async def _race(
    live: Live, path: str, url: str, event: Event, *, readers: int
) -> list[dict[str, Any]]:
    """Commit while several requests read, each over its own Redis connection."""
    async with _client(live.gateway, path) as client:

        async def read() -> httpx.Response:
            await asyncio.sleep(random.random() * 0.012)
            return await client.get(url)

        async def commit() -> None:
            await asyncio.sleep(random.random() * 0.006)
            await event()

        *responses, _ = await asyncio.gather(*(read() for _ in range(readers)), commit())
    assert {r.status_code for r in responses} == {200}, [r.text for r in responses]
    return [response.json() for response in responses]


async def _until_control_shows_the_defect(
    trial: Callable[[], Awaitable[int]], record_property: Callable[[str, object], None]
) -> None:
    mixed = 0
    for trials in range(1, CONTROL_CAP + 1):
        mixed += await trial()
        if mixed and trials >= 10:
            record_property("control_trials", trials)
            record_property("control_mixed_answers", mixed)
            return
    pytest.fail(f"inconclusive: the old read path stayed consistent for {CONTROL_CAP} trials")


@pytest.mark.parametrize("race", RACES)
async def test_l1_collaboration_is_consistent_under_concurrency(
    live: Live, race: str, record_property: Callable[[str, object], None]
) -> None:
    prepare, parent_status, resolution = RACES[race]

    async def trial(path: str) -> list[dict[str, Any]]:
        await live.admin.flushdb()
        answers = await _race(live, path, COLLABORATION, await prepare(live), readers=4)
        settled = await _read_ok(live.gateway, COLLABORATION)
        assert (settled["parent_status"], settled["wave_resolution"]) == (parent_status, resolution)
        assert violated(settled) == []
        return answers

    async def control() -> int:
        return sum(bool(violated(answer)) for answer in await trial(SEPARATE_READS))

    await _until_control_shows_the_defect(control, record_property)
    answers = [answer for _ in range(TRIALS) for answer in await trial(PRODUCTION)]
    record_property("production_answers", len(answers))
    assert [(violated(a), a) for a in answers if violated(a)] == []


async def test_l1_completed_result_always_has_its_output(
    live: Live, record_property: Callable[[str, object], None]
) -> None:
    async def trial(path: str) -> list[dict[str, Any]]:
        await live.admin.flushdb()
        principal, task_id, assignment, proof, _ = await _parent(live, 60)
        return await _race(
            live,
            path,
            RESULT,
            lambda: _complete(live, principal, task_id, assignment, proof, "initial"),
            readers=6,
        )

    def torn(answer: dict[str, Any]) -> bool:
        return answer["status"] == "completed" and answer["output"] != "answer"

    async def control() -> int:
        return sum(map(torn, await trial(SEPARATE_READS)))

    await _until_control_shows_the_defect(control, record_property)
    answers = [answer for _ in range(TRIALS) for answer in await trial(PRODUCTION)]
    record_property("production_answers", len(answers))
    assert {answer["status"] for answer in answers} <= {"working", "completed"}
    assert [answer for answer in answers if torn(answer)] == []


async def test_l1_expiry_and_completion_have_one_winner(
    live: Live, record_property: Callable[[str, object], None]
) -> None:
    wins = {"completed": 0, "recovery_required": 0}
    refusals: set[str] = set()
    for _ in range(TRIALS):
        await live.admin.flushdb()
        principal, task_id, assignment, proof, _ = await _parent(live, 1000)
        lost: list[str] = []

        async def complete(
            args: tuple[Any, ...] = (principal, task_id, assignment, proof), lost: list = lost
        ) -> None:
            try:
                await _complete(live, *args, "initial")
            except (
                ClaimNotFoundError,
                CompletionReplayAuthorizationError,
                TaskNotClaimableError,
            ) as exc:
                lost.append(type(exc).__name__)

        answers = await _race(live, PRODUCTION, RESULT, complete, readers=4)
        settled = await _read_ok(live.gateway, RESULT)
        winner = "recovery_required" if lost else "completed"
        wins[winner] += 1
        refusals.update(lost)
        assert (settled["status"], settled["output"]) == (winner, None if lost else "answer")
        assert [answer for answer in answers if answer != settled] == []
    record_property("winners", json.dumps(wins))
    record_property("late_completion_refused_as", ", ".join(sorted(refusals)))


async def test_l1_first_read_of_a_due_wave_shows_the_whole_expiry(live: Live) -> None:
    await _wave(live, 400)
    assert violated(await _read_ok(live.gateway, COLLABORATION, SEPARATE_READS)) != []

    await live.admin.flushdb()
    await _wave(live, 400)
    answer = await _read_ok(live.gateway, COLLABORATION)
    assert violated(answer) == []
    assert (answer["parent_status"], answer["wave_resolution"]) == ("resumable", "SATISFIED")
    assert [child["status"] for child in answer["children"]] == ["claim_timed_out"] * 2


# --- L2: the unmodified ACL, and damaged records ------------------------------


async def test_l2_unmodified_acl_allows_every_read_and_due_expiry(live: Live) -> None:
    assert (await live.admin.info("server"))["redis_version"] == "7.4.12"
    assert REPO_ROOT / "infrastructure" / "redis" / "users.acl.template" == ACL_TEMPLATE_PATH

    await _parent(live, 60)
    assert (await _read_ok(live.gateway, RESULT))["status"] == "working"
    assert (await _read_ok(live.gateway, COLLABORATION))["has_collaboration"] is False

    await live.admin.flushdb()
    await _parent(live, 1000)
    assert (await _read_ok(live.gateway, RESULT))["status"] == "recovery_required"
    await live.admin.flushdb()
    await _parent(live, 1000)
    answer = await _read_ok(live.gateway, COLLABORATION)
    assert answer["parent_status"] == "recovery_required"

    await live.admin.flushdb()
    child = (await _wave(live, 400))["children"][0]
    due = await _read_ok(live.gateway, f"/api/tasks/{child}/result")
    assert due["status"] == "claim_timed_out"
    assert (await _read_ok(live.gateway, COLLABORATION))["wave_resolution"] == "SATISFIED"

    await live.admin.flushdb()
    await _resolved(live)
    assert len((await _read_ok(live.gateway, COLLABORATION))["contributions"]) == 2
    assert await live.denials() == []


def _captured_keys(wave: dict[str, Any]) -> list[str]:
    """The records behind one collaboration answer (design section 4.2)."""
    wave_id = wave["wave_id"]
    parent = [f"task.{f}:{ROOT}" for f in ("status", "outcome", "lineage", "continuation_latest")]
    families = ("status", "outcome", "result", "lineage", "required_capability")
    return [
        *parent,
        f"task.input:{ROOT}:1",
        f"task.continuation:{ROOT}:2",
        f"task.delegation_wave:{ROOT}:{wave_id}",
        f"task.delegation_wave_resolution:{ROOT}:{wave_id}",
        *(f"task.{family}:{child}" for child in wave["children"] for family in families),
        *(f"task.input:{child}:1" for child in wave["children"]),
    ]


@pytest.mark.parametrize("resolved", [False, True], ids=["waiting", "resolved"])
async def test_l2_damaged_records_answer_as_before(live: Live, resolved: bool) -> None:
    """Missing, wrong-type, malformed and non-UTF-8 records on the real server."""
    wave = await (_resolved(live) if resolved else _wave(live, 100))
    child = wave["children"][0]
    result_url = f"/api/tasks/{child}/result"
    result_keys = [f"task.{family}:{child}" for family in ("outcome", "result", "status")]
    requests = [(COLLABORATION, key) for key in _captured_keys(wave)]
    requests += [(result_url, key) for key in result_keys]
    # A terminal outcome takes precedence over the stored status, and the
    # parent's input matters only when its status is missing.
    unused = {f"task.input:{ROOT}:1", *(f"task.status:{c}" for c in wave["children"])}

    async def damage(key: str, fault: str) -> None:
        await live.admin.delete(key)
        if fault == "wrong_type":
            await live.admin.rpush(key, "x")
        elif fault == "malformed":
            await live.admin.set(key, "{bad")
        elif fault == "not_utf8":
            await live.raw.set(key, b'{"task_id": "\xff\xfe"}')

    intact = {url: await _read(live.gateway, url) for url in (COLLABORATION, result_url)}
    before = await live.state()
    different = []
    for url, key in requests:
        saved = await live.raw.dump(key)
        for fault in ("missing", "wrong_type", "malformed", "not_utf8"):
            await damage(key, fault)
            writes = await live.writes()
            old = await _read(live.gateway, url, SEPARATE_READS)
            new = await _read(live.gateway, url)
            assert await live.writes() == writes, (url, key, fault)
            if old != new:
                different.append((url, key, fault, old, new))
            if resolved and fault == "not_utf8":
                damaged = CORRUPT if url == COLLABORATION else GENERIC_500
                assert new == (intact[url] if key in unused else damaged), (url, key)
        await live.admin.delete(key)
        if saved is not None:
            await live.raw.restore(key, 0, saved)
    assert different == []
    assert await live.state() == before


# --- L3: denied access --------------------------------------------------------


def _rules_without(line: str, cut: str) -> list[str]:
    """Turn one ACL LIST line into SETUSER rules, without its password or ``cut``."""
    root, *selectors = [part for part in re.findall(r"\([^)]*\)|[^()]+", line) if part.strip()]
    rules = root.split()[2:]
    assert cut in rules
    kept = [r for r in rules if r not in ("on", cut) and not r.startswith(("#", "sanitize"))]
    for selector in selectors:
        inner = [rule for rule in selector.strip("()").split() if rule != cut]
        kept.append(f"({' '.join(inner)})")
    return kept


async def _orchestrator_acl(live: Live) -> str:
    lines = await live.admin.execute_command("ACL", "LIST")
    [line] = [line for line in lines if line.startswith("user orchestrator ")]
    return line


@pytest.mark.parametrize(
    ("endpoint", "cut"),
    [
        ("collaboration", "~task.delegation_wave_resolution:*"),  # denied during evaluation
        ("collaboration", "~task.required_capability:*"),  # denied inside the transaction
        ("collaboration", "+exec"),
        ("result", "~task.result:*"),
        ("result", "+exec"),
    ],
)
async def test_l3_denied_access_is_a_generic_500(live: Live, endpoint: str, cut: str) -> None:
    """A separate synthetic identity loses one grant; the orchestrator keeps all."""
    wave = await _resolved(live)
    url = COLLABORATION if endpoint == "collaboration" else f"/api/tasks/{wave['children'][0]}/result"
    acl = await _orchestrator_acl(live)
    password = secrets.token_urlsafe(24)
    await live.admin.execute_command(
        "ACL", "SETUSER", "probe", "reset", "on", f">{password}", *_rules_without(acl, cut)
    )
    try:
        state, writes = await live.state(), await live.writes()
        probe = live.gateway_as("probe", password)
        # Twice: a refused transaction must not break the pooled connection.
        assert await _read(probe, url) == GENERIC_500
        assert await _read(probe, url) == GENERIC_500
        assert (await live.writes(), await live.state()) == (writes, state)
        assert {entry["username"] for entry in await live.denials()} == {"probe"}
        assert await _orchestrator_acl(live) == acl
        assert (await _read(live.gateway, url))[0] == 200
    finally:
        await live.admin.execute_command("ACL", "DELUSER", "probe")
        await live.forget_denials()


# --- L4: commands and writes --------------------------------------------------


async def _commands(live: Live, url: str, path: str) -> dict[str, int]:
    """Count the commands of one request on an already open connection."""
    await _read_ok(live.gateway, url, path)
    await live.admin.config_resetstat()
    await _read_ok(live.gateway, url, path)
    stats = await live.admin.info("commandstats")
    calls = {name.removeprefix("cmdstat_"): entry["calls"] for name, entry in stats.items()}
    return {name: count for name, count in calls.items() if name not in ("info", "config|resetstat")}


@pytest.mark.parametrize("resolved", [False, True], ids=["waiting", "resolved"])
async def test_l4_snapshot_adds_only_one_read_only_transaction(live: Live, resolved: bool) -> None:
    wave = await (_resolved(live) if resolved else _wave(live, 100))
    urls = {COLLABORATION: 20, f"/api/tasks/{wave['children'][0]}/result": 3}
    state, writes = await live.state(), await live.writes()
    for url, captured in urls.items():
        assert set(await _commands(live, url, SEPARATE_READS)) == {"get"}
        commands = await _commands(live, url, PRODUCTION)
        assert set(commands) == {"get", "multi", "exec"}
        assert (commands["multi"], commands["exec"]) == (1, 1)
        assert commands["get"] > captured
    assert (await live.writes(), await live.state()) == (writes, state)


async def test_l4_due_expiry_writes_what_it_wrote_before(live: Live) -> None:
    changed = {}
    for path in (SEPARATE_READS, PRODUCTION):
        await live.admin.flushdb()
        wave = await _wave(live, 400)
        before = await live.state()
        await _read_ok(live.gateway, COLLABORATION, path)
        after = await live.state()
        names = {k for k in before.keys() | after.keys() if before.get(k) != after.get(k)}
        for index, task_id in enumerate((*wave["children"], wave["wave_id"])):
            names = {name.replace(task_id, f"<{index}>") for name in names}
        changed[path] = names

        writes = await live.writes()
        await _read_ok(live.gateway, COLLABORATION, path)
        assert await live.writes() == writes, "a second read must not write"
    assert changed[SEPARATE_READS] == changed[PRODUCTION] != set()


# --- L5: persistence ----------------------------------------------------------


def _crash_and_start(cluster: LiveRedisAclCluster) -> None:
    _run_docker(["docker", "kill", "--signal", "KILL", cluster.redis_container])
    _run_docker(["docker", "start", cluster.redis_container])
    cluster._wait_until_healthy()
    cluster._refresh_published_host_port()


async def test_l5_recorded_expiry_survives_restart_and_crash(live: Live) -> None:
    for name, value in (("appendonly", "yes"), ("appendfsync", "everysec")):
        assert await live.admin.config_get(name) == {name: value}
    seeds = {"graceful": live.cluster.restart_redis, "crash": lambda: _crash_and_start(live.cluster)}
    expected: dict[str, dict[str, Any]] = {}
    for how, restart in seeds.items():
        # New expiry before each restart, recorded by the reads themselves.
        await _wave(live, 400, f"wave-{how}")
        await _parent(live, 1000, f"root-{how}")
        for url in (f"/api/tasks/wave-{how}/collaboration", f"/api/tasks/root-{how}/result"):
            writes = await live.writes()
            expected[url] = await _read_ok(live.gateway, url)
            assert await live.writes() > writes, url
        assert expected[f"/api/tasks/wave-{how}/collaboration"]["wave_resolution"] == "SATISFIED"
        assert expected[f"/api/tasks/root-{how}/result"]["status"] == "recovery_required"

        await asyncio.sleep(FSYNC_WAIT_SECONDS)
        state = await live.state()
        await live.aclose()
        restart()
        live.connect()
        assert await live.state() == state, how
        assert {url: await _read_ok(live.gateway, url) for url in expected} == expected, how
        assert await live.state() == state, how


# --- L6: isolation and cleanup ------------------------------------------------


async def test_l6_cluster_is_isolated_and_leaves_nothing_behind() -> None:
    with disposable_cluster() as cluster:
        inspected = _run_docker(["docker", "inspect", cluster.redis_container]).stdout
        [container] = json.loads(inspected)
        published = container["NetworkSettings"]["Ports"]
        assert set(published) == {"6379/tcp"}
        assert {binding["HostIp"] for binding in published["6379/tcp"]} == {"127.0.0.1"}
        assert set(container["NetworkSettings"]["Networks"]) == {cluster.network_name}
        assert container["HostConfig"]["Privileged"] is False
        volumes = [m for m in container["Mounts"] if m["Type"] == "volume"]
        assert [(m["Name"], m["Destination"]) for m in volumes] == [
            (cluster.data_volume_name, "/data")
        ]
        assert all(not m["RW"] for m in container["Mounts"] if m["Type"] == "bind")
        own = {cluster.redis_container, cluster.network_name, cluster.data_volume_name}
        assert set(_leftovers(cluster.token)) == own
    # disposable_cluster has checked that nothing carrying the token remains.
    assert _leftovers(cluster.token) == []
