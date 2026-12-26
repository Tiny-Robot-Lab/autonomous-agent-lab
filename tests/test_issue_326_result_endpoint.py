"""Issue #326 B2 increment 2: ``GET /api/tasks/{id}/result`` answers from one snapshot.

The real application, gateway and redis-py client run against ``WirePeer``, an
in-process stand-in that speaks RESP2 without a socket. It exercises the
client's own pipeline and decoding, but it is NOT Redis: atomic ``EXEC``, ACL
enforcement and the expiry Lua scripts are modeled here, not observed. Real
Redis behavior needs the separately authorized live tests.

``EVALUATION_ONLY`` rebuilds the read path that existed before this change, so
each race test also shows the mixed answer it is meant to prevent.
"""

import asyncio
import json
from collections.abc import Callable

import httpx
import pytest
from agent_contracts import ActiveClaim, TaskResult
from orchestrator.application.ports import ClaimNotFoundError
from orchestrator.application.queries import GetTaskResult
from orchestrator.config import Settings
from orchestrator.infrastructure.redis_adapter import RedisGateway
from orchestrator.presentation.api import create_app
from redis.asyncio.connection import Connection

from tests.test_issue_37_structured_contributions import _outcome

pytestmark = pytest.mark.anyio

URL = "redis://127.0.0.1:1/0"
T = "t"
PAST = "2020-01-01T00:00:00.000000Z"
FUTURE = "2999-01-01T00:00:00.000000Z"
EVALUATION_ONLY = "evaluation_only"
PRODUCTION = "production"
WRONG_TYPE = object()
SNAPSHOT = [
    ("MULTI",),
    ("GET", f"task.outcome:{T}"),
    ("GET", f"task.result:{T}"),
    ("GET", f"task.status:{T}"),
    ("EXEC",),
]


class WirePeer:
    """Holds string records and answers GET and MULTI/EXEC in RESP2."""

    def __init__(self, records: dict[str, object]) -> None:
        self.records = records
        self.trips: list[list[tuple[str, ...]]] = []
        self.before_trip: Callable[[int], None] = lambda n: None
        self.denied: set[str] = set()
        self.connections = 0

    def handle(self, data: bytes) -> bytes:
        commands = _parse(data)
        if commands[0][0] == "CLIENT":
            return b"+OK\r\n" * len(commands)
        self.trips.append(commands)
        self.before_trip(len(self.trips))
        if commands[0] != ("MULTI",):
            [command] = commands
            return self._refusal(command) or self._get(command)
        assert commands[-1] == ("EXEC",)
        if refused := self._refusal(commands[0]):
            # No transaction opened: the queued commands run singly, EXEC fails.
            singles = b"".join(self._refusal(c) or self._get(c) for c in commands[1:-1])
            return refused + singles + b"-ERR EXEC without MULTI\r\n"
        queued = commands[1:-1]
        refusals = [self._refusal(c) for c in queued]
        replies = b"+OK\r\n" + b"".join(r or b"+QUEUED\r\n" for r in refusals)
        if any(refusals):
            return replies + b"-EXECABORT Transaction discarded because of previous errors.\r\n"
        if refused := self._refusal(commands[-1]):
            return replies + refused
        return replies + b"*%d\r\n" % len(queued) + b"".join(self._get(c) for c in queued)

    def _refusal(self, command: tuple[str, ...]) -> bytes:
        denied = self.denied.intersection(command)
        return b"-NOPERM no permissions\r\n" if denied else b""

    def _get(self, command: tuple[str, ...]) -> bytes:
        name, key = command
        assert name == "GET", f"unexpected command {name}"
        value = self.records.get(key)
        if value is None:
            return b"$-1\r\n"
        if value is WRONG_TYPE:
            return b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
        raw = value if isinstance(value, bytes) else str(value).encode()
        return b"$%d\r\n%s\r\n" % (len(raw), raw)


def _parse(data: bytes) -> list[tuple[str, ...]]:
    commands, rest = [], data
    while rest:
        head, _, rest = rest.partition(b"\r\n")
        parts = []
        for _ in range(int(head[1:])):
            size, _, rest = rest.partition(b"\r\n")
            length = int(size[1:])
            parts.append(rest[:length].decode())
            rest = rest[length + 2 :]
        commands.append(tuple(parts))
    return commands


class _Writer:
    def __init__(self, peer: WirePeer, reader: asyncio.StreamReader) -> None:
        self._peer, self._reader = peer, reader

    def writelines(self, chunks: list[bytes]) -> None:
        self._reader.feed_data(self._peer.handle(b"".join(chunks)))

    async def drain(self) -> None: ...

    def close(self) -> None: ...

    async def wait_closed(self) -> None: ...


def _gateway(records: dict[str, object]) -> tuple[RedisGateway, WirePeer]:
    peer = WirePeer(dict(records))

    class WireConnection(Connection):
        async def _connect(self) -> None:
            peer.connections += 1
            self._reader = asyncio.StreamReader()
            self._writer = _Writer(peer, self._reader)

    gateway = RedisGateway(URL, allow_unauthenticated_local_test=True)
    gateway._client.connection_pool.connection_class = WireConnection

    # Stand-ins for the two expiry scripts: each commits what its script commits.
    async def claim_timeout(task_id: str, now: str = "") -> None:
        peer.records = _ended("claim_timed_out")

    async def claim_expiry(task_id: str, now: str = "") -> None:
        if f"task.claim:{T}" not in peer.records:
            raise ClaimNotFoundError("claim is gone")
        peer.records = {f"task.status:{T}": _status("recovery_required")}

    gateway.materialize_claim_timeout = claim_timeout
    gateway.transition_expired_claim = claim_expiry
    return gateway, peer


async def _get(gateway: RedisGateway, path: str, task_id: str = T) -> httpx.Response:
    app = create_app(settings=Settings(redis_url=URL), gateway=gateway)
    if path == EVALUATION_ONLY:
        app.state.get_task_result = GetTaskResult(gateway)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(f"/api/tasks/{task_id}/result")


def _status(status: str) -> str:
    return json.dumps({"task_id": T, "status": status})


def _ended(status: str) -> dict[str, object]:
    records: dict[str, object] = {
        f"task.status:{T}": _status(status),
        f"task.outcome:{T}": _outcome(T, status, PAST).to_json(),
    }
    if status == "completed":
        records[f"task.result:{T}"] = TaskResult(task_id=T, output="answer").to_json()
    return records


def _working(expires_at: str) -> dict[str, object]:
    claim = ActiveClaim(
        task_id=T,
        root_task_id=T,
        assignment_id="asgn-1",
        claim_id="claim-1",
        turn_id="turn-1",
        fencing_epoch=1,
        runtime_principal_id="p-1",
        bound_agent_id="a-1",
        assigned_capability="research",
        execution_kind="initial",
        proof_digest="digest",
        request_id="req-1",
        delivery_expires_at=PAST,
        claimed_at=PAST,
        state="acknowledged",
        acknowledged_at=PAST,
        execution_expires_at=expires_at,
    )
    return {f"task.status:{T}": _status("working"), f"task.claim:{T}": claim.to_json()}


def _pending(deadline: str) -> dict[str, object]:
    return {f"task.status:{T}": _status("pending"), f"task.claim_deadline:{T}": deadline}


STATES: dict[str, Callable[[], dict[str, object]]] = {
    "pending": lambda: _pending(FUTURE),
    "pending_due": lambda: _pending(PAST),
    "working": lambda: _working(FUTURE),
    "working_due": lambda: _working(PAST),
    "completed": lambda: _ended("completed"),
    "failed": lambda: _ended("failed"),
    "claim_timed_out": lambda: _ended("claim_timed_out"),
    "legacy_result_due": lambda: {
        **_working(PAST),
        f"task.result:{T}": json.dumps({"task_id": T, "status": "completed", "output": "old"}),
    },
    "empty_status": lambda: {f"task.status:{T}": _status("")},
    "unknown": dict,
}


# --- Mixed answers ------------------------------------------------------------


async def _race_completion(path: str, expires_at: str) -> list[dict[str, object]]:
    """Commit a completion before each round trip in turn; return every answer."""
    answers = []
    for trip in range(1, 20):
        gateway, peer = _gateway(_working(expires_at))
        outcomes: list[str] = []

        def commit(n: int, trip: int = trip, peer: WirePeer = peer, seen: list = outcomes) -> None:
            if n == trip:
                # Like the real script, completion needs the active claim.
                won = f"task.claim:{T}" in peer.records
                seen.append("won" if won else "lost")
                if won:
                    peer.records = _ended("completed")

        peer.before_trip = commit
        response = await _get(gateway, path)
        if not outcomes:
            assert answers
            return answers
        assert response.status_code == 200
        answers.append({**response.json(), "completion": outcomes[0]})
    raise AssertionError("the read never stopped issuing round trips")


def _torn(answer: dict[str, object]) -> bool:
    return answer["status"] == "completed" and answer["output"] is None


@pytest.mark.parametrize("expires_at", [FUTURE, PAST], ids=["live", "due"])
async def test_completed_is_never_paired_with_an_absent_result(expires_at: str) -> None:
    before = await _race_completion(EVALUATION_ONLY, expires_at)
    assert sum(map(_torn, before)) == 1, "control: the old path must show the defect"

    after = await _race_completion(PRODUCTION, expires_at)
    assert not any(map(_torn, after))
    for answer in after:
        # Exactly one of completion and expiry wins, and the answer shows it.
        won = answer.pop("completion") == "won"
        assert answer == (
            TaskResult(task_id=T, output="answer").to_dict()
            if won
            else {"task_id": T, "status": "recovery_required", "output": None}
        )


# --- Expiry -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("state", "expected"),
    [("pending_due", "claim_timed_out"), ("working_due", "recovery_required")],
)
async def test_first_read_after_a_deadline_still_records_and_shows_expiry(
    state: str, expected: str
) -> None:
    gateway, peer = _gateway(STATES[state]())
    response = await _get(gateway, PRODUCTION)
    assert response.json() == {"task_id": T, "status": expected, "output": None}
    assert json.loads(str(peer.records[f"task.status:{T}"]))["status"] == expected


async def test_deadline_passing_before_the_snapshot_waits_for_the_next_read() -> None:
    gateway, peer = _gateway(_pending(FUTURE))

    def pass_deadline(_: int) -> None:
        if peer.trips[-1] == SNAPSHOT:
            peer.records[f"task.claim_deadline:{T}"] = PAST

    peer.before_trip = pass_deadline
    assert (await _get(gateway, PRODUCTION)).json()["status"] == "pending"
    assert f"task.outcome:{T}" not in peer.records
    assert (await _get(gateway, PRODUCTION)).json()["status"] == "claim_timed_out"


@pytest.mark.parametrize("state", STATES)
async def test_snapshot_is_one_read_only_transaction_after_evaluation(state: str) -> None:
    control, old = _gateway(STATES[state]())
    await _get(control, EVALUATION_ONLY)
    gateway, peer = _gateway(STATES[state]())
    await _get(gateway, PRODUCTION)
    assert peer.trips == [*old.trips, SNAPSHOT]


# --- Unchanged responses ------------------------------------------------------

FAULTS = {
    "missing": None,
    "wrong_type": WRONG_TYPE,
    "malformed": "{bad",
    "bad_shape": "{}",
    "empty": "",
    "not_utf8": b'{"task_id": "\xff\xfe"}',
}


@pytest.mark.parametrize("fault", FAULTS)
@pytest.mark.parametrize("family", ["outcome", "result", "status", "claim_deadline", "claim"])
@pytest.mark.parametrize("state", STATES)
async def test_faulty_records_give_the_same_response_and_writes(
    state: str, family: str, fault: str
) -> None:
    observed = {}
    for path in (EVALUATION_ONLY, PRODUCTION):
        records = STATES[state]()
        key = f"task.{family}:{T}"
        records.pop(key, None)
        if FAULTS[fault] is not None:
            records[key] = FAULTS[fault]
        gateway, peer = _gateway(records)
        response = await _get(gateway, path)
        observed[path] = (response.status_code, response.text, peer.records)
    assert observed[PRODUCTION] == observed[EVALUATION_ONLY]
    assert observed[PRODUCTION][0] in {200, 404, 500}


@pytest.mark.parametrize("task_id", ["nope", "%20"], ids=["unknown", "blank"])
async def test_unknown_and_blank_ids_stay_404(task_id: str) -> None:
    bodies = []
    for path in (EVALUATION_ONLY, PRODUCTION):
        gateway, _ = _gateway({})
        response = await _get(gateway, path, task_id)
        assert response.status_code == 404
        bodies.append(response.json())
    assert bodies[0] == bodies[1]


@pytest.mark.parametrize("denied", ["MULTI", "EXEC", "outcome", "result", "status"])
async def test_permission_failure_is_a_generic_500(denied: str) -> None:
    """Denied mid-request, after evaluation succeeded, so the snapshot is what fails."""
    gateway, peer = _gateway(_working(FUTURE))

    def deny(_: int) -> None:
        if peer.trips[-1] == SNAPSHOT:
            peer.denied = {denied if denied.isupper() else f"task.{denied}:{T}"}

    peer.before_trip = deny
    response = await _get(gateway, PRODUCTION)
    assert (response.status_code, response.text) == (500, "Internal Server Error")
    assert peer.trips[-1] == SNAPSHOT
    assert peer.records == _working(FUTURE)


# --- Composition --------------------------------------------------------------


def test_production_composition_supplies_the_snapshot_reader() -> None:
    gateway, _ = _gateway({})
    settings = Settings(redis_url=URL)
    for app in (
        create_app(settings=settings, gateway=gateway),
        create_app(settings=settings, task_store=gateway, dispatcher=gateway),
    ):
        query = app.state.get_task_result
        assert query._reader is gateway
        assert query._snapshots is gateway


async def test_another_result_reader_is_never_mixed_with_the_gateway() -> None:
    class OtherReader:
        async def get_result(self, task_id: str, now: str = "") -> dict[str, object]:
            return {"task_id": task_id, "status": "pending", "output": None}

    gateway, peer = _gateway(_ended("completed"))
    app = create_app(
        settings=Settings(redis_url=URL), gateway=gateway, result_reader=OtherReader()
    )
    assert (await app.state.get_task_result.execute(T))["status"] == "pending"
    assert peer.trips == []


async def test_unused_undecodable_record_neither_fails_nor_costs_the_connection() -> None:
    """The client decodes EXEC replies as a whole; the snapshot must not."""
    gateway, peer = _gateway({**_ended("completed"), f"task.status:{T}": b"\xff"})
    assert (await _get(gateway, PRODUCTION)).json()["output"] == "answer"
    assert peer.trips[-1] == SNAPSHOT
    assert peer.connections == 1
    # Decoding is only switched off for the snapshot's own reply.
    assert isinstance(await gateway._client.get(f"task.result:{T}"), str)


async def test_undecodable_record_that_is_consulted_still_fails() -> None:
    gateway, peer = _gateway(_working(FUTURE))

    def damage(_: int) -> None:
        if peer.trips[-1] == SNAPSHOT:
            peer.records[f"task.status:{T}"] = b"\xff"

    peer.before_trip = damage
    assert (await _get(gateway, PRODUCTION)).status_code == 500


async def test_evaluation_failure_is_raised_before_any_snapshot() -> None:
    gateway, peer = _gateway({f"task.outcome:{T}": "{bad"})
    assert (await _get(gateway, PRODUCTION)).status_code == 500
    assert SNAPSHOT not in peer.trips
