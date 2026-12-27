"""Issue #326 B2 increment 3: ``GET /api/tasks/{id}/collaboration`` answers from one snapshot.

The real application, gateway and redis-py client run against ``WirePeer``, the
in-process RESP2 stand-in from the increment 2 tests. It is NOT Redis: atomic
``EXEC``, ACL enforcement and the expiry Lua scripts are modeled here, not
observed. Real Redis behavior needs the separately authorized live tests.

``SEPARATE_READS`` rebuilds the read path that existed before this change, so
each race test also shows the mixed answers it is meant to prevent.
"""

import json
import logging
from collections.abc import Awaitable, Callable

import httpx
import pytest
from fastapi import FastAPI
from orchestrator.application.ports import WaveAlreadyResolvedError
from orchestrator.application.queries import GetTaskCollaboration
from orchestrator.config import Settings
from orchestrator.infrastructure import redis_adapter
from orchestrator.infrastructure.redis_adapter import RedisGateway
from orchestrator.presentation.api import create_app

from tests import test_issue_326_result_endpoint as wire
from tests.test_authoritative_task_store import (
    InMemoryAuthoritativeTaskStore,
    MockAtomicDispatcher,
)
from tests.test_issue_37_structured_contributions import (
    RESIDUAL,
    _deadline,
    _outcome,
    _resolved_wave,
    _seed_collaborative,
)
from tests.test_issue_326_read_snapshots import _records
from tests.test_issue_326_result_endpoint import FAULTS, PAST, URL, WirePeer

pytestmark = pytest.mark.anyio

P = "parent-326"
WAVE = "wave-37"
SEPARATE_READS = "separate_reads"
PRODUCTION = "production"
CORRUPT = (500, {"detail": "Authoritative record corruption detected"})
Records = dict[str, object]


# --- Recorded states ----------------------------------------------------------

# Seeds carry the time they were built, so each state is built once.
_SEEDED: dict[str, Records] = {}


async def _wave(
    parent_status: str,
    state: str,
    resolution: str | None,
    statuses: dict[str, str],
    wave_id: str = WAVE,
) -> Records:
    name = repr((parent_status, state, resolution, statuses, wave_id))
    if name in _SEEDED:
        return dict(_SEEDED[name])
    store = InMemoryAuthoritativeTaskStore()
    task_id, _ = await _seed_collaborative(
        store,
        parent_status=parent_status,
        continuation_state=state,
        wave_id=wave_id,
        wave_resolution=resolution,
        children=[
            {
                "cid": child,
                "live_status": status,
                "outcome_status": None if status in ("pending", "working", RESIDUAL) else status,
            }
            for child, status in statuses.items()
        ],
    )
    # The seed picks a random parent ID; every state here must share one.
    _SEEDED[name] = {
        key.replace(task_id, P): str(value).replace(task_id, P)
        for key, value in _records(store).items()
    }
    return dict(_SEEDED[name])


async def _single() -> Records:
    records = await _waiting()
    kept = ("task.status", "task.lineage", "task.input")
    single = {k: v for k, v in records.items() if P in k.split(":") and k.startswith(kept)}
    return {**single, f"task.status:{P}": json.dumps({"task_id": P, "status": "working"})}


async def _waiting() -> Records:
    return await _wave(
        "waiting_for_children", "active", None, {"c0": "pending", "c1": "pending"}
    )


async def _one_done() -> Records:
    return await _wave(
        "waiting_for_children", "active", None, {"c0": "completed", "c1": "pending"}
    )


async def _one_done_other_due() -> Records:
    return {**await _one_done(), "task.claim_deadline:c1": PAST}


async def _due() -> Records:
    return {**await _waiting(), "task.claim_deadline:c1": PAST}


async def _satisfied() -> Records:
    return await _wave(
        "resumable", "released", "SATISFIED", {"c0": "completed", "c1": "completed"}
    )


async def _timed_out_last() -> Records:
    # WAIT_ALL resolves as SATISFIED once every child is terminal.
    return await _wave(
        "resumable", "released", "SATISFIED", {"c0": "completed", "c1": "claim_timed_out"}
    )


async def _timed_out_first() -> Records:
    return await _wave(
        "waiting_for_children", "active", None, {"c0": "pending", "c1": "claim_timed_out"}
    )


async def _cancelled() -> Records:
    records = await _wave("cancelled", "closed", None, {"c0": "completed", "c1": RESIDUAL})
    entries = {
        "c0": ("completed", _outcome("c0", "completed", PAST).outcome_id),
        "c1": (RESIDUAL, None),
    }
    resolved = _resolved_wave(
        P, WAVE, entries, "CANCELLED", PAST, _deadline(2, PAST).wave_deadline
    )
    return {**records, f"task.delegation_wave_resolution:{P}:{WAVE}": resolved.to_json()}


async def _next_wave() -> Records:
    """A later continuation that names another wave with other children."""
    records = await _wave(
        "waiting_for_children", "active", None, {"d0": "pending", "d1": "pending"}, "wave-38"
    )
    continuation = json.loads(str(records.pop(f"task.continuation:{P}:2")))
    records[f"task.continuation:{P}:3"] = json.dumps({**continuation, "continuation_version": 3})
    records[f"task.continuation_latest:{P}"] = "3"
    return records


async def _unequal_membership(source: Callable[[], Awaitable[Records]]) -> Records:
    """The continuation lists other children than the accepted wave does."""
    records = await source()
    key = f"task.continuation:{P}:2"
    continuation = json.loads(str(records[key]))
    records[key] = json.dumps({**continuation, "required_child_task_ids": ["c0", "other"]})
    return records


async def _empty(task_id: str) -> Records:
    return {**await _waiting(), f"task.status:{task_id}": json.dumps({"status": ""})}


async def _unknown() -> Records:
    return {}


STATES: dict[str, Callable[[], Awaitable[Records]]] = {
    "unknown": _unknown,
    "single": _single,
    "waiting": _waiting,
    "due": _due,
    "satisfied": _satisfied,
    "cancelled": _cancelled,
    "unequal_unresolved": lambda: _unequal_membership(_due),
    "unequal_resolved": lambda: _unequal_membership(_satisfied),
    "empty_parent_status": lambda: _empty(P),
    "empty_child_status": lambda: _empty("c0"),
}


# --- Harness ------------------------------------------------------------------


class Expiry:
    """Stand-in for the claim-timeout script: times out c1, given the state of c0."""

    def __init__(self, peer: WirePeer, first: Records, last: Records) -> None:
        self._peer, self._first, self._last = peer, first, last
        self.calls: list[str] = []

    async def __call__(self, task_id: str, now: str = "") -> None:
        self.calls.append(task_id)
        records = self._peer.records
        if f"task.delegation_wave_resolution:{P}:{WAVE}" in records:
            raise WaveAlreadyResolvedError("wave is resolved")
        records.update(self._last if "task.outcome:c0" in records else self._first)
        records.pop("task.claim_deadline:c1")


async def _gateway(records: Records) -> tuple[RedisGateway, WirePeer, Expiry]:
    gateway, peer = wire._gateway(records)
    expiry = Expiry(peer, await _timed_out_first(), await _timed_out_last())
    gateway.materialize_claim_timeout = expiry
    return gateway, peer, expiry


async def _get(
    gateway: RedisGateway,
    path: str = PRODUCTION,
    task_id: str = P,
    app: FastAPI | None = None,
) -> httpx.Response:
    if app is None:
        app = create_app(settings=Settings(redis_url=URL), gateway=gateway)
    else:
        # A reused app was composed over an earlier gateway, and its other app.state
        # entries still point there. This route reads only the query below, wired as
        # create_app wires it. Anything else it starts to read must be replaced here too.
        app.state.gateway = gateway
        app.state.get_task_collaboration = GetTaskCollaboration(
            task_store=gateway, completion_store=gateway, snapshots=gateway
        )
    if path == SEPARATE_READS:
        app.state.get_task_collaboration = GetTaskCollaboration(gateway, gateway)
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.get(f"/api/tasks/{task_id}/collaboration")


async def _settled(records: Records) -> dict[str, object]:
    """The answer for records that nothing is changing."""
    gateway, _, expiry = await _gateway(records)
    response = await _get(gateway, SEPARATE_READS)
    assert response.status_code == 200, response.text
    assert expiry.calls == []
    return response.json()


def _snapshots(peer: WirePeer) -> list[list[tuple[str, ...]]]:
    return [trip for trip in peer.trips if trip[0] == ("MULTI",)]


def _body(response: httpx.Response) -> tuple[int, object]:
    return response.status_code, response.json()


GENERIC_500 = (500, "Internal Server Error")


def _text(response: httpx.Response) -> tuple[int, str]:
    return response.status_code, response.text


# --- Mixed answers ------------------------------------------------------------


async def _race(
    path: str, before: Records, commit: Callable[[Records], Records]
) -> list[dict[str, object]]:
    """Commit a change before each round trip in turn; return every answer."""
    answers: list[dict[str, object]] = []
    for trip in range(1, 80):
        gateway, peer, _ = await _gateway(before)
        fired: list[int] = []

        def inject(n: int, trip: int = trip, peer: WirePeer = peer, seen: list = fired) -> None:
            if n == trip:
                peer.records.update(commit(peer.records))
                seen.append(n)

        peer.before_trip = inject
        response = await _get(gateway, path)
        if not fired:
            assert answers
            return answers
        assert response.status_code == 200, (trip, response.text)
        answers.append(response.json())
    raise AssertionError("the read never stopped issuing round trips")


RACES = {
    "wave_acceptance": (_single, _waiting),
    "sibling_completion": (_waiting, _one_done),
    "last_completion": (_one_done, _satisfied),
    "cancellation": (_waiting, _cancelled),
    "next_wave": (_satisfied, _next_wave),
}


@pytest.mark.parametrize("race", RACES)
async def test_a_commit_is_shown_whole(race: str) -> None:
    """The snapshot is the last round trip, so it shows any commit made before it."""
    first, second = RACES[race]
    before, after = await first(), await second()
    whole = [await _settled(before), await _settled({**before, **after})]
    assert whole[0] != whole[1]

    control = await _race(SEPARATE_READS, before, lambda _: after)
    assert [a for a in control if a not in whole], "control: the old path must show the defect"

    answers = await _race(PRODUCTION, before, lambda _: after)
    assert [a for a in answers if a != whole[1]] == []


async def test_sibling_completion_races_a_due_child() -> None:
    before, completed, last = await _due(), await _one_done(), await _timed_out_last()
    whole = [
        await _settled(state) for state in (await _timed_out_first(), completed, last)
    ]

    def complete(records: Records) -> Records:
        # The last child to finish also resolves the wave.
        return last if "task.outcome:c1" in records else completed

    assert [a for a in await _race(SEPARATE_READS, before, complete) if a not in whole]
    answers = await _race(PRODUCTION, before, complete)
    assert [a for a in answers if a != whole[-1]] == []


# --- Expiry -------------------------------------------------------------------


async def test_first_read_of_a_due_wave_shows_the_whole_expiry() -> None:
    expected = await _settled(await _timed_out_last())
    assert (expected["parent_status"], expected["wave_resolution"]) == (
        "resumable",
        "SATISFIED",
    )
    due = await _one_done_other_due()
    control, _, _ = await _gateway(due)
    assert (await _get(control, SEPARATE_READS)).json()["parent_status"] == "waiting_for_children"

    gateway, _, expiry = await _gateway(due)
    assert (await _get(gateway)).json() == expected
    assert (await _get(gateway)).json() == expected
    assert expiry.calls == ["c1"]


async def test_deadline_passing_before_the_snapshot_waits_for_the_next_read() -> None:
    records = await _one_done()
    pending = await _settled(records)
    gateway, peer, expiry = await _gateway(records)

    def pass_deadline(_: int) -> None:
        if peer.trips[-1][0] == ("MULTI",):
            peer.records["task.claim_deadline:c1"] = PAST

    peer.before_trip = pass_deadline
    assert (await _get(gateway)).json() == pending
    assert expiry.calls == []
    assert (await _get(gateway)).json() == await _settled(await _timed_out_last())
    assert expiry.calls == ["c1"]


# --- Snapshot shape and retry -------------------------------------------------


@pytest.mark.parametrize(
    ("state", "keys"), [("single", 5), ("waiting", 20), ("due", 20), ("satisfied", 20)]
)
async def test_nothing_is_read_after_the_one_snapshot(state: str, keys: int) -> None:
    gateway, peer, _ = await _gateway(await STATES[state]())
    assert (await _get(gateway)).status_code == 200
    [snapshot] = _snapshots(peer)
    assert peer.trips[-1] is snapshot
    assert snapshot[0] == ("MULTI",) and snapshot[-1] == ("EXEC",)
    assert [command[0] for command in snapshot[1:-1]] == ["GET"] * keys


async def test_one_mismatch_is_retried_without_evaluating_again() -> None:
    gateway, peer, _ = await _gateway(await _single())
    accepted = await _waiting()

    def accept(_: int) -> None:
        if peer.trips[-1][0] == ("MULTI",):
            peer.records.update(accepted)

    peer.before_trip = accept
    assert (await _get(gateway)).json() == await _settled(accepted)
    assert [len(trip) - 2 for trip in _snapshots(peer)] == [5, 20]
    assert peer.trips.count([("GET", f"task.status:{P}")]) == 1


async def test_exhausted_retries_are_a_generic_500(caplog: pytest.LogCaptureFixture) -> None:
    waves = [{**await _satisfied(), **await _next_wave()}, await _satisfied()]
    gateway, peer, expiry = await _gateway(waves[1])

    def flip(_: int) -> None:
        if peer.trips[-1][0] == ("MULTI",):
            peer.records = dict(waves[(len(_snapshots(peer)) - 1) % 2])

    peer.before_trip = flip
    with caplog.at_level(logging.WARNING, logger=redis_adapter.__name__):
        assert _text(await _get(gateway)) == GENERIC_500
    assert len(_snapshots(peer)) == 3
    assert peer.trips.count([("GET", f"task.outcome:{P}")]) == 1
    assert expiry.calls == []
    [record] = [r for r in caplog.records if r.name == redis_adapter.__name__]
    assert not [i for i in (P, WAVE, "wave-38", "c0", "d0") if i in record.getMessage()]


async def test_uncaptured_record_is_a_programming_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listed = redis_adapter._collaboration_keys
    monkeypatch.setattr(
        redis_adapter,
        "_collaboration_keys",
        lambda *a: [key for key in listed(*a) if key != "task.lineage:c0"],
    )
    gateway, peer, _ = await _gateway(await _satisfied())
    # Not reported as corruption, not retried, not read from live Redis instead.
    assert _text(await _get(gateway)) == GENERIC_500
    assert len(_snapshots(peer)) == 1
    assert peer.trips[-1] == _snapshots(peer)[0]


# --- Unchanged responses ------------------------------------------------------

KEYS = [
    *(
        f"task.{family}:{P}"
        for family in ("status", "outcome", "lineage", "continuation_latest", "claim")
    ),
    f"task.input:{P}:1",
    f"task.continuation:{P}:2",
    f"task.delegation_wave:{P}:{WAVE}",
    f"task.delegation_wave_resolution:{P}:{WAVE}",
    *(
        f"task.{family}:{child}"
        for child in ("c0", "c1")
        for family in (
            "status",
            "outcome",
            "result",
            "lineage",
            "required_capability",
            "claim_deadline",
        )
    ),
    "task.input:c0:1",
    "task.input:c1:1",
]


@pytest.mark.parametrize("fault", FAULTS)
@pytest.mark.parametrize("state", STATES)
async def test_faulty_records_give_the_same_response_and_expiry(state: str, fault: str) -> None:
    source = await STATES[state]()
    different = {}
    # Building the app dominates this test, so each case builds one and _get swaps the
    # query for every request. Tests that pass no app still get create_app's own wiring.
    app = create_app(settings=Settings(redis_url=URL), gateway=(await _gateway(source))[0])
    for key in KEYS:
        observed = []
        for path in (SEPARATE_READS, PRODUCTION):
            records = {k: v for k, v in source.items() if k != key}
            if FAULTS[fault] is not None:
                records[key] = FAULTS[fault]
            gateway, peer, expiry = await _gateway(records)
            response = await _get(gateway, path, app=app)
            body = response.text
            if response.status_code == 200 and expiry.calls:
                # The old path mixes instants here; the expiry tests cover it.
                body = "expiry evaluated"
            observed.append((response.status_code, body, expiry.calls, peer.records))
        if observed[0] != observed[1]:
            different[key] = [o[:3] for o in observed]
    assert different == {}


@pytest.mark.parametrize("state", ["due", "unequal_unresolved", "unequal_resolved"])
async def test_only_a_wave_that_is_still_readable_is_evaluated(state: str) -> None:
    records = {**await STATES[state](), "task.claim_deadline:c1": PAST}
    gateway, _, expiry = await _gateway(records)
    response = await _get(gateway)
    if state == "unequal_resolved":
        assert (_body(response), expiry.calls) == (CORRUPT, [])
    else:
        assert (response.status_code, expiry.calls) == (200, ["c1"])


async def test_corrupt_result_stops_evaluation_of_later_children() -> None:
    """A resolved wave whose second child looks claimable again."""
    records: Records = {
        **await _satisfied(),
        "task.result:c0": "{bad",
        "task.status:c1": json.dumps({"status": "pending"}),
        "task.claim_deadline:c1": PAST,
    }
    del records["task.outcome:c1"]
    for path in (SEPARATE_READS, PRODUCTION):
        gateway, _, expiry = await _gateway(records)
        assert (_body(await _get(gateway, path)), expiry.calls) == (CORRUPT, [])


@pytest.mark.parametrize("path", [SEPARATE_READS, PRODUCTION])
@pytest.mark.parametrize("when", ["before_the_request", "after_the_status_read"])
async def test_corrupt_outcome_stops_evaluation_of_later_children(when: str, path: str) -> None:
    """Reading a status consults the outcome too, so only later damage needs its own read."""
    records: Records = {**await _due(), "task.claim_deadline:c0": wire.FUTURE}
    gateway, peer, expiry = await _gateway(records)
    damaged: list[int] = []

    def damage(n: int) -> None:
        status_read = n > 1 and peer.trips[-2] == [("GET", "task.claim_deadline:c0")]
        if when == "before_the_request" or status_read:
            peer.records["task.outcome:c0"] = "{bad"
            damaged.append(n)

    peer.before_trip = damage
    response = await _get(gateway, path)
    assert damaged
    assert expiry.calls == []
    assert _body(response) == CORRUPT
    assert _snapshots(peer) == []


# --- Records that are not UTF-8 -----------------------------------------------

BAD_UTF8 = b'{"task_id": "\xff\xfe"}'
# A terminal outcome takes precedence over the stored status, and the parent's
# input matters only when its status is missing.
UNUSED = {"task.status:c0", "task.status:c1", f"task.input:{P}:1"}
CONSULTED = [k for k in KEYS if k not in UNUSED and "claim" not in k]


@pytest.mark.parametrize("key", CONSULTED)
@pytest.mark.parametrize("when", ["before_the_request", "before_the_snapshot"])
async def test_consulted_undecodable_record_is_corruption(key: str, when: str) -> None:
    """Approved exception to design section 5.3: this was a 400 before."""
    gateway, peer, _ = await _gateway(await _satisfied())
    if when == "before_the_request":
        peer.records[key] = BAD_UTF8
    else:

        def damage(_: int) -> None:
            if peer.trips[-1][0] == ("MULTI",):
                peer.records[key] = BAD_UTF8

        peer.before_trip = damage
    assert _body(await _get(gateway)) == CORRUPT


@pytest.mark.parametrize("family", ["claim_deadline", "claim"])
async def test_undecodable_expiry_record_is_corruption(family: str) -> None:
    status = "pending" if family == "claim_deadline" else "working"
    records = {
        **await _waiting(),
        "task.status:c0": json.dumps({"status": status}),
        f"task.{family}:c0": BAD_UTF8,
    }
    gateway, peer, _ = await _gateway(records)
    assert _body(await _get(gateway)) == CORRUPT
    assert _snapshots(peer) == []


@pytest.mark.parametrize("key", sorted(UNUSED))
async def test_unused_undecodable_record_is_ignored(key: str) -> None:
    records = await _satisfied()
    gateway, peer, _ = await _gateway({**records, key: BAD_UTF8})
    assert (await _get(gateway)).json() == await _settled(records)
    assert ("GET", key) in _snapshots(peer)[0]


async def test_unknown_task_with_an_undecodable_wave_pointer_stays_404() -> None:
    gateway, _, _ = await _gateway({f"task.continuation_latest:{P}": BAD_UTF8})
    assert (await _get(gateway)).status_code == 404


async def test_the_gateway_readers_still_raise_the_decoding_error() -> None:
    """Only this endpoint is remapped; other callers see what they saw before."""
    gateway, _, _ = await _gateway({f"task.lineage:{P}": BAD_UTF8})
    with pytest.raises(UnicodeDecodeError) as caught:
        await gateway.get_lineage(P)
    assert isinstance(caught.value, ValueError)


async def test_other_value_errors_are_still_client_errors() -> None:
    class Rejecting(InMemoryAuthoritativeTaskStore):
        async def get_status(self, task_id: str, now: str = "") -> str | None:
            raise ValueError("unacceptable task_id")

    store = Rejecting()
    app = create_app(
        settings=Settings(redis_url=URL), task_store=store, dispatcher=MockAtomicDispatcher(store)
    )
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get(f"/api/tasks/{P}/collaboration")
    assert _body(response) == (400, {"detail": "unacceptable task_id"})


@pytest.mark.parametrize("path", [SEPARATE_READS, PRODUCTION])
async def test_blank_id_is_400_and_unknown_id_is_404(path: str) -> None:
    gateway, peer, _ = await _gateway({})
    blank = await _get(gateway, path, "%20")
    assert _body(blank) == (400, {"detail": "task_id must not be empty"})
    assert peer.trips == []
    unknown = await _get(gateway, path, "nope")
    assert _body(unknown) == (404, {"detail": "Task 'nope' not found"})


# --- Permission failures ------------------------------------------------------


@pytest.mark.parametrize("when", ["evaluation", "snapshot"])
async def test_permission_failure_is_a_generic_500(when: str) -> None:
    records = await _satisfied()
    captured = [k for k in KEYS if "claim" not in k]
    if when == "snapshot":
        denials = ["MULTI", "EXEC", *captured]
    else:
        denials = [k for k in captured if k in CONSULTED and "lineage" not in k]
        denials = [k for k in denials if "input" not in k and "capability" not in k]
    for denied in denials:
        gateway, peer, _ = await _gateway(records)

        def deny(_: int, peer: WirePeer = peer, denied: str = denied) -> None:
            if when == "evaluation" or peer.trips[-1][0] == ("MULTI",):
                peer.denied = {denied}

        peer.before_trip = deny
        assert _text(await _get(gateway)) == GENERIC_500, denied
        assert len(_snapshots(peer)) == (when == "snapshot"), denied
        assert peer.records == records


# --- Composition --------------------------------------------------------------


async def test_production_composition_supplies_the_snapshot_reader() -> None:
    gateway, _, _ = await _gateway({})
    settings = Settings(redis_url=URL)
    for app in (
        create_app(settings=settings, gateway=gateway),
        create_app(settings=settings, task_store=gateway, dispatcher=gateway),
    ):
        query = app.state.get_task_collaboration
        assert query._task_store is gateway
        assert query._completion_store is gateway
        assert query._snapshots is gateway


async def test_another_task_store_is_never_mixed_with_the_gateway() -> None:
    store = InMemoryAuthoritativeTaskStore()
    parent, _ = await _seed_collaborative(
        store,
        children=[
            {"cid": c, "live_status": "completed", "outcome_status": "completed"}
            for c in ("c0", "c1")
        ],
    )
    gateway, peer, _ = await _gateway({})
    app = create_app(
        settings=Settings(redis_url=URL),
        gateway=gateway,
        task_store=store,
        dispatcher=MockAtomicDispatcher(store),
    )
    answer = await app.state.get_task_collaboration.execute(parent)
    assert answer["wave_resolution"] == "SATISFIED"
    assert peer.trips == []
