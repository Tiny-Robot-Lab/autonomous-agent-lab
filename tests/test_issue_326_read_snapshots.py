"""Issue #326 B2 increment 1: shared read-snapshot foundation.

The client here is an in-memory double. These tests cover key membership,
parsing, retry and error rules. They do not show that Redis executes the
snapshot atomically, enforces ACLs or decodes non-UTF-8 values; those need the
separately authorized live tests.
"""

import json
import logging
from collections.abc import Callable
from typing import Self

import pytest
from orchestrator.application.ports import (
    CollaborationSnapshot,
    SnapshotNotConvergedError,
)
from orchestrator.application.queries import GetTaskCollaboration
from orchestrator.domain.task import CorruptAuthoritativeRecordError
from orchestrator.infrastructure.redis_adapter import (
    COLLABORATION_SNAPSHOT_ATTEMPTS,
    RedisGateway,
    UncapturedSnapshotKeyError,
    _CapturedReads,
    _RedisSnapshotView,
)
from redis.exceptions import NoPermissionError, ResponseError

from tests.test_authoritative_task_store import InMemoryAuthoritativeTaskStore
from tests.test_issue_37_structured_contributions import _seed_collaborative

pytestmark = pytest.mark.anyio

PAST = "2020-01-01T00:00:00.000000Z"
WAVE = "wave-37"
WRONG_TYPE = ResponseError("WRONGTYPE Operation against a key holding the wrong kind of value")


class FakePipeline:
    def __init__(self, client: "FakeClient") -> None:
        self._client = client
        self._keys: list[str] = []

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def parse_response(self, *_: object, **__: object) -> None:
        raise AssertionError("this double replies from execute")

    def get(self, key: str) -> None:
        self._keys.append(key)

    async def execute(self, raise_on_error: bool = True) -> list[object]:
        assert raise_on_error is False
        self._client.before_exec(len(self._client.snapshots) + 1)
        self._client.snapshots.append(list(self._keys))
        if self._client.exec_error is not None:
            raise self._client.exec_error
        return [self._client.records.get(key) for key in self._keys]


class FakeClient:
    """GET plus a transactional pipeline of GETs. Any other command fails."""

    def __init__(self, records: dict[str, object]) -> None:
        self.records = records
        self.reads: list[str] = []
        self.snapshots: list[list[str]] = []
        self.before_exec: Callable[[int], None] = lambda attempt: None
        self.exec_error: Exception | None = None

    async def get(self, key: str) -> object:
        self.reads.append(key)
        value = self.records.get(key)
        if isinstance(value, Exception):
            raise value
        return value

    def pipeline(self, transaction: bool) -> FakePipeline:
        assert transaction is True
        return FakePipeline(self)


def _gateway(records: dict[str, object]) -> tuple[RedisGateway, FakeClient]:
    gateway = RedisGateway("redis://127.0.0.1:1/0", allow_unauthenticated_local_test=True)
    client = FakeClient(records)
    gateway._client = client
    return gateway, client


def _status(task_id: str, status: str) -> str:
    return json.dumps({"task_id": task_id, "status": status})


async def _completed_and_failed() -> InMemoryAuthoritativeTaskStore:
    store = InMemoryAuthoritativeTaskStore()
    await _seed_collaborative(
        store,
        children=[
            {"cid": "done", "live_status": "completed", "outcome_status": "completed"},
            {"cid": "bad", "live_status": "failed", "outcome_status": "failed"},
        ],
    )
    return store


def _records(store: InMemoryAuthoritativeTaskStore) -> dict[str, object]:
    """Serialize seeded canonical records under their production keys."""
    records: dict[str, object] = {}
    for task_id, status in store.statuses.items():
        records[f"task.status:{task_id}"] = _status(task_id, status)
    for (task_id, version), task_input in store.inputs.items():
        records[f"task.input:{task_id}:{version}"] = task_input.to_json()
    for task_id, lineage in store.lineages.items():
        records[f"task.lineage:{task_id}"] = json.dumps(lineage.to_dict())
    for task_id, capability in store.required_capabilities.items():
        records[f"task.required_capability:{task_id}"] = json.dumps(capability.to_dict())
    for task_id, outcome in store.terminal_outcomes.items():
        records[f"task.outcome:{task_id}"] = outcome.to_json()
    for task_id, result in store.canonical_results.items():
        records[f"task.result:{task_id}"] = result.to_json()
    for (task_id, version), continuation in store.continuations.items():
        records[f"task.continuation:{task_id}:{version}"] = continuation.to_json()
        records[f"task.continuation_latest:{task_id}"] = str(version)
    for (task_id, wave_id), wave in store.accepted_waves.items():
        records[f"task.delegation_wave:{task_id}:{wave_id}"] = wave.to_json()
    for (task_id, wave_id), resolved in store.resolved_waves.items():
        records[f"task.delegation_wave_resolution:{task_id}:{wave_id}"] = resolved.to_json()
    return records


async def _collaborative(count: int = 2) -> tuple[str, tuple[str, ...], dict[str, object]]:
    store = InMemoryAuthoritativeTaskStore()
    parent, children = await _seed_collaborative(
        store,
        children=[
            {"cid": f"child-{i}", "live_status": "completed", "outcome_status": "completed"}
            for i in range(count)
        ],
    )
    return parent, children, _records(store)


async def _caught(call) -> object:
    try:
        return await call
    except Exception as exc:  # noqa: BLE001 - the exception type is the observation
        return type(exc)


# --- Result snapshot ----------------------------------------------------------


async def _result_records(case: str) -> dict[str, object]:
    canonical = _records(await _completed_and_failed())
    if case == "completed":
        return {k: v for k, v in canonical.items() if k.endswith(":done")}
    if case == "failed":
        return {k: v for k, v in canonical.items() if k.endswith(":bad")}
    return {
        "legacy_result": {"task.result:t": json.dumps({"task_id": "t", "output": "old"})},
        "status_only": {"task.status:t": _status("t", "waiting_for_children")},
        "status_without_value": {"task.status:t": "{}"},
        "unknown": {},
    }[case]


CASES = {
    "completed": "done",
    "failed": "bad",
    "legacy_result": "t",
    "status_only": "t",
    "status_without_value": "t",
    "unknown": "t",
}


@pytest.mark.parametrize("case", CASES)
@pytest.mark.parametrize("faulty", [None, "outcome", "result", "status"])
@pytest.mark.parametrize("fault", ["missing", "malformed", "wrong_type"])
async def test_result_snapshot_matches_get_result(case: str, faulty: str | None, fault: str) -> None:
    task_id = CASES[case]
    records = await _result_records(case)
    if faulty is not None:
        key = f"task.{faulty}:{task_id}"
        records.pop(key, None)
        if fault != "missing":
            records[key] = "{bad" if fault == "malformed" else WRONG_TYPE
    gateway, client = _gateway(records)

    expected = await _caught(gateway.get_result(task_id))
    client.reads.clear()
    assert await _caught(gateway.read_result_snapshot(task_id)) == expected
    # One transaction over exactly these keys, with no separate reads.
    assert client.reads == []
    assert client.snapshots == [
        [f"task.outcome:{task_id}", f"task.result:{task_id}", f"task.status:{task_id}"]
    ]


async def test_result_snapshot_of_blank_id_reads_nothing() -> None:
    gateway, client = _gateway({})
    assert await gateway.read_result_snapshot("  ") is None
    assert client.snapshots == []


async def test_snapshots_report_recorded_state_when_expiry_is_due() -> None:
    parent, children, records = await _collaborative()
    child = children[0]
    del records[f"task.outcome:{child}"], records[f"task.result:{child}"]
    records[f"task.status:{child}"] = _status(child, "pending")
    records[f"task.claim_deadline:{child}"] = PAST
    gateway, client = _gateway(records)

    result = await gateway.read_result_snapshot(child)
    view = await gateway.read_collaboration_snapshot(parent)
    assert result == {"task_id": child, "status": "pending", "output": None}
    assert await view.get_status(child) == "pending"
    captured = {key.partition(":")[0] for keys in client.snapshots for key in keys}
    assert not captured & {"task.claim", "task.claim_deadline"}


# --- Collaboration snapshot ---------------------------------------------------


@pytest.mark.parametrize("count", [2, 4])
async def test_collaboration_snapshot_captures_exact_keys(count: int) -> None:
    parent, children, records = await _collaborative(count)
    gateway, client = _gateway(records)
    await gateway.read_collaboration_snapshot(parent)

    expected = {
        f"task.status:{parent}",
        f"task.outcome:{parent}",
        f"task.lineage:{parent}",
        f"task.continuation_latest:{parent}",
        f"task.input:{parent}:1",
        f"task.continuation:{parent}:2",
        f"task.delegation_wave:{parent}:{WAVE}",
        f"task.delegation_wave_resolution:{parent}:{WAVE}",
    }
    for child in children:
        families = ("status", "outcome", "result", "lineage", "required_capability")
        expected |= {f"task.{family}:{child}" for family in families}
        expected.add(f"task.input:{child}:1")
    [keys] = client.snapshots
    assert len(keys) == len(expected) == 8 + 6 * count
    assert set(keys) == expected


@pytest.mark.parametrize("latest", [None, "1"])
async def test_task_without_wave_captures_only_parent_keys(latest: str | None) -> None:
    records: dict[str, object] = {"task.status:p": _status("p", "working")}
    if latest is not None:
        records["task.continuation_latest:p"] = latest
    gateway, client = _gateway(records)
    view = await gateway.read_collaboration_snapshot("p")
    assert [len(keys) for keys in client.snapshots] == [5]
    assert await view.get_status("p") == "working"


async def test_existing_response_logic_runs_entirely_on_the_snapshot() -> None:
    """Covers every record the response reads, contributions included."""
    parent, _, records = await _collaborative()
    gateway, client = _gateway(records)
    expected = await GetTaskCollaboration(gateway, gateway).execute(parent)
    assert expected is not None and len(expected["contributions"]) == 2

    view = await gateway.read_collaboration_snapshot(parent)
    client.reads.clear()
    client.records = {}
    assert await GetTaskCollaboration(view, view).execute(parent) == expected
    assert client.reads == []


async def test_children_come_from_the_accepted_wave() -> None:
    parent, children, records = await _collaborative(3)
    key = f"task.continuation:{parent}:2"
    continuation = json.loads(str(records[key]))
    continuation["required_child_task_ids"] = list(children[:2])
    records[key] = json.dumps(continuation)
    gateway, client = _gateway(records)
    await gateway.read_collaboration_snapshot(parent)
    assert f"task.status:{children[2]}" in client.snapshots[0]


@pytest.mark.parametrize("evidence", [None, "lineage", "input"])
async def test_missing_status_is_classified_from_snapshot_records(evidence: str | None) -> None:
    """Unknown task versus lost status is decided by captured records alone."""
    parent, _, seeded = await _collaborative()
    keys = {"lineage": f"task.lineage:{parent}", "input": f"task.input:{parent}:1"}
    gateway, client = _gateway({keys[evidence]: seeded[keys[evidence]]} if evidence else {})
    view = await gateway.read_collaboration_snapshot(parent)
    client.records = {}
    outcome = await _caught(GetTaskCollaboration(view, view).execute(parent))
    assert outcome is (CorruptAuthoritativeRecordError if evidence else None)


async def test_empty_recorded_status_is_kept() -> None:
    gateway, _ = _gateway({"task.status:p": _status("p", "")})
    view = await gateway.read_collaboration_snapshot("p")
    assert await view.get_status("p") == await gateway.get_status("p") == ""


async def test_blank_parent_is_rejected() -> None:
    gateway, client = _gateway({})
    with pytest.raises(ValueError, match="must not be empty"):
        await gateway.read_collaboration_snapshot(" ")
    assert client.snapshots == []


# --- Discovery and retry ------------------------------------------------------


async def test_wave_accepted_after_discovery_is_retried_once() -> None:
    parent, children, records = await _collaborative()
    wave_records = dict(records)
    gateway, client = _gateway({f"task.status:{parent}": _status(parent, "working")})

    def accept(attempt: int) -> None:
        if attempt == 1:
            client.records = wave_records

    client.before_exec = accept
    view = await gateway.read_collaboration_snapshot(parent)
    assert [len(keys) for keys in client.snapshots] == [5, 20]
    assert await view.get_status(children[0]) == "completed"


async def test_exhaustion_is_bounded_logged_and_free_of_identifiers(
    caplog: pytest.LogCaptureFixture,
) -> None:
    parent, children, records = await _collaborative()
    gateway, client = _gateway(records)
    latest = f"task.continuation_latest:{parent}"

    def flip(attempt: int) -> None:
        if client.records.pop(latest, None) is None:
            client.records[latest] = "2"

    client.before_exec = flip
    with caplog.at_level(logging.WARNING), pytest.raises(SnapshotNotConvergedError) as caught:
        await gateway.read_collaboration_snapshot(parent)
    assert len(client.snapshots) == COLLABORATION_SNAPSHOT_ATTEMPTS == 3
    # Not corruption, and not a ValueError that a handler would map to 400.
    assert not isinstance(caught.value, (CorruptAuthoritativeRecordError, ValueError))
    [record] = caplog.records
    assert "attempts=3" in record.getMessage()
    assert "changed=" + ",".join(["continuation_version"] * 3) in record.getMessage()
    for identifier in (parent, WAVE, *children):
        assert identifier not in record.getMessage()
        assert identifier not in str(caught.value)


@pytest.mark.parametrize("record", ["continuation_latest", "continuation", "delegation_wave"])
@pytest.mark.parametrize("fault", ["{bad", WRONG_TYPE], ids=["malformed", "wrong_type"])
async def test_unreadable_wave_record_is_left_for_the_response_logic(
    record: str, fault: object
) -> None:
    parent, _, records = await _collaborative()
    suffix = {"continuation_latest": "", "continuation": ":2", "delegation_wave": f":{WAVE}"}
    records[f"task.{record}:{parent}{suffix[record]}"] = fault
    gateway, client = _gateway(records)
    expected = await _caught(GetTaskCollaboration(gateway, gateway).execute(parent))
    assert expected in (CorruptAuthoritativeRecordError, ResponseError)

    view = await gateway.read_collaboration_snapshot(parent)
    assert len(client.snapshots) == 1
    assert await _caught(GetTaskCollaboration(view, view).execute(parent)) is expected


@pytest.mark.parametrize("where", ["discovery", "transaction"])
async def test_permission_failure_propagates_unchanged(where: str) -> None:
    parent, _, records = await _collaborative()
    denied = NoPermissionError("NOPERM no permissions to access a key")
    gateway, client = _gateway(records)
    if where == "discovery":
        records[f"task.continuation:{parent}:2"] = denied
    else:
        client.exec_error = denied
    with pytest.raises(NoPermissionError):
        await gateway.read_collaboration_snapshot(parent)


# --- View boundary ------------------------------------------------------------


async def test_captured_error_surfaces_only_when_consulted() -> None:
    view = _RedisSnapshotView(
        _CapturedReads(
            {
                "task.outcome:t": None,
                "task.status:t": _status("t", "working"),
                "task.result:t": WRONG_TYPE,
            }
        )
    )
    assert await view.get_status("t") == "working"
    with pytest.raises(CorruptAuthoritativeRecordError):
        await view.get_canonical_result("t")


async def test_uncaptured_key_is_a_programming_error() -> None:
    view = _RedisSnapshotView(_CapturedReads({}))
    reads = [
        view.get_status("secret-id"),
        view.get_terminal_outcome("secret-id"),
        view.get_canonical_result("secret-id"),
        view.get_lineage("secret-id"),
        view.get_task_input("secret-id"),
        view.get_required_capability("secret-id"),
        view.get_latest_continuation_version("secret-id"),
        view.get_continuation("secret-id", 2),
        view.get_accepted_delegation_wave("secret-id", "w"),
        view.get_resolved_delegation_wave("secret-id", "w"),
    ]
    for read in reads:
        with pytest.raises(UncapturedSnapshotKeyError) as caught:
            await read
        assert "secret-id" not in str(caught.value)
    # None of these bases: a handler must never report it as a bad record.
    for base in (CorruptAuthoritativeRecordError, ResponseError, ValueError):
        assert not issubclass(UncapturedSnapshotKeyError, base)


def test_view_exposes_only_the_snapshot_reads() -> None:
    def public(cls: type) -> set[str]:
        return {name for name in vars(cls) if not name.startswith("_")}

    assert public(_RedisSnapshotView) == public(CollaborationSnapshot)
    assert public(_CapturedReads) == {"get"}


# --- The get_status/get_result split ------------------------------------------


async def test_terminal_outcome_skips_expiry_evaluation() -> None:
    canonical = _records(await _completed_and_failed())
    canonical["task.status:done"] = _status("done", "working")
    gateway, client = _gateway(canonical)
    # The evaluation clock is not even parsed once an outcome exists.
    assert await gateway.get_status("done", now="not-a-time") == "completed"
    assert (await gateway.get_result("done", now="not-a-time"))["status"] == "completed"
    assert await gateway.get_status("unknown", now="not-a-time") is None
    assert not {key for key in client.reads if key.startswith(("task.claim:", "task.claim_deadline:"))}


@pytest.mark.parametrize("read", ["get_status", "get_result"])
@pytest.mark.parametrize(
    ("status", "record"), [("pending", "claim_deadline"), ("working", "claim")]
)
async def test_live_reads_still_consult_expiry_records(read: str, status: str, record: str) -> None:
    gateway, client = _gateway({"task.status:t": _status("t", status)})
    await getattr(gateway, read)("t")
    assert client.reads[-1] == f"task.{record}:t"
